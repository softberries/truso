//! Golden fixtures: the journal and snapshots of one agent, as an older
//! version of the agent wrote them, kept in a directory so that the current
//! version's tests can check it still reads them.
//!
//! A fixture directory holds up to three files, each ending with a newline:
//!
//! - `journal.b64`: one line per journal record, in journal order, the
//!   standard base64 of its Protobuf bytes.
//! - `snapshots.b64`, if snapshots exist (a missing file means none): one
//!   line per snapshot, six tab-separated fields: the base64 of the agent
//!   id, the schema version, the snapshot format, `next_seq`, the base64 of
//!   the payload (empty for an erased marker) and whether it is an erased
//!   marker (`0` or `1`). Snapshots are plain: unsealed and inline.
//! - `state.json`: the agent's state, as pretty JSON, after the journal.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Serialize;
use truso_core::{
    Agent, AgentCell, AgentId, Envelope, Kind, NotMigrated, ReplayError, apply_journal,
};
use truso_runtime::golden;
use truso_storage::SnapshotRecord;

/// The journal file of a fixture.
pub(crate) const JOURNAL: &str = "journal.b64";
/// The snapshots file of a fixture.
pub(crate) const SNAPSHOTS: &str = "snapshots.b64";
/// The expected state file of a fixture.
pub(crate) const STATE: &str = "state.json";

/// Failure to read, check or write a golden fixture.
///
/// No variant holds state, payload or file content: only file names, line
/// and record numbers, versions, kinds and agent ids.
#[derive(Debug, thiserror::Error)]
pub enum GoldenError {
    /// A fixture file could not be read or written; `file` is `.` for the
    /// fixture directory itself.
    #[error("{file}: {source}")]
    Io {
        /// The file's name in the fixture directory.
        file: &'static str,
        /// What went wrong.
        source: io::Error,
    },
    /// A line of a fixture file is not in the fixture format, or a snapshot
    /// does not open.
    #[error("{file} line {line}: {what}")]
    Malformed {
        /// The file's name in the fixture directory.
        file: &'static str,
        /// The line, from 1; 0 for the file as a whole.
        line: usize,
        /// What is wrong with it.
        what: &'static str,
    },
    /// A journal record does not fold into the agent's cell.
    #[error(
        "journal record {index} ({kind:?}, schema version {found}, agent's {node}) does not fold: {source}"
    )]
    Replay {
        /// The record's index in the journal, from 0.
        index: usize,
        /// The record's kind.
        kind: Kind,
        /// The record's schema version.
        found: u32,
        /// The agent's [`Agent::SCHEMA_VERSION`].
        node: u32,
        /// Why it does not fold.
        source: ReplayError,
    },
    /// A snapshot of an older schema version was not migrated.
    #[error("snapshot of agent {agent} at schema version {from} not migrated to {node}: {}", why.as_str())]
    NotMigrated {
        /// The snapshot's agent.
        agent: String,
        /// The snapshot's schema version.
        from: u32,
        /// The agent's [`Agent::SCHEMA_VERSION`].
        node: u32,
        /// Why it was not migrated.
        why: NotMigrated,
    },
    /// A comparison failed: `replay` (the replayed state and `state.json`)
    /// or `snapshot` (a restored snapshot plus the journal after it, and the
    /// replay). The values are not given.
    #[error("the {which} state differs from the expected one")]
    StateDiffers {
        /// Which comparison failed: `replay` or `snapshot`.
        which: &'static str,
    },
    /// The fixture has no `state.json`.
    #[error("the fixture has no {STATE}")]
    MissingExpectedState,
    /// The fixture file a save would overwrite exists.
    #[error("{file} exists; a fixture is not overwritten")]
    Exists {
        /// The file's name in the fixture directory.
        file: &'static str,
    },
    /// The agent's state or cell does not encode as JSON.
    #[error("the {what} does not encode as JSON")]
    Encode {
        /// What does not encode: `state` or `cell`.
        what: &'static str,
    },
}

/// A golden fixture, loaded from its directory. Not `Debug`: it holds the
/// journal and the expected state.
pub struct GoldenFixture {
    dir: PathBuf,
    journal: Vec<Envelope>,
    snapshots: Vec<(AgentId, SnapshotRecord)>,
    expected: Option<serde_json::Value>,
}

impl GoldenFixture {
    /// Loads the fixture in `dir`. `journal.b64` must exist; a missing
    /// `snapshots.b64` means no snapshots ([`GoldenFixture::check`] then
    /// checks the replay only); `state.json` may be missing
    /// ([`GoldenFixture::check`] then fails,
    /// [`GoldenFixture::write_expected_state`] writes it). A file that
    /// cannot be read (for `snapshots.b64` and `state.json`, for a reason
    /// other than not existing) is [`GoldenError::Io`]; a line not in the
    /// format, or a `state.json` that is not JSON, is
    /// [`GoldenError::Malformed`]. Only a trailing empty line is ignored;
    /// lines may end with `\r\n`.
    pub fn load(dir: impl AsRef<Path>) -> Result<Self, GoldenError> {
        let dir = dir.as_ref().to_path_buf();
        let journal = lines(&dir, JOURNAL, false)?
            .unwrap_or_default()
            .into_iter()
            .enumerate()
            .map(|(i, line)| journal_record(line).map_err(|what| malformed(JOURNAL, i + 1, what)))
            .collect::<Result<_, _>>()?;
        let snapshots = lines(&dir, SNAPSHOTS, true)?
            .unwrap_or_default()
            .into_iter()
            .enumerate()
            .map(|(i, line)| snapshot(line).map_err(|what| malformed(SNAPSHOTS, i + 1, what)))
            .collect::<Result<_, _>>()?;
        let expected = match fs::read(dir.join(STATE)) {
            Ok(bytes) => Some(
                serde_json::from_slice(&bytes)
                    .map_err(|e| malformed(STATE, e.line(), "not JSON"))?,
            ),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(source) => {
                return Err(GoldenError::Io {
                    file: STATE,
                    source,
                });
            }
        };
        Ok(GoldenFixture {
            dir,
            journal,
            snapshots,
            expected,
        })
    }

    /// Checks that the current code of `A` reads the fixture:
    ///
    /// 1. The journal folds ([`apply_journal`]) into a fresh cell whose
    ///    state, as JSON, is `state.json`.
    /// 2. Each snapshot opens as recovery opens it (migrated if older), and
    ///    with the journal records of its agent from its `next_seq` on
    ///    folded, gives the same state, `next_seq`, pending and unknown
    ///    calls, erased flag and conversation as step 1.
    ///
    /// A record that does not fold is [`GoldenError::Replay`]; a snapshot
    /// not migrated, [`GoldenError::NotMigrated`]; a snapshot that does not
    /// open, [`GoldenError::Malformed`]; no `state.json`,
    /// [`GoldenError::MissingExpectedState`]; a difference,
    /// [`GoldenError::StateDiffers`]. A state `serde_json::Value` cannot
    /// hold (an integer beyond `u64` and `i64`, such as a large `u128`) is
    /// [`GoldenError::Encode`].
    pub fn check<A: Agent>(&self) -> Result<(), GoldenError> {
        let replayed = self.replay::<A>()?;
        let expected = self
            .expected
            .as_ref()
            .ok_or(GoldenError::MissingExpectedState)?;
        let replayed_state = state_json(&replayed.state)?;
        if replayed_state != *expected {
            return Err(GoldenError::StateDiffers { which: "replay" });
        }
        for (i, (agent, record)) in self.snapshots.iter().enumerate() {
            let mut cell = self.restore::<A>(i + 1, agent, record)?;
            for (index, env) in self.journal.iter().enumerate() {
                if env.agent_id == agent.as_str() && env.seq >= cell.next_seq {
                    apply_journal(&mut cell, env).map_err(|e| replay_error::<A>(index, env, e))?;
                }
            }
            let same = state_json(&cell.state)? == replayed_state
                && cell.next_seq == replayed.next_seq
                && cell.pending_calls == replayed.pending_calls
                && cell.unknown_calls == replayed.unknown_calls
                && cell.erased == replayed.erased
                && cell.conversation == replayed.conversation;
            if !same {
                return Err(GoldenError::StateDiffers { which: "snapshot" });
            }
        }
        Ok(())
    }

    /// Rewrites `state.json` with the state the current code of `A` folds
    /// the journal into; the other files are left as they are. For a
    /// change of state shape: review the new file before checking it in.
    /// This value keeps the expected state it was loaded with.
    pub fn write_expected_state<A: Agent>(&self) -> Result<(), GoldenError> {
        let replayed = self.replay::<A>()?;
        let text = state_text(&replayed.state)?;
        fs::write(self.dir.join(STATE), text).map_err(|source| GoldenError::Io {
            file: STATE,
            source,
        })
    }

    /// The journal records, in journal order.
    pub(crate) fn journal(&self) -> &[Envelope] {
        &self.journal
    }

    /// The agent of the fixture: that of its first journal record, else
    /// of its first snapshot.
    pub(crate) fn agent(&self) -> Option<AgentId> {
        self.journal
            .first()
            .map(|env| AgentId::from(env.agent_id.as_str()))
            .or_else(|| self.snapshots.first().map(|(agent, _)| agent.clone()))
    }

    /// The journal folded into a fresh cell.
    pub(crate) fn replay<A: Agent>(&self) -> Result<AgentCell<A>, GoldenError> {
        let mut cell = AgentCell::<A>::default();
        for (index, env) in self.journal.iter().enumerate() {
            apply_journal(&mut cell, env).map_err(|e| replay_error::<A>(index, env, e))?;
        }
        Ok(cell)
    }

    /// The cell the snapshot on line `line` opens as.
    fn restore<A: Agent>(
        &self,
        line: usize,
        agent: &AgentId,
        record: &SnapshotRecord,
    ) -> Result<AgentCell<A>, GoldenError> {
        // The runtime's error holds no state; the fixture's is static.
        match golden::restore::<A>(agent, record.clone()) {
            Ok(Ok(cell)) => Ok(cell),
            Ok(Err(why)) => Err(GoldenError::NotMigrated {
                agent: agent.to_string(),
                from: record.schema_version,
                node: A::SCHEMA_VERSION,
                why,
            }),
            Err(truso_runtime::RuntimeError::SnapshotVersion { .. }) => Err(malformed(
                SNAPSHOTS,
                line,
                "the snapshot is newer than the agent",
            )),
            Err(_) => Err(malformed(SNAPSHOTS, line, "the snapshot does not open")),
        }
    }
}

/// The fixture files of agent `agent_id` with the journal `journal` and the
/// cell `cell`, in order: `journal.b64`, `snapshots.b64` (the snapshot of
/// `cell`) and `state.json`.
pub(crate) fn render<A: Agent>(
    agent_id: &AgentId,
    journal: &[Envelope],
    cell: &AgentCell<A>,
) -> Result<[String; 3], GoldenError> {
    let journal: String = journal
        .iter()
        .map(|env| STANDARD.encode(env.encode_to_vec()) + "\n")
        .collect();
    let record = golden::snapshot_record(agent_id, cell)
        .map_err(|_| GoldenError::Encode { what: "cell" })?;
    let snapshots = format!(
        "{}\t{}\t{}\t{}\t{}\t{}\n",
        STANDARD.encode(agent_id.as_str()),
        record.schema_version,
        record.format,
        record.next_seq,
        STANDARD.encode(&record.payload),
        u8::from(record.erased),
    );
    Ok([journal, snapshots, state_text(&cell.state)?])
}

/// Writes the fixture files `files`, as [`render`] gives them, to `dir`,
/// which is created if needed. Refuses with [`GoldenError::Exists`] naming
/// the file, writing nothing, if any of `journal.b64`, `snapshots.b64` and
/// `state.json` exists. If a write fails after that, the files this call
/// created are removed (best effort), so that a retry is possible.
pub(crate) fn save(dir: &Path, files: [String; 3]) -> Result<(), GoldenError> {
    fs::create_dir_all(dir).map_err(|source| GoldenError::Io { file: ".", source })?;
    let names = [JOURNAL, SNAPSHOTS, STATE];
    for file in names {
        match fs::symlink_metadata(dir.join(file)) {
            Ok(_) => return Err(GoldenError::Exists { file }),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(source) => return Err(GoldenError::Io { file, source }),
        }
    }
    let mut created: Vec<&'static str> = Vec::new();
    for (file, text) in names.into_iter().zip(files) {
        if let Err(e) = write_new(dir, file, &text, &mut created) {
            for file in created {
                let _ = fs::remove_file(dir.join(file));
            }
            return Err(e);
        }
    }
    Ok(())
}

/// Creates `file` in `dir`, failing if it exists, and writes `text` to it;
/// adds `file` to `created` once it is created.
fn write_new(
    dir: &Path,
    file: &'static str,
    text: &str,
    created: &mut Vec<&'static str>,
) -> Result<(), GoldenError> {
    let mut handle = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dir.join(file))
        .map_err(|e| match e.kind() {
            io::ErrorKind::AlreadyExists => GoldenError::Exists { file },
            _ => GoldenError::Io { file, source: e },
        })?;
    created.push(file);
    handle
        .write_all(text.as_bytes())
        .map_err(|source| GoldenError::Io { file, source })
}

/// The lines of `file` in `dir`, a trailing empty line dropped and one
/// trailing `\r` stripped from each line (a checkout with CRLF line
/// endings). `None` if `optional` and the file does not exist.
fn lines(
    dir: &Path,
    file: &'static str,
    optional: bool,
) -> Result<Option<Vec<String>>, GoldenError> {
    let bytes = match fs::read(dir.join(file)) {
        Ok(bytes) => bytes,
        Err(e) if optional && e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(GoldenError::Io { file, source }),
    };
    let text = String::from_utf8(bytes).map_err(|_| malformed(file, 0, "not UTF-8"))?;
    let mut lines: Vec<String> = text
        .split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line).to_owned())
        .collect();
    if lines.last().is_some_and(String::is_empty) {
        lines.pop();
    }
    Ok(Some(lines))
}

/// The journal record on a line of `journal.b64`.
fn journal_record(line: String) -> Result<Envelope, &'static str> {
    if line.is_empty() {
        return Err("empty line");
    }
    let bytes = STANDARD.decode(line).map_err(|_| "not base64")?;
    Envelope::decode_from(&bytes).map_err(|_| "not a journal record")
}

/// The agent and snapshot record on a line of `snapshots.b64`.
fn snapshot(line: String) -> Result<(AgentId, SnapshotRecord), &'static str> {
    let fields: Vec<&str> = line.split('\t').collect();
    let [agent, schema_version, format, next_seq, payload, erased] = fields[..] else {
        return Err("expected 6 tab-separated fields");
    };
    let agent = STANDARD
        .decode(agent)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .ok_or("the agent id is not base64 of UTF-8")?;
    let erased = match erased {
        "0" => false,
        "1" => true,
        _ => return Err("the erased field is not 0 or 1"),
    };
    let record = SnapshotRecord {
        next_seq: next_seq.parse().map_err(|_| "next_seq is not a number")?,
        schema_version: schema_version
            .parse()
            .map_err(|_| "the schema version is not a number")?,
        format: format.parse().map_err(|_| "the format is not a number")?,
        erased,
        key_id: None,
        encryption: None,
        payload: STANDARD
            .decode(payload)
            .map_err(|_| "the payload is not base64")?,
        blob: None,
    };
    Ok((AgentId::from(agent), record))
}

fn malformed(file: &'static str, line: usize, what: &'static str) -> GoldenError {
    GoldenError::Malformed { file, line, what }
}

/// The [`GoldenError::Replay`] of journal record `index`, `env`.
fn replay_error<A: Agent>(index: usize, env: &Envelope, source: ReplayError) -> GoldenError {
    GoldenError::Replay {
        index,
        kind: env.kind(),
        found: env.schema_version,
        node: A::SCHEMA_VERSION,
        source,
    }
}

/// `state` as a JSON value.
fn state_json<S: Serialize>(state: &S) -> Result<serde_json::Value, GoldenError> {
    serde_json::to_value(state).map_err(|_| GoldenError::Encode { what: "state" })
}

/// `state` as pretty JSON, ending with a newline.
fn state_text<S: Serialize>(state: &S) -> Result<String, GoldenError> {
    serde_json::to_string_pretty(state)
        .map(|text| text + "\n")
        .map_err(|_| GoldenError::Encode { what: "state" })
}
