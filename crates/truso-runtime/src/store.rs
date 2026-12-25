//! A partition's local state store: agent cells, the offset index and the
//! next journal offset to apply, written after each committed transaction.
//!
//! The store is a cache of the journal, never its source of truth: it may lag
//! the journal (a crash between commit and store write), and is wiped and
//! rebuilt whenever it cannot be trusted (another format, another partition or
//! schema version, an applied offset outside the journal, a last applied
//! record the journal does not hold at its offset, or a mark left by a read
//! that did not decode).
//!
//! Key layout:
//!
//! | Key | Value |
//! |---|---|
//! | `m/format` | [`FORMAT`] as `u32` big-endian |
//! | `m/identity` | JSON `{ "agent_type", "partition", "schema_version" }` |
//! | `m/applied` | next journal offset to apply, `i64` big-endian |
//! | `m/last` | JSON `{ "offset", "agent_id", "seq" }` of the last journal record applied; absent while none is |
//! | `c/<agent_id>` | JSON `{ "state", "next_seq", "pending_calls", "unknown_calls", "erased", "conversation", "timers", "waits", "next_wait", "asks", "seen" }`; `conversation`, `timers`, `waits`, `asks` and `seen` are left out while empty, `next_wait` while 1 |
//! | `i/<agent_id>/<seq, 20 digits zero-padded>` | journal offset of that record, `i64` big-endian |
//! | `k/<agent_id>` | id of the key the agent's encrypted records name, UTF-8; absent for an agent with none, and for an erased agent |
//! | `q/<agent_id>` | empty; present for an agent whose records were folded without their payloads (its key was missing): its cell is hollow. Removed when the agent is erased |
//! | `d/<agent_id>` | dirty offset (`i64` big-endian) then count (`u32` big-endian) of the agent's journal records no snapshot covers; present while the agent is dirty |
//! | `m/watermark` | last watermark written to storage, `i64` big-endian; absent while none is |
//! | `m/untrusted` | why the store is not trusted, UTF-8, without content; present after a stored cell or index row failed to decode, or a dirty agent was found without a cell. The next open wipes the store |
//! | `t/<due, 20 digits zero-padded>/<agent_id, escaped>/<what>` | JSON `{ "due", "agent", "timer" }` or `{ "due", "agent", "wait" }`; one row per timer, and per open wait with a due time, of the agent's cell. In the key, a due time below 0 is written as 0, `%` and `/` of the agent id as `%25` and `%2F`, and `<what>` is `t:<timer id>` or `w:<wait id>`, unescaped. Read from the value, which holds the exact due time and ids, never by splitting the key |
//! | `p/<agent_id>` | empty; present while the agent's cell holds a pending or unknown call |
//!
//! `m/applied` and `m/last` are always written in the same batch, and so are
//! an agent's cell and the changes of its `t/` and `p/` rows. An erased cell
//! has no such rows. A key of a `t/` row holds a timer id: it is never
//! logged or put in an error.

use std::borrow::Cow;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use truso_core::{
    Agent, AgentCell, AgentId, AgentRef, CallId, Conversation, Envelope, NotMigrated, PendingCall,
    Timestamp, WaitId, apply_journal, migrated_state, skip_journal,
};
use truso_state::{StateError, StateStore, WriteOp};
use truso_storage::StorageError;

use crate::RuntimeError;
use crate::resident::{NotActivated, Resident};
use crate::snapshots::{Dirty, add_record};
use crate::timers::What;

/// Version of this key layout and its value encodings. Format 2 stores
/// pending calls as [`PendingCall`] and adds the unknown calls; format 3
/// stores a pending LLM call's request in its message-based shape; format 4
/// adds whether the agent was erased and the key ids (`k/`); format 5 adds
/// the dirty agents (`d/`) and the last written watermark (`m/watermark`);
/// format 6 adds the conversation; format 7 adds the pending regeneration
/// ([`PendingCall::Regenerate`]); format 8 adds the timers, the open waits
/// and the wait counter; format 9 adds which waits are asks and the command
/// ids remembered; format 10 adds the timer rows (`t/`), the pending-call
/// rows (`p/`) and the untrusted mark (`m/untrusted`).
const FORMAT: u32 = 10;
const KEY_FORMAT: &[u8] = b"m/format";
const KEY_IDENTITY: &[u8] = b"m/identity";
const KEY_APPLIED: &[u8] = b"m/applied";
const KEY_LAST: &[u8] = b"m/last";
const KEY_WATERMARK: &[u8] = b"m/watermark";
/// Why the store must be wiped at its next open; absent while it is trusted.
const KEY_UNTRUSTED: &[u8] = b"m/untrusted";
/// Prefix of a dirty agent's entry: its dirty offset and count.
const DIRTY_PREFIX: &str = "d/";
const CELL_PREFIX: &str = "c/";
const KEY_ID_PREFIX: &str = "k/";
/// Prefix of an agent's quarantine entry: its cell is hollow (folded
/// without payloads). An erase removes it.
const QUARANTINE_PREFIX: &str = "q/";
/// Prefix of the rows of timers and of waits with a due time.
const TIMER_PREFIX: &str = "t/";
/// Prefix of the row of an agent with a pending or unknown call.
const PENDING_PREFIX: &str = "p/";
/// The ends of the ranges of [`CELL_PREFIX`], [`TIMER_PREFIX`] and
/// [`PENDING_PREFIX`]: `0` is the byte after `/`.
const CELL_END: &[u8] = b"c0";
const TIMER_END: &[u8] = b"t0";
const PENDING_END: &[u8] = b"p0";
/// Above every key of the store: each starts with an ASCII letter.
const KEYS_END: &[u8] = b"\x7f";
/// Most journal records whose effect one catch-up write holds.
pub(crate) const CATCH_UP_BATCH: usize = 1_000;
/// Most index rows (`t/`) one read of the store returns.
const INDEX_PAGE: usize = 1_000;

/// Which partition, of which agent type and schema, a store belongs to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Identity {
    agent_type: String,
    partition: i32,
    schema_version: u32,
}

/// The last journal record folded into a store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LastApplied {
    /// Its journal offset.
    pub offset: i64,
    /// Its agent id.
    pub agent_id: String,
    /// Its seq.
    pub seq: u64,
}

impl LastApplied {
    fn of(offset: i64, env: &Envelope) -> Self {
        LastApplied {
            offset,
            agent_id: env.agent_id.clone(),
            seq: env.seq,
        }
    }
}

/// A cell as stored, borrowed for encoding. An empty conversation, no
/// timers, no open waits, a wait counter of 1, no asks and no remembered
/// command ids are left out, so the cell of an agent that never uses them
/// encodes as before.
#[derive(Serialize)]
struct CellRef<'a, S> {
    state: &'a S,
    next_seq: u64,
    pending_calls: &'a BTreeMap<CallId, PendingCall>,
    unknown_calls: &'a BTreeSet<CallId>,
    erased: bool,
    #[serde(skip_serializing_if = "Conversation::is_empty")]
    conversation: &'a Conversation,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    timers: &'a BTreeMap<String, Timestamp>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    waits: &'a BTreeMap<WaitId, Option<Timestamp>>,
    #[serde(skip_serializing_if = "is_first_wait")]
    next_wait: u64,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    asks: &'a BTreeMap<WaitId, AgentRef>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    seen: &'a BTreeMap<String, Timestamp>,
}

/// A cell as stored, decoded. A payload without a conversation (a snapshot
/// of format 1, or an agent that never used it) decodes with an empty one;
/// one without timers, waits or wait counter (written before format 8 of the
/// store and 4 of snapshots, or an agent that never used them) with none
/// and a counter of 1; one without asks or remembered command ids (written
/// before format 9 of the store and 5 of snapshots, or by an agent that has
/// none) with none.
#[derive(Deserialize)]
struct StoredCell<S> {
    state: S,
    next_seq: u64,
    pending_calls: BTreeMap<CallId, PendingCall>,
    unknown_calls: BTreeSet<CallId>,
    erased: bool,
    #[serde(default)]
    conversation: Conversation,
    #[serde(default)]
    timers: BTreeMap<String, Timestamp>,
    #[serde(default)]
    waits: BTreeMap<WaitId, Option<Timestamp>>,
    #[serde(default = "first_wait")]
    next_wait: u64,
    #[serde(default)]
    asks: BTreeMap<WaitId, AgentRef>,
    #[serde(default)]
    seen: BTreeMap<String, Timestamp>,
}

/// The wait counter of an agent that never opened a wait.
fn first_wait() -> u64 {
    1
}

/// Whether `next_wait` is the counter of an agent that never opened a wait.
fn is_first_wait(next_wait: &u64) -> bool {
    *next_wait == first_wait()
}

/// Encodes a cell as stored under `c/<agent_id>`.
///
/// Floats round-trip exactly: `serde_json` is built with `float_roundtrip`.
/// A non-finite float encodes as `null` and then fails to decode.
pub(crate) fn encode_cell<A: Agent>(cell: &AgentCell<A>) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&CellRef {
        state: &cell.state,
        next_seq: cell.next_seq,
        pending_calls: &cell.pending_calls,
        unknown_calls: &cell.unknown_calls,
        erased: cell.erased,
        conversation: &cell.conversation,
        timers: &cell.timers,
        waits: &cell.waits,
        next_wait: cell.next_wait,
        asks: &cell.asks,
        seen: &cell.seen,
    })
}

/// Decodes a cell encoded by [`encode_cell`].
pub(crate) fn decode_cell<A: Agent>(bytes: &[u8]) -> Result<AgentCell<A>, serde_json::Error> {
    let cell: StoredCell<A::State> = serde_json::from_slice(bytes)?;
    Ok(AgentCell {
        state: cell.state,
        next_seq: cell.next_seq,
        pending_calls: cell.pending_calls,
        unknown_calls: cell.unknown_calls,
        erased: cell.erased,
        conversation: cell.conversation,
        timers: cell.timers,
        waits: cell.waits,
        next_wait: cell.next_wait,
        asks: cell.asks,
        seen: cell.seen,
    })
}

/// What a stored cell says besides its state and what its agent waits for.
#[derive(Deserialize)]
pub(crate) struct CellHead {
    /// The cell's next seq.
    pub next_seq: u64,
    /// Whether the agent is erased.
    pub erased: bool,
}

/// Reads only the head of a cell encoded by [`encode_cell`].
pub(crate) fn decode_head(bytes: &[u8]) -> Result<CellHead, serde_json::Error> {
    serde_json::from_slice(bytes)
}

/// Decodes a cell encoded by [`encode_cell`] under schema version
/// `written`, a snapshot's.
///
/// At the node's version ([`Agent::SCHEMA_VERSION`]) it decodes as
/// [`decode_cell`] does. Below it, the cell is decoded with its state as a
/// [`serde_json::Value`], which [`migrated_state`] migrates; `next_seq`, the
/// pending and unknown calls, `erased`, the conversation, the timers, the
/// waits, the wait counter, the asks and the remembered command ids are kept
/// as decoded. The inner
/// `Err` says why the state was not migrated. Never called with `written`
/// above the node's version: recovery refuses such a snapshot first.
pub(crate) fn decode_cell_at<A: Agent>(
    bytes: &[u8],
    written: u32,
) -> Result<Result<AgentCell<A>, NotMigrated>, serde_json::Error> {
    if written >= A::SCHEMA_VERSION {
        return decode_cell::<A>(bytes).map(Ok);
    }
    let cell: StoredCell<serde_json::Value> = serde_json::from_slice(bytes)?;
    Ok(
        migrated_state::<A>(written, cell.state).map(|state| AgentCell {
            state,
            next_seq: cell.next_seq,
            pending_calls: cell.pending_calls,
            unknown_calls: cell.unknown_calls,
            erased: cell.erased,
            conversation: cell.conversation,
            timers: cell.timers,
            waits: cell.waits,
            next_wait: cell.next_wait,
            asks: cell.asks,
            seen: cell.seen,
        }),
    )
}

/// The key of an agent's cell.
fn cell_key(agent_id: &str) -> Vec<u8> {
    format!("{CELL_PREFIX}{agent_id}").into_bytes()
}

/// The key of an agent's key id.
fn key_id_key(agent_id: &str) -> Vec<u8> {
    format!("{KEY_ID_PREFIX}{agent_id}").into_bytes()
}

/// The key of an agent's quarantine entry.
fn quarantine_key(agent_id: &str) -> Vec<u8> {
    format!("{QUARANTINE_PREFIX}{agent_id}").into_bytes()
}

/// The key of an agent's dirty entry.
fn dirty_key(agent_id: &str) -> Vec<u8> {
    format!("{DIRTY_PREFIX}{agent_id}").into_bytes()
}

/// Encodes a dirty entry: offset then count, big-endian.
fn encode_dirty(dirty: Dirty) -> [u8; 12] {
    let mut bytes = [0; 12];
    bytes[..8].copy_from_slice(&dirty.offset.to_be_bytes());
    bytes[8..].copy_from_slice(&dirty.count.to_be_bytes());
    bytes
}

/// Decodes a dirty entry encoded by [`encode_dirty`]; `None` if it is not 12
/// bytes long.
fn decode_dirty(bytes: &[u8]) -> Option<Dirty> {
    let bytes: &[u8; 12] = bytes.try_into().ok()?;
    let (offset, count) = bytes.split_at(8);
    Some(Dirty {
        offset: i64::from_be_bytes(offset.try_into().ok()?),
        count: u32::from_be_bytes(count.try_into().ok()?),
    })
}

/// The deletes of an erased agent's key id and quarantine entry; its cell
/// stays, as the erased marker.
fn erased_ops(agent_id: &str) -> [WriteOp; 2] {
    [
        WriteOp::Delete {
            key: key_id_key(agent_id),
        },
        WriteOp::Delete {
            key: quarantine_key(agent_id),
        },
    ]
}

/// The key of an agent's pending-call row.
fn pending_key(agent_id: &str) -> Vec<u8> {
    format!("{PENDING_PREFIX}{agent_id}").into_bytes()
}

/// The key of the row of `what`, a timer or wait of `agent_id` due at `due`.
///
/// The agent id is escaped, so that the `/` after it ends it: two agents
/// never share a key, whatever their ids and timer ids hold.
fn timer_key(due: Timestamp, agent_id: &str, what: &What) -> Vec<u8> {
    let due = due.as_millis().max(0);
    let agent = agent_id.replace('%', "%25").replace('/', "%2F");
    let (kind, id) = match what {
        What::Timer(id) => ('t', id.as_str()),
        What::Wait(wait) => ('w', wait.as_str()),
    };
    format!("{TIMER_PREFIX}{due:020}/{agent}/{kind}:{id}").into_bytes()
}

/// Where the keys of the `t/` rows due at `due_ms` (0 or later) or after it
/// start: every row due before it is below, whatever its ids.
fn timer_bound(due_ms: i64) -> Vec<u8> {
    format!("{TIMER_PREFIX}{due_ms:020}").into_bytes()
}

/// The value of a `t/` row: exactly one of `timer` and `wait` is set.
#[derive(Serialize, Deserialize)]
struct TimerValue<'a> {
    due: Timestamp,
    agent: Cow<'a, str>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timer: Option<Cow<'a, str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wait: Option<Cow<'a, str>>,
}

/// A stored timer, or open wait with a due time (a `t/` row).
#[derive(Debug, PartialEq)]
pub(crate) struct TimerRow {
    /// Its exact due time.
    pub due: Timestamp,
    /// The agent that holds it.
    pub agent_id: AgentId,
    /// Which timer or wait.
    pub what: What,
}

impl TimerRow {
    /// Decodes the value of a `t/` row; the error says why it does not
    /// decode, without content.
    fn decode(value: &[u8]) -> Result<TimerRow, String> {
        let row: TimerValue<'_> = serde_json::from_slice(value)
            .map_err(|e| truso_core::codec::json_decode_fault(&e, value.len()))?;
        let what = match (row.timer, row.wait) {
            (Some(id), None) => What::Timer(id.into_owned()),
            (None, Some(wait)) => What::Wait(WaitId(wait.into_owned())),
            (Some(_), Some(_)) => return Err("it names a timer and a wait".to_owned()),
            (None, None) => return Err("it names no timer and no wait".to_owned()),
        };
        Ok(TimerRow {
            due: row.due,
            agent_id: AgentId::from(row.agent.into_owned()),
            what,
        })
    }
}

/// The timers and waits that come due soon
/// ([`PartitionStore::timer_window`]).
#[derive(Debug)]
pub(crate) struct Window {
    /// Every row of the store due before `horizon`, and no other.
    pub rows: Vec<TimerRow>,
    /// Up to when the store was read.
    pub horizon: Timestamp,
    /// Whether the store holds a row due at or after `horizon`.
    pub more: bool,
}

/// The write of the row of `what`, a timer or wait of `agent_id` due at `due`.
fn timer_row(due: Timestamp, agent_id: &str, what: &What) -> WriteOp {
    let (timer, wait) = match what {
        What::Timer(id) => (Some(id.as_str().into()), None),
        What::Wait(wait) => (None, Some(wait.as_str().into())),
    };
    let row = TimerValue {
        due,
        agent: agent_id.into(),
        timer,
        wait,
    };
    // Strings and an integer: encoding cannot fail.
    let value = serde_json::to_vec(&row).expect("timer row encodes as JSON");
    put(timer_key(due, agent_id, what), value)
}

/// What a cell's index rows (`t/` and `p/`) hold.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct CellIndex {
    /// Every timer, and every open wait with a due time, by due time.
    timers: BTreeSet<(Timestamp, What)>,
    /// Whether the cell holds a pending or unknown call.
    pending: bool,
}

/// The index rows `cell` implies; none for an erased cell.
pub(crate) fn cell_index<A: Agent>(cell: &AgentCell<A>) -> CellIndex {
    if cell.erased {
        return CellIndex::default();
    }
    let timers = cell
        .timers
        .iter()
        .map(|(id, due)| (*due, What::Timer(id.clone())));
    let waits = cell
        .waits
        .iter()
        .filter_map(|(wait, due)| Some(((*due)?, What::Wait(wait.clone()))));
    CellIndex {
        timers: timers.chain(waits).collect(),
        pending: !cell.pending_calls.is_empty() || !cell.unknown_calls.is_empty(),
    }
}

/// The writes that turn the index rows of `agent_id` from those of `before`
/// into those of `after`; a row in both is not written.
fn index_ops(agent_id: &AgentId, before: &CellIndex, after: &CellIndex) -> Vec<WriteOp> {
    let agent = agent_id.as_str();
    let puts: Vec<WriteOp> = after
        .timers
        .difference(&before.timers)
        .map(|(due, what)| timer_row(*due, agent, what))
        .collect();
    // A timer moved between two due times below 0 keeps its key: its put
    // replaces the old row, which must not be deleted.
    let kept: HashSet<&[u8]> = puts.iter().map(WriteOp::key).collect();
    let mut ops: Vec<WriteOp> = before
        .timers
        .difference(&after.timers)
        .map(|(due, what)| timer_key(*due, agent, what))
        .filter(|key| !kept.contains(key.as_slice()))
        .map(|key| WriteOp::Delete { key })
        .collect();
    ops.extend(puts);
    match (before.pending, after.pending) {
        (false, true) => ops.push(put(pending_key(agent), Vec::new())),
        (true, false) => ops.push(WriteOp::Delete {
            key: pending_key(agent),
        }),
        _ => {}
    }
    ops
}

/// The index key of journal record `seq` of an agent.
fn index_key(agent_id: &str, seq: u64) -> Vec<u8> {
    format!("i/{agent_id}/{seq:020}").into_bytes()
}

fn put(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> WriteOp {
    WriteOp::Put {
        key: key.into(),
        value: value.into(),
    }
}

/// The writes that mark the journal applied up to and including `last`.
fn applied_ops(last: &LastApplied) -> [WriteOp; 2] {
    // Plain data: encoding cannot fail.
    let last_json = serde_json::to_vec(last).expect("last applied record encodes as JSON");
    [
        put(KEY_APPLIED, (last.offset + 1).to_be_bytes()),
        put(KEY_LAST, last_json),
    ]
}

/// What [`PartitionStore::restore`] found.
pub(crate) struct Restored {
    /// Whether the store holds a cell, as of `from`. None is read.
    pub has_cells: bool,
    /// The key id the store holds for each agent with encrypted records,
    /// as of `from`.
    pub key_ids: HashMap<AgentId, String>,
    /// The agents whose cells were folded without their payloads, their key
    /// being missing (`q/`): their state is not what the journal holds.
    pub hollow: HashSet<AgentId>,
    /// The dirty agents the store holds (`d/`), as of `from`.
    pub dirty: HashMap<AgentId, Dirty>,
    /// The last watermark written to storage, as the store holds it.
    pub watermark: Option<i64>,
    /// The journal offset to fold from.
    pub from: i64,
    /// The last journal record the cells hold, to be checked against the
    /// journal ([`PartitionStore::check_tail`]); `None` if none is applied.
    pub last: Option<LastApplied>,
    /// Why the store was wiped, if it was.
    pub wiped: Option<String>,
}

impl Restored {
    /// The journal offset to read from: the last applied record, so it can
    /// be checked, else [`Restored::from`].
    pub fn read_from(&self) -> i64 {
        self.last.as_ref().map_or(self.from, |l| l.offset)
    }

    /// Nothing restored, the journal to fold from offset 0; `wiped` says why
    /// the store was wiped, if it was.
    fn nothing(wiped: Option<String>) -> Self {
        Restored {
            has_cells: false,
            key_ids: HashMap::new(),
            hollow: HashSet::new(),
            dirty: HashMap::new(),
            watermark: None,
            from: 0,
            last: None,
            wiped,
        }
    }
}

/// What a store holds besides its metadata and its agents' cells and index
/// rows.
struct Loaded {
    key_ids: HashMap<AgentId, String>,
    hollow: HashSet<AgentId>,
    dirty: HashMap<AgentId, Dirty>,
    watermark: Option<i64>,
}

/// What the store's metadata says about it.
enum Verdict {
    /// Nothing is stored yet.
    Empty,
    /// The store matches this partition and holds the journal up to
    /// `applied`, the last record applied being `last`.
    Trusted {
        applied: i64,
        last: Option<LastApplied>,
    },
    /// The store cannot be used, for this reason.
    Untrusted(String),
}

/// A stored cell and the length of its stored bytes; `None` if the store
/// holds none for the agent.
pub(crate) type ReadCell<A> = Option<(AgentCell<A>, usize)>;

/// The local state store of one owned partition.
pub(crate) struct PartitionStore {
    store: Box<dyn StateStore>,
    identity: Identity,
    /// Why the store was marked untrusted since it was last restored, if it
    /// was.
    distrusted: Option<String>,
}

impl PartitionStore {
    /// Wraps `store` as the store of `partition` of agent type `agent_type`,
    /// whose agent has schema version `schema_version`.
    pub fn new(
        store: Box<dyn StateStore>,
        agent_type: &str,
        partition: i32,
        schema_version: u32,
    ) -> Self {
        PartitionStore {
            store,
            identity: Identity {
                agent_type: agent_type.to_owned(),
                partition,
                schema_version,
            },
            distrusted: None,
        }
    }

    /// Why the store was marked untrusted ([`PartitionStore::distrust`]) since
    /// it was last restored, without content; `None` if it was not, or the
    /// mark could not be written.
    pub fn distrusted(&self) -> Option<&str> {
        self.distrusted.as_deref()
    }

    /// A failure of this store, with its agent type and partition.
    fn failed(&self, source: StateError) -> RuntimeError {
        RuntimeError::State {
            agent_type: self.identity.agent_type.clone(),
            partition: self.identity.partition,
            source,
        }
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, RuntimeError> {
        self.store.get(key).map_err(|e| self.failed(e))
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<truso_state::Entry>, RuntimeError> {
        self.store.scan_prefix(prefix).map_err(|e| self.failed(e))
    }

    /// Applies `batch` atomically.
    pub fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), RuntimeError> {
        self.store.write(batch).map_err(|e| self.failed(e))
    }

    /// Marks the store untrusted (`m/untrusted`), so that its next open
    /// wipes it. `reason` says why, without content; it is logged if the mark
    /// cannot be written, as the caller then fails with that.
    pub fn distrust(&mut self, reason: &str) -> Result<(), RuntimeError> {
        let marked = self.write(vec![put(KEY_UNTRUSTED, reason)]);
        if marked.is_err() {
            tracing::error!(
                agent_type = self.identity.agent_type,
                partition = self.identity.partition,
                %reason,
                "the state store cannot be trusted, and could not be marked so"
            );
        } else {
            self.distrusted = Some(reason.to_owned());
        }
        marked
    }

    /// The cell stored for `agent_id` and the length of its stored bytes;
    /// `None` if the store holds none.
    ///
    /// A cell that does not decode marks the store untrusted
    /// (`m/untrusted`), so that its next open wipes it, and fails with
    /// [`RuntimeError::StoredCell`]: the agent must not be taken for a new
    /// one.
    pub fn read_cell<A: Agent>(&mut self, agent_id: &AgentId) -> Result<ReadCell<A>, RuntimeError> {
        let Some(bytes) = self.get(&cell_key(agent_id.as_str()))? else {
            return Ok(None);
        };
        match decode_cell::<A>(&bytes) {
            Ok(cell) => Ok(Some((cell, bytes.len()))),
            Err(e) => Err(self.bad_cell(agent_id, &e, bytes.len())?),
        }
    }

    /// Marks the store untrusted for the cell of `agent_id`, of `len` bytes,
    /// that does not decode for `fault`; returns the error to fail with, or
    /// fails if the mark cannot be written.
    fn bad_cell(
        &mut self,
        agent_id: &AgentId,
        fault: &serde_json::Error,
        len: usize,
    ) -> Result<RuntimeError, RuntimeError> {
        // serde's own text would quote the cell's plaintext.
        let reason = truso_core::codec::json_decode_fault(fault, len);
        let mark = format!("cell of agent {agent_id} does not decode: {reason}");
        self.distrust(&mark)?;
        Ok(RuntimeError::StoredCell {
            agent_type: self.identity.agent_type.clone(),
            partition: self.identity.partition,
            agent: agent_id.to_string(),
            reason,
        })
    }

    /// Makes each of `named` ready to be stepped or folded from `cells`: each
    /// that is not resident is read from the store
    /// ([`PartitionStore::read_cell`]), and is then resident, used at `now`,
    /// or known absent.
    pub fn activate<A: Agent>(
        &mut self,
        cells: &mut Resident<A>,
        named: impl IntoIterator<Item = AgentId>,
        now: Duration,
    ) -> Result<(), RuntimeError> {
        for agent_id in cells.begin(named, now) {
            match self.read_cell::<A>(&agent_id)? {
                Some((cell, bytes)) => cells.loaded(agent_id, cell, bytes, now),
                None => cells.missing(agent_id),
            }
        }
        Ok(())
    }

    /// What the stored cell of each of `agents` that has one says besides
    /// its state, in order; the rest of the cell is not kept. A cell that
    /// does not decode fails as in [`PartitionStore::read_cell`].
    fn heads(&mut self, agents: &[AgentId]) -> Result<Vec<(AgentId, CellHead)>, RuntimeError> {
        let mut heads = Vec::with_capacity(agents.len());
        for agent_id in agents {
            let Some(bytes) = self.get(&cell_key(agent_id.as_str()))? else {
                continue;
            };
            match decode_head(&bytes) {
                Ok(head) => heads.push((agent_id.clone(), head)),
                Err(e) => return Err(self.bad_cell(agent_id, &e, bytes.len())?),
            }
        }
        Ok(heads)
    }

    /// Those of `agents` whose stored cell is erased.
    pub fn erased_of(&mut self, agents: &[AgentId]) -> Result<HashSet<AgentId>, RuntimeError> {
        let heads = self.heads(agents)?.into_iter();
        Ok(heads
            .filter(|(_, head)| head.erased)
            .map(|(agent_id, _)| agent_id)
            .collect())
    }

    /// The next seq of the stored cell of each of `agents`; 1 for an agent
    /// without a cell.
    pub fn next_seqs(&mut self, agents: &[AgentId]) -> Result<Vec<(AgentId, u64)>, RuntimeError> {
        let heads: HashMap<AgentId, CellHead> = self.heads(agents)?.into_iter().collect();
        let next = |agent_id: &AgentId| heads.get(agent_id).map_or(1, |head| head.next_seq);
        Ok(agents
            .iter()
            .map(|agent_id| (agent_id.clone(), next(agent_id)))
            .collect())
    }

    /// The first `limit` agents with a pending or unknown call (`p/`), in id
    /// order; those after `after`, if given. A row that does not name an
    /// agent marks the store untrusted and fails.
    pub fn pending_agents(
        &mut self,
        after: Option<&AgentId>,
        limit: usize,
    ) -> Result<Vec<AgentId>, RuntimeError> {
        let start = match after {
            Some(agent_id) => {
                // The first key after the agent's.
                let mut key = pending_key(agent_id.as_str());
                key.push(0);
                key
            }
            None => PENDING_PREFIX.as_bytes().to_vec(),
        };
        let rows = self.store.scan_range(&start, PENDING_END, limit);
        let mut agents = Vec::new();
        for (key, _) in rows.map_err(|e| self.failed(e))? {
            match std::str::from_utf8(&key[PENDING_PREFIX.len()..]) {
                Ok(id) => agents.push(AgentId::from(id)),
                Err(_) => return Err(self.untrusted("pending-call row names no agent".to_owned())),
            }
        }
        Ok(agents)
    }

    /// The cell stored for each of `agents`, in order, as
    /// [`PartitionStore::read_cell`] reads it; stops at the first failure.
    pub fn read_cells<A: Agent>(
        &mut self,
        agents: &[AgentId],
    ) -> Result<Vec<(AgentId, ReadCell<A>)>, RuntimeError> {
        agents
            .iter()
            .map(|agent_id| Ok((agent_id.clone(), self.read_cell(agent_id)?)))
            .collect()
    }

    /// The stored bytes of the cell of each of `agents` that has one, in
    /// order, not decoded.
    pub fn read_raw(&self, agents: &[AgentId]) -> Result<Vec<(AgentId, Vec<u8>)>, RuntimeError> {
        let mut found = Vec::with_capacity(agents.len());
        for agent_id in agents {
            if let Some(bytes) = self.get(&cell_key(agent_id.as_str()))? {
                found.push((agent_id.clone(), bytes));
            }
        }
        Ok(found)
    }

    /// The timers and waits (`t/` rows) due soon, of every agent of the
    /// partition, quarantined ones included: all due at or before `now`,
    /// however many, then those due after `now` and before `now + window`,
    /// at most `max_ahead` of them.
    ///
    /// The horizon is `now + window`, or, if `max_ahead` cuts the read, the
    /// due time of the first row left out; rows sharing that due time are
    /// all left out. It is always after `now`. A `now` before the epoch is
    /// read as the epoch, whose key holds every due time below 0.
    ///
    /// A row that does not decode marks the store untrusted
    /// (`m/untrusted`), so that its next open wipes it, and fails with
    /// [`RuntimeError::State`]: skipped, its timer would never fire. If the
    /// mark cannot be written either, that failure is returned and the row's
    /// is logged.
    pub fn timer_window(
        &mut self,
        now: Timestamp,
        window: Duration,
        max_ahead: usize,
    ) -> Result<Window, RuntimeError> {
        let now = now.as_millis().max(0);
        let ahead = timer_bound(now.saturating_add(1));
        let window = i64::try_from(window.as_millis()).unwrap_or(i64::MAX);
        let horizon = now.saturating_add(window);
        let end = timer_bound(horizon);

        let mut rows = self.timer_rows(TIMER_PREFIX.as_bytes(), &ahead, usize::MAX)?;
        let due = rows.len();
        // One more than wanted tells whether the bound cuts the read.
        rows.extend(self.timer_rows(&ahead, &end, max_ahead.saturating_add(1))?);
        if rows.len() - due > max_ahead {
            let horizon = rows[due + max_ahead].due;
            // In due order from `due` on.
            let kept = rows[due..].partition_point(|row| row.due < horizon);
            rows.truncate(due + kept);
            return Ok(Window {
                rows,
                horizon,
                more: true,
            });
        }
        let more = self.store.scan_range(&end, TIMER_END, 1);
        Ok(Window {
            rows,
            horizon: Timestamp::from_millis(horizon),
            more: !more.map_err(|e| self.failed(e))?.is_empty(),
        })
    }

    /// The `t/` rows with `start <= key < end`, in key order, at most
    /// `limit` of them, read in pages of [`INDEX_PAGE`]; fails as
    /// [`PartitionStore::timer_window`] says.
    fn timer_rows(
        &mut self,
        start: &[u8],
        end: &[u8],
        limit: usize,
    ) -> Result<Vec<TimerRow>, RuntimeError> {
        let mut rows = Vec::new();
        let mut start = start.to_vec();
        while rows.len() < limit {
            let page = INDEX_PAGE.min(limit - rows.len());
            let read = self.store.scan_range(&start, end, page);
            let read = read.map_err(|e| self.failed(e))?;
            let last = read.len() < page;
            for (key, value) in read {
                match TimerRow::decode(&value) {
                    Ok(row) => rows.push(row),
                    Err(reason) => {
                        let reason = format!("timer row does not decode: {reason}");
                        return Err(self.untrusted(reason));
                    }
                }
                start = key;
            }
            if last {
                break;
            }
            // The first key after the last one read.
            start.push(0);
        }
        Ok(rows)
    }

    /// Marks the store untrusted for what it holds, which `reason` says
    /// without content; returns the error to fail with. If the mark cannot
    /// be written, that is the failure returned
    /// ([`PartitionStore::distrust`]).
    pub fn untrusted(&mut self, reason: String) -> RuntimeError {
        match self.distrust(&reason) {
            Ok(()) => self.failed(StateError::Backend(reason)),
            Err(e) => e,
        }
    }

    /// Whether the store keeps its data in memory
    /// ([`StateStore::in_memory`]).
    pub fn in_memory(&self) -> bool {
        self.store.in_memory()
    }

    /// Checks the store against the journal's `start` and `end` offsets and
    /// reads its key ids, its hollow and dirty agents and its watermark. No
    /// cell or index row is read: one that does not decode is found by its
    /// first reader. A store that cannot be trusted, or of which something
    /// read here does not decode, is wiped and then replays from offset 0.
    /// The caller still checks [`Restored::last`] against the journal with
    /// [`PartitionStore::check_tail`].
    ///
    /// `present` holds the agents that have a key in the partition's key
    /// map. A store with a hollow agent ([`Restored::hollow`]) whose key is
    /// present again cannot be trusted: its cell was folded without the
    /// payloads that key now opens, so the store is wiped and the journal
    /// replayed in full.
    pub fn restore(
        &mut self,
        start: i64,
        end: i64,
        present: &HashSet<String>,
    ) -> Result<Restored, RuntimeError> {
        self.distrusted = None;
        let reason = match self.verdict(start, end, present)? {
            Verdict::Empty => {
                self.write_meta()?;
                return Ok(Restored::nothing(None));
            }
            Verdict::Trusted { applied, last } => match self.load()? {
                Ok(loaded) => {
                    return Ok(Restored {
                        has_cells: self.has_cells()?,
                        key_ids: loaded.key_ids,
                        hollow: loaded.hollow,
                        dirty: loaded.dirty,
                        watermark: loaded.watermark,
                        from: applied,
                        last,
                        wiped: None,
                    });
                }
                Err(reason) => reason,
            },
            Verdict::Untrusted(reason) => reason,
        };
        self.wipe(reason)
    }

    /// Checks that `tail`, the journal read from [`Restored::read_from`] or the
    /// start of it, its first record at least, starts with the store's last
    /// applied record. Returns how many leading records of `tail` the store
    /// already holds, or `None` after wiping the store (and resetting
    /// `restored`) because the journal does not hold that record at its offset;
    /// the journal must then be read from [`Restored::from`] again.
    pub fn check_tail(
        &mut self,
        restored: &mut Restored,
        tail: &[(i64, Envelope)],
    ) -> Result<Option<usize>, RuntimeError> {
        let Some(last) = &restored.last else {
            return Ok(Some(0));
        };
        let found = tail
            .first()
            .map(|(offset, env)| LastApplied::of(*offset, env));
        if found.as_ref() == Some(last) {
            return Ok(Some(1));
        }
        let reason = format!("last applied record {last:?} not in the journal, found {found:?}");
        *restored = self.wipe(reason)?;
        Ok(None)
    }

    /// Empties the store and writes its metadata, with nothing applied.
    fn wipe(&mut self, reason: String) -> Result<Restored, RuntimeError> {
        self.store.clear().map_err(|e| self.failed(e))?;
        self.write_meta()?;
        Ok(Restored::nothing(Some(reason)))
    }

    /// Reads the store's metadata and its quarantine entries, the latter
    /// against `present` ([`PartitionStore::restore`]).
    fn verdict(
        &self,
        start: i64,
        end: i64,
        present: &HashSet<String>,
    ) -> Result<Verdict, RuntimeError> {
        let Some(format) = self.get(KEY_FORMAT)? else {
            let first = self.store.scan_range(b"", KEYS_END, 1);
            return Ok(if first.map_err(|e| self.failed(e))?.is_empty() {
                Verdict::Empty
            } else {
                Verdict::Untrusted("no format".into())
            });
        };
        if format != FORMAT.to_be_bytes() {
            return Ok(Verdict::Untrusted(format!("format {format:?}")));
        }
        if let Some(reason) = self.get(KEY_UNTRUSTED)? {
            let reason = String::from_utf8_lossy(&reason);
            return Ok(Verdict::Untrusted(format!("marked untrusted: {reason}")));
        }
        let identity = self.get(KEY_IDENTITY)?;
        let identity = identity.and_then(|v| serde_json::from_slice::<Identity>(&v).ok());
        if identity.as_ref() != Some(&self.identity) {
            return Ok(Verdict::Untrusted(format!("identity {identity:?}")));
        }
        let applied = self.get(KEY_APPLIED)?;
        let Some(applied) = applied.and_then(|v| Some(i64::from_be_bytes(v.try_into().ok()?)))
        else {
            return Ok(Verdict::Untrusted("no applied offset".into()));
        };
        if applied > end {
            return Ok(Verdict::Untrusted(format!(
                "applied offset {applied} beyond journal end {end}"
            )));
        }
        if applied < start {
            return Ok(Verdict::Untrusted(format!(
                "applied offset {applied} below journal start {start}"
            )));
        }
        let last = match self.get(KEY_LAST)? {
            None if applied > 0 => {
                return Ok(Verdict::Untrusted(format!(
                    "applied offset {applied} without a last applied record"
                )));
            }
            None => None,
            Some(v) => match serde_json::from_slice::<LastApplied>(&v) {
                Ok(last) if last.offset >= start && last.offset + 1 == applied => Some(last),
                Ok(last) => {
                    return Ok(Verdict::Untrusted(format!(
                        "last applied record {last:?} is not the record just before applied offset {applied} (journal starts at {start})"
                    )));
                }
                Err(e) => {
                    return Ok(Verdict::Untrusted(format!(
                        "last applied record does not decode: {e}"
                    )));
                }
            },
        };
        for (key, _) in self.scan_prefix(QUARANTINE_PREFIX.as_bytes())? {
            let agent = String::from_utf8_lossy(&key[QUARANTINE_PREFIX.len()..]);
            if present.contains(agent.as_ref()) {
                return Ok(Verdict::Untrusted(format!(
                    "key of quarantined agent {agent} is present again"
                )));
            }
        }
        Ok(Verdict::Trusted { applied, last })
    }

    /// Whether the store holds a cell.
    fn has_cells(&self) -> Result<bool, RuntimeError> {
        let first = self
            .store
            .scan_range(CELL_PREFIX.as_bytes(), CELL_END, 1)
            .map_err(|e| self.failed(e))?;
        Ok(!first.is_empty())
    }

    /// The stored key id of each agent with one (`k/`), or why one does not
    /// decode.
    fn load_key_ids(&self) -> Result<Result<HashMap<AgentId, String>, String>, RuntimeError> {
        let mut key_ids = HashMap::new();
        for (key, value) in self.scan_prefix(KEY_ID_PREFIX.as_bytes())? {
            let id = std::str::from_utf8(&key[KEY_ID_PREFIX.len()..]);
            match (id, String::from_utf8(value)) {
                (Ok(id), Ok(key_id)) => key_ids.insert(AgentId::from(id), key_id),
                _ => return Ok(Err("a key id does not decode".to_owned())),
            };
        }
        Ok(Ok(key_ids))
    }

    /// The stored key id of each agent with one (`k/`). One that does not
    /// decode marks the store untrusted and fails.
    pub fn key_ids(&mut self) -> Result<HashMap<AgentId, String>, RuntimeError> {
        self.load_key_ids()?
            .map_err(|reason| self.untrusted(reason))
    }

    /// The stored key ids, hollow agents, dirty agents and watermark, or why
    /// one of them does not decode.
    fn load(&self) -> Result<Result<Loaded, String>, RuntimeError> {
        let key_ids = match self.load_key_ids()? {
            Ok(key_ids) => key_ids,
            Err(reason) => return Ok(Err(reason)),
        };
        let mut hollow = HashSet::new();
        for (key, _) in self.scan_prefix(QUARANTINE_PREFIX.as_bytes())? {
            match std::str::from_utf8(&key[QUARANTINE_PREFIX.len()..]) {
                Ok(id) => hollow.insert(AgentId::from(id)),
                Err(_) => return Ok(Err("a quarantine entry does not decode".to_owned())),
            };
        }
        let mut dirty = HashMap::new();
        for (key, value) in self.scan_prefix(DIRTY_PREFIX.as_bytes())? {
            let id = std::str::from_utf8(&key[DIRTY_PREFIX.len()..]);
            match (id, decode_dirty(&value)) {
                (Ok(id), Some(entry)) => dirty.insert(AgentId::from(id), entry),
                _ => return Ok(Err("a dirty entry does not decode".to_owned())),
            };
        }
        let watermark = match self.get(KEY_WATERMARK)? {
            None => None,
            Some(value) => match <[u8; 8]>::try_from(value.as_slice()) {
                Ok(bytes) => Some(i64::from_be_bytes(bytes)),
                Err(_) => return Ok(Err("watermark does not decode".into())),
            },
        };
        Ok(Ok(Loaded {
            key_ids,
            hollow,
            dirty,
            watermark,
        }))
    }

    /// Writes this store's format and identity, with nothing applied.
    fn write_meta(&mut self) -> Result<(), RuntimeError> {
        // Strings and integers: encoding cannot fail.
        let identity = serde_json::to_vec(&self.identity).expect("identity encodes as JSON");
        self.write(vec![
            put(KEY_FORMAT, FORMAT.to_be_bytes()),
            put(KEY_IDENTITY, identity),
            put(KEY_APPLIED, 0_i64.to_be_bytes()),
        ])
    }

    /// Folds `records`, the next of the journal from [`Restored::from`], into
    /// the agents' cells, and writes the result back in batches of at most
    /// [`CATCH_UP_BATCH`] records. `cells` caches the store: each agent a
    /// batch folds is made resident first ([`PartitionStore::activate`]), and
    /// only one without a stored cell is folded from the default cell; the
    /// folded cells replace the resident ones, used at `now`, once they are
    /// written. The index rows (`t/` and `p/`) of each agent a batch folds
    /// are written with its cell, as the difference the batch made.
    ///
    /// The records of the agents in `opaque` are folded without their
    /// payloads ([`skip_journal`]): their key is missing. Each such agent a
    /// batch folds gets a quarantine entry (`q/`), which makes it hollow
    /// ([`Restored::hollow`]). The key id in `key_ids` of each agent a batch
    /// folds is written with its cell; an agent erased by then has its key
    /// id and quarantine entry removed instead, as [`commit_ops`] does.
    ///
    /// A record whose seq is below its agent's entry in `covered` (the next
    /// seq of the agent's snapshot) is not folded and not indexed; it is
    /// still applied: if it is a batch's last record, it is the last applied
    /// one. Each folded record is counted in `dirty` ([`add_record`]); the
    /// dirty entry (`d/`) of each agent a batch folds is written with it.
    // The fold's inputs and what it updates; its callers hold them apart.
    #[expect(clippy::too_many_arguments)]
    pub fn catch_up<A: Agent>(
        &mut self,
        cells: &mut Resident<A>,
        now: Duration,
        records: &[(i64, Envelope)],
        opaque: &HashSet<AgentId>,
        key_ids: &HashMap<AgentId, String>,
        covered: &HashMap<AgentId, u64>,
        dirty: &mut HashMap<AgentId, Dirty>,
    ) -> Result<(), RuntimeError> {
        for chunk in records.chunks(CATCH_UP_BATCH) {
            let folds = |agent_id: &AgentId, env: &Envelope| {
                covered.get(agent_id).is_none_or(|next| env.seq >= *next)
            };
            let named = chunk
                .iter()
                .map(|(_, env)| (AgentId::from(env.agent_id.as_str()), env))
                .filter(|(agent_id, env)| folds(agent_id, env))
                .map(|(agent_id, _)| agent_id);
            self.activate(cells, named, now)?;
            // The agents folded, with their index before the chunk and their
            // cell so far.
            let mut touched: BTreeMap<AgentId, (CellIndex, AgentCell<A>)> = BTreeMap::new();
            let mut index = Vec::with_capacity(chunk.len() + 2);
            for (offset, env) in chunk {
                let agent_id = AgentId::from(env.agent_id.as_str());
                if !folds(&agent_id, env) {
                    continue;
                }
                let (_, cell) = match touched.entry(agent_id.clone()) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let current = cells.current(&agent_id).map_err(|NotActivated| {
                            RuntimeError::Runner(format!("agent {agent_id} was not activated"))
                        })?;
                        let cell = current.cloned().unwrap_or_default();
                        entry.insert((cell_index(&cell), cell))
                    }
                };
                let folded = if opaque.contains(&agent_id) {
                    skip_journal(cell, env)
                } else {
                    apply_journal(cell, env)
                };
                folded.map_err(|source| RuntimeError::Replay {
                    agent_type: self.identity.agent_type.clone(),
                    partition: self.identity.partition,
                    agent: agent_id.to_string(),
                    source,
                })?;
                index.push(put(index_key(&env.agent_id, env.seq), offset.to_be_bytes()));
                add_record(dirty, &agent_id, *offset);
            }
            let mut batch = Vec::with_capacity(2 * touched.len() + index.len() + 2);
            let mut written = Vec::with_capacity(touched.len());
            for (agent_id, (before, cell)) in &touched {
                let (op, size) = cell_op(&self.identity.agent_type, agent_id, cell)?;
                batch.push(op);
                written.push(size);
                batch.extend(index_ops(agent_id, before, &cell_index(cell)));
                // Folded just above: the agent is dirty.
                if let Some(entry) = dirty.get(agent_id) {
                    batch.push(put(dirty_key(agent_id.as_str()), encode_dirty(*entry)));
                }
                if cell.erased {
                    batch.extend(erased_ops(agent_id.as_str()));
                    continue;
                }
                if opaque.contains(agent_id) {
                    batch.push(put(quarantine_key(agent_id.as_str()), Vec::new()));
                }
                if let Some(key_id) = key_ids.get(agent_id) {
                    batch.push(put(key_id_key(agent_id.as_str()), key_id.as_bytes()));
                }
            }
            batch.extend(index);
            if let Some((offset, env)) = chunk.last() {
                batch.extend(applied_ops(&LastApplied::of(*offset, env)));
            }
            self.write(batch)?;
            let written = touched.into_iter().zip(written);
            cells.written(written.map(|((id, (_, cell)), size)| (id, cell, size)), now);
        }
        Ok(())
    }

    /// Starts a recovery from snapshots in a store with nothing applied:
    /// marks the store untrusted until [`PartitionStore::seeded`] (its
    /// format entry is removed, so a store left by a crash in between is
    /// wiped) and writes `watermark`. The cells follow, page by page
    /// ([`PartitionStore::seed_cells`]).
    ///
    /// The mark matters because a record the snapshots cover is skipped
    /// only by that recovery: a store that took the cells and part of the
    /// tail must not be resumed by a later open, which would fold the
    /// covered records again.
    pub fn seed_begin(&mut self, watermark: Option<i64>) -> Result<(), RuntimeError> {
        let mut batch = vec![WriteOp::Delete {
            key: KEY_FORMAT.to_vec(),
        }];
        batch.extend(watermark.map(|w| put(KEY_WATERMARK, w.to_be_bytes())));
        self.write(batch)
    }

    /// Writes `cells`, a page of the cells built from the snapshots, after
    /// [`PartitionStore::seed_begin`], in one batch: each with its index rows
    /// (`t/` and `p/`), the key id in `key_ids` and, if it is in `hollow`, a
    /// quarantine entry; an erased cell with none of them. The store holds
    /// no cell of these agents yet, so no row is deleted.
    pub fn seed_cells<A: Agent>(
        &mut self,
        cells: &[(AgentId, AgentCell<A>)],
        key_ids: &HashMap<AgentId, String>,
        hollow: &HashSet<AgentId>,
    ) -> Result<(), RuntimeError> {
        let mut batch = Vec::with_capacity(3 * cells.len());
        for (agent_id, cell) in cells {
            batch.push(cell_op(&self.identity.agent_type, agent_id, cell)?.0);
            batch.extend(index_ops(
                agent_id,
                &CellIndex::default(),
                &cell_index(cell),
            ));
            if cell.erased {
                continue;
            }
            if hollow.contains(agent_id) {
                batch.push(put(quarantine_key(agent_id.as_str()), Vec::new()));
            }
            if let Some(key_id) = key_ids.get(agent_id) {
                batch.push(put(key_id_key(agent_id.as_str()), key_id.as_bytes()));
            }
        }
        self.write(batch)
    }

    /// Ends a recovery from snapshots ([`PartitionStore::seed_begin`]) once the
    /// journal tail is folded: the store is trusted again. `applied` is the
    /// offset the tail was read from if the tail was empty: written as the
    /// applied offset, with no last applied record, so a later open does not
    /// read the journal below it; such a store is trusted only once a commit
    /// writes a last applied record, until then a later open wipes it.
    pub fn seeded(&mut self, applied: Option<i64>) -> Result<(), RuntimeError> {
        let mut batch = vec![put(KEY_FORMAT, FORMAT.to_be_bytes())];
        batch.extend(applied.map(|a| put(KEY_APPLIED, a.to_be_bytes())));
        self.write(batch)
    }
}

#[cfg(test)]
impl PartitionStore {
    /// Every stored cell; panics if one does not decode.
    pub fn cells<A: Agent>(&self) -> HashMap<AgentId, AgentCell<A>> {
        let rows = self.scan_prefix(CELL_PREFIX.as_bytes()).unwrap();
        rows.into_iter()
            .map(|(key, value)| {
                let id = std::str::from_utf8(&key[CELL_PREFIX.len()..]).unwrap();
                (AgentId::from(id), decode_cell::<A>(&value).unwrap())
            })
            .collect()
    }

    /// Checks that the index rows are exactly those the stored cells imply.
    pub fn assert_index_matches_cells<A: Agent>(&self) {
        let mut rows = self.scan_prefix(b"t/").unwrap();
        rows.extend(self.scan_prefix(b"p/").unwrap());
        let cells = self.scan_prefix(CELL_PREFIX.as_bytes()).unwrap();
        let rows: BTreeMap<Vec<u8>, Vec<u8>> = rows.into_iter().collect();
        assert_eq!(rows, implied_index::<A>(cells));
    }

    /// Seeds the store with `cells`, as a recovery from snapshots does in
    /// pages.
    pub fn seed<A: Agent>(
        &mut self,
        cells: &HashMap<AgentId, AgentCell<A>>,
        hollow: &HashSet<AgentId>,
        watermark: Option<i64>,
    ) -> Result<(), RuntimeError> {
        self.seed_begin(watermark)?;
        let mut cells: Vec<(AgentId, AgentCell<A>)> = cells
            .iter()
            .map(|(id, cell)| (id.clone(), cell.clone()))
            .collect();
        cells.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        self.seed_cells(&cells, &HashMap::new(), hollow)
    }
}

/// Every cell `store` holds; panics if one does not decode.
#[cfg(test)]
pub(crate) async fn stored_cells<A: Agent>(
    store: &BlockingStore,
) -> HashMap<AgentId, AgentCell<A>> {
    store.run(|s| Ok(s.cells())).await.unwrap()
}

/// The `t/` and `p/` rows the `c/` entries `cells` imply, keys and values,
/// built without the code that writes them.
#[cfg(test)]
fn implied_index<A: Agent>(cells: Vec<truso_state::Entry>) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut expected = BTreeMap::new();
    for (key, value) in cells {
        let agent = std::str::from_utf8(&key[2..]).unwrap();
        let cell = decode_cell::<A>(&value).unwrap();
        if cell.erased {
            continue;
        }
        let escaped: String = agent
            .chars()
            .map(|c| match c {
                '%' => "%25".to_owned(),
                '/' => "%2F".to_owned(),
                c => c.to_string(),
            })
            .collect();
        let timers = cell.timers.iter().map(|(id, due)| (*due, 't', "timer", id));
        let waits = cell
            .waits
            .iter()
            .filter_map(|(wait, due)| due.map(|due| (due, 'w', "wait", &wait.0)));
        for (due, kind, field, id) in timers.chain(waits) {
            let due = due.as_millis();
            let key = format!("t/{:020}/{escaped}/{kind}:{id}", due.max(0));
            let value = format!(
                r#"{{"due":{due},"agent":{},"{field}":{}}}"#,
                serde_json::to_string(agent).unwrap(),
                serde_json::to_string(id).unwrap(),
            );
            let old = expected.insert(key.into_bytes(), value.into_bytes());
            assert!(old.is_none(), "two timers share a row");
        }
        if !cell.pending_calls.is_empty() || !cell.unknown_calls.is_empty() {
            expected.insert(format!("p/{agent}").into_bytes(), Vec::new());
        }
    }
    expected
}

/// The write of `agent_id`'s cell, an agent of type `agent_type`, and the
/// cell's encoded size.
fn cell_op<A: Agent>(
    agent_type: &str,
    agent_id: &AgentId,
    cell: &AgentCell<A>,
) -> Result<(WriteOp, usize), RuntimeError> {
    let value = encode_cell(cell).map_err(|e| RuntimeError::StateEncode {
        agent_type: agent_type.to_owned(),
        agent: agent_id.to_string(),
        reason: e.to_string(),
    })?;
    let size = value.len();
    Ok((put(cell_key(agent_id.as_str()), value), size))
}

/// The snapshot bookkeeping a committed transaction writes to its
/// partition's store with [`commit_ops`].
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SnapshotEntries<'a> {
    /// The dirty entries (`d/`) to write: the tracker's values after the
    /// commit of the agents that stay dirty.
    pub dirty: &'a [(&'a AgentId, Dirty)],
    /// The agents the transaction snapshotted: their dirty entries are
    /// deleted.
    pub covered: &'a [&'a AgentId],
    /// The watermark the transaction wrote, if any: written to
    /// `m/watermark`.
    pub watermark: Option<i64>,
}

/// What [`commit_ops`] returns.
pub(crate) struct Written {
    /// The writes, for one [`PartitionStore::write`].
    pub ops: Vec<WriteOp>,
    /// The encoded size of each cell they write. An agent of the
    /// transaction that is not here has no cell written: the transaction
    /// holds no journal record, so the agent's cell is unchanged.
    pub sizes: HashMap<AgentId, usize>,
}

/// The writes that record a committed transaction of agent type
/// `agent_type` in its partition's store, with the size of each cell they
/// write ([`Written`]): the cell of each agent in `cells`
/// (the agent, its cell before the transaction, `None` for a new agent, and
/// its cell as of the commit) with the changes of its index rows (`t/` and
/// `p/`) between the two, the index entries of the transaction's `journal`
/// records, in append order, written at `offsets`, the last of them as
/// the last record applied, and the key id of each agent in `new_keys`, the
/// keys the transaction stored. For each agent in `erased`, the agents the
/// transaction erased, its key id (`k/`) and quarantine entry (`q/`) are
/// deleted, after any key id written; its cell, erased, is written as the
/// others are. A transaction with no journal records (only dead letters)
/// changes no cell and applies no record: only the key ids of its new keys
/// are written, if any, with the entries below.
///
/// `snapshots` holds the transaction's snapshot bookkeeping
/// ([`SnapshotEntries`]).
///
/// The cell before the transaction is trusted to be the one the store
/// holds: `None` says that the store holds none for the agent. An evicted
/// agent must therefore be activated before its step; passed as `None`, the
/// index rows of its stored cell that the new one lacks would stay.
pub(crate) fn commit_ops<'a, A: Agent>(
    agent_type: &str,
    cells: impl IntoIterator<Item = (&'a AgentId, Option<&'a AgentCell<A>>, &'a AgentCell<A>)>,
    journal: &[&Envelope],
    offsets: &[i64],
    new_keys: &[(&AgentId, &str)],
    erased: &[&AgentId],
    snapshots: SnapshotEntries<'_>,
) -> Result<Written, RuntimeError> {
    let SnapshotEntries {
        dirty,
        covered,
        watermark,
    } = snapshots;
    if journal.len() != offsets.len() {
        return Err(RuntimeError::Storage(StorageError::Fatal(format!(
            "commit reported {} journal offsets for {} journal records",
            offsets.len(),
            journal.len()
        ))));
    }
    // Written after the cells, with or without journal records.
    let entries = new_keys
        .iter()
        .map(|(agent_id, key_id)| put(key_id_key(agent_id.as_str()), key_id.as_bytes()))
        .chain(
            erased
                .iter()
                .flat_map(|agent_id| erased_ops(agent_id.as_str())),
        )
        .chain(
            dirty
                .iter()
                .map(|(agent_id, entry)| put(dirty_key(agent_id.as_str()), encode_dirty(*entry))),
        )
        .chain(covered.iter().map(|agent_id| WriteOp::Delete {
            key: dirty_key(agent_id.as_str()),
        }))
        .chain(watermark.map(|w| put(KEY_WATERMARK, w.to_be_bytes())));
    let (Some(last_env), Some(last_offset)) = (journal.last(), offsets.last()) else {
        return Ok(Written {
            ops: entries.collect(),
            sizes: HashMap::new(),
        });
    };
    let mut batch = Vec::with_capacity(journal.len() + 8);
    let mut sizes = HashMap::new();
    for (agent_id, before, after) in cells {
        let (op, size) = cell_op(agent_type, agent_id, after)?;
        batch.push(op);
        sizes.insert(agent_id.clone(), size);
        let before = before.map(cell_index).unwrap_or_default();
        batch.extend(index_ops(agent_id, &before, &cell_index(after)));
    }
    batch.extend(entries);
    for (env, offset) in journal.iter().zip(offsets) {
        batch.push(put(index_key(&env.agent_id, env.seq), offset.to_be_bytes()));
    }
    batch.extend(applied_ops(&LastApplied::of(*last_offset, last_env)));
    Ok(Written { ops: batch, sizes })
}

/// A partition's store as the async runtime uses it: every call runs on
/// tokio's blocking thread pool, so a disk store's read or fsync never blocks
/// an async worker thread. Works on a current-thread runtime too, unlike
/// `block_in_place`.
pub(crate) struct BlockingStore {
    store: Arc<Mutex<PartitionStore>>,
    in_memory: bool,
}

impl BlockingStore {
    /// Wraps `store`.
    pub fn new(store: PartitionStore) -> Self {
        BlockingStore {
            in_memory: store.in_memory(),
            store: Arc::new(Mutex::new(store)),
        }
    }

    /// Whether the store keeps its data in memory
    /// ([`PartitionStore::in_memory`]).
    pub fn in_memory(&self) -> bool {
        self.in_memory
    }

    /// Runs `f` on the store, on the blocking thread pool, and returns its result.
    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut PartitionStore) -> Result<T, RuntimeError> + Send + 'static,
    ) -> Result<T, RuntimeError> {
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || {
            // A panic in an earlier call already stopped the runner.
            let mut store = store.lock().unwrap_or_else(PoisonError::into_inner);
            f(&mut store)
        })
        .await
        .map_err(|e| RuntimeError::Runner(format!("state store task failed: {e}")))?
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use counter::Counter;
    use echo_llm::EchoLlm;
    use proptest::prelude::*;
    use truso_core::{Cause, Incoming, IncomingKind, TEXT_CODEC, Timestamp, step};
    use truso_state::{Entry, MemoryStore, StateError};

    use super::*;
    use crate::recovery::fold;
    use crate::resident::Passivation;
    use crate::snapshots::Tracker;
    use crate::timers::{Firing, Wheel};

    /// A handle on a [`MemoryStore`] that outlives the [`PartitionStore`]
    /// using it, standing in for a store on disk across restarts. Counts the
    /// writes made through it.
    #[derive(Clone, Default)]
    struct Shared {
        store: Arc<Mutex<MemoryStore>>,
        batches: Arc<Mutex<Vec<Vec<WriteOp>>>>,
    }

    impl StateStore for Shared {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
            self.store.lock().unwrap().get(key)
        }
        fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
            self.batches.lock().unwrap().push(batch.clone());
            self.store.lock().unwrap().write(batch)
        }
        fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
            self.store.lock().unwrap().scan_prefix(prefix)
        }
        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            limit: usize,
        ) -> Result<Vec<Entry>, StateError> {
            self.store.lock().unwrap().scan_range(start, end, limit)
        }
        fn clear(&mut self) -> Result<(), StateError> {
            self.store.lock().unwrap().clear()
        }
    }

    /// A cache with nothing in it that evicts nothing.
    fn cache<A: Agent>() -> Resident<A> {
        Resident::new(Passivation::off())
    }

    impl Shared {
        fn open(&self) -> PartitionStore {
            PartitionStore::new(Box::new(self.clone()), "t", 0, 1)
        }

        fn delete(&self, key: &[u8]) {
            let op = WriteOp::Delete { key: key.to_vec() };
            self.store.lock().unwrap().write(vec![op]).unwrap();
        }

        fn put(&self, key: &[u8], value: &[u8]) {
            self.store
                .lock()
                .unwrap()
                .write(vec![put(key, value)])
                .unwrap();
        }
    }

    fn incoming(kind: IncomingKind, payload: &[u8], call_id: Option<&CallId>) -> Incoming {
        Incoming {
            codec: if matches!(kind, IncomingKind::Command | IncomingKind::LlmResult) {
                "json".into()
            } else {
                TEXT_CODEC.into()
            },
            reason: None,
            kind,
            payload: payload.to_vec(),
            call_id: call_id.cloned(),
            command_id: None,
            cause: Cause {
                topic: "truso.t.commands".into(),
                partition: 0,
                offset: 0,
            },
            timestamp: Timestamp::from_millis(1),
        }
    }

    fn last_json(offset: i64, agent_id: &str, seq: u64) -> Vec<u8> {
        let last = LastApplied {
            offset,
            agent_id: agent_id.into(),
            seq,
        };
        serde_json::to_vec(&last).unwrap()
    }

    /// The JSON of an output whose one text block is `text`, as an
    /// `llm_result` command carries it.
    fn llm_answer(text: &str) -> Vec<u8> {
        serde_json::to_vec(&truso_core::LlmOutput {
            message: truso_core::Message {
                role: truso_core::Role::Assistant,
                content: vec![truso_core::Block::Text { text: text.into() }],
            },
            stop: truso_core::StopReason::EndTurn,
            usage: truso_core::Usage::default(),
            model: "fake".into(),
            latency_ms: 0,
        })
        .unwrap()
    }

    fn ask(text: &str) -> Incoming {
        let payload = format!(r#"{{"Ask":{{"text":"{text}"}}}}"#);
        incoming(IncomingKind::Command, payload.as_bytes(), None)
    }

    fn add(n: i64) -> Incoming {
        let payload = format!(r#"{{"Add":{{"amount":{n}}}}}"#);
        incoming(IncomingKind::Command, payload.as_bytes(), None)
    }

    /// A partition's journal and live cells, processed as the runner does:
    /// each step committed at the next offsets, then written to the store.
    struct Sim<A: Agent> {
        journal: Vec<(i64, Envelope)>,
        /// Offset the next record takes; each commit marker takes one.
        next_offset: i64,
        cells: HashMap<AgentId, AgentCell<A>>,
        /// The live tracker, as the runner keeps it.
        tracker: Tracker,
        disk: Shared,
        store: PartitionStore,
    }

    impl<A: Agent> Sim<A> {
        fn new() -> Self {
            let disk = Shared::default();
            let mut sim = Sim {
                journal: Vec::new(),
                next_offset: 0,
                cells: HashMap::new(),
                tracker: Tracker::default(),
                store: disk.open(),
                disk,
            };
            sim.restart();
            sim
        }

        /// Steps `input` for `agent` and commits it; writes the store only if `persist`.
        fn step(&mut self, agent: &str, input: Incoming, persist: bool) {
            let agent_id = AgentId::from(agent);
            let mut working = self.cells.get(&agent_id).cloned().unwrap_or_default();
            let out = step(&agent_id, &working, input);
            for env in &out.journal {
                apply_journal(&mut working, env).unwrap();
            }
            let mut offsets = Vec::new();
            for env in &out.journal {
                offsets.push(self.next_offset);
                self.journal.push((self.next_offset, env.clone()));
                self.next_offset += 1;
            }
            self.next_offset += 1;
            let records: Vec<(&AgentId, i64)> = offsets.iter().map(|o| (&agent_id, *o)).collect();
            self.tracker.committed(&records, &HashSet::new(), None);
            if persist {
                let journal: Vec<&Envelope> = out.journal.iter().collect();
                let dirty: Vec<(&AgentId, Dirty)> = self
                    .tracker
                    .dirty(&agent_id)
                    .map(|d| (&agent_id, d))
                    .into_iter()
                    .collect();
                let ops = commit_ops::<A>(
                    "t",
                    [(&agent_id, self.cells.get(&agent_id), &working)],
                    &journal,
                    &offsets,
                    &[],
                    &[],
                    SnapshotEntries {
                        dirty: &dirty,
                        ..SnapshotEntries::default()
                    },
                );
                self.store.write(ops.unwrap().ops).unwrap();
            }
            self.cells.insert(agent_id, working);
        }

        /// Drops the live cells, tracker and store handle, and opens the
        /// partition again as `PartitionState::open` does. Returns the
        /// number of records replayed and whether the store was wiped.
        /// Checks that the dirty agents restored and caught up are exactly
        /// those the journal's commits made dirty (no snapshot is written).
        fn restart(&mut self) -> (usize, bool) {
            self.store = self.disk.open();
            let mut restored = self
                .store
                .restore(0, self.next_offset, &HashSet::new())
                .unwrap();
            let read = |from: i64| -> Vec<(i64, Envelope)> {
                let records = self.journal.iter().filter(|(o, _)| *o >= from);
                records.cloned().collect()
            };
            let mut records = read(restored.read_from());
            let held = match self.store.check_tail(&mut restored, &records).unwrap() {
                Some(held) => held,
                None => {
                    records = read(restored.from);
                    0
                }
            };
            let mut dirty = restored.dirty;
            let none = (HashSet::new(), HashMap::new());
            self.store
                .catch_up(
                    &mut cache::<A>(),
                    Duration::ZERO,
                    &records[held..],
                    &none.0,
                    &none.1,
                    &HashMap::new(),
                    &mut dirty,
                )
                .unwrap();
            assert_eq!(dirty, self.expected_dirty(), "dirty agents after a restart");
            self.cells = self.store.cells();
            self.tracker = Tracker::new(dirty, self.next_offset, restored.watermark);
            (records.len() - held, restored.wiped.is_some())
        }

        /// The dirty agents the journal's commits give, no snapshot being
        /// written: each agent's first offset and number of records.
        fn expected_dirty(&self) -> HashMap<AgentId, Dirty> {
            let mut expected: HashMap<AgentId, Dirty> = HashMap::new();
            for (offset, env) in &self.journal {
                let agent_id = AgentId::from(env.agent_id.as_str());
                let count = self
                    .journal
                    .iter()
                    .filter(|(_, e)| e.agent_id == env.agent_id);
                expected.entry(agent_id).or_insert(Dirty {
                    offset: *offset,
                    count: count.count() as u32,
                });
            }
            expected
        }

        /// The index the store holds, by key.
        fn index(&self) -> BTreeMap<Vec<u8>, i64> {
            let entries = self.disk.store.lock().unwrap().scan_prefix(b"i/").unwrap();
            entries
                .into_iter()
                .map(|(k, v)| (k, i64::from_be_bytes(v.try_into().unwrap())))
                .collect()
        }

        /// The index a full replay of the journal gives.
        fn expected_index(&self) -> BTreeMap<Vec<u8>, i64> {
            self.journal
                .iter()
                .map(|(o, env)| (index_key(&env.agent_id, env.seq), *o))
                .collect()
        }
    }

    #[test]
    fn cell_round_trips() {
        let mut sim = Sim::<EchoLlm>::new();
        sim.step("e", ask("one"), true);
        sim.step("e", ask("two"), true);
        let call = CallId::derive(&AgentId::from("e"), 2);
        sim.step(
            "e",
            incoming(IncomingKind::LlmResult, &llm_answer("answer"), Some(&call)),
            true,
        );
        let live = sim.cells.clone();
        let cell = &live[&AgentId::from("e")];
        assert_eq!(cell.state.answers, ["answer"]);
        assert_eq!(cell.pending_calls.len(), 1, "one call still pending");

        assert_eq!(sim.restart(), (0, false));
        assert_eq!(sim.cells, live);
    }

    #[test]
    fn index_keys_sort_by_seq() {
        assert!(index_key("a", 2) < index_key("a", 10));
        assert_eq!(index_key("a", 2), b"i/a/00000000000000000002");
        assert_eq!(
            index_key("a", u64::MAX).len(),
            "i/a/".len() + 20,
            "the largest seq fits in 20 digits"
        );
    }

    #[test]
    fn committed_step_writes_cell_index_and_applied_in_one_batch() {
        let mut sim = Sim::<Counter>::new();
        let before = sim.disk.batches.lock().unwrap().len();
        sim.step("a", add(3), true);
        let batches = sim.disk.batches.lock().unwrap();
        assert_eq!(batches.len(), before + 1, "one write per step");
        let journal_len = sim.journal.len();
        let keys: Vec<Vec<u8>> = batches[before].iter().map(|op| op.key().to_vec()).collect();
        let mut expected = vec![cell_key("a"), dirty_key("a")];
        expected.extend((1..=journal_len as u64).map(|seq| index_key("a", seq)));
        expected.push(KEY_APPLIED.to_vec());
        expected.push(KEY_LAST.to_vec());
        assert_eq!(keys, expected);
        drop(batches);
        assert_eq!(sim.index(), sim.expected_index());
        let applied = sim.disk.get(KEY_APPLIED).unwrap().unwrap();
        let (last_offset, last_env) = sim.journal.last().unwrap();
        assert_eq!(applied, (last_offset + 1).to_be_bytes());
        let last: LastApplied =
            serde_json::from_slice(&sim.disk.get(KEY_LAST).unwrap().unwrap()).unwrap();
        assert_eq!(last, LastApplied::of(*last_offset, last_env));
    }

    #[test]
    fn commit_of_several_steps_writes_each_cell_once_and_the_last_record() {
        let (a, b) = (AgentId::from("a"), AgentId::from("b"));
        let mut cells: HashMap<AgentId, AgentCell<Counter>> = HashMap::new();
        let mut journal = Vec::new();
        // a, b, a: the transaction's records in append order.
        for (agent, n) in [(&a, 1), (&b, 2), (&a, 3)] {
            let cell = cells.entry(agent.clone()).or_default();
            let out = step(agent, cell, add(n));
            for env in &out.journal {
                apply_journal(cell, env).unwrap();
            }
            journal.extend(out.journal);
        }
        let refs: Vec<&Envelope> = journal.iter().collect();
        let offsets: Vec<i64> = (10..10 + journal.len() as i64).collect();
        let touched = [(&a, None, &cells[&a]), (&b, None, &cells[&b])];
        let ops =
            commit_ops::<Counter>("t", touched, &refs, &offsets, &[], &[], Default::default())
                .unwrap()
                .ops;

        let keys: Vec<&[u8]> = ops.iter().map(|op| op.key()).collect();
        let cell_keys: Vec<&[u8]> = keys
            .iter()
            .copied()
            .filter(|k| k.starts_with(b"c/"))
            .collect();
        assert_eq!(cell_keys, [&b"c/a"[..], b"c/b"]);
        let index = keys.iter().filter(|k| k.starts_with(b"i/")).count();
        assert_eq!(index, journal.len());
        let last = ops.iter().find(|op| op.key() == KEY_LAST).unwrap();
        let WriteOp::Put { value, .. } = last else {
            panic!("last applied is a put")
        };
        let last: LastApplied = serde_json::from_slice(value).unwrap();
        assert_eq!(
            last,
            LastApplied::of(*offsets.last().unwrap(), journal.last().unwrap())
        );
        let applied = ops.iter().find(|op| op.key() == KEY_APPLIED).unwrap();
        assert_eq!(
            applied,
            &put(KEY_APPLIED, (offsets.last().unwrap() + 1).to_be_bytes())
        );
        // Decoded, the cells are those after the whole transaction.
        let a_cell = ops.iter().find(|op| op.key() == b"c/a").unwrap();
        let WriteOp::Put { value, .. } = a_cell else {
            panic!("cell is a put")
        };
        assert_eq!(decode_cell::<Counter>(value).unwrap(), cells[&a]);
    }

    #[test]
    fn commit_without_journal_records_writes_nothing() {
        let ops = commit_ops::<Counter>("t", [], &[], &[], &[], &[], Default::default())
            .unwrap()
            .ops;
        assert!(ops.is_empty());
    }

    #[test]
    fn commit_ops_reject_offsets_that_do_not_match_the_journal() {
        let agent_id = AgentId::from("a");
        let out = step(&agent_id, &AgentCell::<Counter>::default(), add(1));
        let refs: Vec<&Envelope> = out.journal.iter().collect();
        let cell = AgentCell::<Counter>::default();
        let err = commit_ops::<Counter>(
            "t",
            [(&agent_id, None, &cell)],
            &refs,
            &[7],
            &[],
            &[],
            Default::default(),
        )
        .map(|written| written.ops)
        .unwrap_err();
        assert!(
            matches!(err, RuntimeError::Storage(StorageError::Fatal(_))),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn blocking_store_runs_on_a_current_thread_runtime() {
        let disk = Shared::default();
        let store = BlockingStore::new(disk.open());
        let restored = store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none());
        let caller = std::thread::current().id();
        let ran_on = store
            .run(|s| {
                s.write(vec![put(b"k", b"v")])?;
                Ok(std::thread::current().id())
            })
            .await
            .unwrap();
        assert_ne!(ran_on, caller, "store I/O ran on the async thread");
        assert_eq!(disk.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn key_ids_are_stored_with_the_cell_and_restored() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        let a = AgentId::from("a");
        let journal: Vec<&Envelope> = sim.journal.iter().map(|(_, e)| e).collect();
        let offsets: Vec<i64> = sim.journal.iter().map(|(o, _)| *o).collect();
        let cell = &sim.cells[&a];
        let ops = commit_ops::<Counter>(
            "t",
            [(&a, Some(cell), cell)],
            &journal,
            &offsets,
            &[(&a, "0123456789abcdef")],
            &[],
            Default::default(),
        )
        .unwrap()
        .ops;
        let cell_at = ops.iter().position(|op| op.key() == b"c/a").unwrap();
        let key_at = ops.iter().position(|op| op.key() == b"k/a").unwrap();
        assert!(key_at > cell_at, "the key id is written with the cell");
        sim.store.write(ops).unwrap();

        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(
            restored.key_ids,
            HashMap::from([(a.clone(), "0123456789abcdef".to_owned())])
        );

        // Catch-up records the key ids it is given with the cells it writes.
        sim.step("b", add(2), false);
        let (offset, env) = sim.journal.last().unwrap().clone();
        sim.store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let b = AgentId::from("b");
        let key_ids = HashMap::from([(b.clone(), "fedcba9876543210".to_owned())]);
        let records: Vec<(i64, Envelope)> = sim
            .journal
            .iter()
            .filter(|(_, e)| e.agent_id == "b")
            .cloned()
            .collect();
        assert_eq!(records.last().unwrap(), &(offset, env));
        sim.store
            .catch_up(
                &mut cache::<Counter>(),
                Duration::ZERO,
                &records,
                &HashSet::new(),
                &key_ids,
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap();
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert_eq!(restored.key_ids.len(), 2);
        assert_eq!(restored.key_ids[&b], "fedcba9876543210");

        // A wipe drops them with the cells.
        sim.disk.put(KEY_FORMAT, &3_u32.to_be_bytes());
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.wiped.is_some());
        assert!(restored.key_ids.is_empty());
    }

    #[test]
    fn catch_up_folds_opaque_agents_without_their_payloads() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), false);
        sim.step("b", add(2), false);
        sim.step("a", add(3), false);
        // Agent a's records are unreadable, as ciphertext without its key is.
        let records: Vec<(i64, Envelope)> = sim
            .journal
            .iter()
            .cloned()
            .map(|(o, mut env)| {
                if env.agent_id == "a" {
                    env.payload = b"\x00not json".to_vec();
                }
                (o, env)
            })
            .collect();
        let (a, b) = (AgentId::from("a"), AgentId::from("b"));
        // Folded as readable, a's records fail.
        let err = sim
            .store
            .catch_up(
                &mut cache::<Counter>(),
                Duration::ZERO,
                &records,
                &HashSet::new(),
                &HashMap::new(),
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap_err();
        assert!(matches!(err, RuntimeError::Replay { .. }), "{err:?}");

        let opaque = HashSet::from([a.clone()]);
        let key_ids = HashMap::from([(a.clone(), "0123456789abcdef".to_owned())]);
        sim.store
            .catch_up(
                &mut cache::<Counter>(),
                Duration::ZERO,
                &records,
                &opaque,
                &key_ids,
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap();
        let cells = sim.store.cells::<Counter>();
        let a_records = records.iter().filter(|(_, e)| e.agent_id == "a").count();
        assert_eq!(cells[&a].next_seq, a_records as u64 + 1);
        assert_eq!(cells[&a].state.value, 0, "a's events were not applied");
        assert_eq!(cells[&b].state.value, 2);
        assert_eq!(cells[&b], sim.cells[&b]);
        assert_eq!(sim.index(), sim.expected_index());
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.has_cells);
        assert_eq!(restored.key_ids, key_ids);
    }

    /// Text a record or cell holds that its decode error must not show.
    const MARKER: &str = "MARKER-2b9d";

    #[test]
    fn replay_error_of_a_record_that_does_not_decode_holds_no_content() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), false);
        // As a decrypted record of a type whose `Event` changed: valid JSON
        // that serde reports by quoting its value.
        let records: Vec<(i64, Envelope)> = sim
            .journal
            .iter()
            .cloned()
            .map(|(o, mut env)| {
                env.payload = format!(r#""{MARKER}""#).into_bytes();
                (o, env)
            })
            .collect();
        let err = sim
            .store
            .catch_up(
                &mut cache::<Counter>(),
                Duration::ZERO,
                &records,
                &HashSet::new(),
                &HashMap::new(),
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap_err();
        assert!(matches!(err, RuntimeError::Replay { .. }));
        let shown = format!("{err} {err:?}");
        assert!(!shown.contains(MARKER), "record content in the error");
    }

    #[test]
    fn cell_that_does_not_decode_is_not_noticed_by_a_restore() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        sim.disk
            .put(&cell_key("a"), format!(r#""{MARKER}""#).as_bytes());
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert!(restored.has_cells);
        // Its first reader finds it, whatever it reads of it.
        let a = [AgentId::from("a")];
        for reads_seq in [false, true] {
            let mut store = sim.disk.open();
            let read = if reads_seq {
                store.next_seqs(&a).map(drop)
            } else {
                store.erased_of(&a).map(drop)
            };
            let err = read.expect_err("the cell is refused");
            assert!(matches!(err, RuntimeError::StoredCell { .. }), "{err:?}");
            assert!(!format!("{err} {err:?}").contains(MARKER), "content");
            let mark = sim.disk.get(KEY_UNTRUSTED).unwrap().expect("a mark");
            assert!(!String::from_utf8(mark).unwrap().contains(MARKER));
            sim.disk.delete(KEY_UNTRUSTED);
        }
    }

    #[test]
    fn catch_up_writes_at_most_1000_records_per_batch() {
        let mut sim = Sim::<Counter>::new();
        for n in 0..1_300 {
            sim.step(&format!("a{}", n % 3), add(1), false);
        }
        let records = sim.journal.len();
        assert!(records > 2 * CATCH_UP_BATCH, "{records} records");
        sim.disk.batches.lock().unwrap().clear();
        assert_eq!(sim.restart(), (records, false));

        let batches = sim.disk.batches.lock().unwrap();
        let index_entries =
            |b: &Vec<WriteOp>| b.iter().filter(|op| op.key().starts_with(b"i/")).count();
        let sizes: Vec<usize> = batches.iter().map(index_entries).collect();
        assert_eq!(sizes.iter().sum::<usize>(), records);
        assert_eq!(sizes.len(), records.div_ceil(CATCH_UP_BATCH));
        assert!(sizes.iter().all(|n| *n <= CATCH_UP_BATCH), "{sizes:?}");
        drop(batches);
        assert_eq!(
            sim.cells,
            fold::<Counter>(sim.journal.iter().map(|(_, e)| e.clone()))
                .unwrap()
                .cells
        );
        assert_eq!(sim.index(), sim.expected_index());
    }

    #[test]
    fn untrusted_store_is_wiped_and_rebuilt() {
        let other_identity = serde_json::to_vec(&Identity {
            agent_type: "t".into(),
            partition: 1,
            schema_version: 1,
        })
        .unwrap();
        let newer_schema = serde_json::to_vec(&Identity {
            agent_type: "t".into(),
            partition: 0,
            schema_version: 2,
        })
        .unwrap();
        type Tamper = fn(&Shared, &[u8], &[u8]);
        let cases: [(&str, Tamper); 13] = [
            ("format", |d, _, _| {
                d.put(KEY_FORMAT, &(FORMAT + 1).to_be_bytes())
            }),
            ("partition", |d, other, _| d.put(KEY_IDENTITY, other)),
            ("schema", |d, _, newer| d.put(KEY_IDENTITY, newer)),
            ("ahead", |d, _, _| {
                d.put(KEY_APPLIED, &1_000_i64.to_be_bytes())
            }),
            ("dirty undecodable", |d, _, _| d.put(&dirty_key("a"), b"{")),
            ("watermark undecodable", |d, _, _| {
                d.put(KEY_WATERMARK, b"{")
            }),
            ("no last", |d, _, _| d.delete(KEY_LAST)),
            ("last undecodable", |d, _, _| d.put(KEY_LAST, b"{")),
            // The last record is agent `b`'s seq 9 at offset 22 (checked
            // below): another agent, another seq, and an offset holding no
            // record (a commit marker) name records this journal does not
            // have, as after the journal topic was recreated.
            ("last other agent", |d, _, _| {
                d.put(KEY_LAST, &last_json(22, "a", 9))
            }),
            ("last other seq", |d, _, _| {
                d.put(KEY_LAST, &last_json(22, "b", 8))
            }),
            ("last at a marker", |d, _, _| {
                d.put(KEY_LAST, &last_json(19, "b", 9))
            }),
            ("last past applied", |d, _, _| {
                d.put(KEY_LAST, &last_json(23, "b", 9))
            }),
            ("no format", |d, _, _| {
                d.store
                    .lock()
                    .unwrap()
                    .write(vec![WriteOp::Delete {
                        key: KEY_FORMAT.to_vec(),
                    }])
                    .unwrap();
            }),
        ];
        for (case, tamper) in cases {
            let mut sim = Sim::<Counter>::new();
            for n in 0..6 {
                sim.step(if n % 2 == 0 { "a" } else { "b" }, add(n), true);
            }
            let live = sim.cells.clone();
            let (offset, env) = sim.journal.last().unwrap();
            let expected_last = LastApplied {
                offset: 22,
                agent_id: "b".into(),
                seq: 9,
            };
            assert_eq!(LastApplied::of(*offset, env), expected_last);
            tamper(&sim.disk, &other_identity, &newer_schema);
            assert_eq!(sim.restart(), (sim.journal.len(), true), "{case}");
            assert_eq!(sim.cells, live, "{case}");
            assert_eq!(sim.index(), sim.expected_index(), "{case}");
            // Rebuilt: the next restart trusts it again.
            assert_eq!(sim.restart(), (0, false), "{case}: after rebuild");
        }
    }

    #[test]
    fn store_of_an_older_format_is_wiped() {
        let mut sim = Sim::<EchoLlm>::new();
        sim.step("e", ask("one"), true);
        let live = sim.cells.clone();
        // The store as format 1 wrote it: pending calls were LLM requests,
        // and there were no unknown calls.
        sim.disk.put(KEY_FORMAT, &1_u32.to_be_bytes());
        sim.disk.put(
            &cell_key("e"),
            br#"{"state":{"answers":[]},"next_seq":3,"pending_calls":{"e:2":{"model":"fake","prompt":"one"}}}"#,
        );
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("a format-1 store is wiped");
        assert!(reason.starts_with("format"), "{reason}");
        assert!(!restored.has_cells);
        assert_eq!(restored.from, 0);
        // Rebuilt from the journal, in the current format.
        assert_eq!(sim.restart(), (sim.journal.len(), false));
        assert_eq!(sim.cells, live);
        assert_eq!(sim.index(), sim.expected_index());
        assert_eq!(
            sim.disk.get(KEY_FORMAT).unwrap().unwrap(),
            FORMAT.to_be_bytes()
        );
    }

    #[test]
    fn store_of_format_2_is_wiped_and_rebuilt() {
        let mut sim = Sim::<EchoLlm>::new();
        sim.step("e", ask("one"), true);
        sim.step("e", ask("two"), true);
        let first = CallId::derive(&AgentId::from("e"), 2);
        sim.step(
            "e",
            incoming(IncomingKind::LlmResult, &llm_answer("1"), Some(&first)),
            true,
        );
        let live = sim.cells.clone();
        // The store as format 2 wrote it: a pending LLM call held the
        // request as a model and a prompt.
        sim.disk.put(KEY_FORMAT, &2_u32.to_be_bytes());
        sim.disk.put(
            &cell_key("e"),
            concat!(
                r#"{"state":{"answers":["1"]},"next_seq":6,"pending_calls":"#,
                r#"{"e:4":{"Llm":{"model":"fake","prompt":"two"}}},"unknown_calls":[]}"#,
            )
            .as_bytes(),
        );
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("a format-2 store is wiped");
        assert!(reason.starts_with("format"), "{reason}");
        assert!(!restored.has_cells);
        assert_eq!(restored.from, 0);
        // Rebuilt from the journal, in the current format, with the pending
        // request in its new shape.
        assert_eq!(sim.restart(), (sim.journal.len(), false));
        assert_eq!(sim.cells, live);
        assert_eq!(
            sim.cells[&AgentId::from("e")].pending_calls[&CallId::derive(&AgentId::from("e"), 4)],
            PendingCall::Llm(truso_core::LlmRequest::prompt(
                "fake",
                "two",
                echo_llm::MAX_TOKENS
            ))
        );
        assert_eq!(sim.index(), sim.expected_index());
        assert_eq!(
            sim.disk.get(KEY_FORMAT).unwrap().unwrap(),
            FORMAT.to_be_bytes()
        );
    }

    #[test]
    fn store_of_format_3_is_wiped_and_rebuilt() {
        let mut sim = Sim::<EchoLlm>::new();
        sim.step("e", ask("one"), true);
        let live = sim.cells.clone();
        // The store as format 3 wrote it: the cell had no `erased`.
        let mut cell: serde_json::Value =
            serde_json::from_slice(&encode_cell(&live[&AgentId::from("e")]).unwrap()).unwrap();
        assert_eq!(
            cell.as_object_mut().unwrap().remove("erased"),
            Some(false.into())
        );
        sim.disk.put(KEY_FORMAT, &3_u32.to_be_bytes());
        sim.disk
            .put(&cell_key("e"), &serde_json::to_vec(&cell).unwrap());
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("a format-3 store is wiped");
        assert!(reason.starts_with("format"), "{reason}");
        assert!(!restored.has_cells);
        assert_eq!(restored.from, 0);
        assert_eq!(sim.restart(), (sim.journal.len(), false));
        assert_eq!(sim.cells, live);
        assert_eq!(sim.index(), sim.expected_index());
        assert_eq!(
            sim.disk.get(KEY_FORMAT).unwrap().unwrap(),
            FORMAT.to_be_bytes()
        );
    }

    /// Steps `a` once and commits it with key id `KEY_ID`, then commits an
    /// erase of `a` with `erased` as the erased agents. Returns the sim
    /// and `a`'s next seq after the erase.
    fn erase_sim(erased: bool) -> (Sim<Counter>, u64) {
        const KEY_ID: &str = "0123456789abcdef";
        let mut sim = Sim::<Counter>::new();
        let a = AgentId::from("a");
        sim.step("a", add(4), false);
        let journal: Vec<&Envelope> = sim.journal.iter().map(|(_, e)| e).collect();
        let offsets: Vec<i64> = sim.journal.iter().map(|(o, _)| *o).collect();
        let dirty = [(&a, sim.tracker.dirty(&a).unwrap())];
        let ops = commit_ops::<Counter>(
            "t",
            [(&a, None, &sim.cells[&a])],
            &journal,
            &offsets,
            &[(&a, KEY_ID)],
            &[],
            SnapshotEntries {
                dirty: &dirty,
                ..SnapshotEntries::default()
            },
        )
        .unwrap()
        .ops;
        sim.store.write(ops).unwrap();
        sim.disk.put(b"q/a", b"x");
        let before = sim.journal.len();
        let live = sim.cells[&a].clone();
        sim.step(
            "a",
            incoming(IncomingKind::Erase { allowed: true }, b"", None),
            false,
        );
        let journal: Vec<&Envelope> = sim.journal[before..].iter().map(|(_, e)| e).collect();
        let offsets: Vec<i64> = sim.journal[before..].iter().map(|(o, _)| *o).collect();
        let erased_ids = if erased { vec![&a] } else { Vec::new() };
        let dirty = [(&a, sim.tracker.dirty(&a).unwrap())];
        let ops = commit_ops::<Counter>(
            "t",
            [(&a, Some(&live), &sim.cells[&a])],
            &journal,
            &offsets,
            &[],
            &erased_ids,
            SnapshotEntries {
                dirty: &dirty,
                ..SnapshotEntries::default()
            },
        )
        .unwrap()
        .ops;
        sim.store.write(ops).unwrap();
        let next_seq = sim.cells[&a].next_seq;
        (sim, next_seq)
    }

    #[test]
    fn erase_removes_the_key_id_and_keeps_an_erased_marker_cell() {
        let (mut sim, next_seq) = erase_sim(true);
        assert_eq!(
            next_seq,
            sim.journal.len() as u64 + 1,
            "every record, the erase last"
        );
        let restored = sim.store.restore(0, sim.next_offset, &HashSet::new());
        let restored = restored.unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert!(restored.key_ids.is_empty(), "{:?}", restored.key_ids);
        assert_eq!(sim.disk.get(b"k/a").unwrap(), None);
        assert_eq!(sim.disk.get(b"q/a").unwrap(), None);
        let cell = &sim.store.cells::<Counter>()[&AgentId::from("a")];
        assert!(cell.erased);
        assert_eq!(cell.next_seq, next_seq);
        assert_eq!(cell.state.value, 0);
        // Without the erased agents, the key id stays: the deletion is
        // commit_ops' doing.
        let (sim, _) = erase_sim(false);
        assert!(sim.disk.get(b"k/a").unwrap().is_some());
    }

    #[test]
    fn restore_of_an_erased_cell_keeps_it_erased() {
        let (mut sim, next_seq) = erase_sim(true);
        let live = sim.cells.clone();
        assert_eq!(sim.restart(), (0, false));
        assert_eq!(sim.cells, live);
        assert!(sim.cells[&AgentId::from("a")].erased);

        // Rebuilt from the journal (a node with an empty store), with the key
        // id of the agent's earlier records known: the agent is erased, and
        // its key id and quarantine entry are not kept.
        sim.disk.put(KEY_FORMAT, &3_u32.to_be_bytes());
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.wiped.is_some());
        sim.disk.put(b"q/a", b"x");
        let a = AgentId::from("a");
        let key_ids = HashMap::from([(a.clone(), "0123456789abcdef".to_owned())]);
        let opaque = HashSet::from([a.clone()]);
        sim.store
            .catch_up(
                &mut cache::<Counter>(),
                Duration::ZERO,
                &sim.journal,
                &opaque,
                &key_ids,
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap();
        let cell = &sim.store.cells::<Counter>()[&a];
        assert!(cell.erased);
        assert_eq!(cell.next_seq, next_seq);
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.key_ids.is_empty(), "{:?}", restored.key_ids);
        assert_eq!(sim.disk.get(b"q/a").unwrap(), None);
    }

    #[test]
    fn erased_cell_round_trips_through_the_cell_codec() {
        let cell = AgentCell::<Counter> {
            next_seq: 7,
            erased: true,
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["erased"], true);
        let decoded = decode_cell::<Counter>(&bytes).unwrap();
        assert!(decoded.erased);
        assert_eq!(decoded, cell);
        let live = AgentCell::<Counter>::default();
        assert!(
            !decode_cell::<Counter>(&encode_cell(&live).unwrap())
                .unwrap()
                .erased
        );
    }

    #[test]
    fn last_record_not_directly_before_applied_is_wiped() {
        let mut sim = Sim::<Counter>::new();
        for n in 0..6 {
            sim.step(if n % 2 == 0 { "a" } else { "b" }, add(n), true);
        }
        // A real record of the journal, but not the one before `m/applied`.
        let (offset, env) = &sim.journal[sim.journal.len() - 2];
        sim.disk
            .put(KEY_LAST, &last_json(*offset, &env.agent_id, env.seq));
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("store is wiped");
        assert!(reason.contains("not the record just before"), "{reason}");
    }

    #[test]
    fn store_below_journal_start_is_wiped() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        let mut store = sim.disk.open();
        let restored = store.restore(5, 10, &HashSet::new()).unwrap();
        assert!(restored.wiped.unwrap().contains("below journal start"));
        assert_eq!(restored.from, 0);
        assert!(!restored.has_cells);
    }

    /// An agent whose state is floats, for the cell codec.
    struct Floats;

    #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
    struct FloatState {
        values: Vec<f64>,
    }

    impl Agent for Floats {
        const TYPE: &'static str = "floats";
        type State = FloatState;
        type Command = ();
        type Event = ();

        fn handle(
            _state: &FloatState,
            _input: truso_core::Input<()>,
            _ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<()> {
            truso_core::Decision::Reject("not used".into())
        }

        fn apply(_state: &mut FloatState, _event: &()) {}
    }

    /// Any finite `f64`, from its bit pattern.
    fn finite_f64() -> impl Strategy<Value = f64> {
        any::<u64>()
            .prop_map(f64::from_bits)
            .prop_filter("finite", |x| x.is_finite())
    }

    proptest! {
        #[test]
        fn finite_floats_round_trip_through_the_cell_codec(
            values in proptest::collection::vec(finite_f64(), 1..8)
        ) {
            let cell = AgentCell::<Floats> {
                state: FloatState { values: values.clone() },
                next_seq: 3,
                pending_calls: BTreeMap::new(),
                unknown_calls: BTreeSet::new(),
                erased: false,
                ..AgentCell::default()
            };
            let decoded = decode_cell::<Floats>(&encode_cell(&cell).unwrap()).unwrap();
            let bits = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
            prop_assert_eq!(bits(&decoded.state.values), bits(&values));
            prop_assert_eq!(decoded.next_seq, 3);
        }
    }

    #[test]
    fn cell_with_tool_calls_round_trips_in_format_5() {
        let cell = AgentCell::<Floats> {
            state: FloatState { values: vec![] },
            next_seq: 9,
            pending_calls: BTreeMap::from([
                (
                    CallId::from("a:2"),
                    PendingCall::Llm(truso_core::LlmRequest::prompt("m", "p", 8)),
                ),
                (
                    CallId::from("a:5"),
                    PendingCall::Tool {
                        request: truso_core::ToolRequest {
                            tool: "refund".into(),
                            args: serde_json::json!({ "amount": 5 }),
                        },
                        retries: 1,
                    },
                ),
            ]),
            unknown_calls: BTreeSet::from([CallId::from("a:7")]),
            erased: false,
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            concat!(
                r#"{"state":{"values":[]},"next_seq":9,"pending_calls":{"#,
                r#""a:2":{"Llm":{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"p"}]}],"max_tokens":8}},"#,
                r#""a:5":{"Tool":{"request":{"tool":"refund","args":{"amount":5}},"retries":1}}},"#,
                r#""unknown_calls":["a:7"],"erased":false}"#,
            )
        );
        assert_eq!(decode_cell::<Floats>(&bytes).unwrap(), cell);
    }

    #[test]
    fn non_finite_float_does_not_decode() {
        let cell = AgentCell::<Floats> {
            state: FloatState {
                values: vec![f64::NAN],
            },
            next_seq: 1,
            pending_calls: BTreeMap::new(),
            unknown_calls: BTreeSet::new(),
            erased: false,
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert_eq!(
            bytes,
            br#"{"state":{"values":[null]},"next_seq":1,"pending_calls":{},"unknown_calls":[],"erased":false}"#
        );
        assert!(decode_cell::<Floats>(&bytes).is_err());
    }

    /// An agent that asks the LLM, calls a tool, or changes its timers and
    /// waits per command, for the property test and the index rows: its
    /// cells hold pending LLM and tool calls (with their retries), unknown
    /// calls, timers and waits. It refuses the tool result `"refuse"`
    /// (decision 030).
    struct Mixer;

    /// A [`Mixer`] command.
    #[derive(Serialize, Deserialize)]
    enum MixCmd {
        /// Asks the LLM.
        Ask,
        /// Calls the tool `t`.
        Use,
        /// Schedules the timer with this id, after this many milliseconds.
        Schedule(String, u64),
        /// Cancels the timer with this id.
        Cancel(String),
        /// Asks a human, with this timeout in milliseconds.
        Open(Option<u64>),
        /// Closes the wait.
        Close(WaitId),
        /// Schedules the timer `x` for 4 999 ms, asks a human for 6 999 ms
        /// and calls the tool.
        All,
    }

    impl Agent for Mixer {
        const TYPE: &'static str = "mixer";
        type State = u64;
        type Command = MixCmd;
        type Event = ();

        fn handle(
            _state: &u64,
            input: truso_core::Input<MixCmd>,
            ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<()> {
            use truso_core::{Decision, Input, ToolOutcome};
            match input {
                Input::Command(MixCmd::Ask) => {
                    ctx.call_llm(truso_core::LlmRequest::prompt("m", "p", 8));
                }
                Input::Command(MixCmd::Use) => {
                    ctx.call_tool("t", &serde_json::json!({}));
                }
                Input::Command(MixCmd::Schedule(id, after)) => {
                    ctx.schedule(&id, Duration::from_millis(after));
                }
                Input::Command(MixCmd::Cancel(id)) => ctx.cancel(&id),
                Input::Command(MixCmd::Open(timeout)) => {
                    ctx.await_human(&(), timeout.map(Duration::from_millis));
                }
                Input::Command(MixCmd::Close(wait)) => ctx.close_wait(&wait),
                Input::Command(MixCmd::All) => {
                    ctx.schedule("x", Duration::from_millis(4_999));
                    ctx.await_human(&(), Some(Duration::from_millis(6_999)));
                    ctx.call_tool("t", &serde_json::json!({}));
                }
                Input::ToolResult(r) if r.outcome == ToolOutcome::Ok("refuse".into()) => {
                    return Decision::Reject("refused".into());
                }
                _ => {}
            }
            Decision::Accept(vec![()])
        }

        fn apply(state: &mut u64, _event: &()) {
            *state += 1;
        }
    }

    /// An answer to a pending tool call, in the property test.
    #[derive(Clone, Copy, Debug)]
    enum Answer {
        /// `tool_result` with a value.
        Result,
        /// `tool_result` with the value the agent refuses.
        Refused,
        /// `tool_failed`.
        Failed,
        /// `tool_unknown`.
        Unknown,
        /// `tool_rejected`.
        Rejected,
        /// `tool_retry`, ordering the next retry.
        Retry,
    }

    /// One operation of the property test.
    #[derive(Clone, Debug)]
    enum Op {
        /// Agent `n` asks the LLM; the step is written to the store.
        Ask(usize),
        /// Agent `n` calls the tool.
        Use(usize),
        /// Agent `n`'s oldest pending LLM call is answered (or it asks, if none).
        Answer(usize),
        /// Agent `n`'s oldest pending tool call gets this answer (or it
        /// calls the tool, if none).
        ToolAnswer(usize, Answer),
        /// Agent `n`'s oldest unknown call gets a late result (`true`) or
        /// failure (or it calls the tool, if none).
        Late(usize, bool),
        /// Agent `n` asks; the node crashes after the commit, before the
        /// store write, and restarts.
        CrashAfterCommit(usize),
        /// Agent `n` schedules the timer [`TIMERS`]`[t]` at the time `now`,
        /// `after` milliseconds later.
        Schedule {
            n: usize,
            t: usize,
            now: i64,
            after: u64,
        },
        /// Agent `n` cancels the timer [`TIMERS`]`[t]`.
        Cancel(usize, usize),
        /// Agent `n` opens a wait with this timeout.
        OpenWait(usize, Option<u64>),
        /// Agent `n` closes its first open wait (or opens one, if none).
        CloseWait(usize),
        /// The node restarts.
        Restart,
    }

    /// The timer ids of the property test.
    const TIMERS: [&str; 3] = ["x", "x/t:y", "50%"];

    fn answer() -> impl Strategy<Value = Answer> {
        prop_oneof![
            Just(Answer::Result),
            Just(Answer::Refused),
            Just(Answer::Failed),
            Just(Answer::Unknown),
            Just(Answer::Rejected),
            Just(Answer::Retry),
        ]
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            3 => (0..5_usize).prop_map(Op::Ask),
            3 => (0..5_usize).prop_map(Op::Use),
            3 => (0..5_usize).prop_map(Op::Answer),
            4 => (0..5_usize, answer()).prop_map(|(a, x)| Op::ToolAnswer(a, x)),
            2 => (0..5_usize, any::<bool>()).prop_map(|(a, ok)| Op::Late(a, ok)),
            1 => (0..5_usize).prop_map(Op::CrashAfterCommit),
            // Few times, some below 0, so that due times repeat and move
            // between values below 0.
            4 => (0..5_usize, 0..TIMERS.len(), prop_oneof![Just(-10_000_i64), Just(1)], 1..4_u64)
                .prop_map(|(n, t, now, after)| Op::Schedule { n, t, now, after }),
            2 => (0..5_usize, 0..TIMERS.len()).prop_map(|(a, t)| Op::Cancel(a, t)),
            2 => (0..5_usize, proptest::option::of(1..4_u64))
                .prop_map(|(a, timeout)| Op::OpenWait(a, timeout)),
            2 => (0..5_usize).prop_map(Op::CloseWait),
            1 => Just(Op::Restart),
        ]
    }

    /// A tool outcome of `kind` for `call`, with `payload` (JSON) and `reason`.
    fn tool_outcome(
        kind: IncomingKind,
        call: &CallId,
        payload: &[u8],
        reason: Option<&str>,
    ) -> Incoming {
        let mut input = incoming(kind, payload, Some(call));
        if !payload.is_empty() {
            input.codec = "json".into();
        }
        input.reason = reason.map(str::to_owned);
        input
    }

    /// The command `cmd` as an input.
    fn mix(cmd: &MixCmd) -> Incoming {
        let payload = serde_json::to_vec(cmd).unwrap();
        incoming(IncomingKind::Command, &payload, None)
    }

    /// The input `op` makes for the cell `cell` (none yet if `None`); `n`
    /// numbers it.
    fn mix_input(op: &Op, cell: Option<&AgentCell<Mixer>>, n: usize) -> Incoming {
        let command = |cmd: &str| incoming(IncomingKind::Command, cmd.as_bytes(), None);
        let id = |t: &usize| TIMERS[*t].to_owned();
        let first_pending = |tool: bool| {
            cell.and_then(|c| {
                c.pending_calls
                    .iter()
                    .find(|(_, call)| matches!(call, PendingCall::Tool { .. }) == tool)
                    .map(|(id, call)| (id.clone(), call.clone()))
            })
        };
        match op {
            Op::Ask(_) | Op::CrashAfterCommit(_) | Op::Restart => command(r#""Ask""#),
            Op::Use(_) => command(r#""Use""#),
            Op::Schedule { t, now, after, .. } => Incoming {
                timestamp: Timestamp::from_millis(*now),
                ..mix(&MixCmd::Schedule(id(t), *after))
            },
            Op::Cancel(_, t) => mix(&MixCmd::Cancel(id(t))),
            Op::OpenWait(_, timeout) => mix(&MixCmd::Open(*timeout)),
            Op::CloseWait(_) => match cell.and_then(|c| c.waits.keys().next()) {
                Some(wait) => mix(&MixCmd::Close(wait.clone())),
                None => mix(&MixCmd::Open(Some(5))),
            },
            Op::Answer(_) => match first_pending(false) {
                Some((call, _)) => incoming(
                    IncomingKind::LlmResult,
                    &llm_answer(&n.to_string()),
                    Some(&call),
                ),
                None => command(r#""Ask""#),
            },
            Op::ToolAnswer(_, answer) => {
                let Some((call, PendingCall::Tool { retries, .. })) = first_pending(true) else {
                    return command(r#""Use""#);
                };
                let value = n.to_string();
                match answer {
                    Answer::Result => {
                        tool_outcome(IncomingKind::ToolResult, &call, value.as_bytes(), None)
                    }
                    Answer::Refused => {
                        tool_outcome(IncomingKind::ToolResult, &call, br#""refuse""#, None)
                    }
                    Answer::Failed => {
                        tool_outcome(IncomingKind::ToolFailed, &call, b"", Some("down"))
                    }
                    Answer::Unknown => {
                        tool_outcome(IncomingKind::ToolUnknown, &call, b"", Some("timed out"))
                    }
                    Answer::Rejected => {
                        tool_outcome(IncomingKind::ToolRejected, &call, b"", Some("no"))
                    }
                    Answer::Retry => tool_outcome(
                        IncomingKind::ToolRetry {
                            ordinal: Some(retries + 1),
                        },
                        &call,
                        b"",
                        None,
                    ),
                }
            }
            Op::Late(_, ok) => {
                let Some(call) = cell.and_then(|c| c.unknown_calls.iter().next().cloned()) else {
                    return command(r#""Use""#);
                };
                if *ok {
                    tool_outcome(
                        IncomingKind::ToolResult,
                        &call,
                        n.to_string().as_bytes(),
                        None,
                    )
                } else {
                    tool_outcome(IncomingKind::ToolFailed, &call, b"", Some("late"))
                }
            }
        }
    }

    /// The agent `op` steps; `None` for a restart.
    fn op_agent(op: &Op) -> Option<String> {
        match op {
            Op::Ask(a)
            | Op::Use(a)
            | Op::Answer(a)
            | Op::ToolAnswer(a, _)
            | Op::Late(a, _)
            | Op::CrashAfterCommit(a)
            | Op::Schedule { n: a, .. }
            | Op::Cancel(a, _)
            | Op::OpenWait(a, _)
            | Op::CloseWait(a) => Some(format!("e{a}")),
            Op::Restart => None,
        }
    }

    proptest! {
        #[test]
        fn index_rows_always_match_the_cells(ops in proptest::collection::vec(op(), 0..60)) {
            let mut sim = Sim::<Mixer>::new();
            for (n, op) in ops.into_iter().enumerate() {
                if let Some(agent) = op_agent(&op) {
                    let input = mix_input(&op, sim.cells.get(&AgentId::from(agent.as_str())), n);
                    let crash = matches!(op, Op::CrashAfterCommit(_));
                    sim.step(&agent, input, !crash);
                    if crash {
                        sim.restart();
                    }
                } else {
                    sim.restart();
                }
                assert_index_matches_cells::<Mixer>(&sim.disk);
            }
        }

        #[test]
        fn store_equals_full_replay(ops in proptest::collection::vec(op(), 0..60)) {
            let mut sim = Sim::<Mixer>::new();
            for (n, op) in ops.into_iter().enumerate() {
                let Some(agent) = op_agent(&op) else {
                    let (replayed, wiped) = sim.restart();
                    prop_assert_eq!((replayed, wiped), (0, false));
                    continue;
                };
                let input = mix_input(&op, sim.cells.get(&AgentId::from(agent.as_str())), n);
                let crash = matches!(op, Op::CrashAfterCommit(_));
                sim.step(&agent, input, !crash);
                if crash {
                    sim.restart();
                }
            }
            sim.restart();
            let full = fold::<Mixer>(sim.journal.iter().map(|(_, e)| e.clone())).unwrap();
            prop_assert_eq!(&sim.cells, &full.cells);
            prop_assert_eq!(sim.index(), sim.expected_index());
        }
    }

    #[test]
    fn property_test_operations_reach_every_tool_record_kind() {
        // The operations above do produce the tool records the property
        // test is meant to cover, and the cell shapes they fold into.
        use truso_core::Kind;
        let mut sim = Sim::<Mixer>::new();
        let script = [
            Op::Use(0),
            Op::ToolAnswer(0, Answer::Retry),
            Op::ToolAnswer(0, Answer::Unknown),
            Op::Late(0, true),
            Op::Use(0),
            Op::ToolAnswer(0, Answer::Refused),
            Op::Use(0),
            Op::ToolAnswer(0, Answer::Failed),
            Op::Use(0),
            Op::ToolAnswer(0, Answer::Rejected),
            Op::Use(0),
            Op::ToolAnswer(0, Answer::Result),
            Op::Use(0),
            Op::ToolAnswer(0, Answer::Unknown),
            Op::Use(0),
            Op::ToolAnswer(0, Answer::Retry),
        ];
        for (n, op) in script.iter().enumerate() {
            let input = mix_input(op, sim.cells.get(&AgentId::from("e0")), n);
            sim.step("e0", input, true);
        }
        let kinds: BTreeSet<Kind> = sim.journal.iter().map(|(_, e)| e.kind()).collect();
        for kind in [
            Kind::ToolIntent,
            Kind::ToolResult,
            Kind::ToolFailed,
            Kind::ToolUnknown,
            Kind::ToolRejected,
            Kind::ToolRetry,
            Kind::LateResult,
        ] {
            assert!(kinds.contains(&kind), "{kind:?} in {kinds:?}");
        }
        // A pending tool call with a retry, and an unknown call, stored in
        // format 2 and restored as a full replay folds them.
        let cell = &sim.cells[&AgentId::from("e0")];
        assert!(
            cell.pending_calls
                .values()
                .any(|c| matches!(c, PendingCall::Tool { retries: 1, .. })),
            "{cell:?}"
        );
        assert_eq!(cell.unknown_calls.len(), 1, "{cell:?}");
        let live = sim.cells.clone();
        assert_eq!(sim.restart(), (0, false));
        assert_eq!(sim.cells, live);
    }

    // ---- Dirty agents and the watermark ------------------------------------

    #[test]
    fn format_4_store_is_wiped() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        let live = sim.cells.clone();
        sim.disk.put(KEY_FORMAT, &4_u32.to_be_bytes());
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("a format-4 store is wiped");
        assert!(reason.starts_with("format"), "{reason}");
        assert!(!restored.has_cells);
        assert!(restored.dirty.is_empty());
        assert_eq!(restored.from, 0);
        // Rebuilt from the journal, in the current format, its dirty agents
        // with it (checked by `restart`).
        assert_eq!(sim.restart(), (sim.journal.len(), false));
        assert_eq!(sim.cells, live);
        assert_eq!(
            sim.disk.get(KEY_FORMAT).unwrap().unwrap(),
            FORMAT.to_be_bytes()
        );
    }

    #[test]
    fn dirty_entry_encodes_offset_then_count_big_endian() {
        let dirty = Dirty {
            offset: 0x0102_0304_0506_0708,
            count: 0x0a0b_0c0d,
        };
        assert_eq!(
            encode_dirty(dirty),
            [1, 2, 3, 4, 5, 6, 7, 8, 0x0a, 0x0b, 0x0c, 0x0d]
        );
        assert_eq!(decode_dirty(&encode_dirty(dirty)), Some(dirty));
        assert_eq!(decode_dirty(&[0; 11]), None);
        assert_eq!(decode_dirty(&[0; 13]), None);
    }

    #[test]
    fn commit_writes_dirty_entries_and_deletes_covered_ones() {
        let (a, b) = (AgentId::from("a"), AgentId::from("b"));
        let out = step(&a, &AgentCell::<Counter>::default(), add(1));
        let mut cell = AgentCell::<Counter>::default();
        for env in &out.journal {
            apply_journal(&mut cell, env).unwrap();
        }
        let refs: Vec<&Envelope> = out.journal.iter().collect();
        let offsets: Vec<i64> = (20..20 + refs.len() as i64).collect();
        let a_dirty = Dirty {
            offset: 20,
            count: refs.len() as u32,
        };
        let ops = commit_ops::<Counter>(
            "t",
            [(&a, None, &cell)],
            &refs,
            &offsets,
            &[],
            &[],
            SnapshotEntries {
                dirty: &[(&a, a_dirty)],
                covered: &[&b],
                watermark: Some(7),
            },
        )
        .unwrap()
        .ops;
        assert!(
            ops.contains(&put(dirty_key("a"), encode_dirty(a_dirty))),
            "{ops:?}"
        );
        assert!(
            ops.contains(&WriteOp::Delete {
                key: dirty_key("b")
            }),
            "{ops:?}"
        );
        assert!(
            ops.contains(&put(KEY_WATERMARK, 7_i64.to_be_bytes())),
            "{ops:?}"
        );
        // Written, the store holds a's entry and none for b.
        let disk = Shared::default();
        let mut store = disk.open();
        store.restore(0, 0, &HashSet::new()).unwrap();
        disk.put(
            &dirty_key("b"),
            &encode_dirty(Dirty {
                offset: 1,
                count: 1,
            }),
        );
        store.write(ops).unwrap();
        assert_eq!(
            disk.get(&dirty_key("a")).unwrap(),
            Some(encode_dirty(a_dirty).to_vec())
        );
        assert_eq!(disk.get(&dirty_key("b")).unwrap(), None);
    }

    #[test]
    fn commit_without_journal_still_writes_covered_and_watermark() {
        let a = AgentId::from("a");
        let ops = commit_ops::<Counter>(
            "t",
            [],
            &[],
            &[],
            &[],
            &[],
            SnapshotEntries {
                covered: &[&a],
                watermark: Some(42),
                ..SnapshotEntries::default()
            },
        )
        .unwrap()
        .ops;
        assert_eq!(
            ops,
            [
                WriteOp::Delete {
                    key: dirty_key("a")
                },
                put(KEY_WATERMARK, 42_i64.to_be_bytes()),
            ]
        );
        // Without a watermark, only the deletes.
        let ops = commit_ops::<Counter>(
            "t",
            [],
            &[],
            &[],
            &[],
            &[],
            SnapshotEntries {
                covered: &[&a],
                ..SnapshotEntries::default()
            },
        )
        .unwrap()
        .ops;
        assert_eq!(
            ops,
            [WriteOp::Delete {
                key: dirty_key("a")
            }]
        );
    }

    #[test]
    fn dirty_entries_and_watermark_are_restored() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        sim.step("b", add(2), true);
        sim.step("a", add(3), true);
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.dirty, sim.expected_dirty());
        assert_eq!(restored.watermark, None, "none written yet");
        // A watermark written by a later commit is restored with them.
        let ops = commit_ops::<Counter>(
            "t",
            [],
            &[],
            &[],
            &[],
            &[],
            SnapshotEntries {
                watermark: Some(3),
                ..SnapshotEntries::default()
            },
        )
        .unwrap()
        .ops;
        sim.store.write(ops).unwrap();
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.dirty, sim.expected_dirty());
        assert_eq!(restored.watermark, Some(3));
    }

    #[test]
    fn undecodable_dirty_entry_wipes_the_store() {
        for (key, value) in [
            (dirty_key("a"), &[0_u8; 11][..]),
            (dirty_key("a"), &[0_u8; 13][..]),
            (KEY_WATERMARK.to_vec(), &[0_u8; 7][..]),
        ] {
            let mut sim = Sim::<Counter>::new();
            sim.step("a", add(1), true);
            let live = sim.cells.clone();
            sim.disk.put(&key, value);
            let restored = sim
                .disk
                .open()
                .restore(0, sim.next_offset, &HashSet::new())
                .unwrap();
            let reason = restored.wiped.expect("the store is wiped");
            assert!(reason.contains("does not decode"), "{reason}");
            assert!(!restored.has_cells && restored.dirty.is_empty());
            assert_eq!(restored.watermark, None);
            assert_eq!(sim.disk.get(&key).unwrap(), None);
            // Rebuilt from the journal.
            assert_eq!(sim.restart(), (sim.journal.len(), false));
            assert_eq!(sim.cells, live);
        }
    }

    #[test]
    fn catch_up_marks_folded_agents_dirty_with_first_offset_and_count() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), false);
        sim.step("b", add(2), false);
        sim.step("a", add(3), false);
        sim.store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        // Agent c was dirty before the tail; its entry is not rewritten.
        let c = AgentId::from("c");
        let mut dirty = HashMap::from([(
            c.clone(),
            Dirty {
                offset: 0,
                count: 4,
            },
        )]);
        sim.disk.batches.lock().unwrap().clear();
        sim.store
            .catch_up(
                &mut cache::<Counter>(),
                Duration::ZERO,
                &sim.journal,
                &HashSet::new(),
                &HashMap::new(),
                &HashMap::new(),
                &mut dirty,
            )
            .unwrap();
        let mut expected = sim.expected_dirty();
        let first_of = |agent: &str| {
            sim.journal
                .iter()
                .find(|(_, e)| e.agent_id == agent)
                .unwrap()
                .0
        };
        let count_of = |agent: &str| {
            sim.journal
                .iter()
                .filter(|(_, e)| e.agent_id == agent)
                .count()
        };
        assert_eq!(
            expected[&AgentId::from("a")],
            Dirty {
                offset: first_of("a"),
                count: count_of("a") as u32
            }
        );
        assert_eq!(
            expected[&AgentId::from("b")],
            Dirty {
                offset: first_of("b"),
                count: count_of("b") as u32
            }
        );
        expected.insert(
            c.clone(),
            Dirty {
                offset: 0,
                count: 4,
            },
        );
        assert_eq!(dirty, expected);
        // The folded agents' entries are written in the catch-up's batch.
        let batches = sim.disk.batches.lock().unwrap();
        assert_eq!(batches.len(), 1);
        let dirty_keys: Vec<&[u8]> = batches[0]
            .iter()
            .map(|op| op.key())
            .filter(|k| k.starts_with(b"d/"))
            .collect();
        assert_eq!(dirty_keys, [&b"d/a"[..], b"d/b"]);
        drop(batches);
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        expected.remove(&c);
        assert_eq!(restored.dirty, expected);
    }

    #[test]
    fn catch_up_skips_covered_records_but_applies_their_offset() {
        let a = AgentId::from("a");
        let record = |seq: u64| Envelope {
            agent_id: "a".into(),
            seq,
            kind: truso_core::Kind::InputReceived as i32,
            payload: b"{}".to_vec(),
            payload_codec: "json".into(),
            ..Default::default()
        };
        let tail = vec![(10, record(0)), (11, record(1)), (12, record(2))];
        // The cell as a snapshot covering a's records below seq 2 gives it.
        let snapshot = AgentCell::<Counter> {
            next_seq: 2,
            ..AgentCell::default()
        };
        let covered = HashMap::from([(a.clone(), 2_u64)]);

        let disk = Shared::default();
        let mut store = disk.open();
        store.restore(0, 13, &HashSet::new()).unwrap();
        let mut cells = cache();
        cells.loaded(a.clone(), snapshot.clone(), 1, Duration::ZERO);
        let mut dirty = HashMap::new();
        store
            .catch_up(
                &mut cells,
                Duration::ZERO,
                &tail,
                &HashSet::new(),
                &HashMap::new(),
                &covered,
                &mut dirty,
            )
            .unwrap();
        assert_eq!(cells[&a].next_seq, 3, "only a/2 folded");
        let index = disk.scan_prefix(b"i/").unwrap();
        assert_eq!(index, [(index_key("a", 2), 12_i64.to_be_bytes().to_vec())]);
        assert_eq!(
            disk.get(KEY_APPLIED).unwrap(),
            Some(13_i64.to_be_bytes().to_vec())
        );
        assert_eq!(
            dirty,
            HashMap::from([(
                a.clone(),
                Dirty {
                    offset: 12,
                    count: 1
                }
            )])
        );

        // With only the covered records in the tail: nothing folded, but the
        // store has applied them.
        let disk = Shared::default();
        let mut store = disk.open();
        store.restore(0, 13, &HashSet::new()).unwrap();
        let mut cells = cache();
        cells.loaded(a.clone(), snapshot.clone(), 1, Duration::ZERO);
        let mut dirty = HashMap::new();
        disk.batches.lock().unwrap().clear();
        store
            .catch_up(
                &mut cells,
                Duration::ZERO,
                &tail[..2],
                &HashSet::new(),
                &HashMap::new(),
                &covered,
                &mut dirty,
            )
            .unwrap();
        assert_eq!(cells[&a], snapshot);
        assert!(dirty.is_empty(), "{dirty:?}");
        assert!(disk.scan_prefix(b"i/").unwrap().is_empty());
        assert_eq!(
            disk.get(KEY_APPLIED).unwrap(),
            Some(12_i64.to_be_bytes().to_vec())
        );
        let last: LastApplied =
            serde_json::from_slice(&disk.get(KEY_LAST).unwrap().unwrap()).unwrap();
        assert_eq!(
            last,
            LastApplied {
                offset: 11,
                agent_id: "a".into(),
                seq: 1
            }
        );
        let keys: Vec<Vec<u8>> = disk.batches.lock().unwrap()[0]
            .iter()
            .map(|op| op.key().to_vec())
            .collect();
        assert_eq!(
            keys,
            [KEY_APPLIED.to_vec(), KEY_LAST.to_vec()],
            "no cell, index or dirty entry"
        );
    }

    #[test]
    fn tracker_is_exact_after_a_restart_with_an_intact_store() {
        let agents = ["a", "b", "c"].map(AgentId::from);
        let dirty_of = |tracker: &Tracker| agents.clone().map(|a| tracker.dirty(&a));
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        sim.step("b", add(2), true);
        sim.step("a", add(3), true);
        let live = dirty_of(&sim.tracker);
        assert_eq!(live[0], sim.expected_dirty().get(&agents[0]).copied());
        // `restart` checks the restored dirty agents against the commits,
        // strictly: offsets, counts and no other agent.
        assert_eq!(sim.restart(), (0, false));
        assert_eq!(dirty_of(&sim.tracker), live);
        // A crash between a commit and its store write: the catch-up counts
        // the records the store missed, of a dirty agent and of a new one.
        sim.step("a", add(4), false);
        sim.step("c", add(5), false);
        let live = dirty_of(&sim.tracker);
        assert!(live[2].is_some());
        let (replayed, wiped) = sim.restart();
        assert!(replayed > 0 && !wiped, "{replayed} {wiped}");
        assert_eq!(dirty_of(&sim.tracker), live);
        // Nothing lost or counted twice across another restart.
        assert_eq!(sim.restart(), (0, false));
        assert_eq!(dirty_of(&sim.tracker), live);
    }

    // ---- Key loss ----------------------------------------------------------

    const KEY_ID: &str = "0123456789abcdef";

    /// A sim whose agents `a` and `b` each took a step, nothing written to
    /// the store, then caught up as a fresh node without `a`'s key does:
    /// `a` folded opaque. Returns the sim.
    fn opaque_a() -> Sim<Counter> {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), false);
        sim.step("b", add(2), false);
        sim.store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let a = AgentId::from("a");
        let opaque = HashSet::from([a.clone()]);
        let key_ids = HashMap::from([(a, KEY_ID.to_owned())]);
        sim.store
            .catch_up(
                &mut cache::<Counter>(),
                Duration::ZERO,
                &sim.journal,
                &opaque,
                &key_ids,
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap();
        sim
    }

    #[test]
    fn opaque_fold_marks_the_agent_hollow_and_restore_reports_it() {
        let mut sim = opaque_a();
        assert_eq!(sim.disk.get(b"q/a").unwrap().as_deref(), Some(&b""[..]));
        assert_eq!(sim.disk.get(b"q/b").unwrap(), None);
        // Still without the key: the store is trusted, `a` reported hollow.
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.hollow, HashSet::from([AgentId::from("a")]));
        assert_eq!(restored.from, sim.next_offset - 1, "all applied");
        assert_eq!(restored.key_ids[&AgentId::from("a")], KEY_ID);
    }

    #[test]
    fn hollow_agent_whose_key_is_back_wipes_the_store() {
        let mut sim = opaque_a();
        // Another agent's key changes nothing.
        let present = HashSet::from(["b".to_owned()]);
        let restored = sim.store.restore(0, sim.next_offset, &present).unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        // The hollow agent's key is back: wiped, to replay in full.
        let present = HashSet::from(["a".to_owned(), "b".to_owned()]);
        let restored = sim.store.restore(0, sim.next_offset, &present).unwrap();
        assert_eq!(
            restored.wiped.as_deref(),
            Some("key of quarantined agent a is present again")
        );
        assert!(!restored.has_cells && restored.hollow.is_empty());
        assert_eq!(restored.from, 0);
        assert_eq!(sim.disk.get(b"q/a").unwrap(), None);
    }

    #[test]
    fn erased_agent_is_not_hollow_after_catch_up() {
        let mut sim = opaque_a();
        assert!(sim.disk.get(b"q/a").unwrap().is_some());
        // The erase is folded by a later catch-up, `a` still opaque.
        let before = sim.journal.len();
        sim.step(
            "a",
            incoming(IncomingKind::Erase { allowed: true }, b"", None),
            false,
        );
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        let a = AgentId::from("a");
        let opaque = HashSet::from([a.clone()]);
        let key_ids = HashMap::from([(a.clone(), KEY_ID.to_owned())]);
        sim.store
            .catch_up(
                &mut cache::<Counter>(),
                Duration::ZERO,
                &sim.journal[before..],
                &opaque,
                &key_ids,
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap();
        assert!(sim.store.cells::<Counter>()[&a].erased);
        let restored = sim
            .store
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        assert!(restored.hollow.is_empty(), "{:?}", restored.hollow);
        assert!(restored.key_ids.is_empty(), "{:?}", restored.key_ids);
        assert_eq!(sim.disk.get(b"q/a").unwrap(), None);
        // And its key being present (it is not) would not wipe the store.
        let present = HashSet::from(["a".to_owned()]);
        let restored = sim.store.restore(0, sim.next_offset, &present).unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
    }

    // ---- Cells of an older schema version ----------------------------------

    #[test]
    fn format_5_and_6_stores_are_wiped() {
        for format in [5_u32, 6] {
            let mut sim = Sim::<Counter>::new();
            sim.step("a", add(1), true);
            let live = sim.cells.clone();
            sim.disk.put(KEY_FORMAT, &format.to_be_bytes());
            let restored = sim
                .disk
                .open()
                .restore(0, sim.next_offset, &HashSet::new())
                .unwrap();
            let reason = restored.wiped.expect("an older store is wiped");
            assert!(reason.starts_with("format"), "{reason}");
            assert!(!restored.has_cells);
            assert!(restored.dirty.is_empty());
            assert_eq!(restored.from, 0);
            assert_eq!(sim.restart(), (sim.journal.len(), false));
            assert_eq!(sim.cells, live);
            assert_eq!(
                sim.disk.get(KEY_FORMAT).unwrap().unwrap(),
                FORMAT.to_be_bytes()
            );
        }
    }

    /// A conversation with every field set: a view, two turns, the
    /// last input tokens, an outstanding call and a compaction.
    fn busy_conversation() -> truso_core::Conversation {
        use truso_core::{
            Compaction, ContextView, Conversation, ConversationCall, ConverseRequest, DeferredCall,
            Message, Turn,
        };
        Conversation {
            view: Some(ContextView {
                version: 2,
                generator: "rolling".into(),
                covers_up_to: 4,
                summary: "earlier".into(),
            }),
            turns: vec![
                Turn {
                    seq: 6,
                    message: Message::user("hi"),
                },
                Turn {
                    seq: 8,
                    message: Message::user("again"),
                },
            ],
            last_input_tokens: 1234,
            call: Some(ConversationCall {
                call_id: CallId::from("a:7"),
                upto_seq: 6,
            }),
            compacting: Some(Compaction {
                summary_call: CallId::from("a:10"),
                cut_seq: 6,
                generator: "rolling".into(),
                deferred: Some(DeferredCall {
                    call_id: CallId::from("a:9"),
                    upto_seq: 8,
                    request: ConverseRequest {
                        model: "m".into(),
                        system: Some("Be brief.".into()),
                        tools: vec![],
                        max_tokens: 64,
                        params: serde_json::Map::new(),
                    },
                }),
            }),
        }
    }

    #[test]
    fn cell_with_a_conversation_round_trips() {
        let cell = AgentCell::<Counter> {
            state: counter::State { value: 3 },
            next_seq: 11,
            conversation: busy_conversation(),
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert!(
            String::from_utf8(bytes.clone())
                .unwrap()
                .contains("conversation")
        );
        assert_eq!(decode_cell::<Counter>(&bytes).unwrap(), cell);
        assert_eq!(
            decode_cell_at::<Counter>(&bytes, Counter::SCHEMA_VERSION)
                .unwrap()
                .unwrap(),
            cell
        );
    }

    #[test]
    fn cell_without_a_conversation_encodes_as_before() {
        let cell = AgentCell::<Counter> {
            state: counter::State { value: 3 },
            next_seq: 11,
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert!(
            !String::from_utf8(bytes.clone())
                .unwrap()
                .contains("conversation")
        );
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            r#"{"state":{"value":3},"next_seq":11,"pending_calls":{},"unknown_calls":[],"erased":false}"#
        );
        assert_eq!(decode_cell::<Counter>(&bytes).unwrap(), cell);
    }

    #[test]
    fn decode_cell_at_migrates_only_the_state() {
        use crate::test_support::{V1, V1State, V2, V2State};
        let llm = CallId::from("a:3");
        let unknown = CallId::from("a:5");
        let cell = AgentCell::<V1> {
            state: V1State { value: 5 },
            next_seq: 9,
            pending_calls: BTreeMap::from([(
                llm.clone(),
                PendingCall::Llm(truso_core::LlmRequest::prompt("m", "p", 8)),
            )]),
            unknown_calls: BTreeSet::from([unknown.clone()]),
            erased: false,
            conversation: busy_conversation(),
            timers: BTreeMap::new(),
            waits: BTreeMap::new(),
            next_wait: 1,
            asks: BTreeMap::new(),
            seen: BTreeMap::new(),
        };
        let bytes = encode_cell(&cell).unwrap();
        let migrated = decode_cell_at::<V2>(&bytes, 1)
            .unwrap()
            .unwrap_or_else(|why| panic!("not migrated: {}", why.as_str()));
        assert_eq!(migrated.state, V2State { total: 5 });
        assert_eq!(migrated.next_seq, 9);
        assert_eq!(migrated.pending_calls, cell.pending_calls);
        assert_eq!(migrated.unknown_calls, BTreeSet::from([unknown]));
        assert!(!migrated.erased);
        assert_eq!(migrated.conversation, cell.conversation);
        // Without a migration, the cell is not migrated.
        let refused = decode_cell_at::<crate::test_support::V2NoMigration>(&bytes, 1).unwrap();
        assert!(matches!(refused, Err(truso_core::NotMigrated::NoMigration)));
    }

    #[test]
    fn format_7_store_is_wiped() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        let live = sim.cells.clone();
        sim.disk.put(KEY_FORMAT, &7_u32.to_be_bytes());
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("a format 7 store is wiped");
        assert!(reason.starts_with("format"), "{reason}");
        assert!(!restored.has_cells);
        assert_eq!(sim.restart(), (sim.journal.len(), false));
        assert_eq!(sim.cells, live);
        assert_eq!(
            sim.disk.get(KEY_FORMAT).unwrap().unwrap(),
            FORMAT.to_be_bytes()
        );
    }

    #[test]
    fn format_8_store_is_wiped() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        let live = sim.cells.clone();
        sim.disk.put(KEY_FORMAT, &8_u32.to_be_bytes());
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("a format 8 store is wiped");
        assert!(reason.starts_with("format"), "{reason}");
        assert!(!restored.has_cells);
        assert_eq!(sim.restart(), (sim.journal.len(), false));
        assert_eq!(sim.cells, live);
        assert_eq!(
            sim.disk.get(KEY_FORMAT).unwrap().unwrap(),
            FORMAT.to_be_bytes()
        );
    }

    /// The cell of [`cell_without_timers_encodes_as_before`], as format 7
    /// encoded it.
    const FORMAT_7_CELL: &str = r#"{"state":{"value":3},"next_seq":11,"pending_calls":{"a:10":{"Regenerate":{"cut_seq":4,"generator":"other"}}},"unknown_calls":["a:5"],"erased":false,"conversation":{"view":{"version":2,"generator":"rolling","covers_up_to":4,"summary":"earlier"},"turns":[{"seq":6,"message":{"role":"user","content":[{"type":"text","text":"hi"}]}},{"seq":8,"message":{"role":"user","content":[{"type":"text","text":"again"}]}}],"last_input_tokens":1234,"call":{"call_id":"a:7","upto_seq":6},"compacting":{"summary_call":"a:10","cut_seq":6,"generator":"rolling","deferred":{"call_id":"a:9","upto_seq":8,"request":{"model":"m","system":"Be brief.","max_tokens":64}}}}}"#;

    #[test]
    fn cell_without_timers_encodes_as_before() {
        let cell = AgentCell::<Counter> {
            state: counter::State { value: 3 },
            next_seq: 11,
            pending_calls: BTreeMap::from([(
                CallId::from("a:10"),
                PendingCall::Regenerate(truso_core::Regeneration {
                    cut_seq: 4,
                    generator: "other".into(),
                }),
            )]),
            unknown_calls: BTreeSet::from([CallId::from("a:5")]),
            conversation: busy_conversation(),
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert_eq!(std::str::from_utf8(&bytes).unwrap(), FORMAT_7_CELL);
        assert_eq!(
            decode_cell::<Counter>(FORMAT_7_CELL.as_bytes()).unwrap(),
            cell
        );
    }

    #[test]
    fn format_is_10_and_a_format_9_store_is_wiped() {
        assert_eq!(FORMAT, 10);
        let mut sim = Sim::<Mixer>::new();
        sim.step("a", mix(&MixCmd::All), true);
        let live = sim.cells.clone();
        // The store as format 9 wrote it: no index rows.
        sim.disk.put(KEY_FORMAT, &9_u32.to_be_bytes());
        for (key, _) in index_rows(&sim.disk) {
            sim.disk.delete(&key);
        }
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("a format 9 store is wiped");
        assert!(reason.starts_with("format"), "{reason}");
        assert!(!restored.has_cells);
        assert_eq!(restored.from, 0);
        // Rebuilt from the journal, with its index rows.
        assert_eq!(sim.restart(), (sim.journal.len(), false));
        assert_eq!(sim.cells, live);
        assert_eq!(
            sim.disk.get(KEY_FORMAT).unwrap().unwrap(),
            FORMAT.to_be_bytes()
        );
        assert_eq!(index_rows(&sim.disk).len(), 3);
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn asks_and_seen_round_trip() {
        let cell = AgentCell::<Counter> {
            state: counter::State { value: 3 },
            next_seq: 11,
            timers: BTreeMap::from([
                (
                    "remind".to_owned(),
                    truso_core::Timestamp::from_millis(1_000),
                ),
                ("x".to_owned(), truso_core::Timestamp::from_millis(-5)),
            ]),
            waits: BTreeMap::from([
                (
                    truso_core::WaitId("a:w1".into()),
                    Some(truso_core::Timestamp::from_millis(2_000)),
                ),
                (truso_core::WaitId("a:w3".into()), None),
            ]),
            next_wait: 4,
            asks: BTreeMap::from([(
                truso_core::WaitId("a:w1".into()),
                truso_core::AgentRef {
                    agent_type: "ledger".into(),
                    id: "l-1".into(),
                },
            )]),
            seen: BTreeMap::from([
                ("cmd-1".to_owned(), truso_core::Timestamp::from_millis(500)),
                ("cmd-2".to_owned(), truso_core::Timestamp::from_millis(-1)),
            ]),
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert_eq!(decode_cell::<Counter>(&bytes).unwrap(), cell);
        assert_eq!(
            decode_cell_at::<Counter>(&bytes, Counter::SCHEMA_VERSION)
                .unwrap()
                .unwrap(),
            cell
        );
        // The counter alone is kept too.
        let counted = AgentCell::<Counter> {
            next_wait: 2,
            ..AgentCell::default()
        };
        let bytes = encode_cell(&counted).unwrap();
        assert!(
            std::str::from_utf8(&bytes)
                .unwrap()
                .contains(r#""next_wait":2"#)
        );
        assert_eq!(decode_cell::<Counter>(&bytes).unwrap(), counted);
        // A migrated cell keeps them as well.
        use crate::test_support::{V1, V1State, V2};
        let old = AgentCell::<V1> {
            state: V1State { value: 5 },
            timers: cell.timers.clone(),
            waits: cell.waits.clone(),
            next_wait: 4,
            asks: cell.asks.clone(),
            seen: cell.seen.clone(),
            ..AgentCell::default()
        };
        let migrated = decode_cell_at::<V2>(&encode_cell(&old).unwrap(), 1)
            .unwrap()
            .unwrap_or_else(|why| panic!("not migrated: {}", why.as_str()));
        assert_eq!(
            (migrated.timers, migrated.waits, migrated.next_wait),
            (cell.timers, cell.waits, 4)
        );
        assert_eq!((migrated.asks, migrated.seen), (cell.asks, cell.seen));
    }

    /// The cell of [`cell_without_asks_or_ids_encodes_as_before`], as format
    /// 8 encoded it.
    const FORMAT_8_CELL: &str = r#"{"state":{"value":3},"next_seq":11,"pending_calls":{},"unknown_calls":[],"erased":false,"timers":{"remind":1000},"waits":{"a:w1":2000,"a:w3":null},"next_wait":4}"#;

    #[test]
    fn cell_without_asks_or_ids_encodes_as_before() {
        let cell = AgentCell::<Counter> {
            state: counter::State { value: 3 },
            next_seq: 11,
            timers: BTreeMap::from([("remind".to_owned(), Timestamp::from_millis(1_000))]),
            waits: BTreeMap::from([
                (WaitId("a:w1".into()), Some(Timestamp::from_millis(2_000))),
                (WaitId("a:w3".into()), None),
            ]),
            next_wait: 4,
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert_eq!(std::str::from_utf8(&bytes).unwrap(), FORMAT_8_CELL);
        assert_eq!(
            decode_cell::<Counter>(FORMAT_8_CELL.as_bytes()).unwrap(),
            cell
        );
    }

    #[test]
    fn pending_regeneration_round_trips() {
        let regeneration = truso_core::Regeneration {
            cut_seq: 4,
            generator: "other".into(),
        };
        let cell = AgentCell::<Counter> {
            state: counter::State { value: 3 },
            next_seq: 11,
            pending_calls: BTreeMap::from([(
                CallId::from("a:10"),
                PendingCall::Regenerate(regeneration),
            )]),
            conversation: busy_conversation(),
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert_eq!(decode_cell::<Counter>(&bytes).unwrap(), cell);
    }

    /// An agent whose state holds a `u128`, which `serde_json::Value`
    /// cannot hold.
    struct Wide;

    #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
    struct WideState {
        n: u128,
    }

    impl Agent for Wide {
        const TYPE: &'static str = "wide";
        const SCHEMA_VERSION: u32 = 2;
        type State = WideState;
        type Command = ();
        type Event = ();

        fn handle(
            _state: &WideState,
            _input: truso_core::Input<()>,
            _ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<()> {
            truso_core::Decision::Reject("not used".into())
        }

        fn apply(_state: &mut WideState, _event: &()) {}
    }

    #[test]
    fn decode_cell_at_the_current_version_takes_no_value_route() {
        let cell = AgentCell::<Wide> {
            state: WideState { n: u128::MAX },
            next_seq: 4,
            ..AgentCell::default()
        };
        let bytes = encode_cell(&cell).unwrap();
        assert!(
            serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .and_then(|v| serde_json::from_value::<StoredCell<WideState>>(v).ok())
                .is_none(),
            "the state survives a Value round trip: the test proves nothing"
        );
        let decoded = decode_cell_at::<Wide>(&bytes, Wide::SCHEMA_VERSION)
            .unwrap()
            .unwrap_or_else(|why| panic!("not decoded: {}", why.as_str()));
        assert_eq!(decoded, cell);
    }

    // ---- Index rows --------------------------------------------------------

    /// The `t/` and `p/` rows `disk` holds.
    fn index_rows(disk: &Shared) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut rows = disk.scan_prefix(b"t/").unwrap();
        rows.extend(disk.scan_prefix(b"p/").unwrap());
        rows.into_iter().collect()
    }

    /// Checks that the `t/` and `p/` rows of `disk` are exactly those its
    /// cells imply, keys and values.
    fn assert_index_matches_cells<A: Agent>(disk: &Shared) {
        let cells = disk.scan_prefix(b"c/").unwrap();
        assert_eq!(index_rows(disk), implied_index::<A>(cells));
    }

    /// The operations on `t/` and `p/` rows of the last batch written.
    fn last_index_ops(disk: &Shared) -> Vec<WriteOp> {
        let batches = disk.batches.lock().unwrap();
        let last = batches.last().expect("a batch written");
        last.iter()
            .filter(|op| op.key().starts_with(b"t/") || op.key().starts_with(b"p/"))
            .cloned()
            .collect()
    }

    fn delete(key: &str) -> WriteOp {
        WriteOp::Delete {
            key: key.as_bytes().to_vec(),
        }
    }

    /// A cell holding the timers `timers`, ids and due times.
    fn cell_with_timers(timers: &[(&str, i64)]) -> AgentCell<Counter> {
        AgentCell {
            timers: timers
                .iter()
                .map(|(id, due)| ((*id).to_owned(), Timestamp::from_millis(*due)))
                .collect(),
            ..AgentCell::default()
        }
    }

    /// A store seeded with `cells`.
    fn seeded_with(cells: &[(&str, AgentCell<Counter>)]) -> Shared {
        let disk = Shared::default();
        let mut store = disk.open();
        store.restore(0, 0, &HashSet::new()).unwrap();
        let cells = cells
            .iter()
            .map(|(agent, cell)| (AgentId::from(*agent), cell.clone()))
            .collect();
        store.seed(&cells, &HashSet::new(), None).unwrap();
        disk
    }

    #[test]
    fn commit_writes_timer_and_pending_rows_in_the_cells_batch() {
        let mut sim = Sim::<Mixer>::new();
        let before = sim.disk.batches.lock().unwrap().len();
        sim.step("a", mix(&MixCmd::All), true);
        let batches = sim.disk.batches.lock().unwrap();
        assert_eq!(batches.len(), before + 1, "one write per step");
        let batch = &batches[before];
        assert!(batch.iter().any(|op| op.key() == b"c/a"));
        drop(batches);
        assert_eq!(
            last_index_ops(&sim.disk),
            [
                put(
                    "t/00000000000000005000/a/t:x",
                    r#"{"due":5000,"agent":"a","timer":"x"}"#
                ),
                put(
                    "t/00000000000000007000/a/w:a:w1",
                    r#"{"due":7000,"agent":"a","wait":"a:w1"}"#
                ),
                put("p/a", ""),
            ]
        );
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn commit_deletes_the_rows_a_step_removed() {
        let mut sim = Sim::<Mixer>::new();
        sim.step("a", mix(&MixCmd::All), true);
        sim.step("a", mix(&MixCmd::Cancel("x".into())), true);
        assert_eq!(
            last_index_ops(&sim.disk),
            [delete("t/00000000000000005000/a/t:x")]
        );
        sim.step("a", mix(&MixCmd::Close(WaitId("a:w1".into()))), true);
        assert_eq!(
            last_index_ops(&sim.disk),
            [delete("t/00000000000000007000/a/w:a:w1")]
        );
        let cell = &sim.cells[&AgentId::from("a")];
        let call = cell.pending_calls.keys().next().unwrap().clone();
        let answer = tool_outcome(IncomingKind::ToolResult, &call, b"1", None);
        sim.step("a", answer, true);
        assert_eq!(last_index_ops(&sim.disk), [delete("p/a")]);
        assert!(index_rows(&sim.disk).is_empty());

        // A timer moved: its old row goes, its new one comes.
        sim.step("a", mix(&MixCmd::Schedule("x".into(), 4_999)), true);
        sim.step("a", mix(&MixCmd::Schedule("x".into(), 8_999)), true);
        assert_eq!(
            last_index_ops(&sim.disk),
            [
                delete("t/00000000000000005000/a/t:x"),
                put(
                    "t/00000000000000009000/a/t:x",
                    r#"{"due":9000,"agent":"a","timer":"x"}"#
                ),
            ]
        );
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn step_that_changes_no_timer_writes_no_index_row() {
        let mut sim = Sim::<Mixer>::new();
        sim.step("a", mix(&MixCmd::All), true);
        // Another call: the agent already has a pending one.
        sim.step("a", mix(&MixCmd::Use), true);
        assert_eq!(last_index_ops(&sim.disk), []);
        sim.step("a", mix(&MixCmd::Cancel("none".into())), true);
        assert_eq!(last_index_ops(&sim.disk), []);
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn wait_without_a_due_time_has_no_row() {
        let mut sim = Sim::<Mixer>::new();
        sim.step("a", mix(&MixCmd::Open(None)), true);
        assert_eq!(sim.cells[&AgentId::from("a")].waits.len(), 1);
        assert!(index_rows(&sim.disk).is_empty());
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn unknown_call_keeps_the_pending_row() {
        let mut sim = Sim::<Mixer>::new();
        let a = AgentId::from("a");
        sim.step("a", mix(&MixCmd::Use), true);
        let call = sim.cells[&a].pending_calls.keys().next().unwrap().clone();
        let unknown = tool_outcome(IncomingKind::ToolUnknown, &call, b"", Some("timed out"));
        sim.step("a", unknown, true);
        assert!(sim.cells[&a].pending_calls.is_empty());
        assert_eq!(sim.cells[&a].unknown_calls.len(), 1);
        assert_eq!(last_index_ops(&sim.disk), []);
        assert_eq!(sim.disk.get(b"p/a").unwrap().as_deref(), Some(&b""[..]));
        let late = tool_outcome(IncomingKind::ToolResult, &call, b"1", None);
        sim.step("a", late, true);
        assert!(sim.cells[&a].unknown_calls.is_empty());
        assert_eq!(last_index_ops(&sim.disk), [delete("p/a")]);
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn erased_cell_deletes_all_its_rows() {
        let mut sim = Sim::<Mixer>::new();
        sim.step("a", mix(&MixCmd::All), true);
        sim.step("b", mix(&MixCmd::All), true);
        let erase = incoming(IncomingKind::Erase { allowed: true }, b"", None);
        sim.step("a", erase, true);
        assert!(sim.cells[&AgentId::from("a")].erased);
        assert_eq!(
            last_index_ops(&sim.disk),
            [
                delete("t/00000000000000005000/a/t:x"),
                delete("t/00000000000000007000/a/w:a:w1"),
                delete("p/a"),
            ]
        );
        assert_eq!(index_rows(&sim.disk).len(), 3, "b's rows stay");
        assert_index_matches_cells::<Mixer>(&sim.disk);
        // An erased cell implies no row, whatever it holds.
        let cell = AgentCell {
            erased: true,
            ..cell_with_timers(&[("x", 5)])
        };
        assert_eq!(cell_index(&cell), CellIndex::default());
    }

    #[test]
    fn timer_rows_of_hostile_ids_do_not_collide() {
        let odd = "50%/of\nit";
        let cells = [
            ("a/t:x", cell_with_timers(&[("y", 5_000)])),
            ("a", cell_with_timers(&[("x/t:y", 5_000), (odd, 5_000)])),
            ("a%2Fb", cell_with_timers(&[("t", 5_000)])),
            ("a/b", cell_with_timers(&[("t", 5_000)])),
        ];
        let disk = seeded_with(&cells);
        let named: BTreeSet<(String, String)> = disk
            .scan_prefix(b"t/")
            .unwrap()
            .iter()
            .map(|(_, value)| {
                let row: serde_json::Value = serde_json::from_slice(value).unwrap();
                assert_eq!(row["due"], 5_000);
                let text = |field: &str| row[field].as_str().unwrap().to_owned();
                (text("agent"), text("timer"))
            })
            .collect();
        let expected = [
            ("a/t:x", "y"),
            ("a", "x/t:y"),
            ("a", odd),
            ("a%2Fb", "t"),
            ("a/b", "t"),
        ];
        let expected = expected.map(|(agent, timer)| (agent.to_owned(), timer.to_owned()));
        assert_eq!(named, BTreeSet::from(expected));
        assert_eq!(disk.scan_prefix(b"t/").unwrap().len(), 5);
        assert_index_matches_cells::<Counter>(&disk);
    }

    #[test]
    fn negative_due_is_clamped_in_the_key_and_exact_in_the_value() {
        let disk = seeded_with(&[("a", cell_with_timers(&[("a", 1), ("x", -1)]))]);
        let rows = disk.scan_prefix(b"t/").unwrap();
        assert_eq!(
            rows,
            [
                (
                    b"t/00000000000000000000/a/t:x".to_vec(),
                    br#"{"due":-1,"agent":"a","timer":"x"}"#.to_vec()
                ),
                (
                    b"t/00000000000000000001/a/t:a".to_vec(),
                    br#"{"due":1,"agent":"a","timer":"a"}"#.to_vec()
                ),
            ]
        );
        assert_index_matches_cells::<Counter>(&disk);
    }

    #[test]
    fn timer_moved_between_negative_due_times_keeps_its_row() {
        let a = AgentId::from("a");
        let index = |due| cell_index(&cell_with_timers(&[("x", due)]));
        // Both due times have the same key: one put, and no delete that
        // could undo it.
        assert_eq!(
            index_ops(&a, &index(-5), &index(-1)),
            [put(
                "t/00000000000000000000/a/t:x",
                r#"{"due":-1,"agent":"a","timer":"x"}"#
            )]
        );
        let mut sim = Sim::<Mixer>::new();
        for after in [1, 2] {
            let input = Incoming {
                timestamp: Timestamp::from_millis(-10_000),
                ..mix(&MixCmd::Schedule("x".into(), after))
            };
            sim.step("a", input, true);
        }
        assert_eq!(index_rows(&sim.disk).len(), 1);
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn timer_keys_sort_by_due() {
        let timers = [("a", i64::MAX), ("b", 100), ("c", 10), ("d", 9)];
        let disk = seeded_with(&[("a", cell_with_timers(&timers))]);
        let dues: Vec<i64> = disk
            .scan_prefix(b"t/")
            .unwrap()
            .iter()
            .map(|(_, value)| {
                let row: serde_json::Value = serde_json::from_slice(value).unwrap();
                row["due"].as_i64().unwrap()
            })
            .collect();
        assert_eq!(dues, [9, 10, 100, i64::MAX]);
        assert_index_matches_cells::<Counter>(&disk);
    }

    #[test]
    fn catch_up_writes_index_rows_at_each_checkpoint() {
        const RECORDS: usize = 2_500;
        let mut sim = Sim::<Mixer>::new();
        let mut n = 0;
        while sim.journal.len() < RECORDS {
            let timer = format!("t{}", n / 40 % 3);
            let cmd = match n / 40 % 5 {
                4 => MixCmd::Cancel(timer),
                _ => MixCmd::Schedule(timer, 1 + n as u64),
            };
            sim.step(&format!("a{}", n % 40), mix(&cmd), false);
            n += 1;
        }
        sim.disk.batches.lock().unwrap().clear();
        let mut cells = cache();
        sim.store
            .catch_up::<Mixer>(
                &mut cells,
                Duration::ZERO,
                &sim.journal[..RECORDS],
                &HashSet::new(),
                &HashMap::new(),
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap();
        assert_eq!(cells.len(), 40);
        let batches = sim.disk.batches.lock().unwrap().clone();
        assert_eq!(batches.len(), 3);
        // As after a crash at each checkpoint.
        let mut replayed = Shared::default();
        let mut deletes = 0;
        for batch in batches {
            deletes += batch
                .iter()
                .filter(|op| matches!(op, WriteOp::Delete { key } if key.starts_with(b"t/")))
                .count();
            replayed.write(batch).unwrap();
            assert!(!index_rows(&replayed).is_empty());
            assert_index_matches_cells::<Mixer>(&replayed);
        }
        assert!(deletes > 0, "no row deleted: the test proves nothing");
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn catch_up_reads_an_absent_cell_from_the_store() {
        let a = AgentId::from("a");
        let fold_one = |sim: &mut Sim<Counter>| {
            let mut cells = cache::<Counter>();
            let record = sim.journal[3].clone();
            assert_eq!(record.1.seq, 4);
            let done = sim.store.catch_up(
                &mut cells,
                Duration::ZERO,
                &[record],
                &HashSet::new(),
                &HashMap::new(),
                &HashMap::new(),
                &mut HashMap::new(),
            );
            done.map(|()| cells)
        };
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(7), true);
        assert_eq!(sim.cells[&a].next_seq, 4);
        sim.step("a", add(1), false);
        let cells = fold_one(&mut sim).unwrap();
        assert_eq!(cells[&a].next_seq, 5);
        assert_eq!(cells[&a].state.value, 7, "folded onto the stored cell");
        let (stored, len) = sim.store.read_cell::<Counter>(&a).unwrap().unwrap();
        assert_eq!(stored, cells[&a]);
        assert_eq!(len, sim.disk.get(b"c/a").unwrap().unwrap().len());
        assert_index_matches_cells::<Counter>(&sim.disk);

        // Without a stored cell the same record leaves a gap.
        sim.disk.delete(b"c/a");
        assert!(sim.store.read_cell::<Counter>(&a).unwrap().is_none());
        let err = fold_one(&mut sim).err().expect("a gap");
        assert!(matches!(err, RuntimeError::Replay { .. }), "{err:?}");
        assert_index_matches_cells::<Counter>(&sim.disk);
    }

    #[test]
    fn catch_up_deletes_the_rows_of_a_cell_it_read_from_the_store() {
        let mut sim = Sim::<Mixer>::new();
        sim.step("a", mix(&MixCmd::All), true);
        let held = sim.journal.len();
        sim.step("a", mix(&MixCmd::Cancel("x".into())), false);
        sim.store
            .catch_up::<Mixer>(
                &mut cache(),
                Duration::ZERO,
                &sim.journal[held..],
                &HashSet::new(),
                &HashMap::new(),
                &HashMap::new(),
                &mut HashMap::new(),
            )
            .unwrap();
        assert_eq!(
            last_index_ops(&sim.disk),
            [delete("t/00000000000000005000/a/t:x")]
        );
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn seed_writes_index_rows() {
        let mut sim = Sim::<Mixer>::new();
        sim.step("a", mix(&MixCmd::All), false);
        sim.step("b", mix(&MixCmd::Use), false);
        sim.step("c", mix(&MixCmd::All), false);
        let erase = incoming(IncomingKind::Erase { allowed: true }, b"", None);
        sim.step("c", erase, false);
        sim.store.seed(&sim.cells, &HashSet::new(), None).unwrap();
        let rows = index_rows(&sim.disk);
        let keys: Vec<&[u8]> = rows.keys().map(Vec::as_slice).collect();
        assert_eq!(
            keys,
            [
                &b"p/a"[..],
                b"p/b",
                b"t/00000000000000005000/a/t:x",
                b"t/00000000000000007000/a/w:a:w1",
            ]
        );
        assert_index_matches_cells::<Mixer>(&sim.disk);
    }

    #[test]
    fn cell_that_does_not_decode_marks_the_store_untrusted() {
        const SECRET: &str = "SECRET-MARKER";
        let mut sim = Sim::<Counter>::new();
        let a = AgentId::from("a");
        sim.step("a", add(1), true);
        let good = sim.disk.get(b"c/a").unwrap().unwrap();
        sim.disk.put(b"c/a", format!(r#""{SECRET}""#).as_bytes());
        let err = sim.store.read_cell::<Counter>(&a).unwrap_err();
        assert!(
            matches!(&err, RuntimeError::StoredCell { agent_type, partition: 0, agent, .. }
                if agent_type == "t" && agent == "a"),
            "another error"
        );
        let shown = format!("{err} {err:?}");
        assert!(!shown.contains(SECRET), "cell content in the error");
        assert!(
            err.to_string()
                .starts_with("stored cell of t partition 0 agent a does not decode: "),
            "{err}"
        );
        let mark = sim.disk.get(KEY_UNTRUSTED).unwrap().expect("a mark");
        assert!(!String::from_utf8(mark).unwrap().contains(SECRET));

        // The mark alone wipes the store, all its cells being readable.
        sim.disk.put(b"c/a", &good);
        let restored = sim
            .disk
            .open()
            .restore(0, sim.next_offset, &HashSet::new())
            .unwrap();
        let reason = restored.wiped.expect("the store is wiped");
        assert!(reason.starts_with("marked untrusted: "), "{reason}");
        assert!(!reason.contains(SECRET), "cell content in the reason");
        assert_eq!(sim.disk.get(KEY_UNTRUSTED).unwrap(), None);
        assert_eq!(sim.restart(), (sim.journal.len(), false));
        assert_index_matches_cells::<Counter>(&sim.disk);
    }

    // ---- The timer window --------------------------------------------------

    fn ms(ms: i64) -> Timestamp {
        Timestamp::from_millis(ms)
    }

    const MINUTE: Duration = Duration::from_secs(60);

    /// The due times of `window`'s rows, in order.
    fn dues(window: &Window) -> Vec<i64> {
        window.rows.iter().map(|row| row.due.as_millis()).collect()
    }

    /// A store of one agent with a timer at each of `dues`.
    fn with_dues(dues: impl IntoIterator<Item = i64>) -> Shared {
        let mut cell = AgentCell::<Counter>::default();
        for (i, due) in dues.into_iter().enumerate() {
            cell.timers.insert(format!("{i:05}"), ms(due));
        }
        seeded_with(&[("a", cell)])
    }

    #[test]
    fn timer_window_returns_due_rows_and_the_window() {
        let disk = with_dues([50, 100_000, 100_001, 159_999, 160_000, 200_000]);
        let window = disk.open().timer_window(ms(100_000), MINUTE, 100).unwrap();
        assert_eq!(dues(&window), [50, 100_000, 100_001, 159_999]);
        assert_eq!(window.horizon, ms(160_000));
        assert!(window.more);
        // Every row before the horizon, none after it.
        let window = disk.open().timer_window(ms(140_001), MINUTE, 100).unwrap();
        assert_eq!(window.rows.len(), 6);
        assert_eq!(window.horizon, ms(200_001));
        assert!(!window.more);
    }

    #[test]
    fn timer_window_decodes_ids_and_exact_due_times() {
        let mut hostile = cell_with_timers(&[("x/%\"", -5), ("y", 0)]);
        hostile.waits.insert(WaitId("w".into()), Some(ms(7)));
        let disk = seeded_with(&[("a/b%", hostile)]);
        // A clock before the epoch loads them too: all share the key due 0.
        for now in [10, -100, -100_000] {
            let window = disk.open().timer_window(ms(now), MINUTE, 100).unwrap();
            let mut rows = window.rows;
            rows.sort_by_key(|row| row.due);
            let row = |due, what| TimerRow {
                due: ms(due),
                agent_id: AgentId::from("a/b%"),
                what,
            };
            assert_eq!(
                rows,
                [
                    row(-5, What::Timer("x/%\"".into())),
                    row(0, What::Timer("y".into())),
                    row(7, What::Wait(WaitId("w".into()))),
                ],
                "{now}"
            );
        }
    }

    #[test]
    fn timer_window_cuts_at_max_ahead() {
        let disk = with_dues([5, 11, 12, 13, 14, 15]);
        let window = disk.open().timer_window(ms(10), MINUTE, 3).unwrap();
        assert_eq!(dues(&window), [5, 11, 12, 13]);
        assert_eq!(window.horizon, ms(14));
        assert!(window.more);
        // Exactly the bound is not a cut.
        let window = disk.open().timer_window(ms(10), MINUTE, 5).unwrap();
        assert_eq!(window.rows.len(), 6);
        assert_eq!(window.horizon, ms(60_010));
        assert!(!window.more);
    }

    #[test]
    fn rows_sharing_the_cut_due_time_are_all_left_out() {
        let disk = with_dues([11, 12, 12, 12, 13]);
        let window = disk.open().timer_window(ms(10), MINUTE, 3).unwrap();
        assert_eq!(dues(&window), [11]);
        assert_eq!(window.horizon, ms(12));
        assert!(window.more);
    }

    #[test]
    fn due_backlog_does_not_count_against_max_ahead() {
        let disk = with_dues((0..20_000).chain(30_000..30_012));
        let window = disk.open().timer_window(ms(20_000), MINUTE, 10).unwrap();
        assert_eq!(window.rows.len(), 20_010);
        assert_eq!(window.horizon, ms(30_010));
        assert!(window.more);
    }

    #[test]
    fn timer_window_of_an_empty_store() {
        let disk = with_dues([]);
        let window = disk.open().timer_window(ms(5), MINUTE, 10).unwrap();
        assert!(window.rows.is_empty());
        assert_eq!(window.horizon, ms(60_005));
        assert!(!window.more);
    }

    #[test]
    fn undecodable_timer_row_marks_the_store_untrusted() {
        const SECRET: &str = "SECRET-MARKER";
        for value in [
            format!(r#"{{"due":"{SECRET}"}}"#),
            format!(r#"{{"due":1,"agent":"a","timer":"{SECRET}","wait":"{SECRET}"}}"#),
            format!(r#"{{"due":1,"agent":"{SECRET}"}}"#),
            String::new(),
        ] {
            let disk = with_dues([5]);
            disk.open().seeded(None).unwrap();
            let key = format!("t/{:020}/a/t:{SECRET}", 1);
            disk.put(key.as_bytes(), value.as_bytes());
            let result = disk.open().timer_window(ms(10), MINUTE, 10);
            let err = result.expect_err("the row is refused");
            assert!(
                matches!(&err, RuntimeError::State { agent_type, partition: 0, source: StateError::Backend(_) }
                    if agent_type == "t"),
                "another error"
            );
            assert!(
                !format!("{err} {err:?}").contains(SECRET),
                "id in the error"
            );
            let mark = disk.get(KEY_UNTRUSTED).unwrap().expect("a mark");
            assert!(!String::from_utf8(mark).unwrap().contains(SECRET));
            let restored = disk.open().restore(0, 0, &HashSet::new());
            let reason = restored.unwrap().wiped.expect("the store is wiped");
            assert!(reason.starts_with("marked untrusted: "), "{reason}");
        }
    }

    /// A store that reads as `Shared` does and refuses every write.
    struct ReadOnly(Shared);

    impl StateStore for ReadOnly {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
            self.0.get(key)
        }
        fn write(&mut self, _batch: Vec<WriteOp>) -> Result<(), StateError> {
            Err(StateError::Backend("disk full".into()))
        }
        fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
            self.0.scan_prefix(prefix)
        }
        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            limit: usize,
        ) -> Result<Vec<Entry>, StateError> {
            self.0.scan_range(start, end, limit)
        }
        fn clear(&mut self) -> Result<(), StateError> {
            self.0.clear()
        }
    }

    #[test]
    fn undecodable_timer_row_is_logged_when_the_mark_cannot_be_written() {
        const SECRET: &str = "SECRET-MARKER";
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let disk = with_dues([]);
        disk.put(
            format!("t/{:020}/a/t:{SECRET}", 1).as_bytes(),
            SECRET.as_bytes(),
        );
        let mut store = PartitionStore::new(Box::new(ReadOnly(disk)), "t", 0, 1);
        let result = store.timer_window(ms(10), MINUTE, 10);
        let err = result.expect_err("the row is refused");
        assert!(err.to_string().contains("disk full"), "{err}");
        let lines = lines.all();
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("ERROR") && line.contains("does not decode")),
            "{lines:?}"
        );
        assert!(!lines.concat().contains(SECRET), "id in a log line");
    }

    /// Over generated histories (agents gaining and losing timers, sends
    /// ending or not, the wall clock stepped both ways, takeovers), a wheel
    /// refilled from the store when it asks for it returns at every moment
    /// exactly what a wheel holding every timer does: no timer is lost,
    /// late or returned twice because of the window. It asks to be looked at
    /// no later than the full one, and never twice at once.
    #[test]
    fn windowed_wheel_returns_what_a_full_one_does() {
        const WINDOW: Duration = Duration::from_secs(20);
        let mut refills = 0;
        for seed in 0..300u64 {
            let mut state = seed;
            let mut below = |n: u64| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (state >> 33) % n
            };
            let disk = Shared::default();
            let mut store = disk.open();
            let quarantined = HashSet::from([AgentId::from("hollow")]);
            let mut cells: BTreeMap<AgentId, AgentCell<Counter>> = BTreeMap::new();
            let (mut full, mut windowed) = (Wheel::default(), Wheel::default());
            let mut unended = Vec::new();
            let (mut now, mut mono) = (0i64, Duration::ZERO);
            let mut opened = false;
            for step in 0..150 {
                match below(12) {
                    0..=4 => {
                        let agent = AgentId::from(["a", "b", "c", "hollow"][below(4) as usize]);
                        let timers: Vec<(&str, i64)> = ["t1", "t2", "t3"][..below(4) as usize]
                            .iter()
                            .map(|t| (*t, below(40) as i64 * 3_000 - 6_000))
                            .collect();
                        let after = cell_with_timers(&timers);
                        let before = cells.insert(agent.clone(), after.clone());
                        let before = before.as_ref().map(cell_index).unwrap_or_default();
                        let ops = index_ops(&agent, &before, &cell_index(&after));
                        store.write(ops).unwrap();
                        let held = quarantined.contains(&agent);
                        full.update(&agent, &after, held);
                        windowed.update(&agent, &after, held);
                    }
                    5..=7 => {
                        let ahead = below(15_000);
                        now += ahead as i64;
                        mono += Duration::from_millis(ahead);
                    }
                    8 => now = below(130_000) as i64 - 10_000,
                    9 => mono += Duration::from_secs(below(700)),
                    10 if below(5) == 0 => {
                        // Another owner opens the partition.
                        (full, windowed) = (Wheel::default(), Wheel::default());
                        for (agent, cell) in &cells {
                            full.update(agent, cell, quarantined.contains(agent));
                        }
                        opened = false;
                    }
                    _ => {
                        if !unended.is_empty() {
                            let at = below(unended.len() as u64) as usize;
                            let (a, b): (Firing, Firing) = unended.swap_remove(at);
                            a.sending.end(mono);
                            b.sending.end(mono);
                        }
                    }
                }
                let at = format!("seed {seed}, step {step}");
                if !opened || windowed.refill_wanted(ms(now)) {
                    let window = store.timer_window(ms(now), WINDOW, 2).unwrap();
                    windowed.refill(window, &quarantined, ms(now));
                    assert!(!windowed.refill_wanted(ms(now)), "{at}: spins");
                    opened = true;
                    refills += 1;
                }
                if let Some(wake) = full.next_wake(ms(now), mono) {
                    let windowed = windowed.next_wake(ms(now), mono);
                    assert!(windowed.is_some_and(|w| w <= wake), "{at}: wakes late");
                }
                let expected = full.take_due(ms(now), mono);
                let taken = windowed.take_due(ms(now), mono);
                let of = |firings: &[Firing]| -> Vec<(Timestamp, AgentId, What)> {
                    let of = |f: &Firing| (f.due, f.agent_id.clone(), f.what.clone());
                    firings.iter().map(of).collect()
                };
                assert_eq!(of(&taken), of(&expected), "{at}");
                if taken.is_empty() {
                    let wake = windowed.next_wake(ms(now), mono);
                    assert!(wake.is_none_or(|wake| wake > mono), "{at}: wakes at once");
                }
                unended.extend(expected.into_iter().zip(taken));
            }
        }
        assert!(refills > 1_000, "{refills}: the window was not exercised");
    }
}
