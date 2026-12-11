//! A partition's local state store: agent cells, the offset index and the
//! next journal offset to apply, written after each committed transaction.
//!
//! The store is a cache of the journal, never its source of truth: it may lag
//! the journal (a crash between commit and store write), and is wiped and
//! rebuilt whenever it cannot be trusted (another format, another partition or
//! schema version, or an applied offset outside the journal).
//!
//! Key layout:
//!
//! | Key | Value |
//! |---|---|
//! | `m/format` | [`FORMAT`] as `u32` big-endian |
//! | `m/identity` | JSON `{ "agent_type", "partition", "schema_version" }` |
//! | `m/applied` | next journal offset to apply, `i64` big-endian |
//! | `c/<agent_id>` | JSON `{ "state", "next_seq", "pending_calls" }` |
//! | `i/<agent_id>/<seq, 20 digits zero-padded>` | journal offset of that record, `i64` big-endian |

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use truso_core::{Agent, AgentCell, AgentId, CallId, Envelope, LlmRequest, apply_journal};
use truso_journal::JournalError;
use truso_state::{StateStore, WriteOp};

use crate::RuntimeError;

/// Version of this key layout and its value encodings.
const FORMAT: u32 = 1;
const KEY_FORMAT: &[u8] = b"m/format";
const KEY_IDENTITY: &[u8] = b"m/identity";
const KEY_APPLIED: &[u8] = b"m/applied";
const CELL_PREFIX: &str = "c/";
/// Most journal records whose effect one catch-up write holds.
const CATCH_UP_BATCH: usize = 1_000;

/// Which partition, of which agent type and schema, a store belongs to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Identity {
    agent_type: String,
    partition: i32,
    schema_version: u32,
}

/// A cell as stored, borrowed for encoding.
#[derive(Serialize)]
struct CellRef<'a, S> {
    state: &'a S,
    next_seq: u64,
    pending_calls: &'a BTreeMap<CallId, LlmRequest>,
}

/// A cell as stored, decoded.
#[derive(Deserialize)]
struct StoredCell<S> {
    state: S,
    next_seq: u64,
    pending_calls: BTreeMap<CallId, LlmRequest>,
}

/// The key of an agent's cell.
fn cell_key(agent_id: &str) -> Vec<u8> {
    format!("{CELL_PREFIX}{agent_id}").into_bytes()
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

/// What [`PartitionStore::restore`] found.
pub(crate) struct Restored<A: Agent> {
    /// The cells the store holds, as of `from`.
    pub cells: HashMap<AgentId, AgentCell<A>>,
    /// The journal offset to replay from.
    pub from: i64,
    /// Why the store was wiped, if it was.
    pub wiped: Option<String>,
}

/// What the store's metadata says about it.
enum Verdict {
    /// Nothing is stored yet.
    Empty,
    /// The store matches this partition and holds the journal up to `applied`.
    Trusted { applied: i64 },
    /// The store cannot be used, for this reason.
    Untrusted(String),
}

/// The local state store of one owned partition.
pub(crate) struct PartitionStore {
    store: Box<dyn StateStore>,
    identity: Identity,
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
        }
    }

    /// Checks the store against the journal's `start` and `end` offsets and
    /// loads its cells. A store that cannot be trusted, or whose cells do not
    /// decode, is wiped and then replays from offset 0.
    pub fn restore<A: Agent>(&mut self, start: i64, end: i64) -> Result<Restored<A>, RuntimeError> {
        let reason = match self.verdict(start, end)? {
            Verdict::Empty => {
                self.write_meta()?;
                return Ok(Restored {
                    cells: HashMap::new(),
                    from: 0,
                    wiped: None,
                });
            }
            Verdict::Trusted { applied } => match self.load_cells::<A>()? {
                Ok(cells) => {
                    return Ok(Restored {
                        cells,
                        from: applied,
                        wiped: None,
                    });
                }
                Err(reason) => reason,
            },
            Verdict::Untrusted(reason) => reason,
        };
        self.store.clear()?;
        self.write_meta()?;
        Ok(Restored {
            cells: HashMap::new(),
            from: 0,
            wiped: Some(reason),
        })
    }

    /// Reads the store's metadata.
    fn verdict(&self, start: i64, end: i64) -> Result<Verdict, RuntimeError> {
        let Some(format) = self.store.get(KEY_FORMAT)? else {
            return Ok(if self.store.scan_prefix(b"")?.is_empty() {
                Verdict::Empty
            } else {
                Verdict::Untrusted("no format".into())
            });
        };
        if format != FORMAT.to_be_bytes() {
            return Ok(Verdict::Untrusted(format!("format {format:?}")));
        }
        let identity = self.store.get(KEY_IDENTITY)?;
        let identity = identity.and_then(|v| serde_json::from_slice::<Identity>(&v).ok());
        if identity.as_ref() != Some(&self.identity) {
            return Ok(Verdict::Untrusted(format!("identity {identity:?}")));
        }
        let applied = self.store.get(KEY_APPLIED)?;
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
        Ok(Verdict::Trusted { applied })
    }

    /// The stored cells, or why one of them does not decode.
    fn load_cells<A: Agent>(
        &self,
    ) -> Result<Result<HashMap<AgentId, AgentCell<A>>, String>, RuntimeError> {
        let mut cells = HashMap::new();
        for (key, value) in self.store.scan_prefix(CELL_PREFIX.as_bytes())? {
            let decoded = std::str::from_utf8(&key[CELL_PREFIX.len()..])
                .map_err(|e| e.to_string())
                .and_then(|id| {
                    let cell: StoredCell<A::State> =
                        serde_json::from_slice(&value).map_err(|e| e.to_string())?;
                    Ok((AgentId::from(id), cell))
                });
            let (agent_id, cell) = match decoded {
                Ok(decoded) => decoded,
                Err(e) => return Ok(Err(format!("cell {key:?} does not decode: {e}"))),
            };
            let cell = AgentCell {
                state: cell.state,
                next_seq: cell.next_seq,
                pending_calls: cell.pending_calls,
            };
            cells.insert(agent_id, cell);
        }
        Ok(Ok(cells))
    }

    /// Writes this store's format and identity, with nothing applied.
    fn write_meta(&mut self) -> Result<(), RuntimeError> {
        // Strings and integers: encoding cannot fail.
        let identity = serde_json::to_vec(&self.identity).expect("identity encodes as JSON");
        self.store.write(vec![
            put(KEY_FORMAT, FORMAT.to_be_bytes()),
            put(KEY_IDENTITY, identity),
            put(KEY_APPLIED, 0_i64.to_be_bytes()),
        ])?;
        Ok(())
    }

    /// Folds `records`, the journal from [`Restored::from`] to its end, into
    /// `cells`, and writes the result back in batches of at most
    /// [`CATCH_UP_BATCH`] records.
    pub fn catch_up<A: Agent>(
        &mut self,
        cells: &mut HashMap<AgentId, AgentCell<A>>,
        records: &[(i64, Envelope)],
    ) -> Result<(), RuntimeError> {
        for chunk in records.chunks(CATCH_UP_BATCH) {
            let mut touched = BTreeSet::new();
            let mut index = Vec::with_capacity(chunk.len() + 1);
            for (offset, env) in chunk {
                let agent_id = AgentId::from(env.agent_id.as_str());
                apply_journal(cells.entry(agent_id.clone()).or_default(), env).map_err(
                    |source| RuntimeError::Replay {
                        agent_type: self.identity.agent_type.clone(),
                        partition: self.identity.partition,
                        source,
                    },
                )?;
                index.push(put(index_key(&env.agent_id, env.seq), offset.to_be_bytes()));
                touched.insert(agent_id);
            }
            let mut batch = Vec::with_capacity(touched.len() + index.len() + 1);
            for agent_id in &touched {
                batch.push(self.cell_op(agent_id, &cells[agent_id])?);
            }
            batch.extend(index);
            if let Some((last, _)) = chunk.last() {
                batch.push(put(KEY_APPLIED, (last + 1).to_be_bytes()));
            }
            self.store.write(batch)?;
        }
        Ok(())
    }

    /// Writes a committed step of `agent_id`: its cell after the step, the
    /// index entries of the step's `journal` records, written at `offsets`,
    /// and the offset after the last of them as the next one to apply.
    pub fn record_step<A: Agent>(
        &mut self,
        agent_id: &AgentId,
        cell: &AgentCell<A>,
        journal: &[Envelope],
        offsets: &[i64],
    ) -> Result<(), RuntimeError> {
        if journal.len() != offsets.len() {
            return Err(RuntimeError::Journal(JournalError::Fatal(format!(
                "commit reported {} journal offsets for {} journal records",
                offsets.len(),
                journal.len()
            ))));
        }
        let Some(last) = offsets.last() else {
            return Ok(());
        };
        let mut batch = Vec::with_capacity(journal.len() + 2);
        batch.push(self.cell_op(agent_id, cell)?);
        for (env, offset) in journal.iter().zip(offsets) {
            batch.push(put(index_key(&env.agent_id, env.seq), offset.to_be_bytes()));
        }
        batch.push(put(KEY_APPLIED, (last + 1).to_be_bytes()));
        self.store.write(batch)?;
        Ok(())
    }

    /// The write of `agent_id`'s cell.
    fn cell_op<A: Agent>(
        &self,
        agent_id: &AgentId,
        cell: &AgentCell<A>,
    ) -> Result<WriteOp, RuntimeError> {
        let stored = CellRef {
            state: &cell.state,
            next_seq: cell.next_seq,
            pending_calls: &cell.pending_calls,
        };
        let value = serde_json::to_vec(&stored).map_err(|e| RuntimeError::StateEncode {
            agent_type: self.identity.agent_type.clone(),
            agent: agent_id.to_string(),
            reason: e.to_string(),
        })?;
        Ok(put(cell_key(agent_id.as_str()), value))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use counter::Counter;
    use echo_llm::EchoLlm;
    use proptest::prelude::*;
    use truso_core::{Cause, Incoming, IncomingKind, TEXT_CODEC, Timestamp, step};
    use truso_state::{Entry, MemoryStore, StateError};

    use super::*;
    use crate::recovery::fold;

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
        fn clear(&mut self) -> Result<(), StateError> {
            self.store.lock().unwrap().clear()
        }
    }

    impl Shared {
        fn open(&self) -> PartitionStore {
            PartitionStore::new(Box::new(self.clone()), "t", 0, 1)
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
            codec: if kind == IncomingKind::Command {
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
            if persist {
                self.store
                    .record_step(&agent_id, &working, &out.journal, &offsets)
                    .unwrap();
            }
            self.cells.insert(agent_id, working);
        }

        /// Drops the live cells and the store handle, and opens the
        /// partition again as `PartitionState::open` does. Returns the
        /// number of records replayed and whether the store was wiped.
        fn restart(&mut self) -> (usize, bool) {
            self.store = self.disk.open();
            let restored = self.store.restore::<A>(0, self.next_offset).unwrap();
            let mut cells = restored.cells;
            let tail: Vec<_> = self
                .journal
                .iter()
                .filter(|(o, _)| *o >= restored.from)
                .cloned()
                .collect();
            self.store.catch_up(&mut cells, &tail).unwrap();
            self.cells = cells;
            (tail.len(), restored.wiped.is_some())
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
            incoming(IncomingKind::LlmResult, b"answer", Some(&call)),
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
    fn record_step_writes_cell_index_and_applied_in_one_batch() {
        let mut sim = Sim::<Counter>::new();
        let before = sim.disk.batches.lock().unwrap().len();
        sim.step("a", add(3), true);
        let batches = sim.disk.batches.lock().unwrap();
        assert_eq!(batches.len(), before + 1, "one write per step");
        let journal_len = sim.journal.len();
        let keys: Vec<Vec<u8>> = batches[before].iter().map(|op| op.key().to_vec()).collect();
        let mut expected = vec![cell_key("a")];
        expected.extend((1..=journal_len as u64).map(|seq| index_key("a", seq)));
        expected.push(KEY_APPLIED.to_vec());
        assert_eq!(keys, expected);
        drop(batches);
        assert_eq!(sim.index(), sim.expected_index());
        let applied = sim.disk.get(KEY_APPLIED).unwrap().unwrap();
        assert_eq!(applied, (sim.journal.last().unwrap().0 + 1).to_be_bytes());
    }

    #[test]
    fn record_step_rejects_offsets_that_do_not_match_the_journal() {
        let mut sim = Sim::<Counter>::new();
        let agent_id = AgentId::from("a");
        let out = step(&agent_id, &AgentCell::<Counter>::default(), add(1));
        let err = sim
            .store
            .record_step(
                &agent_id,
                &AgentCell::<Counter>::default(),
                &out.journal,
                &[7],
            )
            .unwrap_err();
        assert!(
            matches!(err, RuntimeError::Journal(JournalError::Fatal(_))),
            "{err:?}"
        );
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
        let cases: [(&str, Tamper); 6] = [
            ("format", |d, _, _| d.put(KEY_FORMAT, &2_u32.to_be_bytes())),
            ("partition", |d, other, _| d.put(KEY_IDENTITY, other)),
            ("schema", |d, _, newer| d.put(KEY_IDENTITY, newer)),
            ("ahead", |d, _, _| {
                d.put(KEY_APPLIED, &1_000_i64.to_be_bytes())
            }),
            ("cell", |d, _, _| d.put(&cell_key("a"), b"{")),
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
            tamper(&sim.disk, &other_identity, &newer_schema);
            assert_eq!(sim.restart(), (sim.journal.len(), true), "{case}");
            assert_eq!(sim.cells, live, "{case}");
            assert_eq!(sim.index(), sim.expected_index(), "{case}");
            // Rebuilt: the next restart trusts it again.
            assert_eq!(sim.restart(), (0, false), "{case}: after rebuild");
        }
    }

    #[test]
    fn store_below_journal_start_is_wiped() {
        let mut sim = Sim::<Counter>::new();
        sim.step("a", add(1), true);
        let mut store = sim.disk.open();
        let restored = store.restore::<Counter>(5, 10).unwrap();
        assert!(restored.wiped.unwrap().contains("below journal start"));
        assert_eq!(restored.from, 0);
        assert!(restored.cells.is_empty());
    }

    /// One operation of the property test.
    #[derive(Clone, Debug)]
    enum Op {
        /// Agent `n` asks the LLM; the step is written to the store.
        Ask(usize),
        /// Agent `n`'s oldest pending call is answered (or it asks, if none).
        Answer(usize),
        /// Agent `n` asks; the node crashes after the commit, before the
        /// store write, and restarts.
        CrashAfterCommit(usize),
        /// The node restarts.
        Restart,
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => (0..5_usize).prop_map(Op::Ask),
            4 => (0..5_usize).prop_map(Op::Answer),
            1 => (0..5_usize).prop_map(Op::CrashAfterCommit),
            1 => Just(Op::Restart),
        ]
    }

    proptest! {
        #[test]
        fn store_equals_full_replay(ops in proptest::collection::vec(op(), 0..60)) {
            let mut sim = Sim::<EchoLlm>::new();
            for (n, op) in ops.into_iter().enumerate() {
                match op {
                    Op::Ask(a) => sim.step(&format!("e{a}"), ask(&n.to_string()), true),
                    Op::Answer(a) => {
                        let agent = format!("e{a}");
                        let pending = sim
                            .cells
                            .get(&AgentId::from(agent.as_str()))
                            .and_then(|c| c.pending_calls.keys().next().cloned());
                        let input = match pending {
                            Some(call) => incoming(
                                IncomingKind::LlmResult,
                                n.to_string().as_bytes(),
                                Some(&call),
                            ),
                            None => ask(&n.to_string()),
                        };
                        sim.step(&agent, input, true);
                    }
                    Op::CrashAfterCommit(a) => {
                        sim.step(&format!("e{a}"), ask(&n.to_string()), false);
                        sim.restart();
                    }
                    Op::Restart => {
                        let (replayed, wiped) = sim.restart();
                        prop_assert_eq!((replayed, wiped), (0, false));
                    }
                }
            }
            sim.restart();
            let full = fold::<EchoLlm>(sim.journal.iter().map(|(_, e)| e.clone())).unwrap();
            prop_assert_eq!(&sim.cells, &full.cells);
            prop_assert_eq!(sim.index(), sim.expected_index());
        }
    }
}
