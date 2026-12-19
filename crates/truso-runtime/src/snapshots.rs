//! Snapshots of a partition's agents: when the runner writes them (the
//! [`SnapshotPolicy`]), how one is built from an agent's cell, and the
//! bookkeeping behind both, which agents have journal records their latest
//! snapshot does not cover (they are dirty), from which offset, and the last
//! watermark written.

use std::collections::{HashMap, HashSet};

use truso_blob::BlobStore;
use truso_core::{Agent, AgentCell, AgentId};
use truso_crypt::{Aad, AgentKey};
use truso_storage::{SNAPSHOT_FORMAT, SnapshotBlob, SnapshotRecord, SnapshotSeal};

use crate::RuntimeError;
use crate::blobs::{self, BlobOptions};
use crate::store::encode_cell;

/// The most snapshots one unit of work puts for the forced pass: more
/// stragglers are committed first in extra units of at most this many.
pub(crate) const SNAPSHOT_UNIT_MAX: usize = 256;

/// When the runner snapshots the agents of an agent type
/// ([`crate::AgentOptions::snapshots`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotPolicy {
    /// An agent is snapshotted in the unit of work in which its count of
    /// journal records its latest snapshot does not cover reaches this
    /// many. At least 1; defaults to 100.
    pub every: u32,
    /// How far, in journal offsets, recovery may have to read past the
    /// partition's watermark; defaults to 10 000. The watermark is written
    /// when it has advanced by at least a quarter of this (at least 1)
    /// since the last written value, or when it is lower than that value.
    ///
    /// Before each batch, every dirty agent whose oldest uncovered record
    /// is more than this far behind the journal head (a straggler) is
    /// snapshotted, whether the batch touches it or not. A straggler that
    /// cannot be snapshotted (its key is missing, its snapshot is too large,
    /// or the blob store failed) stays dirty and holds the watermark back:
    /// the counter `truso_snapshot_blocked_total` (labels `agent_type` and
    /// `reason`, one of `key_missing`, `too_large` and `blob_unavailable`)
    /// counts it once per such pass, and a warning names it at most once a
    /// minute.
    pub max_lag: u64,
}

impl Default for SnapshotPolicy {
    fn default() -> Self {
        SnapshotPolicy {
            every: 100,
            max_lag: 10_000,
        }
    }
}

/// A dirty agent: the journal offset of its oldest record its latest
/// snapshot does not cover, and how many such records it has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Dirty {
    /// Journal offset of the agent's oldest uncovered record.
    pub offset: i64,
    /// Number of the agent's uncovered records, saturating.
    pub count: u32,
}

/// Counts the journal record at `offset` of `agent_id` in `dirty`: the first
/// record of a clean agent sets its dirty offset; each record increments its
/// count, saturating.
pub(crate) fn add_record(dirty: &mut HashMap<AgentId, Dirty>, agent_id: &AgentId, offset: i64) {
    let entry = dirty
        .entry(agent_id.clone())
        .or_insert(Dirty { offset, count: 0 });
    entry.count = entry.count.saturating_add(1);
}

/// The dirty agents of one partition, the next journal offset as of the last
/// commit, and the last written watermark.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tracker {
    dirty: HashMap<AgentId, Dirty>,
    head: i64,
    written: Option<i64>,
}

impl Tracker {
    /// A tracker of the agents `dirty`, with the next journal offset `head`
    /// and the last written watermark `written`.
    pub fn new(dirty: HashMap<AgentId, Dirty>, head: i64, written: Option<i64>) -> Tracker {
        Tracker {
            dirty,
            head,
            written,
        }
    }

    /// The next journal offset as of the last commit.
    pub fn head(&self) -> i64 {
        self.head
    }

    /// The dirty agents whose dirty offset is below `head - max_lag`, oldest
    /// first (by dirty offset, then by id).
    pub fn stragglers(&self, max_lag: u64) -> Vec<AgentId> {
        let bound = self
            .head
            .saturating_sub(i64::try_from(max_lag).unwrap_or(i64::MAX));
        let mut behind: Vec<(i64, &AgentId)> = self
            .dirty
            .iter()
            .filter(|(_, dirty)| dirty.offset < bound)
            .map(|(agent_id, dirty)| (dirty.offset, agent_id))
            .collect();
        behind.sort_unstable();
        behind
            .into_iter()
            .map(|(_, agent_id)| agent_id.clone())
            .collect()
    }

    /// The dirty offset and count of `agent`; `None` if it is clean.
    pub fn dirty(&self, agent: &AgentId) -> Option<Dirty> {
        self.dirty.get(agent).copied()
    }

    /// After a commit: the unit's journal records in append order, the
    /// agents it snapshotted, the watermark it wrote.
    ///
    /// The records are counted first ([`add_record`]), then the covered
    /// agents become clean, so an agent with records in the unit that the
    /// unit also snapshotted ends clean. `head` moves past the last record,
    /// if there is one.
    pub fn committed(
        &mut self,
        records: &[(&AgentId, i64)],
        covered: &HashSet<AgentId>,
        watermark: Option<i64>,
    ) {
        for (agent_id, offset) in records {
            add_record(&mut self.dirty, agent_id, *offset);
        }
        self.dirty.retain(|agent_id, _| !covered.contains(agent_id));
        if let Some((_, offset)) = records.last() {
            self.head = offset + 1;
        }
        if watermark.is_some() {
            self.written = watermark;
        }
    }

    /// The agents of `unit`, each with the number of journal records the
    /// unit appends for it (each agent once), whose count of uncovered
    /// records reaches `every` with them; in the order of `unit`.
    pub fn due(&self, every: u32, unit: &[(&AgentId, u32)]) -> Vec<AgentId> {
        unit.iter()
            .filter(|(agent_id, records)| {
                let count = self.dirty.get(*agent_id).map_or(0, |d| d.count);
                count.saturating_add(*records) >= every
            })
            .map(|(agent_id, _)| (*agent_id).clone())
            .collect()
    }

    /// The watermark a unit of work that snapshots the agents `covered`
    /// may write: the lowest dirty offset of the agents not in `covered`,
    /// and `head` if that is lower or no other agent is dirty. The unit's
    /// own records are at `head` or above, so they do not lower it.
    pub fn candidate(&self, covered: &HashSet<AgentId>) -> i64 {
        self.dirty
            .iter()
            .filter(|(agent_id, _)| !covered.contains(*agent_id))
            .map(|(_, dirty)| dirty.offset)
            .fold(self.head, i64::min)
    }

    /// Whether `candidate` is written as the watermark: it is lower than the
    /// last written value, or at least `max_lag / 4` (at least 1) above it.
    /// No written value counts as 0.
    pub fn writes(&self, candidate: i64, max_lag: u64) -> bool {
        let last = self.written.unwrap_or(0);
        if candidate < last {
            return true;
        }
        let step = i64::try_from((max_lag / 4).max(1)).unwrap_or(i64::MAX);
        candidate.saturating_sub(last) >= step
    }
}

/// The snapshot of `cell`, the cell of agent `agent_id` of partition
/// `partition` of agent type `agent_type`: the erased marker if the cell is
/// erased; else the cell as the local store encodes it, sealed with `key`
/// under [`Aad::Snapshot`] and a fresh nonce if the agent holds one.
///
/// Fails with [`RuntimeError::Snapshot`] if the cell does not encode or
/// cannot be sealed; the error holds no state.
pub(crate) fn build<A: Agent>(
    agent_type: &str,
    partition: i32,
    agent_id: &AgentId,
    cell: &AgentCell<A>,
    key: Option<&AgentKey>,
) -> Result<SnapshotRecord, RuntimeError> {
    if cell.erased {
        return Ok(SnapshotRecord::erased_marker(
            cell.next_seq,
            A::SCHEMA_VERSION,
        ));
    }
    let failed = |reason: String| RuntimeError::Snapshot {
        agent_type: agent_type.to_owned(),
        partition,
        agent: agent_id.to_string(),
        reason,
    };
    // The serializer's message may quote the state: only its category is kept.
    let plain = encode_cell(cell)
        .map_err(|e| failed(format!("the cell does not encode ({:?})", e.classify())))?;
    let mut record = SnapshotRecord {
        next_seq: cell.next_seq,
        schema_version: A::SCHEMA_VERSION,
        format: SNAPSHOT_FORMAT,
        erased: false,
        key_id: None,
        encryption: None,
        payload: plain,
        blob: None,
    };
    if let Some(key) = key {
        let aad = Aad::Snapshot {
            agent_id: agent_id.as_str(),
            next_seq: cell.next_seq,
        };
        let sealed = truso_crypt::seal(key, &aad, &record.payload)
            .map_err(|_| failed("the cell could not be sealed".to_owned()))?;
        record.key_id = Some(key.id().to_owned());
        record.encryption = Some(SnapshotSeal {
            algorithm: truso_crypt::ALGORITHM.to_owned(),
            nonce: sealed.nonce.to_vec(),
        });
        record.payload = sealed.ciphertext;
    }
    Ok(record)
}

/// Moves the payload of `record`, the snapshot of agent `agent_id`, to
/// `store` if it is longer than `opts.threshold`: stores it (as
/// `application/octet-stream` if it is sealed, `application/json`
/// otherwise), empties it and sets the record's `blob`. A record that
/// already names a blob is left as it is. A call that fails with
/// [`truso_blob::BlobError::Unavailable`] is tried
/// [`blobs::MAX_BLOB_ATTEMPTS`] times in all; on failure, reported as
/// [`RuntimeError::Blob`] with the record's `next_seq`, `record` is
/// unchanged.
pub(crate) async fn offload(
    store: &dyn BlobStore,
    opts: &BlobOptions,
    agent_id: &AgentId,
    record: &mut SnapshotRecord,
) -> Result<(), RuntimeError> {
    if record.blob.is_some() || record.payload.len() <= opts.threshold {
        return Ok(());
    }
    let media_type = if record.encryption.is_some() {
        "application/octet-stream"
    } else {
        "application/json"
    };
    let stalled = format!("snapshot of agent {agent_id}");
    let blob = blobs::with_retries(&stalled, || store.put(&record.payload, media_type))
        .await
        .map_err(|source| RuntimeError::Blob {
            agent_id: agent_id.to_string(),
            seq: record.next_seq,
            source,
        })?;
    record.payload = Vec::new();
    record.blob = Some(SnapshotBlob {
        hash: blob.hash.to_vec(),
        size: blob.size,
        media_type: blob.media_type,
    });
    Ok(())
}

/// The cell `record`, a snapshot of `agent_id` that holds its payload,
/// holds: opened with `key` if it is sealed. Panics if it does not open
/// or decode.
#[cfg(test)]
pub(crate) fn opened<A: Agent>(
    agent_id: &AgentId,
    record: &SnapshotRecord,
    key: Option<&AgentKey>,
) -> AgentCell<A> {
    let plain = match (&record.encryption, key) {
        (None, _) => record.payload.clone(),
        (Some(seal), Some(key)) => {
            let aad = Aad::Snapshot {
                agent_id: agent_id.as_str(),
                next_seq: record.next_seq,
            };
            truso_crypt::open(key, &aad, &seal.nonce, &record.payload).expect("the snapshot opens")
        }
        (Some(_), None) => panic!("a sealed snapshot and no key"),
    };
    crate::store::decode_cell::<A>(&plain).expect("the snapshot decodes")
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use counter::Counter;
    use serde::{Deserialize, Serialize, Serializer};
    use truso_blob::{BlobRef, ObjectBlobStore};
    use truso_core::{CallId, LlmRequest, PendingCall};

    use super::*;

    fn id(agent: &str) -> AgentId {
        AgentId::from(agent)
    }

    fn dirty(offset: i64, count: u32) -> Dirty {
        Dirty { offset, count }
    }

    #[test]
    fn default_policy_is_every_100_and_max_lag_10_000() {
        assert_eq!(
            SnapshotPolicy::default(),
            SnapshotPolicy {
                every: 100,
                max_lag: 10_000
            }
        );
    }

    #[test]
    fn agent_is_due_when_its_count_reaches_every() {
        let (a, b, c) = (id("a"), id("b"), id("c"));
        let tracker = Tracker::new(
            HashMap::from([(a.clone(), dirty(0, 2)), (b.clone(), dirty(1, 1))]),
            5,
            None,
        );
        // a: 2 + 1 reaches 3; b: 1 + 1 does not; c, clean, with 3 does.
        assert_eq!(
            tracker.due(3, &[(&a, 1), (&b, 1), (&c, 3)]),
            [a.clone(), c.clone()]
        );
        assert!(tracker.due(3, &[(&c, 2)]).is_empty());
        assert!(tracker.due(3, &[]).is_empty());
    }

    #[test]
    fn candidate_is_the_oldest_remaining_dirty_offset_or_head() {
        let (a, b) = (id("a"), id("b"));
        let tracker = Tracker::new(HashMap::from([(a, dirty(7, 1)), (b, dirty(4, 3))]), 9, None);
        assert_eq!(tracker.candidate(&HashSet::new()), 4);
        let clean = Tracker::new(HashMap::new(), 9, Some(2));
        assert_eq!(clean.candidate(&HashSet::new()), 9);
    }

    #[test]
    fn candidate_ignores_the_agents_this_unit_covers() {
        let (a, b) = (id("a"), id("b"));
        let tracker = Tracker::new(
            HashMap::from([(a.clone(), dirty(7, 1)), (b.clone(), dirty(4, 3))]),
            9,
            None,
        );
        assert_eq!(tracker.candidate(&HashSet::from([b.clone()])), 7);
        assert_eq!(tracker.candidate(&HashSet::from([a, b])), 9);
    }

    #[test]
    fn stragglers_are_below_head_minus_max_lag_oldest_first() {
        let (a, b, c, d) = (id("a"), id("b"), id("c"), id("d"));
        let tracker = Tracker::new(
            HashMap::from([
                (a.clone(), dirty(89, 1)),
                (b.clone(), dirty(90, 1)),
                (c.clone(), dirty(5, 2)),
                (d.clone(), dirty(99, 1)),
            ]),
            100,
            None,
        );
        assert_eq!(tracker.stragglers(10), [c.clone(), a.clone()]);
        // max_lag 0: every dirty agent; one over head: none.
        assert_eq!(tracker.stragglers(0), [c, a, b, d]);
        assert!(tracker.stragglers(100).is_empty());
        assert!(tracker.stragglers(u64::MAX).is_empty());
    }

    #[test]
    fn watermark_is_written_after_a_quarter_of_max_lag_or_backwards() {
        let written = Tracker::new(HashMap::new(), 0, Some(50));
        assert!(!written.writes(74, 100));
        assert!(written.writes(75, 100));
        assert!(written.writes(49, 100));
        assert!(!written.writes(50, 100));
        // None counts as 0.
        let none = Tracker::default();
        assert!(!none.writes(24, 100));
        assert!(none.writes(25, 100));
    }

    #[test]
    fn max_lag_below_four_writes_every_advance() {
        for max_lag in 0..4 {
            let written = Tracker::new(HashMap::new(), 0, Some(50));
            assert!(written.writes(51, max_lag), "{max_lag}");
            assert!(!written.writes(50, max_lag), "{max_lag}");
            assert!(written.writes(49, max_lag), "{max_lag}");
            let none = Tracker::default();
            assert!(!none.writes(0, max_lag), "{max_lag}");
            assert!(none.writes(1, max_lag), "{max_lag}");
        }
    }

    fn holds_marker(bytes: &[u8]) -> bool {
        bytes.windows(6).any(|w| w == b"marker")
    }

    /// A counter cell with a pending LLM call whose prompt is `marker` and
    /// an unknown tool call.
    fn counter_cell() -> AgentCell<Counter> {
        AgentCell {
            state: counter::State { value: 7 },
            next_seq: 12,
            pending_calls: BTreeMap::from([(
                CallId::from("a:3"),
                PendingCall::Llm(LlmRequest::prompt("m", "marker", 8)),
            )]),
            unknown_calls: BTreeSet::from([CallId::from("a:5")]),
            erased: false,
        }
    }

    #[test]
    fn plain_cell_builds_its_encoded_cell() {
        let cell = counter_cell();
        let record = build::<Counter>("t", 2, &id("a"), &cell, None).unwrap();
        assert_eq!(
            record,
            SnapshotRecord {
                next_seq: 12,
                schema_version: Counter::SCHEMA_VERSION,
                format: SNAPSHOT_FORMAT,
                erased: false,
                key_id: None,
                encryption: None,
                payload: encode_cell(&cell).unwrap(),
                blob: None,
            }
        );
        assert_eq!(opened::<Counter>(&id("a"), &record, None), cell);
    }

    #[test]
    fn cell_of_an_agent_with_a_key_is_sealed() {
        let cell = counter_cell();
        let key = AgentKey::generate().unwrap();
        let record = build::<Counter>("t", 2, &id("a"), &cell, Some(&key)).unwrap();
        assert_eq!(record.next_seq, 12);
        assert_eq!(record.schema_version, Counter::SCHEMA_VERSION);
        assert_eq!(record.format, SNAPSHOT_FORMAT);
        assert!(!record.erased);
        assert_eq!(record.key_id.as_deref(), Some(key.id()));
        let seal = record.encryption.as_ref().expect("sealed");
        assert_eq!(seal.algorithm, "aes-256-gcm");
        assert_eq!(seal.nonce.len(), 12);
        assert!(record.blob.is_none());
        assert!(holds_marker(&encode_cell(&cell).unwrap()));
        assert!(!holds_marker(&record.payload), "plaintext in the snapshot");
        assert_eq!(opened::<Counter>(&id("a"), &record, Some(&key)), cell);
    }

    #[test]
    fn two_builds_of_one_cell_use_different_nonces() {
        let cell = counter_cell();
        let key = AgentKey::generate().unwrap();
        let first = build::<Counter>("t", 2, &id("a"), &cell, Some(&key)).unwrap();
        let second = build::<Counter>("t", 2, &id("a"), &cell, Some(&key)).unwrap();
        assert_ne!(first.encryption, second.encryption);
        assert_ne!(first.payload, second.payload);
    }

    #[test]
    fn erased_cell_builds_the_marker() {
        let cell = AgentCell::<Counter> {
            next_seq: 9,
            erased: true,
            ..AgentCell::default()
        };
        let key = AgentKey::generate().unwrap();
        for key in [None, Some(&key)] {
            let record = build::<Counter>("t", 2, &id("a"), &cell, key).unwrap();
            assert_eq!(
                record,
                SnapshotRecord::erased_marker(9, Counter::SCHEMA_VERSION)
            );
        }
    }

    #[tokio::test]
    async fn payload_over_the_threshold_is_offloaded_after_sealing() {
        let store = ObjectBlobStore::memory();
        let opts = BlobOptions { threshold: 10 };
        let key = AgentKey::generate().unwrap();
        let a = id("a");
        let sealed = build::<Counter>("t", 2, &a, &counter_cell(), Some(&key)).unwrap();
        let mut record = sealed.clone();
        offload(&store, &opts, &a, &mut record).await.unwrap();
        assert!(record.payload.is_empty(), "payload left in the record");
        let blob = record.blob.clone().expect("a blob reference");
        assert_eq!(blob.media_type, "application/octet-stream");
        assert_eq!(blob.size, sealed.payload.len() as u64);
        let stored = store
            .get(&BlobRef {
                hash: blob.hash.as_slice().try_into().unwrap(),
                size: blob.size,
                media_type: blob.media_type.clone(),
            })
            .await
            .unwrap();
        assert_eq!(stored, sealed.payload, "the blob holds the ciphertext");
        assert_eq!(
            SnapshotRecord {
                payload: sealed.payload.clone(),
                blob: None,
                ..record
            },
            sealed
        );

        // A plain payload is JSON; one of at most the threshold stays.
        let mut plain = build::<Counter>("t", 2, &a, &counter_cell(), None).unwrap();
        offload(&store, &opts, &a, &mut plain).await.unwrap();
        assert_eq!(plain.blob.unwrap().media_type, "application/json");
        let mut small = build::<Counter>("t", 2, &a, &counter_cell(), None).unwrap();
        let opts = BlobOptions {
            threshold: small.payload.len(),
        };
        offload(&store, &opts, &a, &mut small).await.unwrap();
        assert!(small.blob.is_none() && !small.payload.is_empty());
    }

    /// State whose encoding fails with an error that quotes it.
    #[derive(Clone, Default, Deserialize)]
    struct Secret(String);

    impl Serialize for Secret {
        fn serialize<S: Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom(format!(
                "cannot encode {}",
                self.0
            )))
        }
    }

    struct Unencodable;

    impl Agent for Unencodable {
        const TYPE: &'static str = "unencodable";
        type State = Secret;
        type Command = ();
        type Event = ();

        fn handle(
            _state: &Secret,
            _input: truso_core::Input<()>,
            _ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<()> {
            truso_core::Decision::Reject("no".into())
        }

        fn apply(_state: &mut Secret, _event: &()) {}
    }

    #[test]
    fn build_error_and_record_debug_hold_no_state() {
        let cell = AgentCell::<Unencodable> {
            state: Secret("marker".into()),
            ..AgentCell::default()
        };
        let key = AgentKey::generate().unwrap();
        for key in [None, Some(&key)] {
            let err = build::<Unencodable>("t", 2, &id("a"), &cell, key).unwrap_err();
            assert!(
                matches!(&err, RuntimeError::Snapshot { agent_type, partition: 2, agent, .. }
                    if agent_type == "t" && agent == "a"),
                "{err:?}"
            );
            assert!(!format!("{err}").contains("marker"), "{err}");
            assert!(!format!("{err:?}").contains("marker"), "{err:?}");
        }
        let record = build::<Counter>("t", 2, &id("a"), &counter_cell(), None).unwrap();
        assert!(holds_marker(&record.payload));
        let debug = format!("{record:?}");
        assert!(!debug.contains("marker"), "{debug}");
    }

    #[test]
    fn committed_adds_records_then_removes_covered_agents() {
        let (a, b) = (id("a"), id("b"));
        let mut tracker = Tracker::new(
            HashMap::from([(
                a.clone(),
                Dirty {
                    offset: 3,
                    count: 2,
                },
            )]),
            5,
            None,
        );
        // Both agents have records in the unit; it snapshots a.
        tracker.committed(
            &[(&a, 5), (&b, 6), (&a, 7)],
            &HashSet::from([a.clone()]),
            None,
        );
        assert_eq!(tracker.dirty(&a), None);
        assert_eq!(
            tracker.dirty(&b),
            Some(Dirty {
                offset: 6,
                count: 1
            })
        );
        // A covered agent with no record in the unit ends clean too.
        let mut tracker = Tracker::new(
            HashMap::from([(
                a.clone(),
                Dirty {
                    offset: 3,
                    count: 2,
                },
            )]),
            5,
            None,
        );
        tracker.committed(&[(&b, 5)], &HashSet::from([a.clone()]), None);
        assert_eq!(tracker.dirty(&a), None);
        assert_eq!(
            tracker.dirty(&b),
            Some(Dirty {
                offset: 5,
                count: 1
            })
        );
    }

    #[test]
    fn first_record_of_a_clean_agent_sets_its_dirty_offset_and_later_ones_only_count() {
        let (a, b) = (id("a"), id("b"));
        let mut tracker = Tracker::default();
        tracker.committed(&[(&a, 10), (&a, 11)], &HashSet::new(), None);
        assert_eq!(
            tracker.dirty(&a),
            Some(Dirty {
                offset: 10,
                count: 2
            })
        );
        tracker.committed(&[(&b, 13), (&a, 14)], &HashSet::new(), None);
        assert_eq!(
            tracker.dirty(&a),
            Some(Dirty {
                offset: 10,
                count: 3
            })
        );
        assert_eq!(
            tracker.dirty(&b),
            Some(Dirty {
                offset: 13,
                count: 1
            })
        );
        assert_eq!(tracker.head, 15);
        // The count saturates.
        let mut tracker = Tracker::new(
            HashMap::from([(
                a.clone(),
                Dirty {
                    offset: 1,
                    count: u32::MAX,
                },
            )]),
            2,
            None,
        );
        tracker.committed(&[(&a, 2)], &HashSet::new(), None);
        assert_eq!(
            tracker.dirty(&a),
            Some(Dirty {
                offset: 1,
                count: u32::MAX
            })
        );
    }

    #[test]
    fn committed_without_records_keeps_head_and_sets_the_watermark() {
        let a = id("a");
        let dirty = HashMap::from([(
            a.clone(),
            Dirty {
                offset: 4,
                count: 1,
            },
        )]);
        let mut tracker = Tracker::new(dirty.clone(), 9, Some(2));
        // A unit without records that writes no watermark changes nothing.
        tracker.committed(&[], &HashSet::new(), None);
        assert_eq!(tracker, Tracker::new(dirty.clone(), 9, Some(2)));
        // One that writes a watermark records it; head stays.
        tracker.committed(&[], &HashSet::new(), Some(4));
        assert_eq!(tracker, Tracker::new(dirty, 9, Some(4)));
        // One that snapshots the agent leaves it clean.
        tracker.committed(&[], &HashSet::from([a.clone()]), Some(9));
        assert_eq!(tracker, Tracker::new(HashMap::new(), 9, Some(9)));
    }
}
