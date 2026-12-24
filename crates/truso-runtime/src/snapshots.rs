//! Snapshots of a partition's agents: when the runner writes them (the
//! [`SnapshotPolicy`]), how one is built from an agent's cell, and the
//! bookkeeping behind both, which agents have journal records their latest
//! snapshot does not cover (they are dirty), from which offset, and the last
//! watermark written.

use std::collections::{HashMap, HashSet};

use truso_blob::{BlobError, BlobRef, BlobStore};
use truso_core::codec::json_decode_fault;
use truso_core::{Agent, AgentCell, AgentId, NotMigrated};
use truso_crypt::{Aad, AgentKey};
use truso_storage::{AgentKeys, SNAPSHOT_FORMAT, SnapshotBlob, SnapshotRecord, SnapshotSeal};

use crate::RuntimeError;
use crate::blobs::{self, BlobOptions};
use crate::store::{CellHead, decode_cell_at, decode_head, encode_cell};

/// The oldest snapshot format this node reads: format 1 payloads read with
/// an empty conversation, format 1 and 2 payloads with no pending
/// regeneration, format 1 to 3 payloads with no timers or waits, format 1 to
/// 4 payloads with no asks or remembered command ids. A snapshot of an older
/// format makes recovery ignore the partition's snapshots.
pub(crate) const OLDEST_SNAPSHOT_FORMAT: u32 = 1;

/// The most snapshots one unit of work puts for the forced pass and for
/// agents evicted as idle, together: more stragglers are committed first in
/// extra units of at most this many, more evicted agents wait for later units.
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
    ///
    /// A dirty agent evicted from memory for idleness
    /// ([`crate::Passivation::idle_after`]) is snapshotted with one of the
    /// partition's next batches, without waiting to fall this far behind.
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
    // The serializer's message may quote the state: only its category is kept.
    let plain = encode_cell(cell).map_err(|e| {
        let reason = format!("the cell does not encode ({:?})", e.classify());
        build_failed(agent_type, partition, agent_id, reason)
    })?;
    record_of::<A>(agent_type, partition, agent_id, cell.next_seq, plain, key)
}

/// The snapshot [`build`] gives for the cell `stored` encodes, the bytes the
/// partition's store holds for the agent, written under the node's schema
/// version. The state is not decoded: only the cell's next seq and whether
/// it is erased are read.
///
/// Fails with [`RuntimeError::Snapshot`] if those cannot be read or the cell
/// cannot be sealed; the error holds none of the bytes.
pub(crate) fn build_stored<A: Agent>(
    agent_type: &str,
    partition: i32,
    agent_id: &AgentId,
    stored: Vec<u8>,
    key: Option<&AgentKey>,
) -> Result<SnapshotRecord, RuntimeError> {
    // serde's own text would quote the cell's plaintext.
    let CellHead { next_seq, erased } = decode_head(&stored).map_err(|e| {
        let fault = json_decode_fault(&e, stored.len());
        let reason = format!("the stored cell does not decode: {fault}");
        build_failed(agent_type, partition, agent_id, reason)
    })?;
    if erased {
        return Ok(SnapshotRecord::erased_marker(next_seq, A::SCHEMA_VERSION));
    }
    record_of::<A>(agent_type, partition, agent_id, next_seq, stored, key)
}

/// The error of a snapshot that cannot be built, for `reason`, which holds
/// no state.
fn build_failed(
    agent_type: &str,
    partition: i32,
    agent_id: &AgentId,
    reason: String,
) -> RuntimeError {
    RuntimeError::Snapshot {
        agent_type: agent_type.to_owned(),
        partition,
        agent: agent_id.to_string(),
        reason,
    }
}

/// The snapshot of a cell not erased, at `next_seq` and encoded as `plain`;
/// sealed with `key` if there is one ([`build`]).
fn record_of<A: Agent>(
    agent_type: &str,
    partition: i32,
    agent_id: &AgentId,
    next_seq: u64,
    plain: Vec<u8>,
    key: Option<&AgentKey>,
) -> Result<SnapshotRecord, RuntimeError> {
    let mut record = SnapshotRecord {
        next_seq,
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
            next_seq,
        };
        let sealed = truso_crypt::seal(key, &aad, &record.payload).map_err(|_| {
            let reason = "the cell could not be sealed".to_owned();
            build_failed(agent_type, partition, agent_id, reason)
        })?;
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
/// [`BlobError::Unavailable`] is tried [`blobs::MAX_BLOB_ATTEMPTS`] times in
/// all; on failure, the store's error is returned and `record` is
/// unchanged.
pub(crate) async fn offload(
    store: &dyn BlobStore,
    opts: &BlobOptions,
    agent_id: &AgentId,
    record: &mut SnapshotRecord,
) -> Result<(), BlobError> {
    if record.blob.is_some() || record.payload.len() <= opts.threshold {
        return Ok(());
    }
    let media_type = if record.encryption.is_some() {
        "application/octet-stream"
    } else {
        "application/json"
    };
    let stalled = format!("snapshot of agent {agent_id}");
    let blob = blobs::with_retries(&stalled, || store.put(&record.payload, media_type)).await?;
    record.payload = Vec::new();
    record.blob = Some(SnapshotBlob {
        hash: blob.hash.to_vec(),
        size: blob.size,
        media_type: blob.media_type,
    });
    Ok(())
}

/// What [`open`] made of a snapshot record. Not `Debug`: a cell holds
/// the agent's state.
pub(crate) enum Opened<A: Agent> {
    /// The agent's cell, as of the record's `next_seq`.
    Cell(AgentCell<A>),
    /// Erased marker: the cell a full replay gives for an erased agent at this seq.
    Erased(AgentCell<A>),
    /// The record names a key the agent does not hold: not opened, its blob not fetched.
    KeyMissing {
        /// The record's `next_seq`.
        next_seq: u64,
        /// The id of the key the record names.
        key_id: String,
    },
    /// The record is of an older schema version than the node's and its
    /// state was not migrated, for this reason.
    Unmigrated(NotMigrated),
}

/// Whether `record`, a snapshot of `agent_id`, names a key the agent does
/// not hold in `keys`: it has no key, or another one.
pub(crate) fn key_missing(keys: &AgentKeys, agent_id: &str, record: &SnapshotRecord) -> bool {
    record
        .key_id
        .as_ref()
        .is_some_and(|key_id| keys.get(agent_id).is_none_or(|key| key.id() != key_id))
}

/// Opens `record`, the snapshot of agent `agent_id` of partition
/// `partition` of agent type `agent_type`. Fetches the blob if any, opens
/// the seal, decodes the cell at the record's schema version
/// ([`decode`]). Does not check versions: the caller refuses a
/// record newer than the node first.
///
/// An erased marker gives the cell a full replay gives for an erased agent
/// at the marker's `next_seq` ([`Opened::Erased`]). A record naming a key
/// the agent does not hold in `keys` is not opened and its blob is not
/// fetched ([`Opened::KeyMissing`]). Neither is decoded, so neither is
/// migrated.
///
/// A record of an older schema version than the node's
/// ([`Agent::SCHEMA_VERSION`]) has its state migrated
/// ([`truso_core::migrated_state`]) and opens as [`Opened::Cell`]; one whose
/// state is not migrated opens as [`Opened::Unmigrated`], with the reason.
///
/// A seal that does not open under the agent's key is
/// [`RuntimeError::Decrypt`], its seq the record's `next_seq`. A payload
/// that does not decode, a decoded `next_seq` that differs from the
/// record's, a sealed record without a key id, a record naming a key and
/// not sealed, a blob that cannot be fetched or a blob reference without a
/// blob store is [`RuntimeError::Snapshot`]. No error holds the payload.
pub(crate) async fn open<A: Agent>(
    blobs: Option<&dyn BlobStore>,
    keys: &AgentKeys,
    agent_type: &str,
    partition: i32,
    agent_id: &AgentId,
    record: SnapshotRecord,
) -> Result<Opened<A>, RuntimeError> {
    let next_seq = record.next_seq;
    if record.erased {
        return Ok(Opened::Erased(erased_cell(next_seq)));
    }
    if key_missing(keys, agent_id.as_str(), &record) {
        let key_id = record.key_id.unwrap_or_default();
        return Ok(Opened::KeyMissing { next_seq, key_id });
    }
    let failed = |reason: String| RuntimeError::Snapshot {
        agent_type: agent_type.to_owned(),
        partition,
        agent: agent_id.to_string(),
        reason,
    };
    // Not missing: a key id names the key the agent holds.
    let key = record
        .key_id
        .as_ref()
        .and_then(|_| keys.get(agent_id.as_str()));
    let seal = match (key, record.encryption) {
        (Some(key), Some(seal)) => Some((key, seal)),
        (None, None) => None,
        (None, Some(_)) => return Err(failed("a sealed snapshot names no key".to_owned())),
        (Some(_), None) => {
            return Err(failed(
                "a snapshot names a key and is not sealed".to_owned(),
            ));
        }
    };
    let mut payload = record.payload;
    if let Some(blob) = record.blob {
        let Some(store) = blobs else {
            return Err(failed(
                "the snapshot holds a blob reference and no blob store is configured".to_owned(),
            ));
        };
        let hash: [u8; 32] = blob.hash.as_slice().try_into().map_err(|_| {
            failed(format!(
                "its blob reference has a hash of {} bytes, expected 32",
                blob.hash.len()
            ))
        })?;
        let blob = BlobRef {
            hash,
            size: blob.size,
            media_type: blob.media_type,
        };
        let stalled = format!("snapshot of agent {agent_id}");
        payload = blobs::fetch(store, &blob, &stalled)
            .await
            .map_err(|e| failed(format!("its blob cannot be fetched: {e}")))?;
    }
    if let Some((key, seal)) = seal {
        let decrypt = || RuntimeError::Decrypt {
            agent_id: agent_id.to_string(),
            seq: next_seq,
        };
        if seal.algorithm != truso_crypt::ALGORITHM {
            return Err(decrypt());
        }
        let aad = Aad::Snapshot {
            agent_id: agent_id.as_str(),
            next_seq,
        };
        payload = truso_crypt::open(key, &aad, &seal.nonce, &payload).map_err(|_| decrypt())?;
    }
    let decoded = decode::<A>(
        agent_type,
        partition,
        agent_id,
        next_seq,
        record.schema_version,
        &payload,
    )?;
    Ok(match decoded {
        Ok(cell) => Opened::Cell(cell),
        Err(why) => Opened::Unmigrated(why),
    })
}

/// The cell a full replay gives for an erased agent at `next_seq`: what an
/// erased marker at that seq opens as.
pub(crate) fn erased_cell<A: Agent>(next_seq: u64) -> AgentCell<A> {
    AgentCell {
        next_seq,
        erased: true,
        ..AgentCell::default()
    }
}

/// Decodes `payload`, the plain (fetched and unsealed) payload of a
/// snapshot record of `agent_id` at `next_seq` and schema version
/// `written`, in partition `partition` of agent type `agent_type`: the
/// last step of [`open`]. The cell is decoded at `written`
/// ([`decode_cell_at`]), its state migrated if `written` is older than the
/// node's version; the inner `Err` says why it was not migrated.
///
/// A payload that does not decode, or whose `next_seq` differs from
/// `next_seq`, is [`RuntimeError::Snapshot`]; the error holds no payload.
pub(crate) fn decode<A: Agent>(
    agent_type: &str,
    partition: i32,
    agent_id: &AgentId,
    next_seq: u64,
    written: u32,
    payload: &[u8],
) -> Result<Result<AgentCell<A>, NotMigrated>, RuntimeError> {
    let failed = |reason: String| RuntimeError::Snapshot {
        agent_type: agent_type.to_owned(),
        partition,
        agent: agent_id.to_string(),
        reason,
    };
    // serde's own text would quote the cell's plaintext.
    let decoded = decode_cell_at::<A>(payload, written).map_err(|e| {
        failed(format!(
            "the payload does not decode: {}",
            json_decode_fault(&e, payload.len())
        ))
    })?;
    let cell = match decoded {
        Ok(cell) => cell,
        Err(why) => return Ok(Err(why)),
    };
    if cell.next_seq != next_seq {
        return Err(failed(format!(
            "the payload is at seq {} and the record at seq {next_seq}",
            cell.next_seq
        )));
    }
    Ok(Ok(cell))
}

/// The cell [`open`] gives for `record`, a snapshot of `agent_id` in
/// partition 2 of agent type `t`, sealed with `key` if it is sealed; no blob
/// store. Panics unless it opens as [`Opened::Cell`].
#[cfg(test)]
pub(crate) async fn open_cell<A: Agent>(
    agent_id: &AgentId,
    record: &SnapshotRecord,
    key: Option<&AgentKey>,
) -> AgentCell<A> {
    let keys: AgentKeys = key
        .map(|key| (agent_id.to_string(), key.clone()))
        .into_iter()
        .collect();
    match open::<A>(None, &keys, "t", 2, agent_id, record.clone()).await {
        Ok(Opened::Cell(cell)) => cell,
        Ok(_) => panic!("the snapshot is not a cell"),
        Err(e) => panic!("the snapshot does not open: {e}"),
    }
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
            ..AgentCell::default()
        }
    }

    #[tokio::test]
    async fn plain_cell_builds_its_encoded_cell() {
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
        assert_eq!(open_cell::<Counter>(&id("a"), &record, None).await, cell);
    }

    #[tokio::test]
    async fn cell_of_an_agent_with_a_key_is_sealed() {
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
        assert_eq!(
            open_cell::<Counter>(&id("a"), &record, Some(&key)).await,
            cell
        );
    }

    #[tokio::test]
    async fn format_1_payload_opens_with_an_empty_conversation() {
        let record = SnapshotRecord {
            next_seq: 3,
            schema_version: Counter::SCHEMA_VERSION,
            format: 1,
            erased: false,
            key_id: None,
            encryption: None,
            payload: br#"{"state":{"value":5},"next_seq":3,"pending_calls":{},"unknown_calls":[],"erased":false}"#
                .to_vec(),
            blob: None,
        };
        let cell = open_cell::<Counter>(&id("a"), &record, None).await;
        assert_eq!(cell.state, counter::State { value: 5 });
        assert_eq!(cell.next_seq, 3);
        assert_eq!(cell.conversation, truso_core::Conversation::default());
    }

    #[tokio::test]
    async fn sealed_snapshot_of_a_conversation_holds_no_text() {
        use truso_core::{ContextView, Conversation, Message, Turn};
        const MARK: &[u8] = b"SECRET-MARKER";
        let holds = |bytes: &[u8]| bytes.windows(MARK.len()).any(|w| w == MARK);
        let cell = AgentCell::<Counter> {
            state: counter::State { value: 2 },
            next_seq: 9,
            conversation: Conversation {
                view: Some(ContextView {
                    version: 1,
                    generator: "rolling".into(),
                    covers_up_to: 3,
                    summary: "SECRET-MARKER summary".into(),
                }),
                turns: vec![Turn {
                    seq: 5,
                    message: Message::user("SECRET-MARKER turn"),
                }],
                last_input_tokens: 40,
                call: None,
                compacting: None,
            },
            ..AgentCell::default()
        };
        assert!(
            holds(&encode_cell(&cell).unwrap()),
            "the test proves nothing"
        );
        let key = AgentKey::generate().unwrap();
        let record = build::<Counter>("t", 2, &id("a"), &cell, Some(&key)).unwrap();
        assert!(record.encryption.is_some());
        assert!(!holds(&record.payload), "plaintext in the snapshot");
        assert!(!format!("{record:?}").contains("SECRET-MARKER"));
        assert_eq!(
            open_cell::<Counter>(&id("a"), &record, Some(&key)).await,
            cell
        );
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

    /// [`build_stored`] of agent `a` of partition 2 of type `t`.
    fn stored(bytes: &[u8], key: Option<&AgentKey>) -> Result<SnapshotRecord, RuntimeError> {
        build_stored::<Counter>("t", 2, &id("a"), bytes.to_vec(), key)
    }

    #[test]
    fn build_stored_equals_build() {
        let cell = counter_cell();
        let built = build::<Counter>("t", 2, &id("a"), &cell, None).unwrap();
        assert_eq!(stored(&encode_cell(&cell).unwrap(), None).unwrap(), built);
        // The seq and the erased flag are the cell's, not the state's.
        let bytes = br#"{"state":{"next_seq":99,"erased":true},"next_seq":12,"pending_calls":{},"unknown_calls":[],"erased":false}"#;
        let record = stored(bytes, None).unwrap();
        assert_eq!((record.next_seq, record.erased), (12, false));
        assert_eq!(record.payload, bytes);
    }

    #[tokio::test]
    async fn build_stored_sealed_opens_to_the_cell() {
        let cell = counter_cell();
        let key = AgentKey::generate().unwrap();
        let record = stored(&encode_cell(&cell).unwrap(), Some(&key)).unwrap();
        assert_eq!(record.key_id.as_deref(), Some(key.id()));
        assert!(record.encryption.is_some());
        assert!(!holds_marker(&record.payload), "plaintext in the snapshot");
        let opened = open_cell::<Counter>(&id("a"), &record, Some(&key)).await;
        assert_eq!(opened, cell);
    }

    #[test]
    fn build_stored_of_an_erased_cell_is_the_marker() {
        let bytes = encode_cell(&erased_cell::<Counter>(9)).unwrap();
        let key = AgentKey::generate().unwrap();
        for key in [None, Some(&key)] {
            assert_eq!(
                stored(&bytes, key).unwrap(),
                SnapshotRecord::erased_marker(9, Counter::SCHEMA_VERSION)
            );
        }
    }

    #[test]
    fn build_stored_error_holds_no_content() {
        const SECRET: &str = "SECRET-MARKER";
        for bytes in [
            format!(r#""{SECRET}""#),
            SECRET.to_owned(),
            format!(r#"{{"state":"{SECRET}""#),
            format!(r#"{{"state":"{SECRET}","next_seq":3}}"#),
            format!(r#"{{"state":1,"next_seq":"{SECRET}","erased":false}}"#),
        ] {
            let err = stored(bytes.as_bytes(), None).unwrap_err();
            assert!(is_snapshot_error_of(&err, "a"), "another error");
            assert!(!format!("{err} {err:?}").contains(SECRET), "content");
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

    // ---- Opening snapshots -------------------------------------------------

    /// The key map holding `key` for agent `agent`.
    fn holding(agent: &str, key: &AgentKey) -> AgentKeys {
        AgentKeys::from([(agent.to_owned(), key.clone())])
    }

    /// Opens `record` as agent `agent` of partition 2 of type `t`.
    async fn open_as(
        blobs: Option<&dyn BlobStore>,
        keys: &AgentKeys,
        agent: &str,
        record: SnapshotRecord,
    ) -> Result<Opened<Counter>, RuntimeError> {
        open::<Counter>(blobs, keys, "t", 2, &id(agent), record).await
    }

    /// The error `opened` holds; panics if it holds none.
    fn error_of(opened: Result<Opened<Counter>, RuntimeError>) -> RuntimeError {
        match opened {
            Ok(_) => panic!("the snapshot opened"),
            Err(e) => e,
        }
    }

    /// Whether `err` is a [`RuntimeError::Snapshot`] of agent `agent` whose
    /// text and `Debug` hold no `marker`.
    fn is_snapshot_error_of(err: &RuntimeError, agent: &str) -> bool {
        let clean = !format!("{err}").contains("marker") && !format!("{err:?}").contains("marker");
        clean
            && matches!(err, RuntimeError::Snapshot { agent_type, partition: 2, agent: a, .. }
                if agent_type == "t" && a == agent)
    }

    #[tokio::test]
    async fn plain_and_sealed_snapshots_round_trip_through_build_and_open() {
        let cell = counter_cell();
        let key = AgentKey::generate().unwrap();
        let plain = build::<Counter>("t", 2, &id("a"), &cell, None).unwrap();
        let sealed = build::<Counter>("t", 2, &id("a"), &cell, Some(&key)).unwrap();
        // A plain snapshot opens with or without a key.
        for keys in [AgentKeys::new(), holding("a", &key)] {
            match open_as(None, &keys, "a", plain.clone()).await {
                Ok(Opened::Cell(opened)) => assert_eq!(opened, cell),
                _ => panic!("the plain snapshot did not open as a cell"),
            }
        }
        match open_as(None, &holding("a", &key), "a", sealed).await {
            Ok(Opened::Cell(opened)) => assert_eq!(opened, cell),
            _ => panic!("the sealed snapshot did not open as a cell"),
        }
    }

    #[tokio::test]
    async fn erased_marker_opens_as_what_replay_gives() {
        use truso_core::{Cause, Incoming, IncomingKind, Timestamp, apply_journal, step};
        let a = id("a");
        let incoming = |kind: IncomingKind, payload: &[u8]| Incoming {
            codec: if kind == IncomingKind::Command {
                "json".into()
            } else {
                truso_core::TEXT_CODEC.into()
            },
            kind,
            payload: payload.to_vec(),
            reason: None,
            call_id: None,
            command_id: None,
            cause: Cause {
                topic: "truso.t.commands".into(),
                partition: 2,
                offset: 0,
            },
            timestamp: Timestamp::from_millis(1),
        };
        // Records ending in `Erased`, folded as a full replay folds them.
        let mut live = AgentCell::<Counter>::default();
        let mut journal = Vec::new();
        for input in [
            incoming(IncomingKind::Command, br#"{"Add":{"amount":4}}"#),
            incoming(IncomingKind::Erase { allowed: true }, b""),
        ] {
            let out = step(&a, &live, input);
            for env in &out.journal {
                apply_journal(&mut live, env).unwrap();
            }
            journal.extend(out.journal);
        }
        assert_eq!(
            journal.last().map(|e| e.kind()),
            Some(truso_core::Kind::Erased)
        );
        let mut replayed = AgentCell::<Counter>::default();
        for env in &journal {
            apply_journal(&mut replayed, env).unwrap();
        }
        assert!(replayed.erased);
        let key = AgentKey::generate().unwrap();
        let marker = build::<Counter>("t", 2, &a, &live, Some(&key)).unwrap();
        assert!(marker.erased);
        // Opened without a key and with one: the marker names none.
        for keys in [AgentKeys::new(), holding("a", &key)] {
            match open_as(None, &keys, "a", marker.clone()).await {
                Ok(Opened::Erased(cell)) => assert_eq!(cell, replayed),
                _ => panic!("the marker did not open as erased"),
            }
        }
    }

    #[tokio::test]
    async fn sealed_snapshot_without_the_key_is_key_missing_and_fetches_no_blob() {
        let key = AgentKey::generate().unwrap();
        let memory = ObjectBlobStore::memory();
        let a = id("a");
        let mut record = build::<Counter>("t", 2, &a, &counter_cell(), Some(&key)).unwrap();
        offload(&memory, &BlobOptions { threshold: 0 }, &a, &mut record)
            .await
            .unwrap();
        assert!(record.blob.is_some());
        let failing =
            blobs::FailingStore::new(|| truso_blob::BlobError::Unavailable("down".into()));
        let opened = open_as(Some(&failing), &AgentKeys::new(), "a", record).await;
        match opened {
            Ok(Opened::KeyMissing { next_seq, key_id }) => {
                assert_eq!((next_seq, key_id.as_str()), (12, key.id()));
            }
            _ => panic!("not key missing"),
        }
        assert_eq!(
            failing.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a blob was fetched"
        );
        assert!(key_missing(
            &AgentKeys::new(),
            "a",
            &build::<Counter>("t", 2, &a, &counter_cell(), Some(&key)).unwrap()
        ));
    }

    #[tokio::test]
    async fn sealed_snapshot_with_another_key_id_is_key_missing() {
        let (key, other) = (AgentKey::generate().unwrap(), AgentKey::generate().unwrap());
        let record = build::<Counter>("t", 2, &id("a"), &counter_cell(), Some(&key)).unwrap();
        match open_as(None, &holding("a", &other), "a", record).await {
            Ok(Opened::KeyMissing { next_seq, key_id }) => {
                assert_eq!((next_seq, key_id.as_str()), (12, key.id()));
            }
            _ => panic!("not key missing"),
        }
    }

    #[tokio::test]
    async fn tampered_sealed_snapshot_is_a_decrypt_error() {
        let key = AgentKey::generate().unwrap();
        let mut record = build::<Counter>("t", 2, &id("a"), &counter_cell(), Some(&key)).unwrap();
        record.payload[0] ^= 1;
        let err = error_of(open_as(None, &holding("a", &key), "a", record.clone()).await);
        assert!(
            matches!(&err, RuntimeError::Decrypt { agent_id, seq: 12 } if agent_id == "a"),
            "{err:?}"
        );
        assert_eq!(err.to_string(), "record 12 of agent a does not decrypt");
        // Another algorithm name does not open either.
        let mut renamed = build::<Counter>("t", 2, &id("a"), &counter_cell(), Some(&key)).unwrap();
        renamed.encryption.as_mut().unwrap().algorithm = "rot13".into();
        let err = error_of(open_as(None, &holding("a", &key), "a", renamed).await);
        assert!(
            matches!(err, RuntimeError::Decrypt { seq: 12, .. }),
            "{err:?}"
        );
        // A sealed record that names no key.
        let mut nameless = build::<Counter>("t", 2, &id("a"), &counter_cell(), Some(&key)).unwrap();
        nameless.key_id = None;
        let err = error_of(open_as(None, &holding("a", &key), "a", nameless).await);
        assert!(is_snapshot_error_of(&err, "a"), "{err:?}");
        // A record that names the key and is not sealed.
        let mut unsealed = build::<Counter>("t", 2, &id("a"), &counter_cell(), None).unwrap();
        unsealed.key_id = Some(key.id().to_owned());
        let err = error_of(open_as(None, &holding("a", &key), "a", unsealed).await);
        assert!(is_snapshot_error_of(&err, "a"), "{err:?}");
    }

    #[tokio::test]
    async fn snapshot_moved_to_another_agent_or_seq_does_not_open() {
        let key = AgentKey::generate().unwrap();
        let record = build::<Counter>("t", 2, &id("a"), &counter_cell(), Some(&key)).unwrap();
        // Another agent holding the same key.
        let err = error_of(open_as(None, &holding("b", &key), "b", record.clone()).await);
        assert!(
            matches!(&err, RuntimeError::Decrypt { agent_id, seq: 12 } if agent_id == "b"),
            "{err:?}"
        );
        // Another seq.
        let moved = SnapshotRecord {
            next_seq: 13,
            ..record
        };
        let err = error_of(open_as(None, &holding("a", &key), "a", moved).await);
        assert!(
            matches!(err, RuntimeError::Decrypt { seq: 13, .. }),
            "{err:?}"
        );
        // A plain snapshot at another seq than its payload's.
        let plain = build::<Counter>("t", 2, &id("a"), &counter_cell(), None).unwrap();
        let moved = SnapshotRecord {
            next_seq: 13,
            ..plain
        };
        let err = error_of(open_as(None, &AgentKeys::new(), "a", moved).await);
        assert!(is_snapshot_error_of(&err, "a"), "{err:?}");
        assert!(err.to_string().contains("seq 12") && err.to_string().contains("seq 13"));
    }

    #[tokio::test]
    async fn offloaded_snapshot_is_fetched_and_one_without_a_blob_store_fails() {
        let key = AgentKey::generate().unwrap();
        let memory = ObjectBlobStore::memory();
        let a = id("a");
        let cell = counter_cell();
        for sealing in [None, Some(&key)] {
            let mut record = build::<Counter>("t", 2, &a, &cell, sealing).unwrap();
            offload(&memory, &BlobOptions { threshold: 0 }, &a, &mut record)
                .await
                .unwrap();
            assert!(record.blob.is_some() && record.payload.is_empty());
            let keys = holding("a", &key);
            match open_as(Some(&memory), &keys, "a", record.clone()).await {
                Ok(Opened::Cell(opened)) => assert_eq!(opened, cell),
                _ => panic!("the offloaded snapshot did not open"),
            }
            let err = error_of(open_as(None, &keys, "a", record.clone()).await);
            assert!(is_snapshot_error_of(&err, "a"), "{err:?}");
            // A store without the blob.
            let empty = ObjectBlobStore::memory();
            let err = error_of(open_as(Some(&empty), &keys, "a", record).await);
            assert!(is_snapshot_error_of(&err, "a"), "{err:?}");
        }
    }

    #[tokio::test]
    async fn undecodable_payload_is_a_snapshot_error_without_the_bytes() {
        let key = AgentKey::generate().unwrap();
        let plain = SnapshotRecord {
            payload: br#"{"state":{"value":"marker"},"next_seq":12}"#.to_vec(),
            ..build::<Counter>("t", 2, &id("a"), &counter_cell(), None).unwrap()
        };
        let err = error_of(open_as(None, &AgentKeys::new(), "a", plain.clone()).await);
        assert!(is_snapshot_error_of(&err, "a"), "{err:?}");
        // The same bytes sealed: the error holds no plaintext either.
        let sealed = truso_crypt::seal(
            &key,
            &Aad::Snapshot {
                agent_id: "a",
                next_seq: 12,
            },
            &plain.payload,
        )
        .unwrap();
        let record = SnapshotRecord {
            key_id: Some(key.id().to_owned()),
            encryption: Some(SnapshotSeal {
                algorithm: truso_crypt::ALGORITHM.to_owned(),
                nonce: sealed.nonce.to_vec(),
            }),
            payload: sealed.ciphertext,
            ..plain
        };
        let err = error_of(open_as(None, &holding("a", &key), "a", record).await);
        assert!(is_snapshot_error_of(&err, "a"), "{err:?}");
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

    // ---- Snapshots of an older schema version ------------------------------

    use crate::test_support::{
        BOOM, V1, V1State, V2, V2BadMigration, V2NoMigration, V2PanicMigration, V2State,
        silence_boom,
    };

    /// A V1 cell of agent `a` holding `value`, with a pending LLM call and an
    /// unknown call, at `next_seq` 12.
    fn v1_cell(value: i64) -> AgentCell<V1> {
        AgentCell {
            state: V1State { value },
            next_seq: 12,
            pending_calls: BTreeMap::from([(
                CallId::from("a:3"),
                PendingCall::Llm(LlmRequest::prompt("m", "p", 8)),
            )]),
            unknown_calls: BTreeSet::from([CallId::from("a:5")]),
            erased: false,
            ..AgentCell::default()
        }
    }

    /// Opens `record` as agent `a` of partition 2 of type `t` for `A`.
    async fn open_v<A: Agent>(
        keys: &AgentKeys,
        record: SnapshotRecord,
    ) -> Result<Opened<A>, RuntimeError> {
        open::<A>(None, keys, "t", 2, &id("a"), record).await
    }

    /// Asserts that `opened` is the migration of [`v1_cell`]`(5)`.
    fn assert_migrated(opened: Result<Opened<V2>, RuntimeError>) {
        match opened {
            Ok(Opened::Cell(cell)) => {
                let v1 = v1_cell(5);
                assert_eq!(cell.state, V2State { total: 5 });
                assert_eq!(cell.next_seq, v1.next_seq);
                assert_eq!(cell.pending_calls, v1.pending_calls);
                assert_eq!(cell.unknown_calls, v1.unknown_calls);
                assert!(!cell.erased);
            }
            Ok(_) => panic!("the snapshot did not open as a cell"),
            Err(e) => panic!("the snapshot does not open: {e}"),
        }
    }

    #[tokio::test]
    async fn older_snapshot_opens_migrated() {
        let record = build::<V1>("t", 2, &id("a"), &v1_cell(5), None).unwrap();
        assert_eq!(record.schema_version, 1);
        assert_migrated(open_v::<V2>(&AgentKeys::new(), record).await);
    }

    #[tokio::test]
    async fn older_sealed_snapshot_opens_migrated() {
        let key = AgentKey::generate().unwrap();
        let record = build::<V1>("t", 2, &id("a"), &v1_cell(5), Some(&key)).unwrap();
        assert!(record.encryption.is_some());
        assert_migrated(open_v::<V2>(&holding("a", &key), record).await);
    }

    #[tokio::test]
    async fn older_snapshot_without_a_migration_opens_unmigrated() {
        let record = build::<V1>("t", 2, &id("a"), &v1_cell(5), None).unwrap();
        match open_v::<V2NoMigration>(&AgentKeys::new(), record).await {
            Ok(Opened::Unmigrated(why)) => assert_eq!(why, NotMigrated::NoMigration),
            Ok(_) => panic!("the snapshot opened"),
            Err(e) => panic!("the snapshot does not open: {e}"),
        }
    }

    #[tokio::test]
    async fn unmigrated_and_errors_hold_no_state() {
        const MARKER: &str = "SECRET-MARKER";
        let clean = |text: String| assert!(!text.contains(MARKER), "{text}");
        let v1 = build::<V1>("t", 2, &id("a"), &v1_cell(5), None).unwrap();
        // A V1 cell whose state holds the marker: V2 migrates it into a
        // state that does not decode.
        let marked = SnapshotRecord {
            payload: format!(
                r#"{{"state":{{"value":"{MARKER}"}},"next_seq":12,"pending_calls":{{}},"unknown_calls":[],"erased":false}}"#
            )
            .into_bytes(),
            ..v1.clone()
        };
        let mut reasons = Vec::new();
        match open_v::<V2>(&AgentKeys::new(), marked.clone()).await {
            Ok(Opened::Unmigrated(why)) => {
                assert_eq!(why, NotMigrated::Undecodable);
                reasons.push(why);
            }
            _ => panic!("not unmigrated"),
        }
        match open_v::<V2NoMigration>(&AgentKeys::new(), marked.clone()).await {
            Ok(Opened::Unmigrated(why)) => reasons.push(why),
            _ => panic!("not unmigrated"),
        }
        match open_v::<V2BadMigration>(&AgentKeys::new(), marked.clone()).await {
            Ok(Opened::Unmigrated(why)) => reasons.push(why),
            _ => panic!("not unmigrated"),
        }
        {
            let _quiet = silence_boom();
            match open_v::<V2PanicMigration>(&AgentKeys::new(), marked.clone()).await {
                Ok(Opened::Unmigrated(why)) => {
                    assert_eq!(why, NotMigrated::Panicked);
                    reasons.push(why);
                }
                _ => panic!("not unmigrated"),
            }
        }
        for why in reasons {
            clean(format!("{why:?}"));
            clean(why.as_str().to_owned());
            assert!(!why.as_str().contains(BOOM), "{}", why.as_str());
        }
        // A payload that does not decode as a cell: an error naming no state.
        let broken = SnapshotRecord {
            payload: format!(r#"{{"state":{{"value":"{MARKER}"}},"next_seq":12}}"#).into_bytes(),
            ..v1
        };
        match open_v::<V2>(&AgentKeys::new(), broken).await {
            Err(err) => {
                assert!(
                    matches!(&err, RuntimeError::Snapshot { agent, .. } if agent == "a"),
                    "{err:?}"
                );
                clean(format!("{err}"));
                clean(format!("{err:?}"));
            }
            Ok(_) => panic!("the broken snapshot opened"),
        }
    }
}
