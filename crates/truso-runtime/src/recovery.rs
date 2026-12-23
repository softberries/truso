//! Rebuilding a partition's agent state from its local store and the tail
//! of its journal.

use std::collections::{HashMap, HashSet};
use std::iter::Peekable;
use std::mem;
use std::sync::Arc;

use truso_blob::{BlobError, BlobStore, MAX_BLOB_BYTES};
use truso_core::{
    Agent, AgentCell, AgentId, EffectRequest, Envelope, PendingCall, replay_reads_payload,
};
use truso_storage::{AgentKeys, JournalRead, SNAPSHOT_FORMAT, SnapshotRead, SnapshotRecord};

use crate::RuntimeError;
use crate::blobs;
use crate::crypt::decrypt_record;
use crate::snapshots::{self, Dirty, OLDEST_SNAPSHOT_FORMAT, Opened};
use crate::store::{BlockingStore, CATCH_UP_BATCH, Restored};

/// The state of one partition, as of the end of its journal.
pub(crate) struct Recovered<A: Agent> {
    /// Every agent with at least one journal record.
    pub cells: HashMap<AgentId, AgentCell<A>>,
    /// LLM and tool calls with a recorded intent and no recorded answer,
    /// taken from the cells.
    pub pending: Vec<(AgentId, EffectRequest)>,
    /// Journal records read and folded: those the store did not hold yet
    /// and no snapshot covers.
    pub replayed: usize,
    /// Why the store was wiped before the replay, if it was.
    pub wiped: Option<String>,
    /// The agents with a journal record replay reads that names a key they
    /// do not have: their records from that one on were folded without
    /// their payloads. Also the agents whose snapshot names a key they do
    /// not have: their cell is hollow, built from the snapshot's `next_seq`
    /// only.
    pub keyless: HashSet<AgentId>,
    /// The id of the key each agent's encrypted records or snapshot name,
    /// as the store holds them after the replay.
    pub key_ids: HashMap<AgentId, String>,
    /// The agents the store held as hollow before the replay
    /// ([`Restored::hollow`]): folded without their payloads by an earlier
    /// open, their key missing then and still.
    pub hollow: HashSet<AgentId>,
    /// The dirty agents: those the store held as dirty, and those with a
    /// record folded by the replay.
    pub dirty: HashMap<AgentId, Dirty>,
    /// The last watermark written to storage: as the store held it, or,
    /// without a store, as storage holds it (also when the snapshots were
    /// ignored).
    pub watermark: Option<i64>,
    /// The journal end offset recovery read to.
    pub end: i64,
    /// The snapshots recovery used: 0 when the store was used or the
    /// snapshots were ignored.
    pub from_snapshots: usize,
    /// Why the snapshots were ignored and the whole journal replayed, if
    /// they were.
    pub ignored: Option<String>,
}

/// Loads partition `partition`'s cells from `store`, then reads the journal
/// from the store's last applied record to its end, checks that record, folds
/// the records after it in and writes the result back to the store.
///
/// A store that does not match the journal is wiped first. Without a usable
/// store (wiped, or empty) the partition's snapshots are loaded from
/// `snapshots` ([`recover_without_store`]): the cells are built from them,
/// those of an older schema version migrated, and the journal is read from
/// the watermark; without snapshots or watermark, or when the snapshots are
/// ignored (one of a format older than any this node reads, or one whose
/// state was not migrated),
/// the whole journal is read.
///
/// Records to fold whose payload is in the blob store are resolved from
/// `blobs` first, for the kinds whose payload replay reads. The records are
/// resolved and folded in chunks of at most [`CATCH_UP_BATCH`] records and
/// at most [`MAX_BLOB_BYTES`] of payloads fetched from the blob store,
/// whichever limit comes first (see [`next_chunk`]), so the fetched
/// payloads of one chunk at most are held at once. A record with a reference fails
/// recovery with [`RuntimeError::Blob`] if its blob cannot be fetched, or if
/// there is no blob store.
///
/// An encrypted record whose payload replay reads is decrypted with its
/// agent's key in `keys` after its blob is resolved. If the agent does not
/// hold the key the record names, the agent is keyless from that record
/// on: its records are folded without their payloads and their blobs are
/// not fetched. A record that names the agent's key and does not open fails
/// recovery with [`RuntimeError::Decrypt`].
///
/// A store holding a hollow agent whose key `keys` holds again is wiped
/// first ([`PartitionStore::restore`]).
///
/// Open the partition's writer first: it aborts any unit of work a previous
/// owner left open, which could otherwise still commit below the end read.
///
/// [`PartitionStore::restore`]: crate::store::PartitionStore::restore
pub(crate) async fn recover<A: Agent>(
    reader: &dyn JournalRead,
    snapshots: &dyn SnapshotRead,
    blobs: Option<&dyn BlobStore>,
    keys: &AgentKeys,
    name: &str,
    partition: i32,
    store: &BlockingStore,
) -> Result<Recovered<A>, RuntimeError> {
    let (start, end) = reader.offsets(name, partition).await?;
    let present: HashSet<String> = keys.keys().cloned().collect();
    let restored = store
        .run(move |s| s.restore::<A>(start, end, &present))
        .await?;
    // Nothing applied and no cells: there is no store to resume.
    let applied = restored.from > 0 || !restored.cells.is_empty();
    if !applied {
        let wiped = restored.wiped;
        let part = Part {
            reader,
            snapshots,
            blobs,
            keys,
            name,
            partition,
            store,
        };
        return recover_without_store(part, start, end, wiped).await;
    }
    let records = reader
        .read_partition(name, partition, restored.read_from())
        .await?;
    let (restored, records, held) = store
        .run(move |s| {
            let mut restored = restored;
            let held = s.check_tail(&mut restored, &records)?;
            Ok((restored, records, held))
        })
        .await?;
    let Some(held) = held else {
        // Wiped: the store holds nothing any more.
        let part = Part {
            reader,
            snapshots,
            blobs,
            keys,
            name,
            partition,
            store,
        };
        return recover_without_store(part, start, end, restored.wiped).await;
    };
    let Restored {
        cells,
        key_ids,
        hollow,
        dirty,
        watermark,
        wiped,
        ..
    } = restored;
    let replayed = records.len() - held;
    let tail = records.into_iter().skip(held);
    let seed = Seed {
        cells,
        dirty,
        ..Seed::default()
    };
    let folded = fold_tail(blobs, keys, tail, store, seed, limits()).await?;
    let pending = pending_calls(&folded.cells);
    let mut all_key_ids = key_ids;
    all_key_ids.extend(folded.key_ids);
    Ok(Recovered {
        cells: folded.cells,
        pending,
        replayed,
        wiped,
        keyless: folded.keyless,
        key_ids: all_key_ids,
        hollow,
        dirty: folded.dirty,
        watermark,
        end,
        from_snapshots: 0,
        ignored: None,
    })
}

/// The partition [`recover`] recovers and what it reads it from.
struct Part<'a> {
    reader: &'a dyn JournalRead,
    snapshots: &'a dyn SnapshotRead,
    blobs: Option<&'a dyn BlobStore>,
    keys: &'a AgentKeys,
    name: &'a str,
    partition: i32,
    store: &'a BlockingStore,
}

/// The chunk limits of recovery: [`CATCH_UP_BATCH`] records,
/// [`MAX_BLOB_BYTES`] fetched.
fn limits() -> ChunkLimits {
    ChunkLimits {
        records: CATCH_UP_BATCH,
        bytes: MAX_BLOB_BYTES as u64,
    }
}

/// Recovers a partition whose store holds nothing (it was empty or wiped,
/// `wiped` saying why) from its snapshots and the journal, `start` and
/// `end` being the journal's offsets:
///
/// 1. Loads the snapshots and the watermark. Without either, the whole
///    journal is replayed.
/// 2. Checks the versions of every snapshot that is neither an erased
///    marker nor names a key its agent does not hold ([`check_versions`]):
///    one newer than the node's ([`Agent::SCHEMA_VERSION`],
///    [`SNAPSHOT_FORMAT`]) fails with [`RuntimeError::SnapshotVersion`];
///    else one of a format older than any the node reads (below
///    [`OLDEST_SNAPSHOT_FORMAT`]) makes recovery ignore every snapshot and
///    replay the whole journal ([`Recovered::ignored`]), the watermark
///    still reported. Formats 1 to 5 are all used: a payload
///    opens with nothing for what its format does not hold.
/// 3. Unless they are ignored, opens those of the checked snapshots that
///    are of an older schema version than the node's, in agent id order,
///    migrating their state ([`snapshots::open`]). Migration is all or
///    nothing for the partition: the first snapshot whose state is not
///    migrated ([`Opened::Unmigrated`]) stops this pass and makes recovery
///    ignore every snapshot and replay the whole journal, as in step 2. A
///    snapshot that fails to open fails recovery. When two older snapshots
///    are both bad in different ways, the outcome depends on agent id
///    order: one that fails to open before a later unmigrated one fails
///    recovery; in the other order recovery falls back to a full replay.
///    Both outcomes are safe.
/// 4. Fails with [`RuntimeError::Truncated`] if the journal starts above
///    the offset to read it from: the watermark, or 0 without one or when
///    the whole journal is replayed (when a state was not migrated, why is
///    logged first). When the snapshots are used, fails with
///    [`RuntimeError::SnapshotsAhead`] if the journal ends below the
///    watermark or below the number of records the snapshots cover
///    ([`check_end`]), before the journal is read.
/// 5. Opens the snapshots step 3 did not open ([`snapshots::open`]) and
///    writes the cells, migrated ones included, to the store
///    ([`PartitionStore::seed`]). An agent whose snapshot names a key it
///    does not hold gets a hollow cell at the snapshot's `next_seq` and is
///    keyless. A migrated cell is not marked dirty and its snapshot is not
///    rewritten.
/// 6. Reads the journal from that offset and folds it in: a record of an
///    agent below its snapshot's `next_seq` is skipped, neither resolved,
///    decrypted nor counted in [`Recovered::replayed`]; it still advances
///    the store's applied offset. An agent's first folded record must be
///    at its cell's `next_seq` (0 without a snapshot), or recovery fails
///    with [`RuntimeError::Replay`].
///
/// [`PartitionStore::seed`]: crate::store::PartitionStore::seed
async fn recover_without_store<A: Agent>(
    part: Part<'_>,
    start: i64,
    end: i64,
    wiped: Option<String>,
) -> Result<Recovered<A>, RuntimeError> {
    let Part {
        reader,
        snapshots,
        blobs,
        keys,
        name,
        partition,
        store,
    } = part;
    let loaded = snapshots.load(name, partition).await?;
    let watermark = loaded.watermark;
    let mut records = loaded.snapshots;
    records.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    let mut ignored = check_versions::<A>(keys, name, partition, &records)?;
    // Step 3: the older snapshots are migrated, all of them or none.
    let mut opened: HashMap<String, Opened<A>> = HashMap::new();
    let mut unmigrated = false;
    if ignored.is_none() {
        for (agent, record) in records.iter_mut() {
            if !checked(keys, agent, record) || record.schema_version >= A::SCHEMA_VERSION {
                continue;
            }
            // The payload moves to `open`; the record keeps its `next_seq`
            // for `check_end`, and its cell is taken from `opened`.
            let taken = SnapshotRecord {
                payload: mem::take(&mut record.payload),
                ..record.clone()
            };
            let agent_id = AgentId::from(agent.as_str());
            match snapshots::open::<A>(blobs, keys, name, partition, &agent_id, taken).await? {
                Opened::Unmigrated(why) => {
                    ignored = Some(format!(
                        "snapshot of agent {agent} has schema version {}, older than this \
                         node's {}, and was not migrated ({}); all snapshots are ignored",
                        record.schema_version,
                        A::SCHEMA_VERSION,
                        why.as_str()
                    ));
                    unmigrated = true;
                    opened.clear();
                    break;
                }
                cell => {
                    opened.insert(agent.clone(), cell);
                }
            }
        }
    }
    let used = ignored.is_none() && !(records.is_empty() && watermark.is_none());
    let needed = if used { watermark.unwrap_or(0) } else { 0 };
    if start > needed {
        if let (true, Some(reason)) = (unmigrated, &ignored) {
            tracing::warn!(
                agent_type = name,
                partition,
                %reason,
                "snapshots ignored; the whole journal is needed and it is truncated"
            );
        }
        return Err(RuntimeError::Truncated {
            agent_type: name.to_owned(),
            partition,
            needed,
            start,
        });
    }
    if used {
        check_end(name, partition, needed, &records, end)?;
    }
    if !used {
        // A full replay, as without snapshots.
        let tail = reader.read_partition(name, partition, 0).await?;
        let replayed = tail.len();
        let folded = fold_tail(
            blobs,
            keys,
            tail.into_iter(),
            store,
            Seed::default(),
            limits(),
        )
        .await?;
        let pending = pending_calls(&folded.cells);
        return Ok(Recovered {
            cells: folded.cells,
            pending,
            replayed,
            wiped,
            keyless: folded.keyless,
            key_ids: folded.key_ids,
            hollow: HashSet::new(),
            dirty: folded.dirty,
            watermark,
            end,
            from_snapshots: 0,
            ignored,
        });
    }
    let from_snapshots = records.len();
    let mut seed = Seed::default();
    for (agent, record) in records {
        let agent_id = AgentId::from(agent.as_str());
        let key_id = record.key_id.clone();
        seed.covered.insert(agent_id.clone(), record.next_seq);
        let next = match opened.remove(&agent) {
            Some(early) => early,
            None => snapshots::open::<A>(blobs, keys, name, partition, &agent_id, record).await?,
        };
        let cell = match next {
            Opened::Cell(cell) => {
                if let Some(key_id) = key_id {
                    seed.key_ids.insert(agent_id.clone(), key_id);
                }
                cell
            }
            Opened::Erased(cell) => cell,
            Opened::KeyMissing { next_seq, key_id } => {
                seed.keyless.insert(agent_id.clone());
                seed.key_ids.insert(agent_id.clone(), key_id);
                AgentCell {
                    next_seq,
                    ..AgentCell::default()
                }
            }
            // Unreachable: step 3 already opened every checked snapshot of
            // an older schema version (its cell is taken from `opened`
            // above); an unchecked one (an erased marker, or one naming a
            // key its agent lacks) opens before any migration, and one at
            // the node's version is never migrated, so neither comes back
            // unmigrated. Kept as an error rather than a panic.
            Opened::Unmigrated(why) => {
                return Err(RuntimeError::Snapshot {
                    agent_type: name.to_owned(),
                    partition,
                    agent,
                    reason: format!("its state was not migrated ({})", why.as_str()),
                });
            }
        };
        seed.cells.insert(agent_id, cell);
    }
    let (cells, key_ids, hollow) = (
        seed.cells.clone(),
        seed.key_ids.clone(),
        seed.keyless.clone(),
    );
    store
        .run(move |s| s.seed(&cells, &key_ids, &hollow, watermark))
        .await?;
    let tail = reader.read_partition(name, partition, needed).await?;
    let replayed = tail.iter().filter(|(_, env)| !seed.covers(env)).count();
    let empty = tail.is_empty();
    let folded = fold_tail(blobs, keys, tail.into_iter(), store, seed, limits()).await?;
    store
        .run(move |s| s.seeded(empty.then_some(needed)))
        .await?;
    let pending = pending_calls(&folded.cells);
    Ok(Recovered {
        cells: folded.cells,
        pending,
        replayed,
        wiped,
        keyless: folded.keyless,
        key_ids: folded.key_ids,
        hollow: HashSet::new(),
        dirty: folded.dirty,
        watermark,
        end,
        from_snapshots,
        ignored: None,
    })
}

/// Checks that the journal of partition `partition` of agent type `name`,
/// ending at `end`, reaches what the snapshots recovery uses show it
/// reached ([`recover_without_store`], step 4), or fails with
/// [`RuntimeError::SnapshotsAhead`]:
///
/// - `watermark`, the offset recovery reads from: it is never above the
///   journal end the unit that wrote it saw;
/// - the number of journal records `records` cover: an agent's records
///   have seqs from 1 up, one per record, so its snapshot at `next_seq`
///   covers `next_seq - 1` records, each at its own offset below the end.
///   Offsets are never reused, so a journal cut at its tail or recreated
///   while the snapshots were kept ends lower.
///
/// Snapshots carry no offset, so a journal cut above both bounds, or
/// recreated and grown past them, is not detected here.
fn check_end(
    name: &str,
    partition: i32,
    watermark: i64,
    records: &[(String, SnapshotRecord)],
    end: i64,
) -> Result<(), RuntimeError> {
    let covered = records
        .iter()
        .map(|(_, record)| record.next_seq.saturating_sub(1))
        .fold(0_u64, u64::saturating_add);
    let needed = watermark.max(i64::try_from(covered).unwrap_or(i64::MAX));
    if needed > end {
        return Err(RuntimeError::SnapshotsAhead {
            agent_type: name.to_owned(),
            partition,
            needed,
            end,
        });
    }
    Ok(())
}

/// Checks the versions of `records`, the snapshots of partition
/// `partition` of agent type `name` in agent id order, against the node's
/// ([`recover_without_store`], step 2). Erased markers and snapshots that
/// name a key their agent does not hold in `keys` are not checked
/// ([`checked`]). Fails if one is of a newer schema version or format
/// (above [`SNAPSHOT_FORMAT`]). Returns why the snapshots are ignored, if
/// one is of a format below [`OLDEST_SNAPSHOT_FORMAT`] (0, never written).
/// A format from [`OLDEST_SNAPSHOT_FORMAT`] to [`SNAPSHOT_FORMAT`] is read,
/// and an older schema version is not a reason to ignore them either: such
/// a snapshot is migrated (step 3).
fn check_versions<A: Agent>(
    keys: &AgentKeys,
    name: &str,
    partition: i32,
    records: &[(String, SnapshotRecord)],
) -> Result<Option<String>, RuntimeError> {
    let (node_schema, node_format) = (A::SCHEMA_VERSION, SNAPSHOT_FORMAT);
    let candidates = || {
        records
            .iter()
            .filter(|(agent, record)| checked(keys, agent, record))
    };
    if let Some((agent, record)) = candidates()
        .find(|(_, record)| record.schema_version > node_schema || record.format > node_format)
    {
        return Err(RuntimeError::SnapshotVersion {
            agent_type: name.to_owned(),
            partition,
            agent: agent.clone(),
            found_schema: record.schema_version,
            found_format: record.format,
            node_schema,
            node_format,
        });
    }
    Ok(candidates()
        .find(|(_, record)| record.format < OLDEST_SNAPSHOT_FORMAT)
        .map(|(agent, record)| {
            format!(
                "snapshot of agent {agent} has format {}, older than format \
                 {OLDEST_SNAPSHOT_FORMAT}, the oldest this node reads",
                record.format
            )
        }))
}

/// Whether `record`, the snapshot of `agent`, has its versions checked and
/// its state migrated: it is neither an erased marker nor names a key its
/// agent does not hold in `keys`.
fn checked(keys: &AgentKeys, agent: &str, record: &SnapshotRecord) -> bool {
    !record.erased && !snapshots::key_missing(keys, agent, record)
}

/// How much of the journal tail recovery resolves and folds at once.
#[derive(Clone, Copy, Debug)]
struct ChunkLimits {
    /// The most records in a chunk.
    records: usize,
    /// The most payload bytes a chunk fetches from the blob store, unless
    /// its one record fetches more.
    bytes: u64,
}

/// What [`fold_tail`] starts from.
struct Seed<A: Agent> {
    /// The cells the tail is folded into.
    cells: HashMap<AgentId, AgentCell<A>>,
    /// The dirty agents the tail's records are counted in.
    dirty: HashMap<AgentId, Dirty>,
    /// The agents already keyless: their records are folded opaque.
    keyless: HashSet<AgentId>,
    /// The key ids already known, by agent.
    key_ids: HashMap<AgentId, String>,
    /// The `next_seq` of each agent's snapshot: its records below it are
    /// skipped.
    covered: HashMap<AgentId, u64>,
}

impl<A: Agent> Default for Seed<A> {
    fn default() -> Self {
        Seed {
            cells: HashMap::new(),
            dirty: HashMap::new(),
            keyless: HashSet::new(),
            key_ids: HashMap::new(),
            covered: HashMap::new(),
        }
    }
}

impl<A: Agent> Seed<A> {
    /// Whether `env` is below its agent's snapshot's `next_seq`.
    fn covers(&self, env: &Envelope) -> bool {
        covers(&self.covered, env)
    }
}

/// Whether `env` is below the `next_seq` of its agent in `covered`.
fn covers(covered: &HashMap<AgentId, u64>, env: &Envelope) -> bool {
    covered
        .get(&AgentId::from(env.agent_id.as_str()))
        .is_some_and(|next| env.seq < *next)
}

/// What [`fold_tail`] gives.
struct Folded<A: Agent> {
    /// The cells, with the whole tail folded in.
    cells: HashMap<AgentId, AgentCell<A>>,
    /// The agents keyless at the start and those found keyless in the tail
    /// ([`Recovered::keyless`]).
    keyless: HashSet<AgentId>,
    /// The key ids known at the start, and that of each agent with an
    /// encrypted record folded from the tail.
    key_ids: HashMap<AgentId, String>,
    /// The dirty agents, with the tail's folded records counted.
    dirty: HashMap<AgentId, Dirty>,
    /// The records skipped ([`Seed::covered`]), shared with each chunk's
    /// catch-up.
    covered: Arc<HashMap<AgentId, u64>>,
}

/// Resolves, decrypts and folds `tail`, in offset order, into
/// `seed.cells` (counting each folded record in `seed.dirty`) chunk by
/// chunk ([`next_chunk`]), writing each chunk's result to `store` before
/// the next chunk's payloads are fetched. Folding is the same as for one
/// chunk of every record: only where the store writes are cut depends on
/// `limits`.
///
/// A record below its agent's `next_seq` in `seed.covered` is skipped: not
/// resolved, decrypted or folded, but still applied in the store
/// ([`PartitionStore::catch_up`]).
///
/// A record replay reads whose key `keys` lacks makes its agent keyless:
/// the records before it are folded first, then the agent's records from it
/// on are folded opaque ([`PartitionStore::catch_up`]), unresolved and
/// undecrypted. The agents in `seed.keyless` are keyless from the start.
///
/// [`PartitionStore::catch_up`]: crate::store::PartitionStore::catch_up
async fn fold_tail<A: Agent>(
    blobs: Option<&dyn BlobStore>,
    keys: &AgentKeys,
    tail: impl Iterator<Item = (i64, Envelope)>,
    store: &BlockingStore,
    seed: Seed<A>,
    limits: ChunkLimits,
) -> Result<Folded<A>, RuntimeError> {
    let mut tail = tail.peekable();
    let mut folded = Folded {
        cells: seed.cells,
        keyless: seed.keyless,
        key_ids: seed.key_ids,
        dirty: seed.dirty,
        covered: Arc::new(seed.covered),
    };
    loop {
        let chunk = next_chunk(&mut tail, limits);
        if chunk.is_empty() {
            return Ok(folded);
        }
        // The records resolved and decrypted, not folded yet.
        let mut ready = Vec::with_capacity(chunk.len());
        for (offset, mut env) in chunk {
            if covers(&folded.covered, &env) {
                ready.push((offset, env));
                continue;
            }
            let agent_id = AgentId::from(env.agent_id.as_str());
            if let Some(enc) = &env.encryption {
                folded.key_ids.insert(agent_id.clone(), enc.key_id.clone());
            }
            let reads = replay_reads_payload(env.kind());
            if reads && !folded.keyless.contains(&agent_id) && key_missing(keys, &env) {
                // The records before this one fold as the agent was until now.
                fold_chunk(store, &mut folded, mem::take(&mut ready)).await?;
                folded.keyless.insert(agent_id.clone());
            }
            if !folded.keyless.contains(&agent_id) {
                resolve_blob(blobs, &mut env).await?;
                if reads {
                    // Not `KeyMissing`: checked above.
                    decrypt_record(keys, &mut env)?;
                }
            }
            ready.push((offset, env));
        }
        fold_chunk(store, &mut folded, ready).await?;
    }
}

/// Whether `env` is encrypted with a key its agent does not hold in `keys`.
fn key_missing(keys: &AgentKeys, env: &Envelope) -> bool {
    env.encryption.as_ref().is_some_and(|enc| {
        keys.get(&env.agent_id)
            .is_none_or(|key| key.id() != enc.key_id)
    })
}

/// Folds `records` into `folded.cells` through the store's catch-up, the
/// keyless agents opaque and the covered records skipped, counting the
/// folded ones in `folded.dirty`. Does nothing for no records.
async fn fold_chunk<A: Agent>(
    store: &BlockingStore,
    folded: &mut Folded<A>,
    records: Vec<(i64, Envelope)>,
) -> Result<(), RuntimeError> {
    if records.is_empty() {
        return Ok(());
    }
    let (cells, dirty) = (mem::take(&mut folded.cells), mem::take(&mut folded.dirty));
    let (opaque, key_ids) = (folded.keyless.clone(), folded.key_ids.clone());
    let covered = Arc::clone(&folded.covered);
    (folded.cells, folded.dirty) = store
        .run(move |s| {
            let (mut cells, mut dirty) = (cells, dirty);
            s.catch_up(
                &mut cells, &records, &opaque, &key_ids, &covered, &mut dirty,
            )?;
            Ok((cells, dirty))
        })
        .await?;
    Ok(())
}

/// The payload bytes replay fetches from the blob store for `env`: the size
/// its reference gives, for a kind whose payload replay reads; 0 otherwise.
/// The store refuses bytes whose length differs from the reference's.
fn fetched_bytes(env: &Envelope) -> u64 {
    match &env.blob {
        Some(blob) if replay_reads_payload(env.kind()) => blob.size,
        _ => 0,
    }
}

/// Takes the next chunk off `tail`: records in order, at most
/// `limits.records` of them, stopping before a record whose payload would
/// take the bytes the chunk fetches ([`fetched_bytes`]) over `limits.bytes`.
/// A chunk always holds at least one record, so a record over the byte
/// limit is a chunk of its own; it is empty only when `tail` is.
fn next_chunk(
    tail: &mut Peekable<impl Iterator<Item = (i64, Envelope)>>,
    limits: ChunkLimits,
) -> Vec<(i64, Envelope)> {
    let mut chunk = Vec::new();
    let mut bytes: u64 = 0;
    while chunk.len() < limits.records {
        let first = chunk.is_empty();
        let Some(record) = tail
            .next_if(|(_, env)| first || bytes.saturating_add(fetched_bytes(env)) <= limits.bytes)
        else {
            break;
        };
        bytes = bytes.saturating_add(fetched_bytes(&record.1));
        chunk.push(record);
    }
    chunk
}

/// Fetches from `blobs` the payload of `env` if it holds a blob reference
/// and replay reads its payload; otherwise the record keeps its reference.
/// Fails for a record with a reference if there is no blob store.
async fn resolve_blob(
    blobs: Option<&dyn BlobStore>,
    env: &mut Envelope,
) -> Result<(), RuntimeError> {
    if env.blob.is_none() {
        return Ok(());
    }
    let resolved = match blobs {
        None => Err(BlobError::Config(
            "a journal record holds a blob reference and no blob store is configured".into(),
        )),
        Some(store) if replay_reads_payload(env.kind()) => blobs::resolve(store, env).await,
        Some(_) => Ok(()),
    };
    resolved.map_err(|source| RuntimeError::Blob {
        agent_id: env.agent_id.clone(),
        seq: env.seq,
        source,
    })
}

/// The LLM calls, tool calls and regenerations `cells` hold as pending, as
/// effects to dispatch.
fn pending_calls<A: Agent>(
    cells: &HashMap<AgentId, AgentCell<A>>,
) -> Vec<(AgentId, EffectRequest)> {
    cells
        .iter()
        .flat_map(|(agent_id, cell)| {
            cell.pending_calls.iter().map(|(call_id, pending)| {
                let call_id = call_id.clone();
                let effect = match pending {
                    PendingCall::Llm(request) => EffectRequest::Llm {
                        call_id,
                        request: request.clone(),
                    },
                    PendingCall::Tool { request, retries } => EffectRequest::Tool {
                        call_id,
                        request: request.clone(),
                        retries: *retries,
                    },
                    PendingCall::Regenerate(regeneration) => EffectRequest::Regenerate {
                        call_id,
                        regeneration: regeneration.clone(),
                    },
                };
                (agent_id.clone(), effect)
            })
        })
        .collect()
}

/// Folds journal records, in offset order, into per-agent cells and collects
/// the calls the cells hold as pending at the end: a full replay, the
/// reference the store is checked against.
#[cfg(test)]
pub(crate) fn fold<A: Agent>(
    records: impl IntoIterator<Item = truso_core::Envelope>,
) -> Result<Recovered<A>, truso_core::ReplayError> {
    let mut cells: HashMap<AgentId, AgentCell<A>> = HashMap::new();
    let mut replayed = 0;
    for env in records {
        let agent_id = AgentId::from(env.agent_id.as_str());
        truso_core::apply_journal(cells.entry(agent_id).or_default(), &env)?;
        replayed += 1;
    }
    let pending = pending_calls(&cells);
    Ok(Recovered {
        cells,
        pending,
        replayed,
        wiped: None,
        keyless: HashSet::new(),
        key_ids: HashMap::new(),
        hollow: HashSet::new(),
        dirty: HashMap::new(),
        watermark: None,
        end: 0,
        from_snapshots: 0,
        ignored: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use counter::Counter;
    use echo_llm::EchoLlm;
    use truso_core::{
        Block, CallId, Cause, Envelope, Incoming, IncomingKind, Kind, LlmOutput, LlmRequest,
        Message, ReplayError, Role, StopReason, TEXT_CODEC, Timestamp, Usage, apply_journal, step,
    };

    fn incoming(kind: IncomingKind, payload: &[u8], call_id: Option<&CallId>) -> Incoming {
        Incoming {
            codec: if matches!(kind, IncomingKind::Command | IncomingKind::LlmResult) {
                "json".into()
            } else {
                TEXT_CODEC.into()
            },
            reason: (kind == IncomingKind::LlmFailed).then(|| "down".to_owned()),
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

    /// Runs `inputs` for `agent` through `step`, folding each step into `cells`;
    /// returns the journal written.
    fn run<A: Agent>(
        cells: &mut HashMap<AgentId, AgentCell<A>>,
        agent: &str,
        inputs: Vec<Incoming>,
    ) -> Vec<Envelope> {
        let id = AgentId::from(agent);
        let cell = cells.entry(id.clone()).or_default();
        let mut journal = Vec::new();
        for i in inputs {
            let out = step(&id, cell, i);
            for env in &out.journal {
                apply_journal(cell, env).unwrap();
            }
            journal.extend(out.journal);
        }
        journal
    }

    /// The JSON of an output whose one text block is `text`, as an
    /// `llm_result` command carries it.
    fn answer(text: &str) -> Vec<u8> {
        serde_json::to_vec(&LlmOutput {
            message: Message {
                role: Role::Assistant,
                content: vec![Block::Text { text: text.into() }],
            },
            stop: StopReason::EndTurn,
            usage: Usage::default(),
            model: "fake".into(),
            latency_ms: 0,
        })
        .unwrap()
    }

    #[test]
    fn fold_rebuilds_every_agent_of_the_partition() {
        let add = |n: i64| {
            incoming(
                IncomingKind::Command,
                format!(r#"{{"Add":{{"amount":{n}}}}}"#).as_bytes(),
                None,
            )
        };
        let mut live = HashMap::new();
        let mut journal = run::<Counter>(&mut live, "a", vec![add(1), add(2)]);
        journal.extend(run::<Counter>(
            &mut live,
            "b",
            vec![add(5), incoming(IncomingKind::Command, b"{", None)],
        ));
        journal.extend(run::<Counter>(&mut live, "a", vec![add(3)]));

        let rec = fold::<Counter>(journal).unwrap();
        assert_eq!(rec.cells, live);
        assert_eq!(rec.cells[&AgentId::from("a")].state.value, 6);
        assert!(rec.pending.is_empty());
    }

    #[test]
    fn fold_collects_llm_calls_without_a_result() {
        let ask = |t: &str| {
            incoming(
                IncomingKind::Command,
                format!(r#"{{"Ask":{{"text":"{t}"}}}}"#).as_bytes(),
                None,
            )
        };
        let mut live = HashMap::new();
        let mut journal = run::<EchoLlm>(&mut live, "e", vec![ask("one"), ask("two")]);
        let first = CallId::derive(&AgentId::from("e"), 2);
        let second = CallId::derive(&AgentId::from("e"), 4);
        journal.extend(run::<EchoLlm>(
            &mut live,
            "e",
            vec![incoming(
                IncomingKind::LlmResult,
                &answer("1"),
                Some(&first),
            )],
        ));

        let rec = fold::<EchoLlm>(journal).unwrap();
        assert_eq!(rec.cells, live);
        assert_eq!(rec.cells[&AgentId::from("e")].state.answers, ["1"]);
        assert_eq!(
            rec.pending,
            [(
                AgentId::from("e"),
                EffectRequest::Llm {
                    call_id: second,
                    request: LlmRequest::prompt("fake", "two", echo_llm::MAX_TOKENS),
                },
            )]
        );
    }

    #[test]
    fn fold_does_not_return_failed_calls() {
        let ask = incoming(IncomingKind::Command, br#"{"Ask":{"text":"one"}}"#, None);
        let mut live = HashMap::new();
        let mut journal = run::<EchoLlm>(&mut live, "e", vec![ask]);
        let call = CallId::derive(&AgentId::from("e"), 2);
        journal.extend(run::<EchoLlm>(
            &mut live,
            "e",
            vec![incoming(IncomingKind::LlmFailed, b"", Some(&call))],
        ));

        let rec = fold::<EchoLlm>(journal).unwrap();
        assert_eq!(rec.cells, live);
        assert!(rec.pending.is_empty());
    }

    #[test]
    fn fold_collects_tool_calls_without_an_outcome() {
        let request = truso_core::ToolRequest {
            tool: "lookup".into(),
            args: serde_json::json!({ "n": 1 }),
        };
        let call = CallId::derive(&AgentId::from("a"), 2);
        let record = |seq: u64, kind: Kind, call_id: Option<&CallId>, payload: Vec<u8>| Envelope {
            agent_id: "a".into(),
            seq,
            kind: kind as i32,
            payload,
            payload_codec: "json".into(),
            call_id: call_id.map(|c| c.as_str().to_owned()),
            ..Default::default()
        };
        let journal = vec![
            record(1, Kind::InputReceived, None, b"{}".to_vec()),
            record(
                2,
                Kind::ToolIntent,
                Some(&call),
                serde_json::to_vec(&request).unwrap(),
            ),
            record(3, Kind::InputReceived, Some(&call), Vec::new()),
            record(4, Kind::ToolRetry, Some(&call), Vec::new()),
        ];
        let rec = fold::<Counter>(journal).unwrap();
        assert_eq!(
            rec.pending,
            [(
                AgentId::from("a"),
                EffectRequest::Tool {
                    call_id: call,
                    request,
                    retries: 1
                }
            )]
        );
    }

    /// A record of agent `a` of `kind` at `seq` whose payload is in the
    /// blob store, `size` bytes long (the reference only: nothing is
    /// stored).
    fn referencing(seq: u64, kind: Kind, size: u64) -> (i64, Envelope) {
        let env = Envelope {
            agent_id: "a".into(),
            seq,
            kind: kind as i32,
            payload_codec: "json".into(),
            blob: Some(truso_core::envelope::BlobRef {
                hash: vec![0; 32],
                size,
                media_type: "application/json".into(),
            }),
            ..Default::default()
        };
        (seq as i64, env)
    }

    #[test]
    fn next_chunk_cuts_at_the_record_or_byte_limit_whichever_comes_first() {
        let limits = ChunkLimits {
            records: 4,
            bytes: 100,
        };
        let plain = |seq: u64| {
            let env = Envelope {
                agent_id: "a".into(),
                seq,
                kind: Kind::Event as i32,
                payload: b"{}".to_vec(),
                ..Default::default()
            };
            (seq as i64, env)
        };
        let records = vec![
            plain(1),
            referencing(2, Kind::Event, 60),
            referencing(3, Kind::LlmIntent, 30),
            // Over the limit with the two before it: starts a chunk.
            referencing(4, Kind::ToolIntent, 20),
            // Replay does not read this kind's payload: costs nothing.
            referencing(5, Kind::InputReceived, 1_000),
            plain(6),
            plain(7),
            // Over the limit on its own: a chunk of its own.
            referencing(8, Kind::Event, 150),
            referencing(9, Kind::Event, 100),
            plain(10),
            plain(11),
            plain(12),
            plain(13),
            plain(14),
        ];
        let mut tail = records.clone().into_iter().peekable();
        let mut chunks = Vec::new();
        loop {
            let chunk = next_chunk(&mut tail, limits);
            if chunk.is_empty() {
                break;
            }
            chunks.push(chunk);
        }
        let seqs: Vec<Vec<u64>> = chunks
            .iter()
            .map(|c| c.iter().map(|(_, e)| e.seq).collect())
            .collect();
        assert_eq!(
            seqs,
            [
                vec![1, 2, 3],
                vec![4, 5, 6, 7],
                vec![8],
                vec![9, 10, 11, 12],
                vec![13, 14],
            ]
        );
        for chunk in &chunks {
            let bytes: u64 = chunk.iter().map(|(_, e)| fetched_bytes(e)).sum();
            assert!(chunk.len() <= limits.records, "{seqs:?}");
            assert!(bytes <= limits.bytes || chunk.len() == 1, "{seqs:?}");
        }
        let all: Vec<(i64, Envelope)> = chunks.into_iter().flatten().collect();
        assert_eq!(all, records);
    }

    #[tokio::test]
    async fn fold_tail_with_a_small_byte_limit_folds_every_record() {
        let add = |n: i64| {
            incoming(
                IncomingKind::Command,
                format!(r#"{{"Add":{{"amount":{n}}}}}"#).as_bytes(),
                None,
            )
        };
        let mut live = HashMap::new();
        let mut journal = Vec::new();
        for n in 0..30 {
            let agent = ["a", "b", "c"][n % 3];
            journal.extend(run::<Counter>(&mut live, agent, vec![add(n as i64)]));
        }
        let blobs = truso_blob::ObjectBlobStore::memory();
        let mut offloaded = journal.clone();
        blobs::offload(&blobs, &crate::BlobOptions { threshold: 0 }, &mut offloaded)
            .await
            .unwrap();
        let events = offloaded
            .iter()
            .filter(|e| e.kind() == Kind::Event && e.blob.is_some())
            .count();
        assert_eq!(events, 30);
        let records: Vec<(i64, Envelope)> = offloaded
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env))
            .collect();
        // About two event payloads per chunk.
        let limits = ChunkLimits {
            records: CATCH_UP_BATCH,
            bytes: 50,
        };
        let store = BlockingStore::new(crate::store::PartitionStore::new(
            Box::new(truso_state::MemoryStore::default()),
            "t",
            0,
            <Counter as Agent>::SCHEMA_VERSION,
        ));
        let cells = fold_tail::<Counter>(
            Some(&blobs),
            &truso_storage::AgentKeys::new(),
            records.into_iter(),
            &store,
            Seed::default(),
            limits,
        )
        .await
        .unwrap()
        .cells;
        assert_eq!(cells, live);
        assert_eq!(cells, fold::<Counter>(journal).unwrap().cells);
    }

    /// An empty in-memory partition store of agent type `t`, partition 0.
    fn memory_store() -> BlockingStore {
        BlockingStore::new(crate::store::PartitionStore::new(
            Box::new(truso_state::MemoryStore::default()),
            "t",
            0,
            <Counter as Agent>::SCHEMA_VERSION,
        ))
    }

    fn add(n: i64) -> Incoming {
        let payload = format!(r#"{{"Add":{{"amount":{n}}}}}"#);
        incoming(IncomingKind::Command, payload.as_bytes(), None)
    }

    type Cells = HashMap<AgentId, AgentCell<Counter>>;

    /// Counter commands for agents `a` and `b`, run live: returns the live
    /// cells and the journal with offsets, each agent's records sealed with
    /// its key in `keys` (plaintext for an agent without one).
    fn sealed_journal(keys: &truso_storage::AgentKeys) -> (Cells, Vec<(i64, Envelope)>) {
        let mut live = HashMap::new();
        let mut journal = Vec::new();
        for n in 0..6 {
            let agent = ["a", "b"][n % 2];
            let mut records = run::<Counter>(&mut live, agent, vec![add(n as i64 + 1)]);
            if let Some(key) = keys.get(agent) {
                crate::crypt::encrypt_records(key, &mut records).unwrap();
            }
            journal.extend(records);
        }
        let journal = journal
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env))
            .collect();
        (live, journal)
    }

    fn two_keys() -> truso_storage::AgentKeys {
        ["a", "b"]
            .into_iter()
            .map(|agent| (agent.to_owned(), truso_crypt::AgentKey::generate().unwrap()))
            .collect()
    }

    #[tokio::test]
    async fn encrypted_tail_is_decrypted_before_folding() {
        let keys = two_keys();
        let (live, journal) = sealed_journal(&keys);
        assert!(journal.iter().all(|(_, e)| e.encryption.is_some()));
        let end = journal.len() as i64;
        let store = memory_store();
        // An empty store, as a first takeover finds it.
        store
            .run(|s| s.restore::<Counter>(0, 0, &HashSet::new()))
            .await
            .unwrap();
        let folded = fold_tail::<Counter>(
            None,
            &keys,
            journal.into_iter(),
            &store,
            Seed::default(),
            limits(),
        )
        .await
        .unwrap();
        assert_eq!(folded.cells, live);
        assert!(folded.keyless.is_empty());
        let ids: HashMap<AgentId, String> = keys
            .iter()
            .map(|(agent, key)| (AgentId::from(agent.as_str()), key.id().to_owned()))
            .collect();
        assert_eq!(folded.key_ids, ids);
        // The store holds the decrypted state and the key ids.
        let restored = store
            .run(move |s| s.restore::<Counter>(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.cells, live);
        assert_eq!(restored.key_ids, ids);
    }

    #[tokio::test]
    async fn tampered_sealed_record_fails_recovery() {
        let keys = two_keys();
        let (_, mut journal) = sealed_journal(&keys);
        // A record replay reads, naming a key the agent holds, altered.
        let (_, event) = journal
            .iter_mut()
            .find(|(_, e)| e.agent_id == "a" && e.kind() == Kind::Event)
            .expect("an event of a");
        event.payload[0] ^= 1;
        let store = memory_store();
        let result = fold_tail::<Counter>(
            None,
            &keys,
            journal.into_iter(),
            &store,
            Seed::default(),
            limits(),
        )
        .await;
        assert!(
            matches!(result, Err(RuntimeError::Decrypt { .. })),
            "{:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn records_of_an_agent_without_its_key_are_skipped_and_reported_keyless() {
        let keys = two_keys();
        let (live, journal) = sealed_journal(&keys);
        let mut held = keys.clone();
        held.remove("a");
        let store = memory_store();
        let folded = fold_tail::<Counter>(
            None,
            &held,
            journal.into_iter(),
            &store,
            Seed::default(),
            limits(),
        )
        .await
        .unwrap();
        let (a, b) = (AgentId::from("a"), AgentId::from("b"));
        assert_eq!(folded.keyless, HashSet::from([a.clone()]));
        assert_eq!(folded.cells[&b], live[&b]);
        let opaque = &folded.cells[&a];
        assert_eq!(opaque.next_seq, live[&a].next_seq, "every record folded");
        assert_eq!(opaque.state, Default::default(), "no event applied");
        // The key id of the missing key is recorded too.
        assert_eq!(folded.key_ids[&a], keys["a"].id());
    }

    #[tokio::test]
    async fn records_before_the_first_keyless_one_are_folded_with_their_payloads() {
        // Agent a wrote plaintext, then records sealed with a key now lost,
        // all in one chunk; agent b is plaintext throughout.
        let lost = two_keys();
        let mut live = HashMap::new();
        let mut journal = run::<Counter>(&mut live, "a", vec![add(5)]);
        let mut sealed = run::<Counter>(&mut live, "a", vec![add(7)]);
        crate::crypt::encrypt_records(&lost["a"], &mut sealed).unwrap();
        journal.extend(sealed);
        journal.extend(run::<Counter>(&mut live, "b", vec![add(2)]));
        let tail = journal
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env));
        let folded = fold_tail::<Counter>(
            None,
            &truso_storage::AgentKeys::new(),
            tail,
            &memory_store(),
            Seed::default(),
            limits(),
        )
        .await
        .unwrap();
        let (a, b) = (AgentId::from("a"), AgentId::from("b"));
        assert_eq!(folded.keyless, HashSet::from([a.clone()]));
        assert_eq!(
            folded.cells[&a].state.value, 5,
            "the plaintext event applied"
        );
        assert_eq!(folded.cells[&a].next_seq, live[&a].next_seq);
        assert_eq!(folded.cells[&b], live[&b]);
    }

    #[tokio::test]
    async fn blob_of_a_keyless_record_is_not_fetched() {
        let keys = two_keys();
        let (_, journal) = sealed_journal(&keys);
        let memory = truso_blob::ObjectBlobStore::memory();
        let mut records: Vec<Envelope> = journal.into_iter().map(|(_, e)| e).collect();
        blobs::offload(&memory, &crate::BlobOptions { threshold: 0 }, &mut records)
            .await
            .unwrap();
        assert!(records.iter().all(|e| e.blob.is_some()));
        let tail = records
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env));
        let failing = blobs::FailingStore::new(|| BlobError::Unavailable("down".into()));
        let folded = fold_tail::<Counter>(
            Some(&failing),
            &truso_storage::AgentKeys::new(),
            tail,
            &memory_store(),
            Seed::default(),
            limits(),
        )
        .await
        .unwrap();
        assert_eq!(folded.keyless.len(), 2);
        assert_eq!(
            failing.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a blob was fetched"
        );
    }

    #[tokio::test]
    async fn encrypted_blob_record_is_resolved_then_decrypted() {
        let keys = two_keys();
        let (live, journal) = sealed_journal(&keys);
        let memory = truso_blob::ObjectBlobStore::memory();
        let mut records: Vec<Envelope> = journal.into_iter().map(|(_, e)| e).collect();
        blobs::offload(&memory, &crate::BlobOptions { threshold: 0 }, &mut records)
            .await
            .unwrap();
        assert!(
            records
                .iter()
                .all(|e| e.blob.is_some() && e.encryption.is_some())
        );
        let tail = records
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env));
        let folded = fold_tail::<Counter>(
            Some(&memory),
            &keys,
            tail,
            &memory_store(),
            Seed::default(),
            limits(),
        )
        .await
        .unwrap();
        assert_eq!(folded.cells, live);
        assert!(folded.keyless.is_empty());
    }

    #[test]
    fn fold_reports_a_seq_gap() {
        let journal = vec![Envelope {
            agent_id: "a".into(),
            seq: 2,
            kind: Kind::InputReceived as i32,
            ..Default::default()
        }];
        assert!(matches!(
            fold::<Counter>(journal),
            Err(ReplayError::SeqGap {
                expected: 1,
                found: 2
            })
        ));
    }

    // ---- Recovery from snapshots -------------------------------------------

    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde::{Deserialize, Serialize};
    use truso_storage::{
        BoxFuture, CommandRecord, DeadRecord, OutputMessage, PartitionSnapshots, SnapshotScan,
        StorageError,
    };

    use crate::SnapshotPolicy;
    use crate::snapshots::Tracker;
    use crate::test_support::{
        V1, V2, V2_COUNTED_CALLS, V2BadMigration, V2Counted, V2NoMigration, V2NoMigrationFor7,
        V2PanicMigration, V2State, V3, V3_MIGRATED_FROM, silence_boom,
    };
    use truso_core::{ConversationPolicy, step_with};

    /// A journal partition in memory: its records, its start offset (the
    /// first one still stored) and its end; records every `from_offset`
    /// asked. Reading below the start fails, as storage does; with
    /// `beyond_end_fails`, so does reading from above the end, as on Kafka.
    struct MemJournal {
        records: Vec<(i64, Envelope)>,
        start: i64,
        end: i64,
        beyond_end_fails: bool,
        asked: Mutex<Vec<i64>>,
    }

    impl MemJournal {
        fn new(records: Vec<(i64, Envelope)>, end: i64) -> Self {
            MemJournal {
                records,
                start: 0,
                end,
                beyond_end_fails: false,
                asked: Mutex::new(Vec::new()),
            }
        }

        fn asked(&self) -> Vec<i64> {
            self.asked.lock().unwrap().clone()
        }
    }

    impl JournalRead for MemJournal {
        fn read_partition<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
            from_offset: i64,
        ) -> BoxFuture<'a, Result<Vec<(i64, Envelope)>, StorageError>> {
            self.asked.lock().unwrap().push(from_offset);
            let read = if from_offset < self.start {
                Err(StorageError::Fatal(format!(
                    "offset {from_offset} below the start {}",
                    self.start
                )))
            } else if self.beyond_end_fails && from_offset > self.end {
                Err(StorageError::Fatal("consumer error".to_owned()))
            } else {
                Ok(self
                    .records
                    .iter()
                    .filter(|(offset, _)| *offset >= from_offset)
                    .cloned()
                    .collect())
            };
            Box::pin(async move { read })
        }

        fn read_chunk<'a>(
            &'a self,
            agent_type: &'a str,
            partition: i32,
            from_offset: i64,
            max: usize,
        ) -> BoxFuture<'a, Result<truso_storage::JournalChunk, StorageError>> {
            Box::pin(async move {
                let records = self
                    .read_partition(agent_type, partition, from_offset)
                    .await?;
                crate::test_support::chunk_of(records, max)
            })
        }

        fn offsets<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> BoxFuture<'a, Result<(i64, i64), StorageError>> {
            let offsets = (self.start, self.end);
            Box::pin(async move { Ok(offsets) })
        }

        fn read_commands<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> BoxFuture<'a, Result<Vec<Result<CommandRecord, DeadRecord>>, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn read_dead<'a>(
            &'a self,
            _agent_type: &'a str,
        ) -> BoxFuture<'a, Result<Vec<DeadRecord>, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn read_outputs<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> BoxFuture<'a, Result<Vec<OutputMessage>, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn committed_offsets<'a>(
            &'a self,
            _agent_type: &'a str,
            _partitions: i32,
        ) -> BoxFuture<'a, Result<Vec<Option<i64>>, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    /// The snapshots and watermark of a partition in memory; counts its loads
    /// and scans together.
    struct MemSnapshots {
        loaded: PartitionSnapshots,
        loads: AtomicUsize,
    }

    impl MemSnapshots {
        fn new(snapshots: Vec<(String, SnapshotRecord)>, watermark: Option<i64>) -> Self {
            MemSnapshots {
                loaded: PartitionSnapshots {
                    watermark,
                    snapshots,
                },
                loads: AtomicUsize::new(0),
            }
        }

        fn none() -> Self {
            MemSnapshots::new(Vec::new(), None)
        }

        fn loads(&self) -> usize {
            self.loads.load(Ordering::SeqCst)
        }
    }

    impl SnapshotRead for MemSnapshots {
        fn load<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> BoxFuture<'a, Result<PartitionSnapshots, StorageError>> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            let loaded = self.loaded.clone();
            Box::pin(async move { Ok(loaded) })
        }

        fn scan<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> BoxFuture<'a, Result<Box<dyn SnapshotScan>, StorageError>> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            let scan: Box<dyn SnapshotScan> = Box::new(MemScan(self.loaded.clone()));
            Box::pin(async move { Ok(scan) })
        }
    }

    /// A scan of [`MemSnapshots`]: the watermark, and the snapshots not yet
    /// returned.
    struct MemScan(PartitionSnapshots);

    impl SnapshotScan for MemScan {
        fn watermark(&self) -> Option<i64> {
            self.0.watermark
        }

        fn next_page(
            &mut self,
            max: usize,
        ) -> BoxFuture<'_, Result<Vec<(String, SnapshotRecord)>, StorageError>> {
            let page = if max == 0 {
                Err(StorageError::Config("a page of 0 entries".into()))
            } else {
                let len = self.0.snapshots.len().min(max);
                Ok(self.0.snapshots.drain(..len).collect())
            };
            Box::pin(async move { page })
        }
    }

    /// An empty in-memory store of agent type `t`, partition 0, for `A`.
    fn store_of<A: Agent>() -> BlockingStore {
        BlockingStore::new(crate::store::PartitionStore::new(
            Box::new(truso_state::MemoryStore::default()),
            "t",
            0,
            A::SCHEMA_VERSION,
        ))
    }

    /// Recovers partition 0 of type `t` from `journal` and `snapshots`
    /// into `store`, with `keys`, without a blob store.
    async fn recover_from<A: Agent>(
        journal: &MemJournal,
        snapshots: &MemSnapshots,
        keys: &AgentKeys,
        store: &BlockingStore,
    ) -> Result<Recovered<A>, RuntimeError> {
        recover::<A>(journal, snapshots, None, keys, "t", 0, store).await
    }

    /// A partition written as the runner writes it: one unit of work per
    /// input, its records sealed with the agent's key if it holds one,
    /// each unit followed by a commit marker that takes an offset. With a
    /// policy, the agents due and the stragglers are snapshotted in the
    /// unit as the runner does, with the production [`snapshots::build`],
    /// and the watermark is written by the tracker's rule; an erase always
    /// writes the marker. Without one, snapshots and watermark are taken
    /// by hand.
    struct Written<A: Agent> {
        /// The journal as stored, with offsets.
        journal: Vec<(i64, Envelope)>,
        /// The journal in plaintext.
        plain: Vec<Envelope>,
        /// The live cells.
        cells: HashMap<AgentId, AgentCell<A>>,
        /// The keys the agents hold now.
        keys: AgentKeys,
        tracker: Tracker,
        policy: Option<SnapshotPolicy>,
        /// The agent type's conversation policy, `step_with`'s.
        conversation: Option<ConversationPolicy>,
        /// The latest snapshot of each agent.
        snapshots: BTreeMap<String, SnapshotRecord>,
        /// How many snapshots of each agent were written.
        taken: HashMap<String, usize>,
        watermark: Option<i64>,
        next_offset: i64,
    }

    impl<A: Agent> Written<A> {
        fn new(keys: AgentKeys, policy: Option<SnapshotPolicy>) -> Self {
            Written {
                journal: Vec::new(),
                plain: Vec::new(),
                cells: HashMap::new(),
                keys,
                tracker: Tracker::default(),
                policy,
                conversation: None,
                snapshots: BTreeMap::new(),
                taken: HashMap::new(),
                watermark: None,
                next_offset: 0,
            }
        }

        /// Steps `input` for `agent` in one unit of work.
        fn step(&mut self, agent: &str, input: Incoming) {
            let agent_id = AgentId::from(agent);
            let mut working = self.cells.get(&agent_id).cloned().unwrap_or_default();
            let out = step_with(&agent_id, &working, input, self.conversation.as_ref());
            for env in &out.journal {
                apply_journal(&mut working, env).unwrap();
            }
            let erased = working.erased;
            self.cells.insert(agent_id.clone(), working);
            let count = u32::try_from(out.journal.len()).unwrap();
            let mut covered: HashSet<AgentId> = HashSet::new();
            if let Some(policy) = self.policy {
                covered.extend(self.tracker.stragglers(policy.max_lag));
                covered.extend(self.tracker.due(policy.every, &[(&agent_id, count)]));
            }
            if erased {
                covered.insert(agent_id.clone());
            }
            let mut sorted: Vec<&AgentId> = covered.iter().collect();
            sorted.sort();
            for covered_id in sorted {
                self.put_snapshot(covered_id);
            }
            let watermark = self.policy.and_then(|policy| {
                let candidate = self.tracker.candidate(&covered);
                self.tracker
                    .writes(candidate, policy.max_lag)
                    .then_some(candidate)
            });
            let mut records = out.journal.clone();
            self.plain.extend(out.journal);
            if let Some(key) = self.keys.get(agent) {
                crate::crypt::encrypt_records(key, &mut records).unwrap();
            }
            let mut offsets = Vec::new();
            for env in records {
                offsets.push(self.next_offset);
                self.journal.push((self.next_offset, env));
                self.next_offset += 1;
            }
            self.next_offset += 1;
            let counted: Vec<(&AgentId, i64)> = offsets.iter().map(|o| (&agent_id, *o)).collect();
            self.tracker.committed(&counted, &covered, watermark);
            if watermark.is_some() {
                self.watermark = watermark;
            }
            if erased {
                // The erase's unit deletes the key.
                self.keys.remove(agent);
            }
        }

        /// Builds and keeps the snapshot of `agent_id`'s live cell.
        fn put_snapshot(&mut self, agent_id: &AgentId) {
            let key = self.keys.get(agent_id.as_str());
            let record =
                snapshots::build::<A>("t", 0, agent_id, &self.cells[agent_id], key).unwrap();
            self.snapshots.insert(agent_id.to_string(), record);
            *self.taken.entry(agent_id.to_string()).or_default() += 1;
        }

        /// Snapshots `agent` now, as a unit of work with no records would.
        fn snapshot(&mut self, agent: &str) {
            self.put_snapshot(&AgentId::from(agent));
        }

        fn reader(&self) -> MemJournal {
            MemJournal::new(self.journal.clone(), self.next_offset)
        }

        fn snapshot_read(&self) -> MemSnapshots {
            let records = self
                .snapshots
                .iter()
                .map(|(agent, record)| (agent.clone(), record.clone()))
                .collect();
            MemSnapshots::new(records, self.watermark)
        }

        /// The journal records at or above `from` no snapshot covers.
        fn uncovered_from(&self, from: i64) -> Vec<(i64, &Envelope)> {
            self.journal
                .iter()
                .filter(|(offset, env)| {
                    *offset >= from
                        && self
                            .snapshots
                            .get(&env.agent_id)
                            .is_none_or(|record| env.seq >= record.next_seq)
                })
                .map(|(offset, env)| (*offset, env))
                .collect()
        }

        /// The dirty map recovery from the snapshots must give: each agent's
        /// first record at or above the watermark that its snapshot does not
        /// cover, and how many there are.
        fn expected_dirty(&self) -> HashMap<AgentId, Dirty> {
            let mut dirty = HashMap::new();
            for (offset, env) in self.uncovered_from(self.watermark.unwrap_or(0)) {
                add_record(&mut dirty, &AgentId::from(env.agent_id.as_str()), offset);
            }
            dirty
        }
    }

    use crate::snapshots::add_record;

    fn counter_policy(every: u32, max_lag: u64) -> Option<SnapshotPolicy> {
        Some(SnapshotPolicy { every, max_lag })
    }

    fn erase_order() -> Incoming {
        incoming(IncomingKind::Erase { allowed: true }, b"", None)
    }

    #[tokio::test]
    async fn recovery_reads_the_journal_from_the_watermark_only() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), counter_policy(4, 8));
        for n in 0..12 {
            w.step(["a", "b", "c"][n % 3], add(n as i64));
        }
        let watermark = w.watermark.expect("a watermark");
        assert!(watermark > 0);
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let rec =
            recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store_of::<Counter>())
                .await
                .unwrap();
        assert_eq!(journal.asked(), [watermark]);
        assert_eq!(rec.replayed, w.uncovered_from(watermark).len());
        assert_eq!(rec.watermark, Some(watermark));
        assert_eq!(rec.from_snapshots, w.snapshots.len());
        assert!(rec.ignored.is_none() && rec.wiped.is_none());
        assert_eq!(rec.end, w.next_offset);
        assert_eq!(rec.cells, fold::<Counter>(w.plain.clone()).unwrap().cells);
        assert_eq!(rec.cells, w.cells);
    }

    #[tokio::test]
    async fn covered_records_above_the_watermark_are_skipped() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("b", add(1)); // offsets 0..=2
        w.snapshot("b");
        w.step("a", add(2)); // 4..=6
        w.step("a", add(3)); // 8..=10
        w.snapshot("a");
        w.step("c", add(4)); // 12..=14
        w.watermark = Some(4);
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let rec =
            recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store_of::<Counter>())
                .await
                .unwrap();
        assert_eq!(journal.asked(), [4]);
        // a's six records above the watermark are covered: only c's fold.
        assert_eq!(rec.replayed, 3);
        assert_eq!(rec.cells, w.cells);
        assert_eq!(
            rec.dirty,
            HashMap::from([(
                AgentId::from("c"),
                Dirty {
                    offset: 12,
                    count: 3
                }
            )])
        );
    }

    #[tokio::test]
    async fn agent_without_a_snapshot_is_folded_from_its_first_record() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1)); // 0..=2
        w.snapshot("a");
        w.step("b", add(2)); // 4..=6
        w.step("b", add(3)); // 8..=10
        w.watermark = Some(4);
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let rec =
            recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store_of::<Counter>())
                .await
                .unwrap();
        assert_eq!(rec.replayed, 6);
        let b = AgentId::from("b");
        assert_eq!(rec.cells[&b], w.cells[&b]);
        assert_eq!(rec.cells[&b].state.value, 5);
        assert_eq!(rec.cells, w.cells);
        assert_eq!(
            rec.dirty,
            HashMap::from([(
                b,
                Dirty {
                    offset: 4,
                    count: 6
                }
            )])
        );
    }

    /// An agent that adds amounts, asks the LLM and calls a tool, for the
    /// equivalence test: its cells hold sums and pending calls.
    struct Mixed;

    /// A [`Mixed`] command.
    #[derive(Serialize, Deserialize)]
    enum MixedCmd {
        Add(i64),
        Ask,
        Use,
    }

    impl Agent for Mixed {
        const TYPE: &'static str = "mixed";
        type State = i64;
        type Command = MixedCmd;
        type Event = i64;

        fn handle(
            _state: &i64,
            input: truso_core::Input<MixedCmd>,
            ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<i64> {
            use truso_core::{Decision, Input};
            match input {
                Input::Command(MixedCmd::Add(n)) => Decision::Accept(vec![n]),
                Input::Command(MixedCmd::Ask) => {
                    ctx.call_llm(LlmRequest::prompt("m", "p", 8));
                    Decision::Accept(Vec::new())
                }
                Input::Command(MixedCmd::Use) => {
                    ctx.call_tool("t", &serde_json::json!({}));
                    Decision::Accept(Vec::new())
                }
                _ => Decision::Accept(vec![100]),
            }
        }

        fn apply(state: &mut i64, event: &i64) {
            *state += event;
        }
    }

    /// A small deterministic generator (xorshift64*), seeded.
    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Self {
            Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
        }

        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
        }
    }

    /// The input for `agent` of [`Mixed`] that roll `roll` (below 100) picks:
    /// an add, an LLM or tool call, or the answer to its oldest pending
    /// call (an add if it has none).
    fn mixed_input(cell: Option<&AgentCell<Mixed>>, roll: u64, n: u64) -> Incoming {
        let command = |cmd: &MixedCmd| {
            incoming(
                IncomingKind::Command,
                &serde_json::to_vec(cmd).unwrap(),
                None,
            )
        };
        match roll {
            0..50 => command(&MixedCmd::Add(n as i64)),
            50..62 => command(&MixedCmd::Ask),
            62..74 => command(&MixedCmd::Use),
            _ => match cell.and_then(|c| c.pending_calls.iter().next()) {
                Some((call, PendingCall::Llm(_))) => {
                    incoming(IncomingKind::LlmResult, &answer(&n.to_string()), Some(call))
                }
                Some((call, PendingCall::Tool { .. })) => {
                    let mut input = incoming(IncomingKind::ToolResult, b"1", Some(call));
                    input.codec = "json".into();
                    input
                }
                // `Mixed` never regenerates.
                Some((_, PendingCall::Regenerate(_))) | None => command(&MixedCmd::Add(n as i64)),
            },
        }
    }

    /// What one generated partition exercised.
    #[derive(Default)]
    struct Reached {
        snapshotted_twice: bool,
        never_snapshotted: bool,
        erase_before_a_snapshot: bool,
        erase_after_a_snapshot: bool,
        pending_in_a_snapshot: bool,
        covered_above_the_watermark: bool,
        hollow: bool,
    }

    /// Generates partition `seed`: 30 to 89 inputs over agents a to e (e
    /// rarely), one erase, snapshots every 3 records with max lag 20. With
    /// `keyed`, agents a to d hold keys; the key of d is lost before
    /// recovery. Recovers it from the snapshots and checks the result
    /// against a full replay; returns what it exercised.
    async fn snapshot_recovery_matches(seed: u64, keyed: bool) -> Reached {
        let mut rng = Rng::new(seed);
        let agents = ["a", "b", "c", "d", "e"];
        let keys: AgentKeys = if keyed {
            agents[..4]
                .iter()
                .map(|a| ((*a).to_owned(), truso_crypt::AgentKey::generate().unwrap()))
                .collect()
        } else {
            AgentKeys::new()
        };
        let mut w = Written::<Mixed>::new(keys.clone(), counter_policy(3, 20));
        let inputs = 30 + rng.below(60);
        let erase_at = rng.below(inputs);
        let erased = agents[rng.below(4) as usize];
        let mut reached = Reached::default();
        for n in 0..inputs {
            if n == erase_at {
                if w.snapshots.contains_key(erased) {
                    reached.erase_after_a_snapshot = true;
                } else {
                    reached.erase_before_a_snapshot = true;
                }
                w.step(erased, erase_order());
                continue;
            }
            let agent = if rng.below(40) == 0 {
                "e"
            } else {
                agents[rng.below(4) as usize]
            };
            let id = AgentId::from(agent);
            if w.cells.get(&id).is_some_and(|c| c.erased) {
                // The runner journals nothing for an erased agent.
                continue;
            }
            let input = mixed_input(w.cells.get(&id), rng.below(100), n);
            w.step(agent, input);
            if let Some(record) = w.snapshots.get(agent) {
                let opened = w.cells[&id].next_seq == record.next_seq;
                reached.pending_in_a_snapshot |= opened && !w.cells[&id].pending_calls.is_empty();
            }
        }
        reached.snapshotted_twice = w.taken.values().any(|n| *n > 1);
        reached.never_snapshotted = w
            .cells
            .keys()
            .any(|agent| !w.snapshots.contains_key(agent.as_str()));
        let watermark = w.watermark.unwrap_or(0);
        reached.covered_above_the_watermark = w.journal.iter().any(|(offset, env)| {
            *offset >= watermark
                && w.snapshots
                    .get(&env.agent_id)
                    .is_some_and(|r| env.seq < r.next_seq)
        });

        // Recovery: the key of d is lost.
        let mut held = w.keys.clone();
        held.remove("d");
        let journal = w.reader();
        let snaps = w.snapshot_read();
        let store = store_of::<Mixed>();
        let rec = recover_from::<Mixed>(&journal, &snaps, &held, &store)
            .await
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert_eq!(journal.asked(), [watermark], "seed {seed}");
        let full = recover_from::<Mixed>(
            &w.reader(),
            &MemSnapshots::none(),
            &held,
            &store_of::<Mixed>(),
        )
        .await
        .unwrap();
        let reference = fold::<Mixed>(w.plain.clone()).unwrap();
        assert_eq!(rec.from_snapshots, w.snapshots.len(), "seed {seed}");
        assert_eq!(
            rec.replayed,
            w.uncovered_from(watermark).len(),
            "seed {seed}"
        );
        assert_eq!(rec.dirty, w.expected_dirty(), "seed {seed}");

        let is_erased = |agent: &AgentId| reference.cells[agent].erased;
        let hollow: HashSet<AgentId> = rec
            .keyless
            .union(&rec.hollow)
            .filter(|a| !is_erased(a))
            .cloned()
            .collect();
        let full_hollow: HashSet<AgentId> = full
            .keyless
            .union(&full.hollow)
            .filter(|a| !is_erased(a))
            .cloned()
            .collect();
        assert_eq!(hollow, full_hollow, "seed {seed}: keyless and hollow");
        reached.hollow = !hollow.is_empty();
        let live = |ids: &HashMap<AgentId, String>| -> BTreeMap<AgentId, String> {
            ids.iter()
                .filter(|(a, _)| !is_erased(a))
                .map(|(a, k)| (a.clone(), k.clone()))
                .collect()
        };
        assert_eq!(
            live(&rec.key_ids),
            live(&full.key_ids),
            "seed {seed}: key ids"
        );
        let mut agents_seen: Vec<&AgentId> = rec.cells.keys().collect();
        agents_seen.sort();
        let mut expected: Vec<&AgentId> = reference.cells.keys().collect();
        expected.sort();
        assert_eq!(agents_seen, expected, "seed {seed}: agents");
        for (agent, cell) in &reference.cells {
            let got = &rec.cells[agent];
            if hollow.contains(agent) {
                // A hollow cell's state is outside the claim.
                assert_eq!(
                    (got.next_seq, got.erased),
                    (cell.next_seq, cell.erased),
                    "seed {seed}: hollow {agent}"
                );
            } else {
                assert_eq!(got, cell, "seed {seed}: cell of {agent}");
            }
        }
        let calls = |pending: &[(AgentId, EffectRequest)]| -> Vec<String> {
            let mut calls: Vec<String> = pending
                .iter()
                .filter(|(agent, _)| !hollow.contains(agent))
                .map(|call| format!("{call:?}"))
                .collect();
            calls.sort();
            calls
        };
        assert_eq!(
            calls(&rec.pending),
            calls(&reference.pending),
            "seed {seed}: pending"
        );

        // A restart with the store intact gives the same cells, without
        // folding a covered record again.
        let again = recover_from::<Mixed>(&journal, &snaps, &held, &store)
            .await
            .unwrap_or_else(|e| panic!("seed {seed}: restart: {e}"));
        assert_eq!(again.cells, rec.cells, "seed {seed}: restart");
        reached
    }

    #[tokio::test]
    async fn snapshot_recovery_equals_full_replay() {
        let mut reached = Reached::default();
        for keyed in [false, true] {
            for seed in 0..200 {
                let r = snapshot_recovery_matches(seed, keyed).await;
                reached.snapshotted_twice |= r.snapshotted_twice;
                reached.never_snapshotted |= r.never_snapshotted;
                reached.erase_before_a_snapshot |= r.erase_before_a_snapshot;
                reached.erase_after_a_snapshot |= r.erase_after_a_snapshot;
                reached.pending_in_a_snapshot |= r.pending_in_a_snapshot;
                reached.covered_above_the_watermark |= r.covered_above_the_watermark;
                reached.hollow |= r.hollow;
            }
        }
        // The generator reaches every case the claim is about.
        assert!(reached.snapshotted_twice, "an agent snapshotted twice");
        assert!(reached.never_snapshotted, "an agent never snapshotted");
        assert!(
            reached.erase_before_a_snapshot,
            "an erase before a snapshot"
        );
        assert!(reached.erase_after_a_snapshot, "an erase after a snapshot");
        assert!(
            reached.pending_in_a_snapshot,
            "calls in flight in a snapshot"
        );
        assert!(
            reached.covered_above_the_watermark,
            "a covered record above W"
        );
        assert!(reached.hollow, "a hollow agent");
    }

    /// The key map of fresh keys for `agents`.
    fn keys_for(agents: &[&str]) -> AgentKeys {
        agents
            .iter()
            .map(|a| ((*a).to_owned(), truso_crypt::AgentKey::generate().unwrap()))
            .collect()
    }

    /// Agents a and b, both with keys, each with two adds and a snapshot
    /// after the first; the watermark at b's second add.
    fn two_sealed_agents() -> Written<Counter> {
        let mut w = Written::<Counter>::new(keys_for(&["a", "b"]), None);
        w.step("a", add(1)); // 0..=2
        w.step("b", add(2)); // 4..=6
        w.snapshot("a");
        w.snapshot("b");
        w.step("a", add(3)); // 8..=10
        w.step("b", add(4)); // 12..=14
        w.watermark = Some(8);
        w
    }

    #[tokio::test]
    async fn lost_key_makes_only_that_agent_hollow_and_its_snapshot_is_not_opened() {
        let mut w = two_sealed_agents();
        // Opened, a's snapshot would fail as tampered.
        w.snapshots.get_mut("a").unwrap().payload[0] ^= 1;
        let mut held = w.keys.clone();
        held.remove("a");
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let store = store_of::<Counter>();
        let rec = recover_from::<Counter>(&journal, &snaps, &held, &store)
            .await
            .unwrap();
        let (a, b) = (AgentId::from("a"), AgentId::from("b"));
        assert_eq!(rec.keyless, HashSet::from([a.clone()]));
        assert_eq!(rec.cells[&b], w.cells[&b]);
        let hollow = &rec.cells[&a];
        assert_eq!(
            hollow.next_seq, w.cells[&a].next_seq,
            "the tail folded opaque"
        );
        assert_eq!(hollow.state, Default::default());
        assert!(hollow.pending_calls.is_empty() && !hollow.erased);
        assert_eq!(rec.key_ids[&a], w.keys["a"].id());
        assert_eq!(rec.key_ids[&b], w.keys["b"].id());
        assert_eq!(
            crate::partition::quarantine(
                &rec.cells,
                &rec.key_ids,
                &rec.hollow,
                &rec.keyless,
                &held
            ),
            HashSet::from([a.clone()])
        );
        // The store holds a as hollow, with its key id.
        let restored = store
            .run(|s| s.restore::<Counter>(0, 16, &HashSet::from(["b".to_owned()])))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.hollow, HashSet::from([a.clone()]));
        assert_eq!(restored.key_ids[&a], w.keys["a"].id());
        assert_eq!(restored.cells, rec.cells);
    }

    #[tokio::test]
    async fn restored_key_recovers_the_agent_with_full_state() {
        let w = two_sealed_agents();
        let mut held = w.keys.clone();
        held.remove("a");
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let store = store_of::<Counter>();
        let first = recover_from::<Counter>(&journal, &snaps, &held, &store)
            .await
            .unwrap();
        assert_eq!(first.keyless, HashSet::from([AgentId::from("a")]));
        // The key is back: the store is wiped and a's snapshot opened.
        let rec = recover_from::<Counter>(&journal, &snaps, &w.keys, &store)
            .await
            .unwrap();
        assert!(rec.wiped.is_some());
        assert_eq!(snaps.loads(), 2);
        assert!(rec.keyless.is_empty());
        assert_eq!(rec.cells, w.cells);
        assert_eq!(rec.cells, fold::<Counter>(w.plain.clone()).unwrap().cells);
    }

    #[tokio::test]
    async fn erased_marker_recovers_the_agent_as_erased_with_its_erased_record_below_the_watermark()
    {
        let mut w = Written::<Counter>::new(keys_for(&["a"]), counter_policy(3, 0));
        w.step("a", add(1));
        w.step("a", erase_order());
        let erased_at = w.journal.last().map(|(offset, _)| *offset).unwrap();
        w.step("b", add(2));
        w.step("b", add(3));
        let watermark = w.watermark.expect("a watermark");
        assert!(watermark > erased_at, "{watermark} <= {erased_at}");
        assert!(w.snapshots["a"].erased);
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let store = store_of::<Counter>();
        let rec = recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store)
            .await
            .unwrap();
        let a = AgentId::from("a");
        let full = fold::<Counter>(w.plain.clone()).unwrap();
        assert_eq!(rec.cells[&a], full.cells[&a]);
        assert!(rec.cells[&a].erased);
        assert!(!rec.keyless.contains(&a) && !rec.key_ids.contains_key(&a));
        assert!(
            crate::partition::quarantine(
                &rec.cells,
                &rec.key_ids,
                &rec.hollow,
                &rec.keyless,
                &AgentKeys::new()
            )
            .is_empty()
        );
        // The store holds a erased, without a key id or quarantine entry.
        let restored = store
            .run(move |s| s.restore::<Counter>(0, 100, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.cells[&a].erased);
        assert!(!restored.key_ids.contains_key(&a) && !restored.hollow.contains(&a));
    }

    /// A partition with snapshots of a and b and a watermark, whose
    /// snapshot of `agent` has `schema_version` and `format`.
    fn versioned(agent: &str, schema_version: u32, format: u32) -> Written<Counter> {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("b", add(2));
        w.snapshot("a");
        w.snapshot("b");
        w.step("a", add(3));
        w.watermark = Some(8);
        let record = w.snapshots.get_mut(agent).unwrap();
        record.schema_version = schema_version;
        record.format = format;
        w
    }

    #[tokio::test]
    async fn newer_schema_or_format_is_refused_naming_the_versions() {
        let (schema, format) = (Counter::SCHEMA_VERSION, SNAPSHOT_FORMAT);
        for (found_schema, found_format) in [(schema + 1, format), (schema, format + 1)] {
            let w = versioned("b", found_schema, found_format);
            let journal = w.reader();
            let err = recover_from::<Counter>(
                &journal,
                &w.snapshot_read(),
                &AgentKeys::new(),
                &store_of::<Counter>(),
            )
            .await
            .err()
            .expect("refused");
            assert!(
                matches!(&err, RuntimeError::SnapshotVersion { agent_type, partition: 0, agent, found_schema: s, found_format: f, node_schema, node_format }
                    if agent_type == "t" && agent == "b" && (*s, *f) == (found_schema, found_format)
                        && (*node_schema, *node_format) == (schema, format)),
                "{err:?}"
            );
            let text = err.to_string();
            for number in [found_schema, found_format, schema, format] {
                assert!(text.contains(&number.to_string()), "{text}");
            }
            assert!(text.contains("agent b"), "{text}");
            assert!(journal.asked().is_empty(), "the journal was read");
        }
        // Newer wins over older; the first newer agent in id order is named.
        let mut w = versioned("a", schema + 1, format);
        w.snapshots.get_mut("b").unwrap().schema_version = schema + 2;
        w.step("c", add(5));
        w.snapshot("c");
        w.snapshots.get_mut("c").unwrap().schema_version = schema - 1;
        let err = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .err()
        .expect("refused");
        assert!(
            matches!(&err, RuntimeError::SnapshotVersion { agent, .. } if agent == "a"),
            "{err:?}"
        );
    }

    /// Agents a, b and c snapshotted at format 1, the watermark after
    /// them, then a tail of one add for a.
    fn written_at_format_1() -> Written<Counter> {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("b", add(2));
        w.step("c", add(7));
        for agent in ["a", "b", "c"] {
            w.snapshot(agent);
            w.snapshots.get_mut(agent).unwrap().format = 1;
        }
        w.watermark = Some(w.next_offset);
        w.step("a", add(3));
        w
    }

    #[tokio::test]
    async fn format_1_snapshots_are_used_without_a_full_replay() {
        let w = written_at_format_1();
        let watermark = w.watermark.unwrap();
        assert!(watermark > 0);
        let journal = w.reader();
        let rec = recover_from::<Counter>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.from_snapshots, 3);
        assert_eq!(journal.asked(), [watermark]);
        assert_eq!(rec.cells, fold::<Counter>(w.plain.clone()).unwrap().cells);
    }

    #[tokio::test]
    async fn format_1_snapshots_on_a_truncated_journal_recover() {
        let w = written_at_format_1();
        let mut journal = w.reader();
        journal.start = w.watermark.unwrap();
        let rec = recover_from::<Counter>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.from_snapshots, 3);
        assert_eq!(rec.cells, fold::<Counter>(w.plain.clone()).unwrap().cells);
    }

    #[tokio::test]
    async fn format_6_snapshot_is_refused() {
        let w = versioned("b", Counter::SCHEMA_VERSION, 6);
        let err = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .err()
        .expect("refused");
        assert!(
            matches!(&err, RuntimeError::SnapshotVersion { agent, found_format: 6, node_format: 5, .. }
                if agent == "b"),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn format_2_snapshot_is_read() {
        let w = versioned("b", Counter::SCHEMA_VERSION, 2);
        let journal = w.reader();
        let rec = recover_from::<Counter>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.from_snapshots, 2);
        assert_eq!(journal.asked(), [w.watermark.unwrap()]);
        assert_eq!(rec.cells, fold::<Counter>(w.plain.clone()).unwrap().cells);
    }

    #[tokio::test]
    async fn format_3_snapshot_is_read() {
        let w = versioned("b", Counter::SCHEMA_VERSION, 3);
        let journal = w.reader();
        let rec = recover_from::<Counter>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.from_snapshots, 2);
        assert_eq!(journal.asked(), [w.watermark.unwrap()]);
        assert_eq!(rec.cells, fold::<Counter>(w.plain.clone()).unwrap().cells);
    }

    #[tokio::test]
    async fn format_4_snapshot_is_read() {
        let w = versioned("b", Counter::SCHEMA_VERSION, 4);
        let journal = w.reader();
        let rec = recover_from::<Counter>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.from_snapshots, 2);
        assert_eq!(journal.asked(), [w.watermark.unwrap()]);
        assert_eq!(rec.cells, fold::<Counter>(w.plain.clone()).unwrap().cells);
    }

    #[tokio::test]
    async fn pending_regeneration_is_redispatched_after_recovery() {
        use crate::test_support::{Talk, policy};
        let say = |text: &str| {
            let payload = format!(r#"{{"Say":"{text}"}}"#);
            incoming(IncomingKind::Command, payload.as_bytes(), None)
        };
        let reply = |call: &CallId, text: &str| {
            incoming(IncomingKind::LlmResult, &answer(text), Some(call))
        };
        let mut w = Written::<Talk>::new(AgentKeys::new(), None);
        w.conversation = Some(policy(2, 1));
        let cell = |w: &Written<Talk>| w.cells[&AgentId::from("a")].clone();
        let outstanding = |w: &Written<Talk>| {
            cell(w)
                .conversation
                .call
                .expect("a conversation call")
                .call_id
        };
        // Talk until a compaction writes a view.
        w.step("a", say("one"));
        let call = outstanding(&w);
        w.step("a", reply(&call, "first reply"));
        w.step("a", say("two"));
        let compaction = cell(&w).conversation.compacting.expect("a compaction");
        w.step("a", reply(&compaction.summary_call, "the summary"));
        let call = outstanding(&w);
        w.step("a", reply(&call, "second reply"));
        assert!(cell(&w).conversation.view.is_some());
        // The regeneration starts; its cell is snapshotted while it runs.
        let regenerate = IncomingKind::Regenerate { generator: None };
        w.step("a", incoming(regenerate, b"", None));
        let (call_id, regeneration) = {
            let cell = cell(&w);
            let (call_id, regeneration) = cell.regenerating().expect("a regeneration");
            (call_id.clone(), regeneration.clone())
        };
        w.snapshot("a");
        assert_eq!(w.snapshots["a"].format, SNAPSHOT_FORMAT);
        w.watermark = Some(w.next_offset);
        let expected = vec![(
            AgentId::from("a"),
            EffectRequest::Regenerate {
                call_id,
                regeneration,
            },
        )];

        // From the snapshot, and from the whole journal.
        let rec = recover_from::<Talk>(
            &w.reader(),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Talk>(),
        )
        .await
        .unwrap();
        assert_eq!(rec.from_snapshots, 1);
        assert_eq!(rec.cells, w.cells);
        assert_eq!(rec.pending, expected);
        assert_eq!(fold::<Talk>(w.plain.clone()).unwrap().pending, expected);
    }

    #[tokio::test]
    async fn snapshot_with_a_conversation_plus_tail_equals_full_replay() {
        use crate::test_support::{Talk, policy};
        let say = |text: &str| {
            let payload = format!(r#"{{"Say":"{text}"}}"#);
            incoming(IncomingKind::Command, payload.as_bytes(), None)
        };
        let reply = |call: &CallId, text: &str| {
            incoming(IncomingKind::LlmResult, &answer(text), Some(call))
        };
        let mut w = Written::<Talk>::new(AgentKeys::new(), None);
        w.conversation = Some(policy(2, 1));
        let conversation =
            |w: &Written<Talk>, agent: &str| w.cells[&AgentId::from(agent)].conversation.clone();
        let outstanding = |w: &Written<Talk>, agent: &str| {
            conversation(w, agent)
                .call
                .expect("a conversation call")
                .call_id
        };
        let summary_call = |w: &Written<Talk>, agent: &str| {
            conversation(w, agent)
                .compacting
                .expect("a compaction")
                .summary_call
        };
        // Both agents talk until a third turn starts a compaction.
        for agent in ["a", "b"] {
            w.step(agent, say("one"));
            let call = outstanding(&w, agent);
            w.step(agent, reply(&call, "first reply"));
            w.step(agent, say("two"));
            assert!(conversation(&w, agent).compacting.is_some());
        }
        // b's compaction ends: the summary is accepted, the deferred call
        // is sent and answered.
        let call = summary_call(&w, "b");
        w.step("b", reply(&call, "the summary"));
        assert!(conversation(&w, "b").compacting.is_none());
        assert!(conversation(&w, "b").view.is_some());
        let call = outstanding(&w, "b");
        w.step("b", reply(&call, "second reply"));
        // a is snapshotted mid-compaction, b after it.
        w.snapshot("a");
        w.snapshot("b");
        w.watermark = Some(w.next_offset);
        // The tail: a's compaction ends, b talks on.
        let call = summary_call(&w, "a");
        w.step("a", reply(&call, "a summary"));
        let call = outstanding(&w, "a");
        w.step("a", reply(&call, "second reply"));
        w.step("b", say("three"));
        let call = outstanding(&w, "b");
        w.step("b", reply(&call, "third reply"));

        let journal = w.reader();
        let rec = recover_from::<Talk>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Talk>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.from_snapshots, 2);
        assert_eq!(journal.asked(), [w.watermark.unwrap()]);
        let replayed = fold::<Talk>(w.plain.clone()).unwrap().cells;
        assert_eq!(rec.cells, replayed);
        assert_eq!(rec.cells, w.cells);
        for agent in ["a", "b"] {
            let cell = &rec.cells[&AgentId::from(agent)];
            assert!(cell.conversation.view.is_some(), "{agent}");
            assert!(!cell.conversation.turns.is_empty(), "{agent}");
        }
    }

    /// Agents a, b and c written at V1 with adds of 1, 2 and 7 and
    /// snapshotted, the watermark after them, then a tail of one add for a.
    fn written_at_v1() -> Written<V1> {
        let mut w = Written::<V1>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("b", add(2));
        w.step("c", add(7));
        for agent in ["a", "b", "c"] {
            w.snapshot(agent);
        }
        w.watermark = Some(w.next_offset);
        w.step("a", add(3));
        w
    }

    /// The cells a full replay of `w`'s journal gives as `A`.
    fn replayed_as<A: Agent>(w: &Written<V1>) -> HashMap<AgentId, AgentCell<A>> {
        fold::<A>(w.plain.clone()).unwrap().cells
    }

    /// Recovers `w`'s partition as `A`, with `w`'s keys, into an empty store;
    /// returns the journal read, to see what was asked of it.
    async fn recover_as<A: Agent>(w: &Written<V1>) -> (MemJournal, Recovered<A>) {
        let journal = w.reader();
        let rec = recover_from::<A>(&journal, &w.snapshot_read(), &w.keys, &store_of::<A>())
            .await
            .unwrap();
        (journal, rec)
    }

    #[tokio::test]
    async fn older_snapshot_makes_recovery_ignore_all_and_replay_everything() {
        let mut w = written_at_v1();
        // Sealed, tampered and at the node's version: opening it would fail.
        let key = truso_crypt::AgentKey::generate().unwrap();
        w.keys.insert("a".to_owned(), key);
        w.snapshot("a");
        let a = w.snapshots.get_mut("a").unwrap();
        a.payload[0] ^= 1;
        a.schema_version = V2NoMigration::SCHEMA_VERSION;
        let (journal, rec) = recover_as::<V2NoMigration>(&w).await;
        assert_eq!(
            rec.ignored.as_deref(),
            Some(
                "snapshot of agent b has schema version 1, older than this node's 2, and was \
                 not migrated (no migration); all snapshots are ignored"
            )
        );
        assert_eq!(rec.watermark, w.watermark);
        assert_eq!(rec.from_snapshots, 0);
        assert_eq!(journal.asked(), [0]);
        assert_eq!(rec.replayed, w.journal.len());
        assert_eq!(rec.cells, replayed_as::<V2NoMigration>(&w));
        let every: HashSet<&AgentId> = w.cells.keys().collect();
        assert_eq!(rec.dirty.keys().collect::<HashSet<_>>(), every);
        // As today's full replay, the watermark and reason aside.
        let today = recover_from::<V2NoMigration>(
            &w.reader(),
            &MemSnapshots::none(),
            &w.keys,
            &store_of::<V2NoMigration>(),
        )
        .await
        .unwrap();
        assert_eq!(
            (rec.replayed, &rec.dirty, &rec.key_ids, &rec.keyless),
            (today.replayed, &today.dirty, &today.key_ids, &today.keyless)
        );
        assert_eq!(rec.cells, today.cells);
        // A format older than any this node reads too.
        let w = versioned("a", Counter::SCHEMA_VERSION, OLDEST_SNAPSHOT_FORMAT - 1);
        let rec = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert_eq!(
            rec.ignored.as_deref(),
            Some(
                "snapshot of agent a has format 0, older than format 1, the oldest this node reads"
            )
        );
    }

    #[tokio::test]
    async fn older_snapshots_with_a_migration_recover_from_the_watermark() {
        let w = written_at_v1();
        let watermark = w.watermark.unwrap();
        assert!(watermark > 0);
        let (journal, rec) = recover_as::<V2>(&w).await;
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.from_snapshots, 3);
        assert_eq!(journal.asked(), [watermark]);
        assert_eq!(rec.dirty, w.expected_dirty());
        assert_eq!(
            rec.dirty.keys().collect::<Vec<_>>(),
            [&AgentId::from("a")],
            "only the agent with tail records is dirty"
        );
        assert_eq!(rec.cells, replayed_as::<V2>(&w));
        assert_eq!(rec.cells[&AgentId::from("c")].state, V2State { total: 7 });
    }

    #[tokio::test]
    async fn one_agent_without_a_migration_ignores_all_and_replays_everything() {
        let w = written_at_v1();
        let (journal, rec) = recover_as::<V2NoMigrationFor7>(&w).await;
        let reason = rec.ignored.clone().expect("ignored");
        assert!(
            reason.contains("agent c") && reason.contains("no migration"),
            "{reason}"
        );
        assert_eq!(rec.from_snapshots, 0);
        assert_eq!(journal.asked(), [0]);
        assert_eq!(rec.cells, replayed_as::<V2NoMigrationFor7>(&w));
    }

    #[tokio::test]
    async fn migration_that_panics_or_does_not_decode_falls_back() {
        let w = written_at_v1();
        let (journal, rec) = {
            let _quiet = silence_boom();
            recover_as::<V2PanicMigration>(&w).await
        };
        let reason = rec.ignored.clone().expect("ignored");
        assert!(reason.contains("the hook panicked"), "{reason}");
        assert_eq!(journal.asked(), [0]);
        assert_eq!(rec.cells, replayed_as::<V2PanicMigration>(&w));
        let (journal, rec) = recover_as::<V2BadMigration>(&w).await;
        let reason = rec.ignored.clone().expect("ignored");
        assert!(
            reason.contains("the migrated state does not decode"),
            "{reason}"
        );
        assert_eq!(journal.asked(), [0]);
        assert_eq!(rec.cells, replayed_as::<V2BadMigration>(&w));
    }

    #[tokio::test]
    async fn unmigrated_snapshots_on_a_truncated_journal_fail_as_truncated() {
        let w = written_at_v1();
        let mut journal = w.reader();
        journal.start = w.watermark.unwrap();
        let err = recover_from::<V2NoMigration>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<V2NoMigration>(),
        )
        .await
        .err()
        .expect("truncated");
        assert!(
            matches!(err, RuntimeError::Truncated { needed: 0, start, .. }
                if start == w.watermark.unwrap()),
            "{err:?}"
        );
        assert!(journal.asked().is_empty(), "the journal was read");
    }

    #[tokio::test]
    async fn migrated_snapshots_on_a_truncated_journal_recover() {
        let w = written_at_v1();
        let mut journal = w.reader();
        journal.start = w.watermark.unwrap();
        let rec = recover_from::<V2>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<V2>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.cells, replayed_as::<V2>(&w));
    }

    #[tokio::test]
    async fn older_erased_markers_and_keyless_snapshots_are_exempt_from_migration() {
        let mut w = Written::<V1>::new(keys_for(&["a", "c"]), None);
        w.step("a", add(1));
        w.step("b", add(2));
        w.step("c", add(3));
        w.step("c", erase_order());
        for agent in ["a", "b", "c"] {
            w.snapshot(agent);
        }
        w.watermark = Some(w.next_offset);
        assert!(w.snapshots["c"].erased);
        assert!(
            w.snapshots
                .values()
                .all(|record| record.schema_version == 1)
        );
        let mut held = w.keys.clone();
        held.remove("a");
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let rec = recover_from::<V2Counted>(&journal, &snaps, &held, &store_of::<V2Counted>())
            .await
            .unwrap();
        assert_eq!(V2_COUNTED_CALLS.load(Ordering::SeqCst), 1, "b only");
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.from_snapshots, 3);
        assert_eq!(rec.keyless, HashSet::from([AgentId::from("a")]));
        assert!(rec.cells[&AgentId::from("c")].erased);
        assert_eq!(rec.cells[&AgentId::from("b")].state, V2State { total: 2 });
    }

    #[tokio::test]
    async fn mixed_tail_after_an_older_snapshot() {
        let mut w = Written::<V1>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.snapshot("a");
        w.watermark = Some(w.next_offset);
        w.step("a", add(2));
        // Then a unit written by a V2 node.
        let a = AgentId::from("a");
        let cell = replayed_as::<V2>(&w).remove(&a).unwrap();
        let out = step::<V2>(&a, &cell, add(4));
        for env in out.journal {
            w.journal.push((w.next_offset, env.clone()));
            w.plain.push(env);
            w.next_offset += 1;
        }
        w.next_offset += 1;
        let tail: Vec<(u32, i32)> = w
            .uncovered_from(w.watermark.unwrap())
            .into_iter()
            .map(|(_, env)| (env.schema_version, env.kind))
            .filter(|(_, kind)| *kind == Kind::Event as i32)
            .collect();
        assert_eq!(
            tail,
            [(1, Kind::Event as i32), (2, Kind::Event as i32)],
            "a V1 event then a V2 event"
        );
        let (_, rec) = recover_as::<V2>(&w).await;
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(rec.cells, replayed_as::<V2>(&w));
        assert_eq!(rec.cells[&a].state, V2State { total: 7 });
    }

    #[tokio::test]
    async fn store_path_refuses_a_newer_record_in_the_tail_and_leaves_the_store_unchanged() {
        let mut w = Written::<V1>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("b", add(2));
        let store = store_of::<V1>();
        let first = recover_from::<V1>(&w.reader(), &MemSnapshots::none(), &w.keys, &store)
            .await
            .unwrap();
        assert!(first.wiped.is_none(), "{:?}", first.wiped);
        let restore = |end: i64| store.run(move |s| s.restore::<V1>(0, end, &HashSet::new()));
        let before = restore(w.next_offset).await.unwrap();
        assert!(before.from > 0, "the store holds the journal so far");
        // A V1 unit for b, then a unit written by a V2 node for a.
        w.step("b", add(3));
        let a = AgentId::from("a");
        let cell = replayed_as::<V2>(&w).remove(&a).unwrap();
        let out = step::<V2>(&a, &cell, add(4));
        for env in out.journal {
            assert_eq!(env.schema_version, 2);
            w.journal.push((w.next_offset, env));
            w.next_offset += 1;
        }
        w.next_offset += 1;

        let snapshots = MemSnapshots::none();
        let err = recover_from::<V1>(&w.reader(), &snapshots, &w.keys, &store)
            .await
            .err()
            .expect("the V2 record was folded");
        assert!(
            matches!(
                &err,
                RuntimeError::Replay {
                    agent,
                    source: ReplayError::NewerSchema { found: 2, node: 1 },
                    ..
                } if agent == "a"
            ),
            "{err:?}"
        );
        // The store path: no snapshot was loaded, and the store holds what it
        // held, the V1 record for b before the V2 ones not written either.
        assert_eq!(snapshots.loads(), 0);
        let after = restore(w.next_offset).await.unwrap();
        assert!(after.wiped.is_none(), "{:?}", after.wiped);
        assert_eq!(after.from, before.from);
        assert_eq!(after.cells, before.cells);
        assert_eq!(after.dirty, before.dirty);
    }

    #[tokio::test]
    async fn snapshot_two_versions_behind_is_migrated_in_one_call() {
        let mut w = Written::<V1>::new(AgentKeys::new(), None);
        w.step("a", add(5));
        w.snapshot("a");
        w.watermark = Some(w.next_offset);
        let (journal, rec) = recover_as::<V3>(&w).await;
        assert_eq!(*V3_MIGRATED_FROM.lock().unwrap(), [1]);
        assert!(rec.ignored.is_none(), "{:?}", rec.ignored);
        assert_eq!(journal.asked(), [w.watermark.unwrap()]);
        assert_eq!(rec.from_snapshots, 1);
        assert_eq!(rec.cells[&AgentId::from("a")].state, V2State { total: 5 });
        assert_eq!(rec.cells, replayed_as::<V3>(&w));
    }

    #[tokio::test]
    async fn erased_markers_and_keyless_snapshots_are_exempt_from_the_version_check() {
        let mut w = Written::<Counter>::new(keys_for(&["a", "c"]), None);
        w.step("a", add(1));
        w.step("b", add(2));
        w.step("c", add(3));
        w.step("c", erase_order());
        for agent in ["a", "b", "c"] {
            w.snapshot(agent);
        }
        w.watermark = Some(w.next_offset);
        assert!(w.snapshots["c"].erased);
        // a's key is lost; its snapshot and c's marker are newer and older.
        let (schema, format) = (Counter::SCHEMA_VERSION, SNAPSHOT_FORMAT);
        w.snapshots.get_mut("a").unwrap().format = format + 1;
        w.snapshots.get_mut("c").unwrap().schema_version = schema + 1;
        let mut held = w.keys.clone();
        held.remove("a");
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let rec = recover_from::<Counter>(&journal, &snaps, &held, &store_of::<Counter>())
            .await
            .unwrap();
        assert!(rec.ignored.is_none());
        assert_eq!(rec.from_snapshots, 3);
        assert_eq!(rec.replayed, 0);
        assert_eq!(rec.keyless, HashSet::from([AgentId::from("a")]));
        assert!(rec.cells[&AgentId::from("c")].erased);
        assert_eq!(rec.cells[&AgentId::from("b")], w.cells[&AgentId::from("b")]);
        // Older ones are exempt too.
        w.snapshots.get_mut("a").unwrap().format = OLDEST_SNAPSHOT_FORMAT - 1;
        w.snapshots.get_mut("c").unwrap().schema_version = schema - 1;
        let rec = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &held,
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_none());
        assert_eq!(rec.from_snapshots, 3);
    }

    #[tokio::test]
    async fn journal_starting_above_the_watermark_fails_as_truncated() {
        let w = versioned("a", Counter::SCHEMA_VERSION, SNAPSHOT_FORMAT);
        let mut journal = w.reader();
        journal.start = 9;
        let err = recover_from::<Counter>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .err()
        .expect("truncated");
        assert!(
            matches!(&err, RuntimeError::Truncated { agent_type, partition: 0, needed: 8, start: 9 }
                if agent_type == "t"),
            "{err:?}"
        );
        let text = err.to_string();
        assert!(
            text.contains("partition 0") && text.contains('8') && text.contains('9'),
            "{text}"
        );
        assert!(journal.asked().is_empty(), "the journal was read");
        // At the watermark: nothing is missing.
        journal.start = 8;
        recover_from::<Counter>(
            &journal,
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn journal_starting_above_zero_without_a_watermark_fails_as_truncated() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("a", add(2));
        // Without snapshots, and with snapshots but no watermark.
        let none = MemSnapshots::none();
        let mut with_snapshot = w.snapshot_read();
        w.snapshot("a");
        with_snapshot.loaded.snapshots = w.snapshot_read().loaded.snapshots;
        for snaps in [&none, &with_snapshot] {
            let mut journal = w.reader();
            journal.start = 3;
            let err =
                recover_from::<Counter>(&journal, snaps, &AgentKeys::new(), &store_of::<Counter>())
                    .await
                    .err()
                    .expect("truncated");
            assert!(
                matches!(
                    err,
                    RuntimeError::Truncated {
                        partition: 0,
                        needed: 0,
                        start: 3,
                        ..
                    }
                ),
                "{err:?}"
            );
            assert!(journal.asked().is_empty(), "the journal was read");
        }
    }

    /// `w`'s journal cut at its tail at `end`, as a journal recreated or cut
    /// while the snapshots were kept: no record at or above `end`. A read
    /// from above the end fails with an error that names nothing, as Kafka's
    /// consumer does (`auto.offset.reset=error`).
    fn cut_at(w: &Written<Counter>, end: i64) -> MemJournal {
        let records = w
            .journal
            .iter()
            .filter(|(offset, _)| *offset < end)
            .cloned()
            .collect();
        MemJournal {
            beyond_end_fails: true,
            ..MemJournal::new(records, end)
        }
    }

    #[tokio::test]
    async fn journal_ending_below_the_watermark_fails_as_snapshots_ahead() {
        // Units: a 0..=2, b 4..=6, a 8..=10; the watermark is 8.
        let w = versioned("a", Counter::SCHEMA_VERSION, SNAPSHOT_FORMAT);
        for end in [0, 4, 7] {
            let journal = cut_at(&w, end);
            let err = recover_from::<Counter>(
                &journal,
                &w.snapshot_read(),
                &AgentKeys::new(),
                &store_of::<Counter>(),
            )
            .await
            .err()
            .expect("snapshots ahead");
            assert!(
                matches!(&err, RuntimeError::SnapshotsAhead { agent_type, partition: 0, needed: 8, end: e }
                    if agent_type == "t" && *e == end),
                "end {end}: {err:?}"
            );
            let text = err.to_string();
            assert!(
                text.contains("partition 0") && text.contains("offset 8"),
                "{text}"
            );
            assert!(journal.asked().is_empty(), "the journal was read");
        }
        // Ending at the watermark: nothing the snapshots cover is missing.
        let rec = recover_from::<Counter>(
            &cut_at(&w, 8),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert_eq!(rec.from_snapshots, 2);
    }

    #[tokio::test]
    async fn journal_ending_below_what_the_snapshots_cover_fails_without_a_watermark() {
        // a's and b's snapshots cover 3 records each; no watermark.
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("b", add(2));
        w.snapshot("a");
        w.snapshot("b");
        assert_eq!(w.watermark, None);
        for end in [0, 3, 5] {
            let journal = cut_at(&w, end);
            let err = recover_from::<Counter>(
                &journal,
                &w.snapshot_read(),
                &AgentKeys::new(),
                &store_of::<Counter>(),
            )
            .await
            .err()
            .expect("snapshots ahead");
            assert!(
                matches!(err, RuntimeError::SnapshotsAhead { partition: 0, needed: 6, end: e, .. } if e == end),
                "end {end}: {err:?}"
            );
            assert!(journal.asked().is_empty(), "the journal was read");
        }
        // The whole journal (two units and their markers) holds them.
        let rec = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert_eq!((rec.from_snapshots, rec.replayed), (2, 0));
        // Ignored snapshots (an older version) are not checked: the whole
        // journal is replayed, whatever they claim.
        let mut old = w.snapshot_read();
        old.loaded.snapshots[0].1.format = OLDEST_SNAPSHOT_FORMAT - 1;
        let rec = recover_from::<Counter>(
            &cut_at(&w, 3),
            &old,
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        assert!(rec.ignored.is_some());
        assert_eq!(rec.replayed, 3);
    }

    #[tokio::test]
    async fn seq_gap_after_a_snapshot_fails_naming_the_agent_and_both_seqs() {
        // a's snapshot is at seq 4; its records at seqs 4 to 6 are gone.
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1)); // seqs 1..=3
        w.snapshot("a");
        w.step("a", add(2)); // seqs 4..=6
        w.step("a", add(3)); // seqs 7..=9
        assert_eq!(w.snapshots["a"].next_seq, 4);
        w.journal.retain(|(_, env)| !(4..7).contains(&env.seq));
        w.watermark = Some(0);
        let err = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .err()
        .expect("a gap");
        assert!(
            matches!(&err, RuntimeError::Replay { agent, source: truso_core::ReplayError::SeqGap { expected: 4, found: 7 }, .. }
                if agent == "a"),
            "{err:?}"
        );
        let text = err.to_string();
        assert!(
            text.contains("agent a") && text.contains("expected 4") && text.contains("found 7"),
            "{text}"
        );

        // b has no snapshot and its first records lie below the watermark:
        // the first record read is at seq 4, not 1.
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1)); // 0..=2
        w.step("b", add(2)); // 4..=6
        w.snapshot("a");
        w.step("b", add(3)); // 8..=10
        w.watermark = Some(8);
        let err = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .err()
        .expect("a gap");
        assert!(
            matches!(&err, RuntimeError::Replay { agent, source: truso_core::ReplayError::SeqGap { expected: 1, found: 4 }, .. }
                if agent == "b"),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn tampered_sealed_snapshot_fails_recovery() {
        let mut w = two_sealed_agents();
        w.snapshots.get_mut("b").unwrap().payload[0] ^= 1;
        let next_seq = w.snapshots["b"].next_seq;
        let err = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &w.keys,
            &store_of::<Counter>(),
        )
        .await
        .err()
        .expect("does not decrypt");
        assert!(
            matches!(&err, RuntimeError::Decrypt { agent_id, seq } if agent_id == "b" && *seq == next_seq),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn dirty_map_after_recovery_holds_the_tail_agents_with_their_first_offsets() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1)); // 0..=2
        w.step("b", add(2)); // 4..=6
        w.snapshot("a");
        w.snapshot("b");
        w.step("c", add(3)); // 8..=10
        w.snapshot("c");
        w.step("a", add(4)); // 12..=14
        w.step("c", add(5)); // 16..=18
        w.step("d", add(6)); // 20..=22
        w.step("a", add(7)); // 24..=26
        w.watermark = Some(8);
        let rec = recover_from::<Counter>(
            &w.reader(),
            &w.snapshot_read(),
            &AgentKeys::new(),
            &store_of::<Counter>(),
        )
        .await
        .unwrap();
        let dirty = |offset, count| Dirty { offset, count };
        let expected = HashMap::from([
            (AgentId::from("a"), dirty(12, 6)),
            (AgentId::from("c"), dirty(16, 3)),
            (AgentId::from("d"), dirty(20, 3)),
        ]);
        assert_eq!(rec.dirty, expected);
        assert_eq!(rec.dirty, w.expected_dirty());
        // b, all covered, is clean; c's covered record at 8 is not counted.
        assert_eq!(rec.cells, w.cells);
        // The tracker built from it.
        let tracker = Tracker::new(rec.dirty, rec.end, rec.watermark);
        assert_eq!(tracker.candidate(&HashSet::new()), 12);
    }

    #[tokio::test]
    async fn restart_with_the_recovered_store_intact_does_not_read_snapshots() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("b", add(1)); // 0..=2
        w.step("a", add(2)); // 4..=6
        w.snapshot("b");
        w.step("a", add(3)); // 8..=10
        w.snapshot("a");
        w.watermark = Some(4);
        // The tail ends in records a's snapshot covers.
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let store = store_of::<Counter>();
        let first = recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store)
            .await
            .unwrap();
        assert_eq!((first.replayed, first.from_snapshots), (0, 2));
        let again = recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store)
            .await
            .unwrap();
        assert_eq!(snaps.loads(), 1, "the snapshots were read again");
        assert!(again.wiped.is_none(), "{:?}", again.wiped);
        assert_eq!((again.replayed, again.from_snapshots), (0, 0));
        assert_eq!(again.cells, w.cells);
        assert_eq!(again.watermark, Some(4));
        // New records fold on the store as usual.
        w.step("a", add(4));
        w.step("c", add(5));
        let third = recover_from::<Counter>(&w.reader(), &snaps, &AgentKeys::new(), &store)
            .await
            .unwrap();
        assert_eq!(snaps.loads(), 1);
        assert_eq!(third.replayed, 6);
        assert_eq!(third.cells, w.cells);
    }

    #[tokio::test]
    async fn empty_tail_leaves_a_store_a_later_open_does_not_resume_below_the_watermark() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("b", add(2));
        w.snapshot("a");
        w.snapshot("b");
        w.watermark = Some(w.next_offset);
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let store = store_of::<Counter>();
        let first = recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store)
            .await
            .unwrap();
        assert_eq!((first.replayed, first.from_snapshots), (0, 2));
        assert_eq!(first.cells, w.cells);
        // No record is applied in the store: it is rebuilt from the
        // snapshots, not resumed from offset 0 onto the snapshots' cells.
        let again = recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store)
            .await
            .unwrap();
        assert!(again.wiped.is_some());
        assert_eq!(snaps.loads(), 2);
        assert_eq!(again.cells, w.cells);
    }

    #[tokio::test]
    async fn store_left_by_a_crash_during_a_recovery_from_snapshots_is_wiped() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1)); // 0..=2
        w.step("a", add(2)); // 4..=6
        w.snapshot("a");
        w.step("b", add(3)); // 8..=10
        w.watermark = Some(0);
        let store = store_of::<Counter>();
        // The cells written and the tail folded, the end not reached: the
        // store holds a's covered records as applied.
        let cells = HashMap::from([(AgentId::from("a"), w.cells[&AgentId::from("a")].clone())]);
        let records = w.journal.clone();
        let covered = HashMap::from([(AgentId::from("a"), 6_u64)]);
        store
            .run(move |s| {
                s.restore::<Counter>(0, 12, &HashSet::new())?;
                s.seed(&cells, &HashMap::new(), &HashSet::new(), Some(0))?;
                let mut cells = cells;
                s.catch_up(
                    &mut cells,
                    &records[..4],
                    &HashSet::new(),
                    &HashMap::new(),
                    &covered,
                    &mut HashMap::new(),
                )
            })
            .await
            .unwrap();
        let (journal, snaps) = (w.reader(), w.snapshot_read());
        let rec = recover_from::<Counter>(&journal, &snaps, &AgentKeys::new(), &store)
            .await
            .unwrap();
        assert!(rec.wiped.is_some());
        assert_eq!(snaps.loads(), 1);
        assert_eq!(rec.cells, w.cells);
    }
}
