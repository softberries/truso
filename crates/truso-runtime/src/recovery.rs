//! Rebuilding a partition's agent state from its local store and the tail
//! of its journal.

use std::collections::{HashMap, HashSet};
use std::iter::Peekable;
use std::sync::Arc;
use std::{mem, vec};

use truso_blob::{BlobError, BlobStore, MAX_BLOB_BYTES};
use truso_core::{
    Agent, AgentCell, AgentId, EffectRequest, Envelope, PendingCall, replay_reads_payload,
};
use truso_storage::{
    AgentKeys, JournalRead, SNAPSHOT_FORMAT, SnapshotHead, SnapshotRead, SnapshotRecord,
    SnapshotScan,
};

use crate::RuntimeError;
use crate::blobs;
use crate::clock::Clock;
use crate::crypt::decrypt_record;
use crate::partition::{quarantine, refill};
use crate::resident::{Passivation, Resident};
use crate::snapshots::{self, Dirty, OLDEST_SNAPSHOT_FORMAT, Opened};
use crate::store::{BlockingStore, CATCH_UP_BATCH};
use crate::timers::Wheel;

/// Most snapshots, or heads of them, taken from a scan at once.
const SEED_PAGE: usize = 256;
/// Most agents with pending calls made resident at once.
const PENDING_PAGE: usize = 1_000;

/// How the agents recovery makes resident are kept in memory.
#[derive(Clone, Copy)]
pub(crate) struct OpenCache<'a> {
    /// When they are evicted.
    pub policy: Passivation,
    /// The partition's share of [`Passivation::max_bytes`].
    pub bytes: Option<u64>,
    /// The clock their use is timed with.
    pub clock: &'a dyn Clock,
}

/// The state of one partition, as of the end of its journal.
pub(crate) struct Recovered<A: Agent> {
    /// The agents recovery folded a record of or found with a pending or
    /// unknown call, less those the policy evicted since. The store holds
    /// every agent with at least one journal record, these included.
    pub cells: Resident<A>,
    /// LLM and tool calls with a recorded intent and no recorded answer, of
    /// the agents not quarantined, taken from their cells.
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
    /// as the store holds them after the replay (`k/`).
    pub key_ids: HashMap<AgentId, String>,
    /// The quarantined agents ([`quarantine`]).
    pub quarantined: HashSet<AgentId>,
    /// The timers and waits the store holds that come due soon, of the
    /// agents not quarantined ([`refill`]).
    pub wheel: Wheel,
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

/// Brings partition `partition`'s `store` up to the end of its journal: reads
/// the journal from the store's last applied record to its end, checks that
/// record, folds the records after it in and writes the result back.
///
/// Holds neither every agent nor the whole tail in memory: the journal is
/// read in chunks of [`CATCH_UP_BATCH`] records, to its end, and an agent is
/// read from the store when a record names it. After the fold, the agents
/// quarantined are found ([`quarantine`]) and those with a pending or unknown
/// call read, for their calls to be dispatched ([`complete`]); the calls are
/// thus those of the end of the journal. The agents read stay in
/// [`Recovered::cells`], from which `cache` evicts whenever the store holds
/// them all as they are.
///
/// A store that does not match the journal is wiped first. Without a usable
/// store (wiped, or empty) the partition's snapshots are read from `snapshots`
/// ([`recover_without_store`]): the cells are built from them, those of an
/// older schema version migrated, and the journal is read from the watermark;
/// without snapshots or watermark, or when the snapshots are ignored (one of a
/// format older than any this node reads, or one whose state was not migrated),
/// the whole journal is read.
///
/// Last, the wheel is filled from the store.
///
/// A stored cell or index row that does not decode is found only if recovery
/// reads it: the store is then marked untrusted
/// ([`PartitionStore::distrust`]), and recovery starts over, once, wiping
/// the store and rebuilding it. If that fails too, its error is returned. No
/// other failure is tried again.
///
/// Records to fold whose payload is in the blob store are resolved from `blobs`
/// first, for the kinds whose payload replay reads. The records are resolved
/// and folded in chunks of at most [`CATCH_UP_BATCH`] records and at most
/// [`MAX_BLOB_BYTES`] of payloads fetched from the blob store, whichever limit
/// comes first (see [`next_chunk`]), so the fetched payloads of one chunk at
/// most are held at once. A record with a reference fails recovery with
/// [`RuntimeError::Blob`] if its blob cannot be fetched, or if there is no blob
/// store.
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
/// Each try reads the journal with a reader of its own from `readers`,
/// dropped when it ends: a reader may keep a chunked read open that did not
/// reach the journal's end.
///
/// [`PartitionStore::restore`]: crate::store::PartitionStore::restore
/// [`PartitionStore::distrust`]: crate::store::PartitionStore::distrust
// What it reads from, where to, and the cache: named once, at the open.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn recover<A: Agent>(
    readers: impl Fn() -> Arc<dyn JournalRead>,
    snapshots: &dyn SnapshotRead,
    blobs: Option<&dyn BlobStore>,
    keys: &AgentKeys,
    name: &str,
    partition: i32,
    store: &BlockingStore,
    cache: OpenCache<'_>,
) -> Result<Recovered<A>, RuntimeError> {
    let mut rebuilding = false;
    loop {
        let failed = {
            let reader = readers();
            let part = Part {
                reader: reader.as_ref(),
                snapshots,
                blobs,
                keys,
                name,
                partition,
                store,
                cache,
            };
            match attempt(&part).await {
                Ok(recovered) => return Ok(recovered),
                Err(e) => e,
            }
        };
        if rebuilding {
            return Err(failed);
        }
        let found = store.run(|s| Ok(s.distrusted().map(str::to_owned)));
        let Ok(Some(reason)) = found.await else {
            return Err(failed);
        };
        tracing::warn!(
            agent_type = name,
            partition,
            %reason,
            "the state store does not decode; rebuilding it in place"
        );
        rebuilding = true;
    }
}

/// One try of [`recover`], of `part`.
async fn attempt<A: Agent>(part: &Part<'_>) -> Result<Recovered<A>, RuntimeError> {
    let &Part {
        reader,
        keys,
        name,
        partition,
        store,
        ..
    } = part;
    let (start, end) = reader.offsets(name, partition).await?;
    let present: HashSet<String> = keys.keys().cloned().collect();
    let restored = store.run(move |s| s.restore(start, end, &present)).await?;
    // Nothing applied and no cells: there is no store to resume.
    if restored.from == 0 && !restored.has_cells {
        return recover_without_store(part, start, end, restored.wiped).await;
    }
    let mut tail = Tail::new(part, restored.read_from());
    let first = tail.peek().await?.cloned();
    let (restored, held) = store
        .run(move |s| {
            let mut restored = restored;
            let held = s.check_tail(&mut restored, first.as_slice())?;
            Ok((restored, held))
        })
        .await?;
    let Some(held) = held else {
        // Wiped: the store holds nothing any more.
        return recover_without_store(part, start, end, restored.wiped).await;
    };
    tail.skip(held);
    let mut fold = Fold::new(&part.cache);
    fold.dirty = restored.dirty;
    let fold = fold_tail(part, &mut tail, fold, limits()).await?;
    let key_ids = if fold.replayed == 0 {
        // Nothing was folded: they are as restored.
        restored.key_ids
    } else {
        store.run(|s| s.key_ids()).await?
    };
    let recovered = Recovered {
        cells: fold.cells,
        pending: Vec::new(),
        replayed: fold.replayed,
        wiped: restored.wiped,
        keyless: fold.keyless,
        key_ids,
        quarantined: HashSet::new(),
        wheel: Wheel::default(),
        hollow: restored.hollow,
        dirty: fold.dirty,
        watermark: restored.watermark,
        end,
        from_snapshots: 0,
        ignored: None,
    };
    complete(part, recovered).await
}

/// The partition [`recover`] recovers, what it reads it from and how it
/// keeps its agents in memory.
struct Part<'a> {
    reader: &'a dyn JournalRead,
    snapshots: &'a dyn SnapshotRead,
    blobs: Option<&'a dyn BlobStore>,
    keys: &'a AgentKeys,
    name: &'a str,
    partition: i32,
    store: &'a BlockingStore,
    cache: OpenCache<'a>,
}

impl Part<'_> {
    /// Evicts from `cells` what the cache's policy asks for. Called only when
    /// the store holds every resident cell as it is.
    fn evict<A: Agent>(&self, cells: &mut Resident<A>) {
        let now = self.cache.clock.monotonic();
        cells.evict(now, &HashSet::new(), self.cache.bytes);
    }
}

/// Finds what `recovered`, whose store holds the end of the journal, leaves
/// to its owner: the quarantined agents, then the pending calls and the wheel
/// of the others.
///
/// Only the candidates for the quarantine have it read whether they are
/// erased. The agents with a pending or unknown call are read from the
/// store's `p/` rows, [`PENDING_PAGE`] at a time, and made resident; the
/// cache evicts after each page.
async fn complete<A: Agent>(
    part: &Part<'_>,
    mut recovered: Recovered<A>,
) -> Result<Recovered<A>, RuntimeError> {
    let store = part.store;
    let quarantined = |recovered: &Recovered<A>, erased: &HashSet<AgentId>| {
        quarantine(
            erased,
            &recovered.key_ids,
            &recovered.hollow,
            &recovered.keyless,
            part.keys,
        )
    };
    let candidates = quarantined(&recovered, &HashSet::new());
    if !candidates.is_empty() {
        let candidates: Vec<AgentId> = candidates.into_iter().collect();
        let erased = store.run(move |s| s.erased_of(&candidates)).await?;
        recovered.quarantined = quarantined(&recovered, &erased);
    }
    let mut after: Option<AgentId> = None;
    loop {
        let page = store
            .run(move |s| s.pending_agents(after.as_ref(), PENDING_PAGE))
            .await?;
        let last = page.len() < PENDING_PAGE;
        after = page.last().cloned();
        let named: Vec<AgentId> = page
            .into_iter()
            .filter(|agent_id| !recovered.quarantined.contains(agent_id))
            .collect();
        let (mut cells, now) = (recovered.cells, part.cache.clock.monotonic());
        let (cells, calls) = store
            .run(move |s| {
                s.activate(&mut cells, named.iter().cloned(), now)?;
                let mut calls = Vec::new();
                for agent_id in &named {
                    let Ok(Some(cell)) = cells.current(agent_id) else {
                        let reason = format!("agent {agent_id} has a pending call and no cell");
                        return Err(s.untrusted(reason));
                    };
                    calls.extend(pending_calls(agent_id, cell));
                }
                Ok((cells, calls))
            })
            .await?;
        recovered.cells = cells;
        recovered.pending.extend(calls);
        part.evict(&mut recovered.cells);
        if last {
            break;
        }
    }
    let now = part.cache.clock.now();
    refill(&mut recovered.wheel, store, &recovered.quarantined, now).await?;
    Ok(recovered)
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
/// `wiped` saying why) from its snapshots and the journal, `start` and `end`
/// being the journal's offsets. The snapshots are read with one scan, a page of
/// [`SEED_PAGE`] at a time, in the order it gives them, their heads once and
/// the snapshots themselves once, or twice if some are of an older schema
/// version; no page is kept:
///
/// 1. Reads the watermark. Without it and without snapshots, the whole
///    journal is replayed.
/// 2. Checks the versions of every snapshot that is neither an erased marker
///    nor names a key its agent does not hold ([`check_versions`], from the
///    heads): one newer than the node's ([`Agent::SCHEMA_VERSION`],
///    [`SNAPSHOT_FORMAT`]) fails with [`RuntimeError::SnapshotVersion`]; else
///    one of a format older than any the node reads (below
///    [`OLDEST_SNAPSHOT_FORMAT`]) makes recovery ignore every snapshot and
///    replay the whole journal ([`Recovered::ignored`]), the watermark still
///    reported. Formats 1 to 5 are all used: a payload opens with nothing for
///    what its format does not hold.
/// 3. Unless they are ignored, and if there are any, opens those of the checked
///    snapshots that are of an older schema version than the node's, to try
///    their migration ([`check_migrations`], a pass of its own). Migration is all
///    or nothing for the partition: the first snapshot whose state is not
///    migrated ([`Opened::Unmigrated`]) stops this pass and makes recovery
///    ignore every snapshot and replay the whole journal, as in step 2. A
///    snapshot that fails to open fails recovery. When two older snapshots are
///    both bad in different ways, the outcome depends on the scan's order: one
///    that fails to open before a later unmigrated one fails recovery; in the
///    other order recovery falls back to a full replay. Both outcomes are safe.
/// 4. Fails with [`RuntimeError::Truncated`] if the journal starts above
///    the offset to read it from: the watermark, or 0 without one or when
///    the whole journal is replayed (when a state was not migrated, why is
///    logged first). When the snapshots are used, fails with
///    [`RuntimeError::SnapshotsAhead`] if the journal ends below the
///    watermark or below the number of records the snapshots cover
///    ([`check_end`]), before the journal is read. Nothing is written to the
///    store before this point.
/// 5. Opens every snapshot ([`snapshots::open`]), migrating the older ones
///    again, and writes the cells to the store page by page
///    ([`seed_snapshots`], the last pass). An agent whose snapshot names a
///    key it does not hold gets a hollow cell at the snapshot's `next_seq`
///    and is keyless. A migrated cell is not marked dirty and its snapshot
///    is not rewritten.
/// 6. Reads the journal from that offset and folds it in: a record of an
///    agent below its snapshot's `next_seq` is skipped, neither resolved,
///    decrypted nor counted in [`Recovered::replayed`]; it still advances
///    the store's applied offset. An agent's first folded record must be
///    at its cell's `next_seq` (0 without a snapshot), or recovery fails
///    with [`RuntimeError::Replay`].
async fn recover_without_store<A: Agent>(
    part: &Part<'_>,
    start: i64,
    end: i64,
    wiped: Option<String>,
) -> Result<Recovered<A>, RuntimeError> {
    let &Part {
        name,
        partition,
        store,
        ..
    } = part;
    let mut scan = part.snapshots.scan(name, partition).await?;
    let watermark = scan.watermark();
    let Checked {
        snapshots,
        covered,
        older,
        mut ignored,
    } = check_versions::<A>(part, scan.as_mut()).await?;
    let mut unmigrated = false;
    if ignored.is_none() && older {
        ignored = check_migrations::<A>(part, scan.as_mut()).await?;
        scan.rewind();
        unmigrated = ignored.is_some();
    }
    let used = ignored.is_none() && !(snapshots == 0 && watermark.is_none());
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
    let mut fold = Fold::new(&part.cache);
    if used {
        check_end(name, partition, needed, covered, end)?;
        store.run(move |s| s.seed_begin(watermark)).await?;
        fold.keyless = seed_snapshots::<A>(part, scan.as_mut()).await?;
        fold.bounded = true;
    }
    drop(scan);
    let mut tail = Tail::new(part, needed);
    let fold = fold_tail(part, &mut tail, fold, limits()).await?;
    if used {
        let empty = fold.read == 0;
        store
            .run(move |s| s.seeded(empty.then_some(needed)))
            .await?;
    }
    let recovered = Recovered {
        cells: fold.cells,
        pending: Vec::new(),
        replayed: fold.replayed,
        wiped,
        keyless: fold.keyless,
        key_ids: store.run(|s| s.key_ids()).await?,
        quarantined: HashSet::new(),
        wheel: Wheel::default(),
        hollow: HashSet::new(),
        dirty: fold.dirty,
        watermark,
        end,
        from_snapshots: if used { snapshots } else { 0 },
        ignored,
    };
    complete(part, recovered).await
}

/// The pages of a scan's snapshots left, [`SEED_PAGE`] at a time.
struct Pages<'a> {
    scan: &'a mut dyn SnapshotScan,
    ended: bool,
}

impl<'a> Pages<'a> {
    fn of(scan: &'a mut dyn SnapshotScan) -> Self {
        Pages { scan, ended: false }
    }

    /// The next page; `None` after the last.
    async fn next(&mut self) -> Result<Option<Vec<(String, SnapshotRecord)>>, RuntimeError> {
        if self.ended {
            return Ok(None);
        }
        let page = self.scan.next_page(SEED_PAGE).await?;
        self.ended = page.len() < SEED_PAGE;
        Ok(Some(page))
    }
}

/// Checks that the journal of partition `partition` of agent type `name`,
/// ending at `end`, reaches what the snapshots recovery uses show it
/// reached ([`recover_without_store`], step 4), or fails with
/// [`RuntimeError::SnapshotsAhead`]:
///
/// - `watermark`, the offset recovery reads from: it is never above the
///   journal end the unit that wrote it saw;
/// - `covered`, the number of journal records the snapshots cover: an agent's
///   records have seqs from 1 up, one per record, so its snapshot at `next_seq`
///   covers `next_seq - 1` records, each at its own offset below the end.
///   Offsets are never reused, so a journal cut at its tail or recreated while
///   the snapshots were kept ends lower.
///
/// Snapshots carry no offset, so a journal cut above both bounds, or
/// recreated and grown past them, is not detected here.
fn check_end(
    name: &str,
    partition: i32,
    watermark: i64,
    covered: u64,
    end: i64,
) -> Result<(), RuntimeError> {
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

/// What the heads of the snapshots give ([`check_versions`]).
struct Checked {
    /// How many snapshots there are.
    snapshots: usize,
    /// How many journal records they cover ([`check_end`]).
    covered: u64,
    /// Whether a checked one is of an older schema version than the node's.
    older: bool,
    /// Why they are all ignored, if they are.
    ignored: Option<String>,
}

/// Checks the versions of the snapshots of `scan`, from their heads, against
/// the node's ([`recover_without_store`], step 2). Erased markers and
/// snapshots that name a key their agent does not hold are not checked
/// ([`checked`]). Fails if one is of a newer schema version or format (above
/// [`SNAPSHOT_FORMAT`]). The snapshots are ignored if one is of a format below
/// [`OLDEST_SNAPSHOT_FORMAT`] (0, never written). A format from
/// [`OLDEST_SNAPSHOT_FORMAT`] to [`SNAPSHOT_FORMAT`] is read, and an older
/// schema version is not a reason to ignore them either: such a snapshot is
/// migrated (step 3).
async fn check_versions<A: Agent>(
    part: &Part<'_>,
    scan: &mut dyn SnapshotScan,
) -> Result<Checked, RuntimeError> {
    let (node_schema, node_format) = (A::SCHEMA_VERSION, SNAPSHOT_FORMAT);
    let mut found = Checked {
        snapshots: 0,
        covered: 0,
        older: false,
        ignored: None,
    };
    loop {
        let page = scan.next_heads(SEED_PAGE).await?;
        let last = page.len() < SEED_PAGE;
        for (agent, head) in page {
            found.snapshots += 1;
            let covered = head.next_seq.saturating_sub(1);
            found.covered = found.covered.saturating_add(covered);
            if !checked(part.keys, &agent, &head) {
                continue;
            }
            if head.schema_version > node_schema || head.format > node_format {
                return Err(RuntimeError::SnapshotVersion {
                    agent_type: part.name.to_owned(),
                    partition: part.partition,
                    agent,
                    found_schema: head.schema_version,
                    found_format: head.format,
                    node_schema,
                    node_format,
                });
            }
            found.older |= head.schema_version < node_schema;
            if head.format < OLDEST_SNAPSHOT_FORMAT && found.ignored.is_none() {
                found.ignored = Some(format!(
                    "snapshot of agent {agent} has format {}, older than format \
                     {OLDEST_SNAPSHOT_FORMAT}, the oldest this node reads",
                    head.format
                ));
            }
        }
        if last {
            return Ok(found);
        }
    }
}

/// Whether the snapshot of `agent` whose head is `head` has its versions
/// checked and its state migrated: it is neither an erased marker nor names a
/// key its agent does not hold in `keys`.
fn checked(keys: &AgentKeys, agent: &str, head: &SnapshotHead) -> bool {
    !head.erased && !snapshots::key_missing(keys, agent, head.key_id.as_deref())
}

/// Opens each checked snapshot of `scan` of an older schema version than the
/// node's and returns why the snapshots are ignored, if the state of one is not
/// migrated ([`recover_without_store`], step 3). Keeps no cell.
async fn check_migrations<A: Agent>(
    part: &Part<'_>,
    scan: &mut dyn SnapshotScan,
) -> Result<Option<String>, RuntimeError> {
    let mut pages = Pages::of(scan);
    while let Some(page) = pages.next().await? {
        for (agent, record) in page {
            let written = record.schema_version;
            if !checked(part.keys, &agent, &record.head()) || written >= A::SCHEMA_VERSION {
                continue;
            }
            if let Opened::Unmigrated(why) = open_snapshot::<A>(part, &agent, record).await? {
                return Ok(Some(format!(
                    "snapshot of agent {agent} has schema version {written}, older than this \
                     node's {}, and was not migrated ({}); all snapshots are ignored",
                    A::SCHEMA_VERSION,
                    why.as_str()
                )));
            }
        }
    }
    Ok(None)
}

/// Opens `record`, the snapshot of `agent` ([`snapshots::open`]).
async fn open_snapshot<A: Agent>(
    part: &Part<'_>,
    agent: &str,
    record: SnapshotRecord,
) -> Result<Opened<A>, RuntimeError> {
    let agent_id = AgentId::from(agent);
    snapshots::open::<A>(
        part.blobs,
        part.keys,
        part.name,
        part.partition,
        &agent_id,
        record,
    )
    .await
}

/// Opens every snapshot of `scan` and writes the cells to the partition's
/// store, a page at a time ([`recover_without_store`], step 5). Returns the
/// keyless agents.
async fn seed_snapshots<A: Agent>(
    part: &Part<'_>,
    scan: &mut dyn SnapshotScan,
) -> Result<HashSet<AgentId>, RuntimeError> {
    let mut keyless = HashSet::new();
    let mut pages = Pages::of(scan);
    while let Some(page) = pages.next().await? {
        let mut cells = Vec::with_capacity(page.len());
        let (mut key_ids, mut hollow) = (HashMap::new(), HashSet::new());
        for (agent, record) in page {
            let agent_id = AgentId::from(agent.as_str());
            let named = record.key_id.clone();
            let cell = match open_snapshot::<A>(part, &agent, record).await? {
                Opened::Cell(cell) => {
                    if let Some(key_id) = named {
                        key_ids.insert(agent_id.clone(), key_id);
                    }
                    cell
                }
                Opened::Erased(cell) => cell,
                Opened::KeyMissing { next_seq, key_id } => {
                    hollow.insert(agent_id.clone());
                    key_ids.insert(agent_id.clone(), key_id);
                    AgentCell {
                        next_seq,
                        ..AgentCell::default()
                    }
                }
                // Only of a migration that is not deterministic: step 3 had
                // it migrate this snapshot. An unchecked one (an erased
                // marker, or one naming a key its agent lacks) opens before
                // any migration, and one at the node's version is never
                // migrated. The store, not seeded to its end, is wiped at
                // its next open.
                Opened::Unmigrated(why) => {
                    return Err(RuntimeError::Snapshot {
                        agent_type: part.name.to_owned(),
                        partition: part.partition,
                        agent,
                        reason: format!("its state was not migrated ({})", why.as_str()),
                    });
                }
            };
            cells.push((agent_id, cell));
        }
        keyless.extend(hollow.iter().cloned());
        part.store
            .run(move |s| s.seed_cells(&cells, &key_ids, &hollow))
            .await?;
    }
    Ok(keyless)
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

/// The journal of a partition from some offset to its end, read a chunk of
/// [`CATCH_UP_BATCH`] records at a time ([`JournalRead::read_chunk`]), the
/// next one when every record of the last is taken.
struct Tail<'a> {
    reader: &'a dyn JournalRead,
    name: &'a str,
    partition: i32,
    /// The records read and not taken.
    records: Peekable<vec::IntoIter<(i64, Envelope)>>,
    /// Where to read on from; `None` once the end is reached.
    next: Option<i64>,
}

impl<'a> Tail<'a> {
    /// The journal of `part` from offset `from`; nothing is read yet.
    fn new(part: &Part<'a>, from: i64) -> Self {
        Tail {
            reader: part.reader,
            name: part.name,
            partition: part.partition,
            records: Vec::new().into_iter().peekable(),
            next: Some(from),
        }
    }

    /// The next record, not taken; `None` at the end.
    async fn peek(&mut self) -> Result<Option<&(i64, Envelope)>, RuntimeError> {
        while self.records.peek().is_none()
            && let Some(from) = self.next
        {
            let chunk = self
                .reader
                .read_chunk(self.name, self.partition, from, CATCH_UP_BATCH)
                .await?;
            self.next = chunk.next;
            self.records = chunk.records.into_iter().peekable();
        }
        Ok(self.records.peek())
    }

    /// Drops the next `n` records of those read.
    fn skip(&mut self, n: usize) {
        self.records.by_ref().take(n).for_each(drop);
    }

    /// Takes the next records within `limits` ([`next_chunk`]); none only at
    /// the end.
    async fn chunk(&mut self, limits: ChunkLimits) -> Result<Vec<(i64, Envelope)>, RuntimeError> {
        self.peek().await?;
        Ok(next_chunk(&mut self.records, limits))
    }
}

/// A fold of the journal's tail into a store ([`fold_tail`]), so far.
struct Fold<A: Agent> {
    /// The resident agents; the store holds each as it is.
    cells: Resident<A>,
    /// The dirty agents: the store's, with the folded records counted.
    dirty: HashMap<AgentId, Dirty>,
    /// The agents keyless at the start and those found keyless in the tail
    /// ([`Recovered::keyless`]).
    keyless: HashSet<AgentId>,
    /// The key id of each agent with an encrypted record folded.
    key_ids: HashMap<AgentId, String>,
    /// Whether the store's cells come from snapshots, so that the tail may
    /// hold records they cover.
    bounded: bool,
    /// If so, the `next_seq` each agent the tail named had in the store when
    /// it was named first, its snapshot's: its records below it are skipped.
    covered: HashMap<AgentId, u64>,
    /// The records taken from the tail.
    read: usize,
    /// Those of them folded, not skipped.
    replayed: usize,
}

impl<A: Agent> Fold<A> {
    /// Nothing folded, with no agent resident in a cache as `cache` says.
    fn new(cache: &OpenCache<'_>) -> Self {
        Fold {
            cells: Resident::new(cache.policy),
            dirty: HashMap::new(),
            keyless: HashSet::new(),
            key_ids: HashMap::new(),
            bounded: false,
            covered: HashMap::new(),
            read: 0,
            replayed: 0,
        }
    }
}

/// Resolves, decrypts and folds `tail`, in offset order, into the cells of
/// `part`'s store chunk by chunk ([`next_chunk`]), writing each chunk's result
/// to the store before the next chunk's payloads are fetched, and then evicting
/// by the cache's policy. Folding is the same as for one chunk of every record:
/// only where the store writes are cut depends on `limits`.
///
/// If the fold is bounded, a record below the `next_seq` of its agent's
/// snapshot is skipped: not resolved, decrypted or folded, but still applied in
/// the store ([`PartitionStore::catch_up`]). The bound of an agent is read from
/// the store before the first chunk that names it is folded and stays as it is:
/// a record at or above it that comes twice is an error, not covered.
///
/// A record replay reads whose key the partition lacks makes its agent keyless:
/// the records before it are folded first, then the agent's records from it on
/// are folded opaque ([`PartitionStore::catch_up`]), unresolved and
/// undecrypted. The agents in `fold.keyless` are keyless from the start.
///
/// [`PartitionStore::catch_up`]: crate::store::PartitionStore::catch_up
async fn fold_tail<A: Agent>(
    part: &Part<'_>,
    tail: &mut Tail<'_>,
    mut fold: Fold<A>,
    limits: ChunkLimits,
) -> Result<Fold<A>, RuntimeError> {
    loop {
        let chunk = tail.chunk(limits).await?;
        if chunk.is_empty() {
            return Ok(fold);
        }
        fold.read += chunk.len();
        if fold.bounded {
            let named: HashSet<AgentId> = chunk
                .iter()
                .map(|(_, env)| AgentId::from(env.agent_id.as_str()))
                .filter(|agent_id| !fold.covered.contains_key(agent_id))
                .collect();
            let named: Vec<AgentId> = named.into_iter().collect();
            let bounds = part.store.run(move |s| s.next_seqs(&named)).await?;
            fold.covered.extend(bounds);
        }
        // The records resolved and decrypted, not folded yet.
        let mut ready = Vec::with_capacity(chunk.len());
        for (offset, mut env) in chunk {
            let agent_id = AgentId::from(env.agent_id.as_str());
            if (fold.covered.get(&agent_id)).is_some_and(|next| env.seq < *next) {
                ready.push((offset, env));
                continue;
            }
            fold.replayed += 1;
            if let Some(enc) = &env.encryption {
                fold.key_ids.insert(agent_id.clone(), enc.key_id.clone());
            }
            let reads = replay_reads_payload(env.kind());
            if reads && !fold.keyless.contains(&agent_id) && key_missing(part.keys, &env) {
                // The records before this one fold as the agent was until now.
                fold = fold_chunk(part, fold, mem::take(&mut ready)).await?;
                fold.keyless.insert(agent_id.clone());
            }
            if !fold.keyless.contains(&agent_id) {
                resolve_blob(part.blobs, &mut env).await?;
                if reads {
                    // Not `KeyMissing`: checked above.
                    decrypt_record(part.keys, &mut env)?;
                }
            }
            ready.push((offset, env));
        }
        fold = fold_chunk(part, fold, ready).await?;
    }
}

/// Whether `env` is encrypted with a key its agent does not hold in `keys`.
fn key_missing(keys: &AgentKeys, env: &Envelope) -> bool {
    env.encryption.as_ref().is_some_and(|enc| {
        keys.get(&env.agent_id)
            .is_none_or(|key| key.id() != enc.key_id)
    })
}

/// Folds `records` into the store through its catch-up, the keyless agents
/// opaque and the covered records skipped, then evicts by the cache's policy.
/// Does nothing for no records.
async fn fold_chunk<A: Agent>(
    part: &Part<'_>,
    fold: Fold<A>,
    records: Vec<(i64, Envelope)>,
) -> Result<Fold<A>, RuntimeError> {
    if records.is_empty() {
        return Ok(fold);
    }
    let now = part.cache.clock.monotonic();
    let mut fold = part
        .store
        .run(move |s| {
            let mut fold = fold;
            s.catch_up(
                &mut fold.cells,
                now,
                &records,
                &fold.keyless,
                &fold.key_ids,
                &fold.covered,
                &mut fold.dirty,
            )?;
            Ok(fold)
        })
        .await?;
    part.evict(&mut fold.cells);
    Ok(fold)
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

/// The LLM calls, tool calls and regenerations `cell`, the cell of
/// `agent_id`, holds as pending, as effects to dispatch.
fn pending_calls<A: Agent>(
    agent_id: &AgentId,
    cell: &AgentCell<A>,
) -> impl Iterator<Item = (AgentId, EffectRequest)> {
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
}

#[cfg(test)]
impl<A: Agent> Recovered<A> {
    /// What recovery gives for an empty partition, with a cache of `policy`.
    pub(crate) fn nothing(policy: Passivation) -> Self {
        Recovered {
            cells: Resident::new(policy),
            pending: Vec::new(),
            replayed: 0,
            wiped: None,
            keyless: HashSet::new(),
            key_ids: HashMap::new(),
            quarantined: HashSet::new(),
            wheel: Wheel::default(),
            hollow: HashSet::new(),
            dirty: HashMap::new(),
            watermark: None,
            end: 0,
            from_snapshots: 0,
            ignored: None,
        }
    }
}

/// What [`fold`] gives.
#[cfg(test)]
pub(crate) struct Replayed<A: Agent> {
    /// Every agent with at least one journal record.
    pub cells: HashMap<AgentId, AgentCell<A>>,
    /// The calls the cells hold as pending, by agent id.
    pub pending: Vec<(AgentId, EffectRequest)>,
}

/// Folds journal records, in offset order, into per-agent cells and collects
/// the calls the cells hold as pending at the end: a full replay, the
/// reference the store is checked against.
#[cfg(test)]
pub(crate) fn fold<A: Agent>(
    records: impl IntoIterator<Item = truso_core::Envelope>,
) -> Result<Replayed<A>, truso_core::ReplayError> {
    let mut cells: HashMap<AgentId, AgentCell<A>> = HashMap::new();
    for env in records {
        let agent_id = AgentId::from(env.agent_id.as_str());
        truso_core::apply_journal(cells.entry(agent_id).or_default(), &env)?;
    }
    let mut sorted: Vec<_> = cells.iter().collect();
    sorted.sort_unstable_by_key(|(agent_id, _)| *agent_id);
    let pending = sorted
        .into_iter()
        .flat_map(|(agent_id, cell)| pending_calls(agent_id, cell))
        .collect();
    Ok(Replayed { cells, pending })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::TestClock;
    use crate::store::{PartitionStore, stored_cells};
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
        let cells = fold_records(
            Some(&blobs),
            &truso_storage::AgentKeys::new(),
            records,
            &store,
            limits,
        )
        .await
        .unwrap()
        .cells
        .into_cells();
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

    /// [`fold_under`] without passivation.
    async fn fold_records(
        blobs: Option<&dyn BlobStore>,
        keys: &AgentKeys,
        records: Vec<(i64, Envelope)>,
        store: &BlockingStore,
        limits: ChunkLimits,
    ) -> Result<Fold<Counter>, RuntimeError> {
        fold_under(Passivation::off(), blobs, keys, records, store, limits).await
    }

    /// Folds `records`, a whole journal, into `store`, the agents kept as
    /// `policy` says.
    async fn fold_under(
        policy: Passivation,
        blobs: Option<&dyn BlobStore>,
        keys: &AgentKeys,
        records: Vec<(i64, Envelope)>,
        store: &BlockingStore,
        limits: ChunkLimits,
    ) -> Result<Fold<Counter>, RuntimeError> {
        let end = records.last().map_or(0, |(offset, _)| offset + 1);
        let (journal, snapshots) = (MemJournal::new(records, end), MemSnapshots::none());
        let part = Part {
            reader: &journal,
            snapshots: &snapshots,
            blobs,
            keys,
            name: "t",
            partition: 0,
            store,
            cache: OpenCache {
                policy,
                bytes: None,
                clock: &TestClock::default(),
            },
        };
        let fold = Fold::new(&part.cache);
        fold_tail(&part, &mut Tail::new(&part, 0), fold, limits).await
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
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        let folded = fold_records(None, &keys, journal, &store, limits())
            .await
            .unwrap();
        assert_eq!(folded.cells.into_cells(), live);
        assert!(folded.keyless.is_empty());
        let ids: HashMap<AgentId, String> = keys
            .iter()
            .map(|(agent, key)| (AgentId::from(agent.as_str()), key.id().to_owned()))
            .collect();
        assert_eq!(folded.key_ids, ids);
        // The store holds the decrypted state and the key ids.
        let restored = store
            .run(move |s| s.restore(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(stored_cells(&store).await, live);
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
        let result = fold_records(None, &keys, journal, &store, limits()).await;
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
        let folded = fold_records(None, &held, journal, &store, limits())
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
        let folded = fold_records(
            None,
            &truso_storage::AgentKeys::new(),
            tail.collect(),
            &memory_store(),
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
        let folded = fold_records(
            Some(&failing),
            &truso_storage::AgentKeys::new(),
            tail.collect(),
            &memory_store(),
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
        let folded = fold_records(
            Some(&memory),
            &keys,
            tail.collect(),
            &memory_store(),
            limits(),
        )
        .await
        .unwrap();
        assert_eq!(folded.cells.into_cells(), live);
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
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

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
    /// first one still stored) and its end; records every chunk asked.
    /// Reading below the start fails, as storage does; with
    /// `beyond_end_fails`, so does reading from above the end, as on Kafka.
    /// With `next_at_end`, the chunk that ends the journal does not say so:
    /// an empty one follows it. It is never read whole. Its clones count
    /// together.
    #[derive(Clone)]
    struct MemJournal {
        records: Vec<(i64, Envelope)>,
        start: i64,
        end: i64,
        beyond_end_fails: bool,
        next_at_end: bool,
        asked: Arc<Mutex<Vec<Asked>>>,
        /// How many readers of it recoveries took: one per attempt.
        readers: Arc<AtomicUsize>,
    }

    impl MemJournal {
        fn new(records: Vec<(i64, Envelope)>, end: i64) -> Self {
            MemJournal {
                records,
                start: 0,
                end,
                beyond_end_fails: false,
                next_at_end: false,
                asked: Arc::default(),
                readers: Arc::default(),
            }
        }

        fn attempts(&self) -> usize {
            self.readers.load(Ordering::SeqCst)
        }

        /// The offset each chunk was asked from.
        fn asked(&self) -> Vec<i64> {
            self.chunks().iter().map(|asked| asked.from).collect()
        }

        /// Every chunk asked for and returned.
        fn chunks(&self) -> Vec<Asked> {
            self.asked.lock().unwrap().clone()
        }
    }

    /// A chunk a [`MemJournal`] was asked for, and the `next` it returned.
    #[derive(Clone, Copy, Debug, PartialEq)]
    struct Asked {
        from: i64,
        max: usize,
        next: Option<i64>,
    }

    impl JournalRead for MemJournal {
        fn read_partition<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
            _from_offset: i64,
        ) -> BoxFuture<'a, Result<Vec<(i64, Envelope)>, StorageError>> {
            panic!("recovery read the journal without a bound")
        }

        fn read_chunk<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
            from: i64,
            max: usize,
        ) -> BoxFuture<'a, Result<truso_storage::JournalChunk, StorageError>> {
            let read = if from < self.start {
                let start = self.start;
                Err(StorageError::Fatal(format!(
                    "offset {from} below the start {start}"
                )))
            } else if self.beyond_end_fails && from > self.end {
                Err(StorageError::Fatal("consumer error".to_owned()))
            } else {
                let records = self.records.iter().filter(|(offset, _)| *offset >= from);
                crate::test_support::chunk_of(records.cloned().collect(), max)
            };
            let read = read.map(|mut chunk| {
                if self.next_at_end && chunk.next.is_none() {
                    chunk.next = chunk.records.last().map(|(offset, _)| offset + 1);
                }
                chunk
            });
            let next = read.as_ref().ok().and_then(|chunk| chunk.next);
            self.asked.lock().unwrap().push(Asked { from, max, next });
            Box::pin(async move { read })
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

        fn read_agent_outputs<'a>(
            &'a self,
            _agent_type: &'a str,
            _agent_id: &'a str,
            _cursor: Option<&'a str>,
            _limit: usize,
            _max_scan: usize,
        ) -> BoxFuture<'a, Result<truso_storage::Page<OutputMessage>, StorageError>> {
            unimplemented!("no paged read in this test")
        }

        fn read_dead_page<'a>(
            &'a self,
            _agent_type: &'a str,
            _cursor: Option<&'a str>,
            _limit: usize,
        ) -> BoxFuture<'a, Result<truso_storage::Page<DeadRecord>, StorageError>> {
            unimplemented!("no paged read in this test")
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

    /// The snapshots and watermark of a partition in memory; counts its
    /// scans and records the size of every page asked. It is never loaded
    /// whole.
    struct MemSnapshots {
        loaded: PartitionSnapshots,
        scans: AtomicUsize,
        /// How often the Kafka backend would have read the partition of its
        /// snapshots topic: once to start a scan, once for each pass over
        /// the pages.
        reads: Arc<AtomicUsize>,
        pages: Arc<Mutex<Vec<usize>>>,
    }

    impl MemSnapshots {
        fn new(snapshots: Vec<(String, SnapshotRecord)>, watermark: Option<i64>) -> Self {
            MemSnapshots {
                loaded: PartitionSnapshots {
                    watermark,
                    snapshots,
                },
                scans: AtomicUsize::new(0),
                reads: Arc::default(),
                pages: Arc::default(),
            }
        }

        fn none() -> Self {
            MemSnapshots::new(Vec::new(), None)
        }

        fn scans(&self) -> usize {
            self.scans.load(Ordering::SeqCst)
        }

        fn reads(&self) -> usize {
            self.reads.load(Ordering::SeqCst)
        }

        fn pages(&self) -> Vec<usize> {
            self.pages.lock().unwrap().clone()
        }
    }

    impl SnapshotRead for MemSnapshots {
        fn load<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> BoxFuture<'a, Result<PartitionSnapshots, StorageError>> {
            panic!("recovery loaded every snapshot at once")
        }

        fn scan<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> BoxFuture<'a, Result<Box<dyn SnapshotScan>, StorageError>> {
            self.scans.fetch_add(1, Ordering::SeqCst);
            self.reads.fetch_add(1, Ordering::SeqCst);
            let scan = MemScan {
                loaded: self.loaded.clone(),
                taken: 0,
                heads: 0,
                reads: Arc::clone(&self.reads),
                pages: Arc::clone(&self.pages),
            };
            let scan: Box<dyn SnapshotScan> = Box::new(scan);
            Box::pin(async move { Ok(scan) })
        }
    }

    /// A scan of [`MemSnapshots`], and where it counts.
    struct MemScan {
        loaded: PartitionSnapshots,
        /// How many snapshots the pages returned.
        taken: usize,
        /// How many heads were returned.
        heads: usize,
        reads: Arc<AtomicUsize>,
        pages: Arc<Mutex<Vec<usize>>>,
    }

    impl SnapshotScan for MemScan {
        fn watermark(&self) -> Option<i64> {
            self.loaded.watermark
        }

        fn next_page(
            &mut self,
            max: usize,
        ) -> BoxFuture<'_, Result<Vec<(String, SnapshotRecord)>, StorageError>> {
            assert!(max > 0, "a page of 0 entries");
            self.pages.lock().unwrap().push(max);
            let left = &self.loaded.snapshots[self.taken..];
            if self.taken == 0 && !left.is_empty() {
                self.reads.fetch_add(1, Ordering::SeqCst);
            }
            let page: Vec<_> = left.iter().take(max).cloned().collect();
            self.taken += page.len();
            Box::pin(async move { Ok(page) })
        }

        fn next_heads(
            &mut self,
            max: usize,
        ) -> BoxFuture<'_, Result<Vec<(String, SnapshotHead)>, StorageError>> {
            assert!(max > 0, "a page of 0 entries");
            let left = &self.loaded.snapshots[self.heads..];
            let page: Vec<_> = (left.iter().take(max))
                .map(|(agent, record)| (agent.clone(), record.head()))
                .collect();
            self.heads += page.len();
            Box::pin(async move { Ok(page) })
        }

        fn rewind(&mut self) {
            self.taken = 0;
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
    /// into `store`, with `keys`, without a blob store, its agents kept as
    /// `policy` says.
    async fn recover_under<A: Agent>(
        policy: Passivation,
        journal: &MemJournal,
        snapshots: &MemSnapshots,
        keys: &AgentKeys,
        store: &BlockingStore,
    ) -> Result<Recovered<A>, RuntimeError> {
        let cache = OpenCache {
            policy,
            bytes: policy.max_bytes,
            clock: &TestClock::default(),
        };
        let last = Mutex::new(std::sync::Weak::<MemJournal>::new());
        let readers = || -> Arc<dyn JournalRead> {
            let reader = Arc::new(journal.clone());
            journal.readers.fetch_add(1, Ordering::SeqCst);
            let previous = std::mem::replace(&mut *last.lock().unwrap(), Arc::downgrade(&reader));
            assert!(previous.upgrade().is_none(), "two readers at once");
            reader
        };
        recover::<A>(readers, snapshots, None, keys, "t", 0, store, cache).await
    }

    /// What a recovery gave, and every cell its store holds then: `cells`
    /// is the latter, not the resident agents.
    struct Found<A: Agent> {
        cells: HashMap<AgentId, AgentCell<A>>,
        recovered: Recovered<A>,
    }

    impl<A: Agent> std::ops::Deref for Found<A> {
        type Target = Recovered<A>;

        fn deref(&self) -> &Recovered<A> {
            &self.recovered
        }
    }

    /// [`recover_under`] without passivation. Checks that the agents resident
    /// are as stored, that the store's index rows match its cells, and that
    /// the journal was read to its end.
    async fn recover_from<A: Agent>(
        journal: &MemJournal,
        snapshots: &MemSnapshots,
        keys: &AgentKeys,
        store: &BlockingStore,
    ) -> Result<Found<A>, RuntimeError> {
        let off = Passivation::off();
        let recovered = recover_under::<A>(off, journal, snapshots, keys, store).await?;
        let cells = checked_cells(&recovered, store).await;
        let last = journal.chunks().last().copied().expect("a chunk read");
        assert_eq!(last.next, None, "the journal was not read to its end");
        Ok(Found { cells, recovered })
    }

    /// Every cell `store` holds, after checking that its index rows match
    /// them and that the agents `recovered` has resident are as stored.
    async fn checked_cells<A: Agent>(
        recovered: &Recovered<A>,
        store: &BlockingStore,
    ) -> HashMap<AgentId, AgentCell<A>> {
        let cells = stored_cells::<A>(store).await;
        let value = |cell: &AgentCell<A>| -> serde_json::Value {
            serde_json::from_slice(&crate::store::encode_cell(cell).unwrap()).unwrap()
        };
        for (agent_id, cell, _) in recovered.cells.entries() {
            assert_eq!(value(cell), value(&cells[agent_id]), "{agent_id}");
        }
        let check = store.run(|s| {
            s.assert_index_matches_cells::<A>();
            Ok(())
        });
        check.await.unwrap();
        cells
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
        /// Schedules the timer `t`.
        Tick,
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
                Input::Command(MixedCmd::Tick) => {
                    ctx.schedule("t", std::time::Duration::from_secs(1));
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
        assert_eq!(rec.quarantined, hollow, "seed {seed}: quarantined");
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
        assert_eq!(rec.quarantined, HashSet::from([a.clone()]));
        // The store holds a as hollow, with its key id.
        let restored = store
            .run(|s| s.restore(0, 16, &HashSet::from(["b".to_owned()])))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.hollow, HashSet::from([a.clone()]));
        assert_eq!(restored.key_ids[&a], w.keys["a"].id());
        assert_eq!(stored_cells(&store).await, rec.cells);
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
        assert_eq!(snaps.scans(), 2);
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
        assert!(rec.quarantined.is_empty());
        // The store holds a erased, without a key id or quarantine entry.
        let restored = store
            .run(move |s| s.restore(0, 100, &HashSet::new()))
            .await
            .unwrap();
        assert!(stored_cells::<Counter>(&store).await[&a].erased);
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
    async fn recover_as<A: Agent>(w: &Written<V1>) -> (MemJournal, Found<A>) {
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
        assert_eq!(V2_COUNTED_CALLS.load(Ordering::SeqCst), 2, "b only, twice");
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
        let restore = |end: i64| store.run(move |s| s.restore(0, end, &HashSet::new()));
        let before = restore(w.next_offset).await.unwrap();
        let cells = stored_cells::<V1>(&store).await;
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
        assert_eq!(snapshots.scans(), 0);
        let after = restore(w.next_offset).await.unwrap();
        assert!(after.wiped.is_none(), "{:?}", after.wiped);
        assert_eq!(after.from, before.from);
        assert_eq!(stored_cells::<V1>(&store).await, cells);
        assert_eq!(after.dirty, before.dirty);
    }

    #[tokio::test]
    async fn snapshot_two_versions_behind_is_migrated_in_one_call() {
        let mut w = Written::<V1>::new(AgentKeys::new(), None);
        w.step("a", add(5));
        w.snapshot("a");
        w.watermark = Some(w.next_offset);
        let (journal, rec) = recover_as::<V3>(&w).await;
        assert_eq!(*V3_MIGRATED_FROM.lock().unwrap(), [1, 1]);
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
        let tracker = Tracker::new(rec.dirty.clone(), rec.end, rec.watermark);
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
        assert_eq!(snaps.scans(), 1, "the snapshots were read again");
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
        assert_eq!(snaps.scans(), 1);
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
        assert_eq!(snaps.scans(), 2);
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
                s.restore(0, 12, &HashSet::new())?;
                s.seed(&cells, &HashSet::new(), Some(0))?;
                s.catch_up(
                    &mut Resident::<Counter>::new(Passivation::off()),
                    std::time::Duration::ZERO,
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
        assert_eq!(snaps.scans(), 1);
        assert_eq!(rec.cells, w.cells);
    }

    // ---- Agents resident, chunks and pages ----------------------------------

    fn mixed(cmd: &MixedCmd) -> Incoming {
        let payload = serde_json::to_vec(cmd).unwrap();
        incoming(IncomingKind::Command, &payload, None)
    }

    /// The result of the only call `agent` of `w` has pending.
    fn result_for(w: &Written<Mixed>, agent: &AgentId) -> Incoming {
        let call = w.cells[agent].pending_calls.keys().next().expect("a call");
        incoming(IncomingKind::LlmResult, &answer("1"), Some(call))
    }

    /// The `n`th agent of a large partition; they sort by `n`.
    fn nth(n: usize) -> AgentId {
        AgentId::from(format!("s{n:04}").as_str())
    }

    fn at_most(max_resident: usize) -> Passivation {
        Passivation {
            max_resident: Some(max_resident),
            ..Passivation::off()
        }
    }

    /// The agents resident after a recovery.
    fn resident<A: Agent>(recovered: &Recovered<A>) -> HashSet<AgentId> {
        let entries = recovered.cells.entries();
        entries.map(|(agent_id, ..)| agent_id.clone()).collect()
    }

    /// `calls` in an order that does not depend on where they came from.
    fn sorted(calls: &[(AgentId, EffectRequest)]) -> Vec<String> {
        let mut calls: Vec<String> = calls.iter().map(|call| format!("{call:?}")).collect();
        calls.sort();
        calls
    }

    /// A store that, once `armed`, counts the cells read by key and refuses
    /// to scan more than one.
    #[derive(Default)]
    struct CountingStore {
        store: truso_state::MemoryStore,
        armed: Arc<AtomicBool>,
        cells_read: Arc<AtomicUsize>,
        /// Whether every cell read by key does not decode.
        damaged: bool,
    }

    impl CountingStore {
        fn on_scan(&self, scans_cells: bool) {
            let armed = self.armed.load(Ordering::SeqCst);
            assert!(!(armed && scans_cells), "the cells were scanned");
        }
    }

    impl truso_state::StateStore for CountingStore {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, truso_state::StateError> {
            if self.armed.load(Ordering::SeqCst) && key.starts_with(b"c/") {
                self.cells_read.fetch_add(1, Ordering::SeqCst);
            }
            if self.damaged && key.starts_with(b"c/") {
                return Ok(Some(b"{".to_vec()));
            }
            self.store.get(key)
        }

        fn write(
            &mut self,
            batch: Vec<truso_state::WriteOp>,
        ) -> Result<(), truso_state::StateError> {
            self.store.write(batch)
        }

        fn scan_prefix(
            &self,
            prefix: &[u8],
        ) -> Result<Vec<truso_state::Entry>, truso_state::StateError> {
            self.on_scan(b"c/".starts_with(prefix) || prefix.starts_with(b"c/"));
            self.store.scan_prefix(prefix)
        }

        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            limit: usize,
        ) -> Result<Vec<truso_state::Entry>, truso_state::StateError> {
            let (first, past): (&[u8], &[u8]) = (b"c/", b"c0");
            self.on_scan(limit > 1 && start < past && end > first);
            self.store.scan_range(start, end, limit)
        }

        fn clear(&mut self) -> Result<(), truso_state::StateError> {
            self.store.clear()
        }
    }

    /// An empty [`CountingStore`] for `A`, not armed; what arms it, and its
    /// count.
    fn counting_store<A: Agent>() -> (BlockingStore, Arc<AtomicBool>, Arc<AtomicUsize>) {
        let store = CountingStore::default();
        let (armed, cells_read) = (Arc::clone(&store.armed), Arc::clone(&store.cells_read));
        let store = PartitionStore::new(Box::new(store), "t", 0, A::SCHEMA_VERSION);
        (BlockingStore::new(store), armed, cells_read)
    }

    #[tokio::test]
    async fn trusted_open_reads_only_the_cells_it_needs() {
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        for n in 0..1_000 {
            let cmd = match n {
                10 | 500 | 999 => MixedCmd::Ask,
                // A timer alone is no reason to read an agent.
                20 => MixedCmd::Tick,
                n => MixedCmd::Add(n as i64),
            };
            w.step(nth(n).as_str(), mixed(&cmd));
        }
        let (store, armed, cells_read) = counting_store::<Mixed>();
        let none = (MemSnapshots::none(), AgentKeys::new());
        recover_from::<Mixed>(&w.reader(), &none.0, &none.1, &store)
            .await
            .unwrap();
        let before = w.journal.len();
        for n in [3, 4, 4] {
            w.step(nth(n).as_str(), mixed(&MixedCmd::Add(1)));
        }
        // Five records of two agents.
        w.journal.truncate(before + 5);
        w.plain.truncate(before + 5);

        armed.store(true, Ordering::SeqCst);
        let off = Passivation::off();
        let recovered = recover_under::<Mixed>(off, &w.reader(), &none.0, &none.1, &store)
            .await
            .unwrap();
        armed.store(false, Ordering::SeqCst);
        assert!(recovered.wiped.is_none(), "{:?}", recovered.wiped);
        assert_eq!(recovered.replayed, 5);
        assert_eq!(
            resident(&recovered),
            [3, 4, 10, 500, 999].map(nth).into_iter().collect()
        );
        assert_eq!(cells_read.load(Ordering::SeqCst), 5);
        let reference = fold::<Mixed>(w.plain.clone()).unwrap();
        assert_eq!(reference.pending.len(), 3);
        assert_eq!(recovered.pending, reference.pending);
        assert_eq!(checked_cells(&recovered, &store).await, reference.cells);
    }

    #[tokio::test]
    async fn call_answered_in_the_tail_is_not_dispatched_again() {
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        let (store, a) = (store_of::<Mixed>(), AgentId::from("a"));
        let (none, keys) = (MemSnapshots::none(), AgentKeys::new());
        w.step("a", mixed(&MixedCmd::Ask));
        let first = recover_from::<Mixed>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert_eq!(first.pending.len(), 1);
        let rows = || store.run(|s| s.pending_agents(None, 10));
        assert_eq!(rows().await.unwrap(), std::slice::from_ref(&a));
        w.step("a", result_for(&w, &a));
        let again = recover_from::<Mixed>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert!(again.wiped.is_none() && again.replayed > 0);
        assert!(again.pending.is_empty(), "dispatched again");
        assert!(rows().await.unwrap().is_empty());
        assert_eq!(again.cells, w.cells);
    }

    #[tokio::test]
    async fn call_started_in_the_tail_is_dispatched_once() {
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        let store = store_of::<Mixed>();
        let (none, keys) = (MemSnapshots::none(), AgentKeys::new());
        w.step("a", mixed(&MixedCmd::Add(1)));
        let first = recover_from::<Mixed>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert!(first.pending.is_empty());
        w.step("a", mixed(&MixedCmd::Ask));
        let again = recover_from::<Mixed>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert!(again.wiped.is_none(), "{:?}", again.wiped);
        assert_eq!(again.pending.len(), 1);
        assert_eq!(again.pending, fold::<Mixed>(w.plain).unwrap().pending);
    }

    #[tokio::test]
    async fn timer_consumed_in_the_tail_is_not_in_the_wheel() {
        use crate::timers::{WHEEL_MAX_AHEAD, WHEEL_WINDOW, Wheel};
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        let store = store_of::<Mixed>();
        let (none, keys) = (MemSnapshots::none(), AgentKeys::new());
        let filled = async || {
            let now = Timestamp::from_millis(0);
            let window = store.run(move |s| s.timer_window(now, WHEEL_WINDOW, WHEEL_MAX_AHEAD));
            let window = window.await.unwrap();
            let rows = window.rows.len();
            let mut wheel = Wheel::default();
            wheel.refill(window, &HashSet::new(), now);
            (rows, wheel.len())
        };
        w.step("a", mixed(&MixedCmd::Tick));
        recover_from::<Mixed>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert_eq!(filled().await, (1, 1));
        let due = w.cells[&AgentId::from("a")].timers["t"];
        let id = "t".to_owned();
        w.step(
            "a",
            incoming(IncomingKind::TimerFired { id, due }, b"", None),
        );
        let again = recover_from::<Mixed>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert!(again.wiped.is_none() && again.replayed > 0);
        assert!(again.cells[&AgentId::from("a")].timers.is_empty());
        assert_eq!(filled().await, (0, 0));
    }

    /// A partition of 2 500 records of 5 agents.
    fn long_journal() -> Written<Mixed> {
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        for n in 0..1_250 {
            w.step(nth(n % 5).as_str(), mixed(&MixedCmd::Add(n as i64)));
        }
        assert_eq!(w.journal.len(), 2_500);
        w
    }

    #[tokio::test]
    async fn journal_is_read_in_chunks_of_at_most_1000() {
        let w = long_journal();
        for next_at_end in [false, true] {
            let mut journal = w.reader();
            journal.next_at_end = next_at_end;
            let rec = recover_from::<Mixed>(
                &journal,
                &MemSnapshots::none(),
                &AgentKeys::new(),
                &store_of::<Mixed>(),
            )
            .await
            .unwrap();
            assert_eq!(rec.replayed, 2_500);
            assert_eq!(rec.cells, w.cells);
            let chunks = journal.chunks();
            assert_eq!(chunks.len(), if next_at_end { 4 } else { 3 });
            assert_eq!(chunks[0].from, 0);
            assert!(chunks.iter().all(|asked| asked.max == 1_000));
            for pair in chunks.windows(2) {
                assert_eq!(Some(pair[1].from), pair[0].next);
            }
        }
    }

    #[tokio::test]
    async fn recovery_never_calls_the_unbounded_reads() {
        // The fakes panic if it does.
        let mut w = long_journal();
        for n in 0..5 {
            w.snapshot(nth(n).as_str());
        }
        w.watermark = Some(10);
        let (store, keys) = (store_of::<Mixed>(), AgentKeys::new());
        let from_snapshots = recover_from::<Mixed>(&w.reader(), &w.snapshot_read(), &keys, &store)
            .await
            .unwrap();
        assert_eq!(from_snapshots.from_snapshots, 5);
        let trusted = recover_from::<Mixed>(&w.reader(), &w.snapshot_read(), &keys, &store)
            .await
            .unwrap();
        assert!(trusted.wiped.is_none() && trusted.from_snapshots == 0);
        let (none, store) = (MemSnapshots::none(), store_of::<Mixed>());
        let full = recover_from::<Mixed>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert_eq!(full.replayed, 2_500);
        for rec in [from_snapshots, trusted, full] {
            assert_eq!(rec.cells, w.cells);
        }
    }

    /// A partition of 5 000 agents with one command each, `cmd(n)`.
    fn many_agents(cmd: impl Fn(usize) -> MixedCmd) -> Written<Mixed> {
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        for n in 0..5_000 {
            w.step(nth(n).as_str(), mixed(&cmd(n)));
        }
        w
    }

    #[tokio::test]
    async fn full_replay_under_a_limit_ends_within_it_and_equals_the_reference() {
        let mut w = many_agents(|n| MixedCmd::Add(n as i64));
        // Agents evicted long ago are read back and folded on.
        for n in 0..50 {
            w.step(nth(n).as_str(), mixed(&MixedCmd::Add(1)));
        }
        let store = store_of::<Mixed>();
        let (none, keys) = (MemSnapshots::none(), AgentKeys::new());
        let recovered = recover_under::<Mixed>(at_most(100), &w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert!(recovered.cells.len() <= 100, "{}", recovered.cells.len());
        let cells = checked_cells(&recovered, &store).await;
        assert_eq!(cells.len(), 5_000);
        assert_eq!(cells, fold::<Mixed>(w.plain).unwrap().cells);
    }

    #[tokio::test]
    async fn fold_evicts_after_every_write() {
        // Two chunks of agents, each seen once.
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        for n in 0..500 {
            w.step(nth(n).as_str(), add(1));
        }
        assert!(w.journal.len() > CATCH_UP_BATCH);
        let (store, keys) = (store_of::<Counter>(), AgentKeys::new());
        let fold = fold_under(at_most(10), None, &keys, w.journal, &store, limits())
            .await
            .unwrap();
        // Before the agents with pending calls are read.
        assert!(fold.cells.len() <= 10, "{}", fold.cells.len());
        assert_eq!(stored_cells(&store).await, w.cells);
    }

    #[tokio::test]
    async fn full_replay_without_limits_holds_every_agent() {
        let w = many_agents(|n| MixedCmd::Add(n as i64));
        let rec = recover_from::<Mixed>(
            &w.reader(),
            &MemSnapshots::none(),
            &AgentKeys::new(),
            &store_of::<Mixed>(),
        )
        .await
        .unwrap();
        assert_eq!(rec.recovered.cells.len(), 5_000);
        assert_eq!(rec.cells, w.cells);
    }

    #[tokio::test]
    async fn snapshot_recovery_seeds_in_pages_of_at_most_256() {
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        for n in 0..1_000 {
            let cmd = match n {
                7 | 700 => MixedCmd::Ask,
                8 => MixedCmd::Tick,
                n => MixedCmd::Add(n as i64),
            };
            w.step(nth(n).as_str(), mixed(&cmd));
            w.snapshot(nth(n).as_str());
        }
        w.watermark = Some(w.next_offset);
        w.step(nth(300).as_str(), mixed(&MixedCmd::Add(5)));
        let (snaps, store) = (w.snapshot_read(), store_of::<Mixed>());
        let rec = recover_from::<Mixed>(&w.reader(), &snaps, &AgentKeys::new(), &store)
            .await
            .unwrap();
        assert_eq!(rec.from_snapshots, 1_000);
        assert_eq!(rec.cells, fold::<Mixed>(w.plain.clone()).unwrap().cells);
        assert_eq!(
            resident(&rec.recovered),
            [7, 300, 700].map(nth).into_iter().collect()
        );
        assert_eq!(rec.pending.len(), 2);
        assert_eq!(snaps.scans(), 1);
        assert_eq!(snaps.pages(), [256; 4], "one pass, to seed");
    }

    #[tokio::test]
    async fn recovery_reads_the_snapshots_twice_and_once_more_to_check_migrations() {
        let mut w = Written::<V1>::new(AgentKeys::new(), None);
        for n in 0..300 {
            w.step(nth(n).as_str(), add(1));
            w.snapshot(nth(n).as_str());
        }
        w.watermark = Some(w.next_offset);
        let keys = AgentKeys::new();
        let snaps = w.snapshot_read();
        let rec = recover_from::<V1>(&w.reader(), &snaps, &keys, &store_of::<V1>())
            .await
            .unwrap();
        assert_eq!(rec.from_snapshots, 300);
        assert_eq!(snaps.reads(), 2, "an index and the snapshots");
        let snaps = w.snapshot_read();
        let store = store_of::<V2NoMigrationFor7>();
        let rec = recover_from::<V2NoMigrationFor7>(&w.reader(), &snaps, &keys, &store)
            .await
            .unwrap();
        assert_eq!((rec.from_snapshots, &rec.ignored), (300, &None));
        assert_eq!(snaps.reads(), 3, "the migrations are checked first");
    }

    #[tokio::test]
    async fn agent_evicted_mid_fold_keeps_its_snapshot_bound() {
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        for _ in 0..4 {
            w.step("a", incoming(IncomingKind::Command, b"{", None));
        }
        w.snapshot("a");
        assert_eq!(w.snapshots["a"].next_seq, 5);
        w.step("a", mixed(&MixedCmd::Add(3)));
        // More records than one chunk holds.
        for n in 0..600 {
            w.step(nth(n % 3).as_str(), mixed(&MixedCmd::Add(1)));
        }
        let (of_a, others): (Vec<Envelope>, Vec<Envelope>) =
            (w.plain.iter().cloned()).partition(|env| env.agent_id == "a");
        assert_eq!(of_a.len(), 6);
        let recovered = async |last: &Envelope| {
            // a's seqs 1 to 5, the others, `last`; read from a's seq 3.
            let records = of_a[..5].iter().chain(&others).chain([last]).cloned();
            let records: Vec<(i64, Envelope)> = (0..).zip(records).collect();
            let journal = MemJournal::new(records.clone(), records.len() as i64);
            let snaps = MemSnapshots::new(w.snapshot_read().loaded.snapshots, Some(2));
            let store = store_of::<Mixed>();
            let keys = AgentKeys::new();
            let found = recover_under::<Mixed>(at_most(1), &journal, &snaps, &keys, &store).await?;
            Ok::<_, RuntimeError>((found.replayed, checked_cells(&found, &store).await))
        };
        let (replayed, cells) = recovered(&of_a[5]).await.unwrap();
        assert_eq!(replayed, others.len() + 2, "seqs 5 and 6 of a");
        assert_eq!(cells, w.cells);
        // Seq 5 again, after a was evicted at 6: not covered, an error.
        let err = recovered(&of_a[4]).await.expect_err("seq 5 twice");
        assert!(
            matches!(
                &err,
                RuntimeError::Replay {
                    agent,
                    source: ReplayError::SeqGap { expected: 6, found: 5 },
                    ..
                } if agent == "a"
            ),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn snapshot_newer_than_the_node_fails_whatever_page_it_is_on() {
        for newer in [0, 255, 256, 299] {
            let mut w = Written::<Counter>::new(AgentKeys::new(), None);
            for n in 0..300 {
                w.step(nth(n).as_str(), add(1));
                w.snapshot(nth(n).as_str());
            }
            w.watermark = Some(w.next_offset);
            let name = nth(newer).to_string();
            w.snapshots.get_mut(&name).unwrap().schema_version = Counter::SCHEMA_VERSION + 1;
            let (journal, store) = (w.reader(), store_of::<Counter>());
            let err =
                recover_from::<Counter>(&journal, &w.snapshot_read(), &AgentKeys::new(), &store)
                    .await
                    .err()
                    .expect("refused");
            assert!(
                matches!(&err, RuntimeError::SnapshotVersion { agent, .. } if *agent == name),
                "{err:?}"
            );
            assert!(journal.asked().is_empty(), "the journal was read");
            assert!(stored_cells::<Counter>(&store).await.is_empty(), "seeded");
        }
    }

    #[tokio::test]
    async fn unmigrated_snapshot_on_a_later_page_ignores_all_and_nothing_was_seeded() {
        // The state 7 of the last agent is not migrated.
        let mut w = Written::<V1>::new(AgentKeys::new(), None);
        for n in 0..300 {
            w.step(nth(n).as_str(), add(if n == 299 { 7 } else { 1 }));
            w.snapshot(nth(n).as_str());
        }
        w.watermark = Some(w.next_offset);
        let (mut journal, snaps) = (w.reader(), w.snapshot_read());
        let rec = recover_from::<V2NoMigrationFor7>(
            &journal,
            &snaps,
            &AgentKeys::new(),
            &store_of::<V2NoMigrationFor7>(),
        )
        .await
        .unwrap();
        let reason = rec.ignored.clone().expect("ignored");
        assert!(reason.contains("agent s0299"), "{reason}");
        assert_eq!(snaps.pages(), [256; 2], "read to be seeded");
        assert_eq!(journal.asked(), [0]);
        assert_eq!((rec.replayed, rec.from_snapshots), (w.journal.len(), 0));
        assert_eq!(rec.cells, replayed_as::<V2NoMigrationFor7>(&w));
        // The journal no longer whole: it fails, the store untouched.
        journal.start = w.next_offset;
        let store = store_of::<V2NoMigrationFor7>();
        let err =
            recover_from::<V2NoMigrationFor7>(&journal, &snaps, &AgentKeys::new(), &store).await;
        assert!(matches!(err.err(), Some(RuntimeError::Truncated { .. })));
        let seeded = stored_cells::<V2NoMigrationFor7>(&store).await;
        assert!(seeded.is_empty(), "seeded");
    }

    #[tokio::test]
    async fn quarantine_reads_only_its_candidates() {
        let agents: Vec<String> = (0..500).map(|n| nth(n).to_string()).collect();
        let names: Vec<&str> = agents.iter().map(String::as_str).collect();
        let mut w = Written::<Counter>::new(keys_for(&names), None);
        for agent in &agents {
            w.step(agent, add(1));
        }
        let (store, armed, cells_read) = counting_store::<Counter>();
        let none = MemSnapshots::none();
        let first = recover_from::<Counter>(&w.reader(), &none, &w.keys, &store)
            .await
            .unwrap();
        assert_eq!((first.key_ids.len(), first.quarantined.len()), (500, 0));
        // Two keys gone: one lost, one with its agent's erase, after a
        // record sealed with it.
        let (lost, erased) = (nth(100), nth(200));
        w.step(erased.as_str(), add(2));
        w.step(erased.as_str(), erase_order());
        let mut held = w.keys.clone();
        held.remove(lost.as_str());
        assert_eq!(held.len(), 498);

        armed.store(true, Ordering::SeqCst);
        let off = Passivation::off();
        let recovered = recover_under::<Counter>(off, &w.reader(), &none, &held, &store)
            .await
            .unwrap();
        armed.store(false, Ordering::SeqCst);
        assert!(recovered.wiped.is_none(), "{:?}", recovered.wiped);
        assert!(recovered.keyless.contains(&erased), "not a candidate");
        assert_eq!(recovered.quarantined, HashSet::from([lost]));
        // The erased agent to be folded, then the two candidates.
        assert_eq!(cells_read.load(Ordering::SeqCst), 3);
        assert!(stored_cells::<Counter>(&store).await[&erased].erased);
    }

    #[tokio::test]
    async fn key_ids_are_those_stored_after_the_tail_is_folded() {
        let mut w = Written::<Counter>::new(keys_for(&["a", "b", "c"]), None);
        w.step("a", add(1));
        w.step("b", add(1));
        let store = store_of::<Counter>();
        let none = MemSnapshots::none();
        recover_from::<Counter>(&w.reader(), &none, &w.keys, &store)
            .await
            .unwrap();
        // The tail erases b and holds the first records of c, whose key is
        // lost since.
        w.step("b", erase_order());
        w.step("c", add(1));
        let lost = w.keys.remove("c").unwrap();
        let again = recover_from::<Counter>(&w.reader(), &none, &w.keys, &store)
            .await
            .unwrap();
        assert!(again.wiped.is_none(), "{:?}", again.wiped);
        let expected = [("a", w.keys["a"].id()), ("c", lost.id())];
        let expected = expected.map(|(agent, id)| (AgentId::from(agent), id.to_owned()));
        assert_eq!(again.key_ids, HashMap::from(expected));
        assert_eq!(again.quarantined, HashSet::from([AgentId::from("c")]));
    }

    #[tokio::test]
    async fn pending_agents_are_read_in_pages_and_the_limit_holds() {
        let w = many_agents(|_| MixedCmd::Ask);
        let store = store_of::<Mixed>();
        let (none, keys) = (MemSnapshots::none(), AgentKeys::new());
        let reference = sorted(&fold::<Mixed>(w.plain.clone()).unwrap().pending);
        assert_eq!(reference.len(), 5_000);
        // A full replay, then a trusted open.
        for wiped in [true, false] {
            let journal = w.reader();
            let recovered = recover_under::<Mixed>(at_most(100), &journal, &none, &keys, &store)
                .await
                .unwrap();
            assert_eq!(recovered.replayed == 0, !wiped);
            assert_eq!(sorted(&recovered.pending), reference);
            assert!(recovered.cells.len() <= 100, "{}", recovered.cells.len());
        }
    }

    #[tokio::test]
    async fn pending_pages_skip_no_agent_whose_id_extends_the_last_one() {
        let store = store_of::<Mixed>();
        let agents = ["a", "a\u{1}", "a/b", "a~", "a\u{e9}", "b"].map(AgentId::from);
        let rows = agents.iter().map(|agent_id| truso_state::WriteOp::Put {
            key: format!("p/{agent_id}").into_bytes(),
            value: Vec::new(),
        });
        let rows = rows.collect();
        store.run(|s| s.write(rows)).await.unwrap();
        let (mut found, mut after) = (Vec::new(), None::<AgentId>);
        loop {
            let last = after.clone();
            let page = store.run(move |s| s.pending_agents(last.as_ref(), 1));
            let page = page.await.unwrap();
            after = page.first().cloned();
            if after.is_none() {
                break;
            }
            found.extend(page);
        }
        assert_eq!(found, agents);
    }

    #[tokio::test]
    async fn undecodable_cell_is_found_at_activation_and_the_next_open_rebuilds() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("b", add(2));
        let store = store_of::<Counter>();
        let (none, keys) = (MemSnapshots::none(), AgentKeys::new());
        recover_from::<Counter>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        let damaged = truso_state::WriteOp::Put {
            key: b"c/b".to_vec(),
            value: b"{".to_vec(),
        };
        store.run(|s| s.write(vec![damaged])).await.unwrap();
        // Nothing needs b: the open does not notice.
        let off = Passivation::off();
        let opened = recover_under::<Counter>(off, &w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert!(opened.wiped.is_none(), "{:?}", opened.wiped);
        // Its first command reads it.
        let mut cells = opened.cells;
        let activated = store
            .run(move |s| s.activate(&mut cells, [AgentId::from("b")], std::time::Duration::ZERO))
            .await;
        assert!(
            matches!(&activated, Err(RuntimeError::StoredCell { agent, .. }) if agent == "b"),
            "{activated:?}"
        );
        let rebuilt = recover_from::<Counter>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        assert!(rebuilt.wiped.is_some());
        assert_eq!(rebuilt.cells, w.cells);
    }

    /// Damages the store of a partition, whose agent `a` has a call pending
    /// and a timer, by `damage`, then lets it take one more step. Opens it
    /// and checks that the open rebuilt the store in place, once.
    async fn rebuilds_in_place(damage: truso_state::WriteOp, reason: &str) {
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let mut w = Written::<Mixed>::new(AgentKeys::new(), None);
        w.step("a", mixed(&MixedCmd::Ask));
        w.step("a", mixed(&MixedCmd::Tick));
        w.step("b", mixed(&MixedCmd::Add(2)));
        let store = store_of::<Mixed>();
        let (none, keys) = (MemSnapshots::none(), AgentKeys::new());
        recover_from::<Mixed>(&w.reader(), &none, &keys, &store)
            .await
            .unwrap();
        store.run(|s| s.write(vec![damage])).await.unwrap();
        w.step("a", mixed(&MixedCmd::Add(1)));

        let journal = w.reader();
        let opened = recover_from::<Mixed>(&journal, &none, &keys, &store)
            .await
            .unwrap();
        assert_eq!(journal.attempts(), 2);
        let reference = fold::<Mixed>(w.plain.clone()).unwrap();
        assert_eq!(opened.cells, reference.cells);
        assert_eq!(opened.pending, reference.pending);
        assert_eq!(opened.wheel.len(), 1);
        assert_eq!(opened.replayed, w.journal.len());
        let wiped = opened.wiped.as_deref().expect("wiped");
        assert!(wiped.contains(reason), "{wiped}");
        let lines = lines.all();
        let warned: Vec<&String> = (lines.iter())
            .filter(|line| line.contains("rebuilding it in place"))
            .collect();
        assert_eq!(warned.len(), 1, "{lines:?}");
        assert!(warned[0].starts_with("WARN") && warned[0].contains(reason));
        assert!(!lines.iter().any(|line| line.contains(DAMAGE)), "content");
        let marked = store.run(|s| Ok(s.distrusted().map(str::to_owned)));
        assert_eq!(marked.await.unwrap(), None);
        // Trusted: resumed without a wipe.
        let journal = w.reader();
        let again = recover_from::<Mixed>(&journal, &none, &keys, &store)
            .await
            .unwrap();
        assert!(again.wiped.is_none(), "{:?}", again.wiped);
        assert_eq!((again.replayed, journal.attempts()), (0, 1));
    }

    /// What a damaged row holds.
    const DAMAGE: &str = "damaged-content";

    fn damaged(key: &[u8]) -> truso_state::WriteOp {
        truso_state::WriteOp::Put {
            key: key.to_vec(),
            value: format!(r#""{DAMAGE}""#).into_bytes(),
        }
    }

    #[tokio::test]
    async fn open_rebuilds_a_store_whose_cell_the_tail_needs_does_not_decode() {
        rebuilds_in_place(damaged(b"c/a"), "cell of agent a does not decode").await;
    }

    #[tokio::test]
    async fn open_rebuilds_a_store_with_an_undecodable_pending_row() {
        rebuilds_in_place(damaged(b"p/\xff"), "names no agent").await;
    }

    #[tokio::test]
    async fn open_rebuilds_a_store_with_a_pending_row_without_a_cell() {
        rebuilds_in_place(damaged(b"p/ghost"), "a pending call and no cell").await;
    }

    #[tokio::test]
    async fn open_rebuilds_a_store_with_an_undecodable_timer_row() {
        let key = b"t/00000000000000000000/x/t:t";
        rebuilds_in_place(damaged(key), "timer row does not decode").await;
    }

    #[tokio::test]
    async fn open_that_finds_the_store_undecodable_twice_fails() {
        // Every cell read gives damaged bytes, also after the wipe.
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        let store = CountingStore {
            damaged: true,
            ..CountingStore::default()
        };
        let store = PartitionStore::new(Box::new(store), "t", 0, Counter::SCHEMA_VERSION);
        let (store, journal) = (BlockingStore::new(store), w.reader());
        let (none, keys, off) = (MemSnapshots::none(), AgentKeys::new(), Passivation::off());
        let opened = recover_under::<Counter>(off, &journal, &none, &keys, &store);
        let limit = std::time::Duration::from_secs(20);
        let opened = tokio::time::timeout(limit, opened).await.expect("it ends");
        assert!(matches!(
            opened.err(),
            Some(RuntimeError::StoredCell { .. })
        ));
        assert_eq!(journal.attempts(), 2);
    }

    #[tokio::test]
    async fn open_that_fails_for_another_reason_is_not_tried_again() {
        let mut w = Written::<Counter>::new(AgentKeys::new(), None);
        w.step("a", add(1));
        w.step("a", add(2));
        let (none, keys, off) = (MemSnapshots::none(), AgentKeys::new(), Passivation::off());
        // A gap in the journal.
        let mut gap = w.reader();
        gap.records.remove(1);
        let store = store_of::<Counter>();
        let opened = recover_under::<Counter>(off, &gap, &none, &keys, &store).await;
        assert!(matches!(opened.err(), Some(RuntimeError::Replay { .. })));
        assert_eq!(gap.attempts(), 1);
        // A journal that cannot be read.
        let mut cut = w.reader();
        (cut.start, cut.end, cut.beyond_end_fails) = (0, -1, true);
        let store = store_of::<Counter>();
        let opened = recover_under::<Counter>(off, &cut, &none, &keys, &store).await;
        assert!(matches!(opened.err(), Some(RuntimeError::Storage(_))));
        assert_eq!(cut.attempts(), 1);
        // A snapshot newer than the node.
        w.snapshot("a");
        w.snapshots.get_mut("a").unwrap().schema_version = Counter::SCHEMA_VERSION + 1;
        let (journal, store) = (w.reader(), store_of::<Counter>());
        let snapshots = w.snapshot_read();
        let opened = recover_under::<Counter>(off, &journal, &snapshots, &keys, &store).await;
        assert!(matches!(
            opened.err(),
            Some(RuntimeError::SnapshotVersion { .. })
        ));
        assert_eq!(journal.attempts(), 1);
    }
}
