//! The state a node holds for one owned partition.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use truso_core::{Agent, AgentId, EffectRequest, Timestamp};
use truso_storage::{AgentKeys, CommandSource};

use crate::RuntimeError;
use crate::recovery::{OpenCache, Recovered, recover};
use crate::resident::{Passivation, Reason, Resident};
use crate::runner::{RunnerConfig, Writer};
use crate::snapshots::Tracker;
use crate::store::{BlockingStore, PartitionStore};
use crate::timers::{WHEEL_MAX_AHEAD, WHEEL_WINDOW, Wheel};

/// An owned partition: its writer, the agents it holds and its local state
/// store. The writer is a [`Writer`] except in unit tests of the runner.
pub(crate) struct PartitionState<A: Agent, W = Writer> {
    /// The partition's writer, opened from the runner's command source.
    pub writer: W,
    /// The state of the agents in memory, as of the last committed
    /// transaction written to `store`, which holds every agent's.
    pub cells: Resident<A>,
    /// When and why each agent was last evicted for a limit, for the
    /// evictions of the last second; see [`crate::Passivation`].
    pub evicted: HashMap<AgentId, (Duration, Reason)>,
    /// The [`crate::clock::Clock::monotonic`] time of the last warning that
    /// agents are read back right after their eviction.
    pub thrash_warned: Option<Duration>,
    /// The dirty agents evicted as idle and not named by a unit of work
    /// since: the next units snapshot them from their stored cells, without
    /// making them resident. Not kept across an open.
    pub snapshot_wanted: BTreeSet<AgentId>,
    /// The cells, offset index and applied offset, written after each
    /// committed transaction.
    pub store: BlockingStore,
    /// The key of each agent of the partition, as of the last committed
    /// transaction.
    pub keys: AgentKeys,
    /// The agents whose key is missing and that are not erased
    /// ([`quarantine`]), as of the open and the erases committed since.
    /// They process nothing but an erase order.
    pub quarantined: HashSet<AgentId>,
    /// The partition's dirty agents, journal head and last written
    /// watermark, as of the last committed transaction.
    pub tracker: Tracker,
    /// The [`crate::clock::Clock::monotonic`] time of the last warning
    /// about each straggler whose snapshot the forced pass could not write;
    /// see [`crate::SnapshotPolicy::max_lag`].
    pub blocked_warned: HashMap<AgentId, Duration>,
    /// When the timers and wait timeouts of every agent that come due soon
    /// do, evicted agents included, as of the last committed transaction;
    /// erased and quarantined agents hold nothing. The rest are in `store`,
    /// from which the wheel is refilled ([`PartitionState::refill_wheel`]).
    pub wheel: Wheel,
}

impl<A: Agent> PartitionState<A> {
    /// Takes over `partition`: opens its writer from `source` first, which
    /// fences any older owner and aborts its open unit of work, then opens
    /// the partition's store with `cfg.store` and rebuilds state from it (or,
    /// without a usable store, from the snapshots in `cfg.storage`) and
    /// the journal's tail, read from `cfg.storage`, with the payloads replay
    /// reads fetched from `cfg.blobs` and decrypted with the partition's
    /// keys, loaded from `cfg.storage` once the writer is open. Returns the
    /// state, its wheel filled from the store, and the effects found pending
    /// ([`PartitionState::from_recovered`]). A store found undecodable on the
    /// way is rebuilt ([`recover`]).
    ///
    /// Not every agent is made resident ([`recover`]), and those that are
    /// leave again by [`cache_policy`]. `held` is the number of partitions
    /// the runner holds once this open is done, for the partition's share of
    /// [`Passivation::max_bytes`] ([`byte_share`]).
    pub async fn open(
        source: &dyn CommandSource,
        cfg: &RunnerConfig,
        partition: i32,
        held: usize,
    ) -> Result<(Self, Vec<(AgentId, EffectRequest)>), RuntimeError> {
        let (node_id, name, clock) = (cfg.node_id.as_str(), cfg.name.as_str(), cfg.clock.as_ref());
        let started = clock.now();
        let writer = Writer(source.open_partition(partition).await?);
        // After the writer: no unit of work of an older owner can still commit a key.
        let keys = cfg.storage.keys().load(name, partition).await?;
        // Opening a disk store reads it: off the async threads, as every store call.
        let (open, owned_name) = (Arc::clone(&cfg.store), name.to_owned());
        let store = tokio::task::spawn_blocking(move || open(&owned_name, partition))
            .await
            .map_err(|e| RuntimeError::Runner(format!("state store task failed: {e}")))?
            .map_err(|source| RuntimeError::State {
                agent_type: name.to_owned(),
                partition,
                source,
            })?;
        let store = BlockingStore::new(PartitionStore::new(
            store,
            name,
            partition,
            A::SCHEMA_VERSION,
        ));
        let snapshots = cfg.storage.snapshots();
        let policy = cache_policy(&store, cfg);
        let cache = OpenCache {
            policy,
            bytes: byte_share(policy, held),
            clock,
        };
        let recovered = recover::<A>(
            || cfg.storage.reader(),
            snapshots.as_ref(),
            cfg.blobs.as_deref(),
            &keys,
            name,
            partition,
            &store,
            cache,
        )
        .await?;
        if let Some(reason) = &recovered.ignored {
            tracing::warn!(
                node_id,
                agent_type = name,
                partition,
                %reason,
                "snapshots ignored; the whole journal was replayed"
            );
        }
        if let Some(reason) = &recovered.wiped {
            tracing::warn!(
                node_id,
                agent_type = name,
                partition,
                %reason,
                "store wiped"
            );
        }
        tracing::info!(
            node_id,
            agent_type = name,
            partition,
            resident = recovered.cells.len(),
            pending = recovered.pending.len(),
            replayed = recovered.replayed,
            wiped = recovered.wiped.is_some(),
            keys = keys.len(),
            key_ids = recovered.key_ids.len(),
            keyless = recovered.keyless.len(),
            hollow = recovered.hollow.len(),
            from_snapshots = recovered.from_snapshots,
            watermark = recovered.watermark,
            took_ms = clock.now().as_millis() - started.as_millis(),
            "partition recovered"
        );
        Ok(PartitionState::from_recovered(
            writer, store, keys, recovered, cfg, partition,
        ))
    }
}

impl<A: Agent, W> PartitionState<A, W> {
    /// The state of `partition` with `writer`, `store` and the loaded
    /// `keys`, from what recovery found, and the effects found pending, to
    /// be dispatched. Its resident agents, quarantined agents and wheel are
    /// those recovery gives, its tracker holds the dirty agents and watermark
    /// recovery found, its head the journal end recovery read to.
    ///
    /// Each quarantined agent is reported once, with an error log line that
    /// names it by ids only and the metric `truso_key_missing_total`.
    pub fn from_recovered(
        writer: W,
        store: BlockingStore,
        keys: AgentKeys,
        recovered: Recovered<A>,
        cfg: &RunnerConfig,
        partition: i32,
    ) -> (Self, Vec<(AgentId, EffectRequest)>) {
        let Recovered {
            cells,
            pending,
            key_ids,
            quarantined,
            wheel,
            dirty,
            watermark,
            end,
            ..
        } = recovered;
        let mut sorted: Vec<&AgentId> = quarantined.iter().collect();
        sorted.sort();
        for agent_id in sorted {
            tracing::error!(
                node_id = cfg.node_id,
                agent_type = cfg.name,
                partition,
                agent = %agent_id,
                key_id = key_ids.get(agent_id).map(String::as_str),
                "key of an encrypted agent is missing and no erase is recorded; the agent is \
                 quarantined until the key is restored or the agent is erased"
            );
            metrics::counter!("truso_key_missing_total", "agent_type" => cfg.name.clone())
                .increment(1);
        }
        let state = PartitionState {
            writer,
            cells,
            evicted: HashMap::new(),
            thrash_warned: None,
            snapshot_wanted: BTreeSet::new(),
            store,
            keys,
            quarantined,
            tracker: Tracker::new(dirty, end, watermark),
            blocked_warned: HashMap::new(),
            wheel,
        };
        (state, pending)
    }

    /// Refills the wheel from the store, on the node's clock: with every
    /// timer and wait already due, and those due within [`WHEEL_WINDOW`], at
    /// most [`WHEEL_MAX_AHEAD`] of them, of every agent not quarantined.
    /// Called when the store holds the last committed transaction, between
    /// units of work. Fails if the store does, or holds a row that does not
    /// decode ([`PartitionStore::timer_window`]).
    pub async fn refill_wheel(&mut self, cfg: &RunnerConfig) -> Result<(), RuntimeError> {
        let now = cfg.clock.now();
        refill(&mut self.wheel, &self.store, &self.quarantined, now).await
    }
}

/// Refills `wheel` from `store` at the wall-clock time `now`, the agents in
/// `quarantined` left out ([`PartitionState::refill_wheel`]).
pub(crate) async fn refill(
    wheel: &mut Wheel,
    store: &BlockingStore,
    quarantined: &HashSet<AgentId>,
    now: Timestamp,
) -> Result<(), RuntimeError> {
    let window = store
        .run(move |store| store.timer_window(now, WHEEL_WINDOW, WHEEL_MAX_AHEAD))
        .await?;
    wheel.refill(window, quarantined, now);
    Ok(())
}

/// The policy the agents of a partition with `store` are evicted by:
/// `cfg.passivation`, or none if the store keeps its data in memory: evicting
/// would free nothing.
pub(crate) fn cache_policy(store: &BlockingStore, cfg: &RunnerConfig) -> Passivation {
    if store.in_memory() {
        Passivation::off()
    } else {
        cfg.passivation
    }
}

/// The share of `policy`'s [`Passivation::max_bytes`] of each of `held`
/// partitions.
pub(crate) fn byte_share(policy: Passivation, held: usize) -> Option<u64> {
    let held = held.max(1) as u64;
    policy.max_bytes.map(|max| max / held)
}

/// The agents of a partition that are quarantined: every agent not in
/// `erased` that is in `keyless` (a record replay read names a key it
/// lacks), or in `hollow` (folded without its payloads by an earlier
/// open), or whose key id in `key_ids` is not the id of its key in `keys`
/// (its key is absent, or another one). With no `erased`, the agents whose
/// cell decides whether they are.
pub(crate) fn quarantine(
    erased: &HashSet<AgentId>,
    key_ids: &HashMap<AgentId, String>,
    hollow: &HashSet<AgentId>,
    keyless: &HashSet<AgentId>,
    keys: &AgentKeys,
) -> HashSet<AgentId> {
    let lost = key_ids
        .iter()
        .filter(|(agent_id, key_id)| {
            keys.get(agent_id.as_str())
                .is_none_or(|key| key.id() != key_id.as_str())
        })
        .map(|(agent_id, _)| agent_id);
    keyless
        .iter()
        .chain(hollow)
        .chain(lost)
        .filter(|agent_id| !erased.contains(*agent_id))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use truso_crypt::AgentKey;

    use super::*;

    fn ids(agents: &[&str]) -> HashSet<AgentId> {
        agents.iter().map(|a| AgentId::from(*a)).collect()
    }

    #[test]
    fn intact_cell_with_a_key_id_the_key_map_lacks_is_reported() {
        let (kept, other) = (AgentKey::generate().unwrap(), AgentKey::generate().unwrap());
        // `ok` holds its key; `gone` has none; `swapped` holds another key
        // than the one its records name.
        let key_ids = HashMap::from([
            (AgentId::from("ok"), kept.id().to_owned()),
            (AgentId::from("gone"), "0123456789abcdef".to_owned()),
            (AgentId::from("swapped"), "fedcba9876543210".to_owned()),
        ]);
        let keys = AgentKeys::from([("ok".to_owned(), kept), ("swapped".to_owned(), other)]);
        let none = HashSet::new();
        let quarantined = quarantine(&none, &key_ids, &none, &none, &keys);
        assert_eq!(quarantined, ids(&["gone", "swapped"]));
    }

    #[test]
    fn quarantine_ignores_erased_agents_and_agents_that_never_had_a_key() {
        // The erased agent is listed everywhere a lost key shows.
        let key_ids = HashMap::from([(AgentId::from("erased"), "0123456789abcdef".to_owned())]);
        let hollow = ids(&["erased", "hollow"]);
        let keyless = ids(&["erased", "keyless"]);
        let erased = ids(&["erased"]);
        let quarantined = quarantine(&erased, &key_ids, &hollow, &keyless, &AgentKeys::new());
        assert_eq!(quarantined, ids(&["hollow", "keyless"]));
    }
}
