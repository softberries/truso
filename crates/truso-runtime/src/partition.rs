//! The state a node holds for one owned partition.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use truso_core::{Agent, AgentCell, AgentId, EffectRequest};
use truso_storage::{AgentKeys, CommandSource, JournalRead};

use crate::RuntimeError;
use crate::recovery::{Recovered, recover};
use crate::resident::{Passivation, Reason, Resident};
use crate::runner::{RunnerConfig, Writer};
use crate::snapshots::Tracker;
use crate::store::{BlockingStore, PartitionStore, encode_cell};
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
    /// the journal's tail, read with `reader`, with the payloads replay
    /// reads fetched from `cfg.blobs` and decrypted with the partition's
    /// keys, loaded from `cfg.storage` once the writer is open. Returns the
    /// state, its wheel filled from the store, and the effects found pending
    /// ([`PartitionState::from_recovered`]).
    pub async fn open(
        source: &dyn CommandSource,
        reader: &dyn JournalRead,
        cfg: &RunnerConfig,
        partition: i32,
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
        let recovered = recover::<A>(
            reader,
            snapshots.as_ref(),
            cfg.blobs.as_deref(),
            &keys,
            name,
            partition,
            &store,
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
            agents = recovered.cells.len(),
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
        let (mut state, pending) =
            PartitionState::from_recovered(writer, store, keys, recovered, cfg, partition)?;
        state.refill_wheel(cfg).await?;
        Ok((state, pending))
    }
}

impl<A: Agent, W> PartitionState<A, W> {
    /// The state of `partition` with `writer`, `store` and the loaded
    /// `keys`, from what recovery found, and the effects found pending that
    /// may be dispatched. Its tracker holds the dirty agents and watermark
    /// recovery found, its head the journal end recovery read to.
    ///
    /// Its quarantined agents are computed from `recovered` and `keys`
    /// ([`quarantine`]); each is reported once, with an error log line that
    /// names it by ids only and the metric `truso_key_missing_total`. Their
    /// pending effects are not returned. Its wheel is empty until
    /// [`PartitionState::refill_wheel`], which leaves their timers and waits
    /// out.
    ///
    /// Every recovered agent is resident, used now ([`resident`]); fails if
    /// a cell does not encode.
    pub fn from_recovered(
        writer: W,
        store: BlockingStore,
        keys: AgentKeys,
        recovered: Recovered<A>,
        cfg: &RunnerConfig,
        partition: i32,
    ) -> Result<(Self, Vec<(AgentId, EffectRequest)>), RuntimeError> {
        let Recovered {
            cells,
            pending,
            keyless,
            key_ids,
            hollow,
            dirty,
            watermark,
            end,
            ..
        } = recovered;
        let quarantined = quarantine(&cells, &key_ids, &hollow, &keyless, &keys);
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
        let pending = pending
            .into_iter()
            .filter(|(agent_id, _)| !quarantined.contains(agent_id))
            .collect();
        let state = PartitionState {
            writer,
            cells: resident(cells, &store, cfg)?,
            evicted: HashMap::new(),
            thrash_warned: None,
            snapshot_wanted: BTreeSet::new(),
            store,
            keys,
            quarantined,
            tracker: Tracker::new(dirty, end, watermark),
            blocked_warned: HashMap::new(),
            wheel: Wheel::default(),
        };
        Ok((state, pending))
    }

    /// Refills the wheel from the store, on the node's clock: with every
    /// timer and wait already due, and those due within [`WHEEL_WINDOW`], at
    /// most [`WHEEL_MAX_AHEAD`] of them, of every agent not quarantined.
    /// Called when the store holds the last committed transaction: at the
    /// open, or between units of work. Fails if the store does, or holds a
    /// row that does not decode
    /// ([`PartitionStore::timer_window`]).
    pub async fn refill_wheel(&mut self, cfg: &RunnerConfig) -> Result<(), RuntimeError> {
        let now = cfg.clock.now();
        let window = self
            .store
            .run(move |store| store.timer_window(now, WHEEL_WINDOW, WHEEL_MAX_AHEAD))
            .await?;
        self.wheel.refill(window, &self.quarantined, now);
        Ok(())
    }
}

/// `cells`, which `store` holds, as the resident agents of its partition,
/// each used now. They are evicted by `cfg.passivation`, or never if the
/// store keeps its data in memory: evicting would free nothing.
pub(crate) fn resident<A: Agent>(
    cells: HashMap<AgentId, AgentCell<A>>,
    store: &BlockingStore,
    cfg: &RunnerConfig,
) -> Result<Resident<A>, RuntimeError> {
    let mut resident = Resident::new(if store.in_memory() {
        Passivation::off()
    } else {
        cfg.passivation
    });
    let now = cfg.clock.monotonic();
    for (agent_id, cell) in cells {
        let bytes = encode_cell(&cell).map_err(|e| RuntimeError::StateEncode {
            agent_type: cfg.name.clone(),
            agent: agent_id.to_string(),
            reason: e.to_string(),
        })?;
        resident.loaded(agent_id, cell, bytes.len(), now);
    }
    Ok(resident)
}

/// The agents of a partition that are quarantined: every agent not erased
/// in `cells` that is in `keyless` (a record replay read names a key it
/// lacks), or in `hollow` (folded without its payloads by an earlier
/// open), or whose key id in `key_ids` is not the id of its key in `keys`
/// (its key is absent, or another one).
pub(crate) fn quarantine<A: Agent>(
    cells: &HashMap<AgentId, AgentCell<A>>,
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
        .filter(|agent_id| !cells.get(*agent_id).is_some_and(|cell| cell.erased))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use counter::Counter;
    use truso_crypt::AgentKey;

    use super::*;

    fn ids(agents: &[&str]) -> HashSet<AgentId> {
        agents.iter().map(|a| AgentId::from(*a)).collect()
    }

    fn cells(agents: &[&str]) -> HashMap<AgentId, AgentCell<Counter>> {
        agents
            .iter()
            .map(|a| (AgentId::from(*a), AgentCell::default()))
            .collect()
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
        let quarantined = quarantine(
            &cells(&["ok", "gone", "swapped"]),
            &key_ids,
            &none,
            &none,
            &keys,
        );
        assert_eq!(quarantined, ids(&["gone", "swapped"]));
    }

    #[test]
    fn quarantine_ignores_erased_agents_and_agents_that_never_had_a_key() {
        let mut cells = cells(&["never", "erased", "hollow", "keyless"]);
        cells.get_mut(&AgentId::from("erased")).unwrap().erased = true;
        // The erased agent is listed everywhere a lost key shows.
        let key_ids = HashMap::from([(AgentId::from("erased"), "0123456789abcdef".to_owned())]);
        let hollow = ids(&["erased", "hollow"]);
        let keyless = ids(&["erased", "keyless"]);
        let quarantined = quarantine(&cells, &key_ids, &hollow, &keyless, &AgentKeys::new());
        assert_eq!(quarantined, ids(&["hollow", "keyless"]));
    }
}
