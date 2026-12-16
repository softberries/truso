//! The state a node holds for one owned partition.

use std::collections::HashMap;
use std::sync::Arc;

use truso_core::{Agent, AgentCell, AgentId, EffectRequest};
use truso_storage::{CommandSource, JournalRead};

use crate::RuntimeError;
use crate::recovery::{Recovered, recover};
use crate::runner::{RunnerConfig, Writer};
use crate::store::{BlockingStore, PartitionStore};

/// An owned partition: its writer, the agents it holds and its local state
/// store. The writer is a [`Writer`] except in unit tests of the runner.
pub(crate) struct PartitionState<A: Agent, W = Writer> {
    /// The partition's writer, opened from the runner's command source.
    pub writer: W,
    /// Agent state as of the last committed transaction.
    pub cells: HashMap<AgentId, AgentCell<A>>,
    /// The cells, offset index and applied offset, written after each
    /// committed transaction; may lag `cells` by a crash.
    pub store: BlockingStore,
}

impl<A: Agent> PartitionState<A> {
    /// Takes over `partition`: opens its writer from `source` first, which
    /// fences any older owner and aborts its open unit of work, then opens
    /// the partition's store with `cfg.store` and rebuilds state from it and
    /// the journal's tail, read with `reader`, with the payloads replay
    /// reads fetched from `cfg.blobs`. Returns the state and the effects
    /// found pending.
    pub async fn open(
        source: &dyn CommandSource,
        reader: &dyn JournalRead,
        cfg: &RunnerConfig,
        partition: i32,
    ) -> Result<(Self, Vec<(AgentId, EffectRequest)>), RuntimeError> {
        let (node_id, name, clock) = (cfg.node_id.as_str(), cfg.name.as_str(), cfg.clock.as_ref());
        let started = clock.now();
        let writer = Writer(source.open_partition(partition).await?);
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
        let Recovered {
            cells,
            pending,
            replayed,
            wiped,
        } = recover::<A>(reader, cfg.blobs.as_deref(), name, partition, &store).await?;
        if let Some(reason) = &wiped {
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
            agents = cells.len(),
            pending = pending.len(),
            replayed,
            wiped = wiped.is_some(),
            took_ms = clock.now().as_millis() - started.as_millis(),
            "partition recovered"
        );
        let state = PartitionState {
            writer,
            cells,
            store,
        };
        Ok((state, pending))
    }
}
