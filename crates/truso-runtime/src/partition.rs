//! The state a node holds for one owned partition.

use std::collections::HashMap;
use std::sync::Arc;

use truso_core::{Agent, AgentCell, AgentId, EffectRequest};
use truso_journal::{KafkaConfig, TxnWriter};

use crate::RuntimeError;
use crate::clock::Clock;
use crate::node::StoreFactory;
use crate::recovery::{Recovered, recover};
use crate::store::{BlockingStore, PartitionStore};

/// An owned partition: its transactional writer, the agents it holds and its
/// local state store. The writer is a [`TxnWriter`] except in unit tests of
/// the runner.
pub(crate) struct PartitionState<A: Agent, W = TxnWriter> {
    /// Writer with `transactional.id = truso.<name>.<partition>`.
    pub writer: W,
    /// Agent state as of the last committed transaction.
    pub cells: HashMap<AgentId, AgentCell<A>>,
    /// The cells, offset index and applied offset, written after each
    /// committed transaction; may lag `cells` by a crash.
    pub store: BlockingStore,
}

impl<A: Agent> PartitionState<A> {
    /// Takes over `partition`: creates the writer first, which fences any older
    /// owner and aborts its open transaction, then opens the partition's
    /// store with `make_store` and rebuilds state from it and the journal's
    /// tail. Returns the state and the effects found pending.
    pub async fn open(
        cfg: &KafkaConfig,
        node_id: &str,
        name: &str,
        partition: i32,
        clock: &dyn Clock,
        make_store: &StoreFactory,
    ) -> Result<(Self, Vec<(AgentId, EffectRequest)>), RuntimeError> {
        let started = clock.now();
        let writer = TxnWriter::new(cfg, name, partition).await?;
        // Opening a disk store reads it: off the async threads, as every store call.
        let (open, owned_name) = (Arc::clone(make_store), name.to_owned());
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
        } = recover::<A>(cfg, name, partition, &store).await?;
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
