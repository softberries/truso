//! The state a node holds for one owned partition.

use std::collections::HashMap;

use truso_core::{Agent, AgentCell, AgentId, EffectRequest};
use truso_journal::{KafkaConfig, TxnWriter};

use crate::RuntimeError;
use crate::clock::Clock;
use crate::recovery::{Recovered, recover};

/// An owned partition: its transactional writer and the agents it holds.
/// The writer is a [`TxnWriter`] except in unit tests of the runner.
pub(crate) struct PartitionState<A: Agent, W = TxnWriter> {
    /// Writer with `transactional.id = truso.<name>.<partition>`.
    pub writer: W,
    /// Agent state as of the last committed transaction.
    pub cells: HashMap<AgentId, AgentCell<A>>,
}

impl<A: Agent> PartitionState<A> {
    /// Takes over `partition`: creates the writer first, which fences any older
    /// owner and aborts its open transaction, then rebuilds state from the
    /// journal. Returns the state and the effects found pending in the journal.
    pub async fn open(
        cfg: &KafkaConfig,
        node_id: &str,
        name: &str,
        partition: i32,
        clock: &dyn Clock,
    ) -> Result<(Self, Vec<(AgentId, EffectRequest)>), RuntimeError> {
        let started = clock.now();
        let writer = TxnWriter::new(cfg, name, partition).await?;
        let Recovered { cells, pending } = recover::<A>(cfg, name, partition).await?;
        tracing::info!(
            node_id,
            agent_type = name,
            partition,
            agents = cells.len(),
            pending = pending.len(),
            took_ms = clock.now().as_millis() - started.as_millis(),
            "partition recovered"
        );
        Ok((PartitionState { writer, cells }, pending))
    }
}
