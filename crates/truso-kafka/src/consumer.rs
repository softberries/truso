//! The command consumer: consumer-group membership and command records.

use std::fmt;
use std::sync::Arc;

use rdkafka::Message;
use rdkafka::TopicPartitionList;
use rdkafka::client::ClientContext;
use rdkafka::consumer::{
    BaseConsumer, Consumer, ConsumerContext, ConsumerGroupMetadata, Rebalance, StreamConsumer,
};
use rdkafka::message::{BorrowedMessage, Headers};
use tokio::sync::{Mutex, mpsc};
use truso_storage::{CommandRecord, ConsumerEvent, DeadReason, DeadRecord, StorageError, headers};

use crate::config::KafkaConfig;
use crate::dead::{dead_from_message, raw_headers};
use crate::error::kafka;
use crate::topics::TopicSet;

/// The consumer group's metadata, passed to [`crate::TxnWriter::commit`] so the
/// command offset commits inside the transaction.
pub struct GroupMetadata(Arc<ConsumerGroupMetadata>);

impl GroupMetadata {
    /// A handle to the metadata that can move to a blocking task.
    pub(crate) fn shared(&self) -> Arc<ConsumerGroupMetadata> {
        Arc::clone(&self.0)
    }
}

impl fmt::Debug for GroupMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GroupMetadata(..)")
    }
}

/// Forwards rebalance notifications from the client's poll thread to [`CommandConsumer::next`].
struct RebalanceForwarder {
    events: mpsc::UnboundedSender<ConsumerEvent>,
}

impl RebalanceForwarder {
    fn partitions(tpl: &TopicPartitionList) -> Vec<i32> {
        tpl.elements().iter().map(|e| e.partition()).collect()
    }
}

impl ClientContext for RebalanceForwarder {}

impl ConsumerContext for RebalanceForwarder {
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Revoke(tpl) = rebalance {
            // The receiver is gone only while the consumer is being dropped.
            let _ = self
                .events
                .send(ConsumerEvent::Revoked(Self::partitions(tpl)));
        }
    }

    fn post_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(tpl) = rebalance {
            let _ = self
                .events
                .send(ConsumerEvent::Assigned(Self::partitions(tpl)));
        }
    }
}

/// Member of the agent type's consumer group `truso.<name>`, reading its commands topic
/// with `read_committed` isolation and no automatic offset commits.
pub struct CommandConsumer {
    consumer: StreamConsumer<RebalanceForwarder>,
    events: Mutex<mpsc::UnboundedReceiver<ConsumerEvent>>,
}

impl CommandConsumer {
    /// Creates the consumer and subscribes to `truso.<name>.commands`.
    pub fn new(cfg: &KafkaConfig, name: &str) -> Result<Self, StorageError> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut c = cfg.client_config();
        c.set("group.id", format!("truso.{name}"))
            .set("enable.auto.commit", "false")
            .set("isolation.level", "read_committed")
            .set("auto.offset.reset", "earliest")
            .set("partition.assignment.strategy", "cooperative-sticky");
        let consumer: StreamConsumer<RebalanceForwarder> = c
            .create_with_context(RebalanceForwarder { events: tx })
            .map_err(kafka)?;
        consumer
            .subscribe(&[&TopicSet::new(name).commands])
            .map_err(kafka)?;
        Ok(CommandConsumer {
            consumer,
            events: Mutex::new(rx),
        })
    }

    /// Waits for the next rebalance notification or command. Rebalance
    /// notifications are delivered before commands. Must be called regularly:
    /// polling also keeps the group membership alive.
    pub async fn next(&self) -> Result<ConsumerEvent, StorageError> {
        let mut events = self.events.lock().await;
        tokio::select! {
            biased;
            Some(event) = events.recv() => Ok(event),
            msg = self.consumer.recv() => Ok(match command_record(&msg.map_err(kafka)?) {
                Ok(rec) => ConsumerEvent::Command(rec),
                Err(dead) => ConsumerEvent::Dead(dead),
            }),
        }
    }

    /// A rebalance notification already queued, without waiting; `None` if
    /// there is none (or [`CommandConsumer::next`] is running). Commands are
    /// not touched, so their order is unchanged.
    pub fn try_rebalance(&self) -> Option<ConsumerEvent> {
        self.events.try_lock().ok()?.try_recv().ok()
    }

    /// The group metadata to pass to [`crate::TxnWriter::commit`].
    pub fn group_metadata(&self) -> Result<GroupMetadata, StorageError> {
        self.consumer
            .group_metadata()
            .map(|g| GroupMetadata(Arc::new(g)))
            .ok_or_else(|| StorageError::Fatal("consumer has no group metadata".into()))
    }
}

/// Decodes a commands-topic record, or returns it as a [`DeadRecord`] if it
/// has no key, or its key or a `truso-*` header it reads is not UTF-8.
pub(crate) fn command_record(m: &BorrowedMessage<'_>) -> Result<CommandRecord, DeadRecord> {
    let dead = |reason| dead_from_message(m, reason);
    let key = m.key().ok_or_else(|| dead(DeadReason::NoKey))?;
    let agent_id = String::from_utf8(key.to_vec()).map_err(|_| dead(DeadReason::BadKey))?;
    let header = |name: &str| header_value(m, name).map_err(|_| dead(DeadReason::BadHeader));
    Ok(CommandRecord {
        agent_id,
        payload: m.payload().unwrap_or_default().to_vec(),
        kind: header(headers::KIND)?.unwrap_or_else(|| headers::KIND_COMMAND.into()),
        codec: header(headers::CODEC)?.unwrap_or_else(|| "json".into()),
        call_id: header(headers::CALL_ID)?,
        command_id: header(headers::COMMAND_ID)?,
        reason: header(headers::REASON)?,
        partition: m.partition(),
        offset: m.offset(),
        timestamp_ms: m.timestamp().to_millis().unwrap_or(-1),
        headers: raw_headers(m),
    })
}

/// The record key as UTF-8 (the agent id).
pub(crate) fn record_key(m: &BorrowedMessage<'_>) -> Result<String, StorageError> {
    let key = m.key().ok_or_else(|| {
        StorageError::Fatal(format!(
            "{} {}/{}: record has no key",
            m.topic(),
            m.partition(),
            m.offset()
        ))
    })?;
    String::from_utf8(key.to_vec()).map_err(|_| {
        StorageError::Fatal(format!(
            "{} {}/{}: key is not UTF-8",
            m.topic(),
            m.partition(),
            m.offset()
        ))
    })
}

/// The last header named `name` as UTF-8, if present.
pub(crate) fn header_value(
    m: &BorrowedMessage<'_>,
    name: &str,
) -> Result<Option<String>, StorageError> {
    let Some(headers) = m.headers() else {
        return Ok(None);
    };
    let Some(value) = headers
        .iter()
        .filter(|h| h.key == name)
        .last()
        .and_then(|h| h.value)
    else {
        return Ok(None);
    };
    String::from_utf8(value.to_vec()).map(Some).map_err(|_| {
        StorageError::Fatal(format!(
            "{} {}/{}: header {name} is not UTF-8",
            m.topic(),
            m.partition(),
            m.offset()
        ))
    })
}
