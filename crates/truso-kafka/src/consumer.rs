//! The command consumer: consumer-group membership and command records.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rdkafka::client::ClientContext;
use rdkafka::consumer::{
    BaseConsumer, Consumer, ConsumerContext, ConsumerGroupMetadata, Rebalance, StreamConsumer,
};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::{BorrowedMessage, Headers};
use rdkafka::{Message, Offset, TopicPartitionList};
use tokio::sync::{Mutex, mpsc};
use truso_storage::{CommandRecord, ConsumerEvent, DeadReason, DeadRecord, StorageError, headers};

use crate::config::KafkaConfig;
use crate::dead::{dead_from_message, raw_headers};
use crate::error::{blocking, kafka};
use crate::reader::coordinator_not_ready;
use crate::topics::TopicSet;

/// How long [`CommandConsumer::restart_at_committed`] may take, retries included.
const RESTART_TIMEOUT: Duration = Duration::from_secs(30);
/// Pause before retrying a step of [`CommandConsumer::restart_at_committed`]
/// that the client cannot do yet.
const RESTART_RETRY: Duration = Duration::from_millis(10);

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
    /// The commands topic.
    topic: String,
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
        let topic = TopicSet::new(name).commands;
        consumer.subscribe(&[&topic]).map_err(kafka)?;
        Ok(CommandConsumer {
            consumer,
            events: Mutex::new(rx),
            topic,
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

    /// Moves delivery of `partition` to the group's committed offset as of
    /// now, if the partition is assigned to this member and nothing at or
    /// past that offset has been yielded since its assignment.
    ///
    /// The member fetched the committed offset when the partition was
    /// assigned. A writer fenced after that may have committed a later one
    /// in between; without this, the commands it consumed would be yielded
    /// again. Called once the partition's writer is open, so no earlier
    /// writer can commit any more. The committed offset is read as stable
    /// (`read_committed`): an offset of a transaction still being completed
    /// is waited for. A seek drops the records fetched before it (librdkafka
    /// bumps the partition's op version), and is retried while the
    /// partition's fetcher is still starting, which librdkafka reports as
    /// `__STATE`.
    pub(crate) async fn restart_at_committed(
        self: &Arc<Self>,
        partition: i32,
    ) -> Result<(), StorageError> {
        let this = Arc::clone(self);
        blocking(move || this.restart_at_committed_blocking(partition)).await
    }

    /// [`CommandConsumer::restart_at_committed`], blocking.
    fn restart_at_committed_blocking(&self, partition: i32) -> Result<(), StorageError> {
        let deadline = Instant::now() + RESTART_TIMEOUT;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(&self.topic, partition);
        let committed = loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.consumer.committed_offsets(tpl.clone(), left) {
                Err(e) if coordinator_not_ready(&e) && Instant::now() < deadline => {
                    std::thread::sleep(RESTART_RETRY);
                }
                res => break res.map_err(kafka)?,
            }
        };
        let elem = committed
            .find_partition(&self.topic, partition)
            .ok_or_else(|| StorageError::Fatal(format!("no committed offset for {partition}")))?;
        elem.error().map_err(kafka)?;
        let Offset::Offset(target) = elem.offset() else {
            // Nothing committed: delivery starts at the first command anyway.
            return Ok(());
        };
        let assigned = self.consumer.assignment().map_err(kafka)?;
        if assigned.find_partition(&self.topic, partition).is_none() {
            return Ok(());
        }
        let position = self.consumer.position().map_err(kafka)?;
        let yielded = position
            .find_partition(&self.topic, partition)
            .map(|e| e.offset());
        if let Some(Offset::Offset(next)) = yielded
            && next >= target
        {
            return Ok(());
        }
        let mut seek = TopicPartitionList::new();
        seek.add_partition_offset(&self.topic, partition, Offset::Offset(target))
            .map_err(kafka)?;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let done = self
                .consumer
                .seek_partitions(seek.clone(), left)
                .map_err(kafka)?;
            let result = done
                .find_partition(&self.topic, partition)
                .ok_or_else(|| StorageError::Fatal(format!("no seek result for {partition}")))?
                .error();
            match result {
                Err(e)
                    if e.rdkafka_error_code() == Some(RDKafkaErrorCode::State)
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(RESTART_RETRY);
                }
                Err(e) => {
                    return Err(StorageError::Fatal(format!(
                        "seek of {} {partition} to {target}: {e}",
                        self.topic
                    )));
                }
                Ok(()) => return Ok(()),
            }
        }
    }

    /// The consumer group's metadata, with which [`crate::TxnWriter::commit`]
    /// commits the command offset inside the transaction.
    pub(crate) fn group_metadata(&self) -> Result<Arc<ConsumerGroupMetadata>, StorageError> {
        self.consumer
            .group_metadata()
            .map(Arc::new)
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
