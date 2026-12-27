//! [`KafkaStorage`]: the `truso-storage` traits over this crate's clients.
//!
//! How Kafka meets the contracts:
//!
//! - An agent type is seven co-partitioned topics ([`crate::TopicSet`]) and
//!   shares the cluster topic [`crate::CLUSTER_TOPIC`] with every other.
//! - A unit of work is a Kafka transaction of a producer with
//!   `transactional.id = truso.<name>.<partition>`; opening a partition
//!   creates that producer, which fences the earlier one and aborts its open
//!   transaction. The command position is the offset of the consumer group
//!   `truso.<name>`, committed inside the transaction.
//! - Membership is the consumer group; readers use `read_committed`.
//!
//! The clauses of the `truso-storage` contracts, as Kafka meets them:
//!
//! - Opening a partition, once its producer has fenced the earlier ones,
//!   reads the group's committed offset of the partition (stable offsets,
//!   so a transaction the fence aborted or completed is settled) and, if the
//!   partition is assigned to this member and nothing at or past that
//!   offset was yielded since the assignment, seeks the member to it. The
//!   member fetched the committed offset at the assignment, before a writer
//!   fenced later could commit; without the seek, the commands such a
//!   commit consumed were yielded again.
//! - The group uses the `cooperative-sticky` assignor, so an assignment
//!   names only partitions added to the member. librdkafka drops the
//!   records fetched for a partition before it was revoked or sought.
//! - Liveness is librdkafka's: a background thread heartbeats, and the
//!   member leaves the group when [`CommandSource::next`] has not been
//!   called for `max.poll.interval.ms` (default 300 s), or the broker drops
//!   it when heartbeats stop for `session.timeout.ms` (default 45 s;
//!   [`KafkaConfig::from_env`] sets it from `TRUSO_LIVENESS_TIMEOUT_MS`).
//! - `begin` and the appends only change client state and queue records
//!   (`send_result` does not wait for room in the queue); the records are
//!   sent in the background and awaited in `commit`. With the broker
//!   paused they still return at once (test
//!   `begin_and_appends_return_at_once_with_the_broker_paused`).
//! - Each topic partition is an offset space of its own. Commands keep
//!   their broker-assigned `LogAppendTime` timestamp on every read.
//! - Commands are kept for the commands topic's retention (the broker's
//!   `log.retention.*`, 7 days by default): an older command is no longer
//!   returned by `read_commands`.
//! - A send over [`Storage::max_record_bytes`], key, payload and headers
//!   together, is refused before it reaches the client, with
//!   [`StorageError::RecordTooLarge`], the error librdkafka's own size check
//!   maps to as well. A topic's `max.message.bytes` below the client's
//!   `message.max.bytes` makes the broker refuse smaller records.
//! - A send to an agent type never set up is not refused: with the
//!   producer's default `allow.auto.create.topics=true` and a broker that
//!   allows it, the broker creates `truso.<name>.commands` with its default
//!   layout; otherwise the send fails once librdkafka gives up on the topic.
//!   Either way nothing reaches another agent type.
//! - The transaction coordinator answers a commit once the commit is in its
//!   log and writes the transaction markers to the partitions after
//!   answering, so a `read_committed` reader may for a moment after `commit`
//!   returns not see what it wrote. Not observed on a single broker (0 of
//!   300 immediate reads); the stable committed offsets are waited for.
//! - A command appended in a unit of work is a record of the writer's
//!   transaction in the target type's commands topic. Until that
//!   transaction ends, `read_committed` consumers of that partition see
//!   nothing stored after the record either: a sender stopped in the middle
//!   of a unit holds the partition back until its partition is opened by a
//!   new writer or the broker's transaction timeout aborts it.
//! - A follower ([`Storage::follow_journal`], [`Storage::follow_outputs`])
//!   is a `read_committed` consumer assigned to its partition. Its end is
//!   the last stable offset, so a record whose commit returned before the
//!   follower was opened, but whose marker was not yet written, is yielded.
//! - Agent keys are records of the compacted keys topic, written in the
//!   partition's transaction ([`crate::KafkaKeys`] reads them). Kafka
//!   cannot rewrite a record, so [`PartitionWriter::erase_commands`] does
//!   nothing: an erased agent's commands stay readable until the commands
//!   topic's retention removes them.

use std::sync::Arc;

use tokio::sync::OnceCell;
use truso_core::{Envelope, OutputRecord};
use truso_crypt::AgentKey;
use truso_storage::{
    BoxFuture, CommandRecord, CommandSink, CommandSource, CommitInfo, ConsumerEvent, DeadRecord,
    FollowFrom, JournalChunk, JournalFollow, JournalRead, KeyRead, NewCommand, OutputFollow,
    OutputMessage, OutputSource, Owner, OwnerMap, Owners, Page, PartitionWriter, SnapshotRead,
    SnapshotRecord, Storage, StorageError, check_agent_type,
};

use crate::cluster::{ClusterMap, ClusterPublisher};
use crate::config::KafkaConfig;
use crate::consumer::CommandConsumer;
use crate::follow::{follow_journal, follow_outputs};
use crate::keys::KafkaKeys;
use crate::outputs::OutputTail;
use crate::producer::CommandProducer;
use crate::reader::{ChunkReader, JournalReader};
use crate::snapshots::KafkaSnapshots;
use crate::topics::{ensure_cluster_topic, ensure_topics, find_partitions, partition_count};
use crate::writer::TxnWriter;

/// Storage on a Kafka cluster.
pub struct KafkaStorage {
    cfg: KafkaConfig,
    owners: Arc<KafkaOwners>,
}

impl KafkaStorage {
    /// Storage on the cluster `cfg` reaches. Connects nothing until used.
    pub fn new(cfg: KafkaConfig) -> KafkaStorage {
        KafkaStorage {
            owners: Arc::new(KafkaOwners {
                cfg: cfg.clone(),
                publisher: OnceCell::new(),
            }),
            cfg,
        }
    }

    /// Storage on the cluster of [`KafkaConfig::from_env`].
    pub fn from_env() -> Result<KafkaStorage, StorageError> {
        KafkaConfig::from_env().map(KafkaStorage::new)
    }

    /// The connection settings, for callers that need Kafka itself.
    pub fn config(&self) -> &KafkaConfig {
        &self.cfg
    }
}

impl Storage for KafkaStorage {
    /// Creates or verifies the agent type's topics ([`crate::ensure_topics`])
    /// and the cluster topic [`crate::CLUSTER_TOPIC`], so a node
    /// fails at startup if the owner map cannot be created or is
    /// misconfigured. An agent type name holding U+0000 is refused with
    /// [`StorageError::Config`] first ([`truso_storage::check_agent_type`]).
    fn ensure<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            ensure_topics(&self.cfg, agent_type, partitions).await?;
            ensure_cluster_topic(&self.cfg).await
        })
    }

    fn partition_count<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<i32, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            partition_count(&self.cfg, agent_type).await
        })
    }

    /// `None` if the cluster does not know the commands topic.
    fn find_partitions<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Option<i32>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            find_partitions(&self.cfg, agent_type).await
        })
    }

    fn commands<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            let consumer = CommandConsumer::new(&self.cfg, agent_type)?;
            Ok(Box::new(KafkaCommandSource {
                cfg: self.cfg.clone(),
                name: agent_type.to_owned(),
                consumer: Arc::new(consumer),
            }) as Box<dyn CommandSource>)
        })
    }

    fn command_sink(&self, agent_type: &str) -> Result<Arc<dyn CommandSink>, StorageError> {
        check_agent_type(agent_type)?;
        Ok(Arc::new(CommandProducer::new(&self.cfg, agent_type)?))
    }

    fn reader(&self) -> Arc<dyn JournalRead> {
        Arc::new(KafkaReader {
            cfg: self.cfg.clone(),
            chunks: ChunkReader::new(self.cfg.clone()),
        })
    }

    fn owners(&self) -> Arc<dyn OwnerMap> {
        Arc::clone(&self.owners) as Arc<dyn OwnerMap>
    }

    fn outputs<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn OutputSource>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            let tail = OutputTail::new(&self.cfg, agent_type).await?;
            Ok(Box::new(tail) as Box<dyn OutputSource>)
        })
    }

    /// A consumer of its own, assigned to the partition. The end is the last
    /// stable offset. An offset past the partition's end fails the follower's
    /// first `next`, and so does a position the log's start has moved past.
    fn follow_journal<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn JournalFollow>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            let follower = follow_journal(&self.cfg, agent_type, partition, from).await?;
            Ok(Box::new(follower) as Box<dyn JournalFollow>)
        })
    }

    /// As [`Storage::follow_journal`] here, on the outputs topic.
    fn follow_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn OutputFollow>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            let follower = follow_outputs(&self.cfg, agent_type, partition, from).await?;
            Ok(Box::new(follower) as Box<dyn OutputFollow>)
        })
    }

    /// The client's `message.max.bytes`: the last override, else
    /// librdkafka's default. A topic's `max.message.bytes` below it makes the
    /// broker refuse a smaller record, reported at the commit.
    fn max_record_bytes(&self) -> usize {
        self.cfg.max_record_bytes()
    }

    fn keys(&self) -> Arc<dyn KeyRead> {
        Arc::new(KafkaKeys::new(self.cfg.clone()))
    }

    fn snapshots(&self) -> Arc<dyn SnapshotRead> {
        Arc::new(KafkaSnapshots::new(self.cfg.clone()))
    }
}

/// A member of the agent type's consumer group.
struct KafkaCommandSource {
    cfg: KafkaConfig,
    name: String,
    /// Shared with every writer opened here, which commits the command
    /// offset as this member of the group.
    consumer: Arc<CommandConsumer>,
}

impl CommandSource for KafkaCommandSource {
    fn next(&self) -> BoxFuture<'_, Result<ConsumerEvent, StorageError>> {
        Box::pin(self.consumer.next())
    }

    fn try_rebalance(&self) -> Option<ConsumerEvent> {
        self.consumer.try_rebalance()
    }

    fn open_partition(
        &self,
        partition: i32,
    ) -> BoxFuture<'_, Result<Box<dyn PartitionWriter>, StorageError>> {
        Box::pin(async move {
            let writer = TxnWriter::new(&self.cfg, &self.name, partition).await?;
            // Every earlier writer is fenced now: whatever it committed
            // after this member's assignment is the position to resume at.
            self.consumer.restart_at_committed(partition).await?;
            Ok(Box::new(KafkaPartitionWriter {
                writer,
                consumer: Arc::clone(&self.consumer),
            }) as Box<dyn PartitionWriter>)
        })
    }
}

/// A transactional writer, with the consumer whose group its commits advance.
struct KafkaPartitionWriter {
    writer: TxnWriter,
    consumer: Arc<CommandConsumer>,
}

impl PartitionWriter for KafkaPartitionWriter {
    fn begin(&self) -> Result<(), StorageError> {
        self.writer.begin()
    }

    fn append_journal(&self, env: &Envelope) -> Result<(), StorageError> {
        self.writer.append_journal(env)
    }

    fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), StorageError> {
        self.writer.append_output(agent_id, out)
    }

    fn append_dead(&self, rec: &DeadRecord) -> Result<(), StorageError> {
        self.writer.append_dead(rec)
    }

    /// One more record of the open transaction, in the target type's
    /// commands topic. If the agent type is not set up or has no such
    /// partition, the record cannot be delivered and the commit fails,
    /// unless the broker creates the topic (see the module documentation).
    fn append_command(
        &self,
        agent_type: &str,
        partition: i32,
        cmd: &NewCommand,
    ) -> Result<(), StorageError> {
        self.writer.append_command(agent_type, partition, cmd)
    }

    fn put_key(&self, agent_id: &str, key: &AgentKey) -> Result<(), StorageError> {
        self.writer.put_key(agent_id, key)
    }

    fn delete_key(&self, agent_id: &str) -> Result<(), StorageError> {
        self.writer.delete_key(agent_id)
    }

    fn put_snapshot(&self, agent_id: &str, record: &SnapshotRecord) -> Result<(), StorageError> {
        self.writer.put_snapshot(agent_id, record)
    }

    fn put_watermark(&self, offset: i64) -> Result<(), StorageError> {
        self.writer.put_watermark(offset)
    }

    /// Does nothing and returns `Ok`: Kafka cannot rewrite a record. The
    /// agent's commands stay as they are until the commands topic's
    /// retention removes them.
    fn erase_commands(&self, _agent_id: &str) -> Result<(), StorageError> {
        Ok(())
    }

    fn commit(&self, next_offset: i64) -> BoxFuture<'_, Result<CommitInfo, StorageError>> {
        Box::pin(self.writer.commit(next_offset, &self.consumer))
    }

    fn abort(&self) -> BoxFuture<'_, Result<(), StorageError>> {
        Box::pin(self.writer.abort())
    }
}

impl CommandSink for CommandProducer {
    fn send<'a>(
        &'a self,
        agent_id: &'a str,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        Box::pin(CommandProducer::send(self, agent_id, payload, headers))
    }

    fn send_to_partition<'a>(
        &'a self,
        partition: i32,
        agent_id: &'a str,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        Box::pin(CommandProducer::send_to_partition(
            self, partition, agent_id, payload, headers,
        ))
    }

    fn send_raw<'a>(
        &'a self,
        partition: i32,
        key: Option<&'a [u8]>,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a [u8])],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        Box::pin(CommandProducer::send_raw(
            self, partition, key, payload, headers,
        ))
    }
}

/// [`JournalReader`] on one cluster.
struct KafkaReader {
    cfg: KafkaConfig,
    chunks: ChunkReader,
}

impl JournalRead for KafkaReader {
    fn read_partition<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from_offset: i64,
    ) -> BoxFuture<'a, Result<Vec<(i64, Envelope)>, StorageError>> {
        Box::pin(JournalReader::read_partition(
            &self.cfg,
            agent_type,
            partition,
            from_offset,
        ))
    }

    /// Continues on the consumer the previous chunk of the partition left,
    /// if `from_offset` is where that chunk ended.
    fn read_chunk<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from_offset: i64,
        max: usize,
    ) -> BoxFuture<'a, Result<JournalChunk, StorageError>> {
        Box::pin(self.chunks.read(agent_type, partition, from_offset, max))
    }

    fn offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<(i64, i64), StorageError>> {
        Box::pin(JournalReader::offsets(&self.cfg, agent_type, partition))
    }

    fn read_commands<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Vec<Result<CommandRecord, DeadRecord>>, StorageError>> {
        Box::pin(JournalReader::read_commands(
            &self.cfg, agent_type, partition,
        ))
    }

    fn read_dead<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Vec<DeadRecord>, StorageError>> {
        Box::pin(JournalReader::read_dead(&self.cfg, agent_type))
    }

    fn read_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Vec<OutputMessage>, StorageError>> {
        Box::pin(JournalReader::read_outputs(
            &self.cfg, agent_type, partition,
        ))
    }

    fn read_agent_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        agent_id: &'a str,
        cursor: Option<&'a str>,
        limit: usize,
        max_scan: usize,
    ) -> BoxFuture<'a, Result<Page<OutputMessage>, StorageError>> {
        Box::pin(JournalReader::read_agent_outputs(
            &self.cfg, agent_type, agent_id, cursor, limit, max_scan,
        ))
    }

    fn read_dead_page<'a>(
        &'a self,
        agent_type: &'a str,
        cursor: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Page<DeadRecord>, StorageError>> {
        Box::pin(JournalReader::read_dead_page(
            &self.cfg, agent_type, cursor, limit,
        ))
    }

    fn committed_offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<Vec<Option<i64>>, StorageError>> {
        Box::pin(JournalReader::committed_offsets(
            &self.cfg, agent_type, partitions,
        ))
    }
}

/// The cluster topic as an [`OwnerMap`].
struct KafkaOwners {
    cfg: KafkaConfig,
    /// Created, with the cluster topic, on the first publish.
    publisher: OnceCell<ClusterPublisher>,
}

impl OwnerMap for KafkaOwners {
    /// Publishes to the cluster topic, creating it
    /// ([`crate::topics::ensure_cluster_topic`]) on the first publish, for callers
    /// that publish without [`Storage::ensure`].
    fn publish<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        owner: &'a Owner,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            let publisher = self
                .publisher
                .get_or_try_init(|| async {
                    ensure_cluster_topic(&self.cfg).await?;
                    ClusterPublisher::new(&self.cfg)
                })
                .await?;
            publisher.publish(agent_type, partition, owner).await
        })
    }

    fn load(&self) -> BoxFuture<'_, Result<Owners, StorageError>> {
        Box::pin(ClusterMap::load(&self.cfg))
    }
}

impl OutputSource for OutputTail {
    fn next(&mut self) -> BoxFuture<'_, Result<OutputMessage, StorageError>> {
        Box::pin(OutputTail::next(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn storage(overrides: &[(&str, &str)]) -> KafkaStorage {
        KafkaStorage::new(KafkaConfig {
            bootstrap_servers: "unused:9092".into(),
            overrides: overrides
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        })
    }

    #[test]
    fn max_record_bytes_is_the_last_message_max_bytes_override() {
        assert_eq!(storage(&[]).max_record_bytes(), 1_000_000);
        assert_eq!(
            storage(&[("message.max.bytes", "10000")]).max_record_bytes(),
            10_000
        );
        assert_eq!(
            storage(&[
                ("message.max.bytes", "10000"),
                ("linger.ms", "5"),
                ("message.max.bytes", "20000"),
            ])
            .max_record_bytes(),
            20_000
        );
        assert_eq!(
            storage(&[("message.max.bytes", "lots")]).max_record_bytes(),
            1_000_000
        );
    }
}
