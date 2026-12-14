//! [`KafkaStorage`]: the `truso-storage` traits over this crate's clients.
//!
//! How Kafka meets the contracts:
//!
//! - An agent type is six co-partitioned topics ([`crate::TopicSet`]) and
//!   shares the cluster topic [`crate::CLUSTER_TOPIC`] with every other.
//! - A unit of work is a Kafka transaction of a producer with
//!   `transactional.id = truso.<name>.<partition>`; opening a partition
//!   creates that producer, which fences the earlier one and aborts its open
//!   transaction. The command position is the offset of the consumer group
//!   `truso.<name>`, committed inside the transaction.
//! - Membership is the consumer group; readers use `read_committed`.

use std::sync::Arc;

use tokio::sync::OnceCell;
use truso_core::{Envelope, OutputRecord};
use truso_storage::{
    BoxFuture, CommandRecord, CommandSink, CommandSource, CommitInfo, ConsumerEvent, DeadRecord,
    JournalRead, OutputMessage, OutputSource, Owner, OwnerMap, Owners, PartitionWriter, Storage,
    StorageError,
};

use crate::cluster::{ClusterMap, ClusterPublisher};
use crate::config::KafkaConfig;
use crate::consumer::CommandConsumer;
use crate::outputs::OutputTail;
use crate::producer::CommandProducer;
use crate::reader::JournalReader;
use crate::topics::{ensure_cluster_topic, ensure_topics, partition_count};
use crate::writer::TxnWriter;

/// The client's `message.max.bytes` if not overridden (librdkafka's default).
const DEFAULT_MESSAGE_MAX_BYTES: usize = 1_000_000;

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
    /// and the cluster topic ([`crate::ensure_cluster_topic`]), so a node
    /// fails at startup if the owner map cannot be created or is
    /// misconfigured.
    fn ensure<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            ensure_topics(&self.cfg, agent_type, partitions).await?;
            ensure_cluster_topic(&self.cfg).await
        })
    }

    fn partition_count<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<i32, StorageError>> {
        Box::pin(partition_count(&self.cfg, agent_type))
    }

    fn commands<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>> {
        Box::pin(async move {
            let consumer = CommandConsumer::new(&self.cfg, agent_type)?;
            Ok(Box::new(KafkaCommandSource {
                cfg: self.cfg.clone(),
                name: agent_type.to_owned(),
                consumer: Arc::new(consumer),
            }) as Box<dyn CommandSource>)
        })
    }

    fn command_sink(&self, agent_type: &str) -> Result<Arc<dyn CommandSink>, StorageError> {
        Ok(Arc::new(CommandProducer::new(&self.cfg, agent_type)?))
    }

    fn reader(&self) -> Arc<dyn JournalRead> {
        Arc::new(KafkaReader {
            cfg: self.cfg.clone(),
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
            let tail = OutputTail::new(&self.cfg, agent_type).await?;
            Ok(Box::new(tail) as Box<dyn OutputSource>)
        })
    }

    /// The client's `message.max.bytes`: the last override, else
    /// librdkafka's default. A topic's `max.message.bytes` below it makes the
    /// broker refuse a smaller record, reported at the commit.
    fn max_record_bytes(&self) -> usize {
        self.cfg
            .overrides
            .iter()
            .rev()
            .find(|(k, _)| k == "message.max.bytes")
            .and_then(|(_, v)| v.trim().parse().ok())
            .unwrap_or(DEFAULT_MESSAGE_MAX_BYTES)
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
    /// ([`crate::ensure_cluster_topic`]) on the first publish, for callers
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
