//! The transactional writer: journal, outputs, dead letters, keys, commands
//! to other agents and command offset in one Kafka transaction.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use truso_core::{Envelope, OutputRecord};
use truso_crypt::AgentKey;
use truso_storage::headers::{
    CODEC as HEADER_CODEC, DEAD_REASON as HEADER_DEAD_REASON, DEAD_SOURCE as HEADER_DEAD_SOURCE,
    DEAD_TRUNCATED as HEADER_DEAD_TRUNCATED, SEQ as HEADER_SEQ,
};
use truso_storage::{
    CommitInfo, DeadRecord, NewCommand, SnapshotRecord, StorageError, check_agent_id,
    check_agent_type, check_header_names, commands_store,
};

use crate::config::KafkaConfig;
use crate::consumer::CommandConsumer;
use crate::dead::dead_source;
use crate::error::{blocking, kafka};
use crate::keys::key_record;
use crate::snapshots::{WATERMARK_KEY, watermark_value};
use crate::topics::TopicSet;

/// Timeout of `init_transactions`, `send_offsets_to_transaction`, commit and abort.
const TXN_TIMEOUT: Duration = Duration::from_secs(60);

/// A future producer: each send returns a delivery future, which is how the
/// writer learns the offsets of the journal records it wrote. Its own thread
/// serves delivery reports, so nothing has to poll it.
type TxnProducer = FutureProducer;

/// Maps an error of `producer`, reporting [`StorageError::Fenced`] whenever the
/// client holds a fatal fencing error. After fencing, librdkafka refuses produce
/// calls with the generic code `Fatal`; the cause is only in the client's fatal
/// error, so it is checked by code here.
fn txn_error(producer: &TxnProducer, err: KafkaError) -> StorageError {
    let fenced = producer.client().fatal_error().is_some_and(|(code, _)| {
        matches!(
            code,
            RDKafkaErrorCode::Fenced
                | RDKafkaErrorCode::ProducerFenced
                | RDKafkaErrorCode::InvalidProducerEpoch
        )
    });
    if fenced {
        StorageError::Fenced
    } else {
        kafka(err)
    }
}

/// Transactional producer owning one partition of an agent type.
///
/// Uses `transactional.id = truso.<name>.<partition>`: creating a writer fences
/// any older writer of the same partition and aborts its open transaction.
pub struct TxnWriter {
    producer: Arc<TxnProducer>,
    topics: TopicSet,
    partition: i32,
    /// Delivery futures of the open transaction's records, in call order.
    deliveries: Mutex<Vec<Pending>>,
}

/// A record of the open transaction whose delivery report is awaited.
struct Pending {
    /// Whether it is a journal record, whose offset [`CommitInfo`] reports.
    journal: bool,
    /// Its delivery report.
    delivery: DeliveryFuture,
}

impl TxnWriter {
    /// Creates the producer and calls `init_transactions`, fencing older writers.
    pub async fn new(cfg: &KafkaConfig, name: &str, partition: i32) -> Result<Self, StorageError> {
        let mut c = cfg.client_config();
        c.set("transactional.id", format!("truso.{name}.{partition}"))
            .set("enable.idempotence", "true")
            .set("partitioner", "murmur2_random")
            // Latency, not guarantees. Measured:
            // send_offsets_to_transaction took a median 108 ms per command
            // with the default 100 ms retry backoff, and 15 ms with this one.
            .set("retry.backoff.ms", "10")
            // The records of a step are sent at once.
            .set("linger.ms", "0");
        let producer: Arc<TxnProducer> = Arc::new(c.create().map_err(kafka)?);
        let p = Arc::clone(&producer);
        blocking(move || {
            p.init_transactions(TXN_TIMEOUT)
                .map_err(|e| txn_error(&p, e))
        })
        .await?;
        Ok(TxnWriter {
            producer,
            topics: TopicSet::new(name),
            partition,
            deliveries: Mutex::new(Vec::new()),
        })
    }

    /// The delivery futures of the open transaction's records.
    fn deliveries(&self) -> std::sync::MutexGuard<'_, Vec<Pending>> {
        // A panic while the lock was held cannot leave the list half-changed.
        self.deliveries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Begins a transaction.
    pub fn begin(&self) -> Result<(), StorageError> {
        self.deliveries().clear();
        self.producer
            .begin_transaction()
            .map_err(|e| txn_error(&self.producer, e))
    }

    /// Adds a journal record to the open transaction, keyed by its agent id,
    /// on this writer's partition.
    ///
    /// Fails with [`StorageError::RecordTooLarge`] if the record is over the
    /// client's `message.max.bytes`; the transaction must then be aborted.
    pub fn append_journal(&self, env: &Envelope) -> Result<(), StorageError> {
        let payload = env.encode_to_vec();
        let record = FutureRecord::to(&self.topics.journal)
            .partition(self.partition)
            .key(env.agent_id.as_str())
            .payload(&payload);
        let delivery = self
            .producer
            .send_result(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))?;
        self.deliveries().push(Pending {
            journal: true,
            delivery,
        });
        Ok(())
    }

    /// Adds an output record to the open transaction, keyed by `agent_id`, on
    /// this writer's partition, with headers `truso-seq` and `truso-codec`.
    pub fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), StorageError> {
        let seq = out.seq.to_string();
        let headers = OwnedHeaders::new()
            .insert(Header {
                key: HEADER_SEQ,
                value: Some(&seq),
            })
            .insert(Header {
                key: HEADER_CODEC,
                value: Some(&out.codec),
            });
        let record = FutureRecord::to(&self.topics.outputs)
            .partition(self.partition)
            .key(agent_id)
            .payload(&out.payload)
            .headers(headers);
        let delivery = self
            .producer
            .send_result(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))?;
        self.deliveries().push(Pending {
            journal: false,
            delivery,
        });
        Ok(())
    }

    /// Adds a dead-lettered commands record to the open transaction: to the
    /// same partition of `truso.<name>.dead`, with its key, payload and
    /// headers as received plus [`truso_storage::headers::DEAD_REASON`],
    /// [`truso_storage::headers::DEAD_SOURCE`] and, if the record is
    /// truncated, [`truso_storage::headers::DEAD_TRUNCATED`].
    ///
    /// Fails with [`StorageError::Config`] if the record is not from this
    /// writer's commands partition.
    pub fn append_dead(&self, rec: &DeadRecord) -> Result<(), StorageError> {
        if rec.partition != self.partition {
            return Err(StorageError::Config(format!(
                "dead record of commands partition {} given to the writer of partition {}",
                rec.partition, self.partition
            )));
        }
        let source = dead_source(rec, &self.topics.commands);
        let truncated = rec.truncated.map(|n| n.to_string());
        let mut headers = rec
            .headers
            .iter()
            .fold(
                OwnedHeaders::new_with_capacity(rec.headers.len() + 3),
                |h, (key, value)| {
                    h.insert(Header {
                        key,
                        value: Some(value),
                    })
                },
            )
            .insert(Header {
                key: HEADER_DEAD_REASON,
                value: Some(rec.reason.as_str()),
            })
            .insert(Header {
                key: HEADER_DEAD_SOURCE,
                value: Some(&source),
            });
        if let Some(len) = &truncated {
            headers = headers.insert(Header {
                key: HEADER_DEAD_TRUNCATED,
                value: Some(len),
            });
        }
        let mut record = FutureRecord::<[u8], [u8]>::to(&self.topics.dead)
            .partition(self.partition)
            .payload(&rec.payload)
            .headers(headers);
        record.key = rec.key.as_deref();
        let delivery = self
            .producer
            .send_result(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))?;
        self.deliveries().push(Pending {
            journal: false,
            delivery,
        });
        Ok(())
    }

    /// Adds a command to the open transaction, keyed by its agent id, on
    /// `partition` of `truso.<agent_type>.commands`: the topic of this
    /// writer's agent type or of another.
    ///
    /// Fails with [`StorageError::Config`], adding nothing, if the agent
    /// type name, the agent id or a header name holds U+0000 or `partition`
    /// is negative (librdkafka takes -1 for any partition of its choice),
    /// and with [`StorageError::RecordTooLarge`] if the record is over the
    /// client's `message.max.bytes`; the transaction must then be aborted.
    pub fn append_command(
        &self,
        agent_type: &str,
        partition: i32,
        cmd: &NewCommand,
    ) -> Result<(), StorageError> {
        check_agent_type(agent_type)?;
        check_agent_id(&cmd.agent_id)?;
        check_header_names(cmd.headers.iter().map(|(k, _)| k.as_str()))?;
        if partition < 0 {
            return Err(StorageError::Config(format!(
                "a command cannot be sent to partition {partition}"
            )));
        }
        let topic = commands_store(agent_type);
        let headers = cmd.headers.iter().fold(
            OwnedHeaders::new_with_capacity(cmd.headers.len()),
            |h, (key, value)| {
                h.insert(Header {
                    key,
                    value: Some(value),
                })
            },
        );
        let record = FutureRecord::to(&topic)
            .partition(partition)
            .key(cmd.agent_id.as_str())
            .payload(&cmd.payload)
            .headers(headers);
        let delivery = self
            .producer
            .send_result(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))?;
        self.deliveries().push(Pending {
            journal: false,
            delivery,
        });
        Ok(())
    }

    /// Adds a key record storing `key` as the key of `agent_id` to the open
    /// transaction, on this writer's partition of `truso.<name>.keys`
    /// (record layout in [`crate::KafkaKeys`]). A later record of the agent, in
    /// this transaction or a later one, replaces it.
    pub fn put_key(&self, agent_id: &str, key: &AgentKey) -> Result<(), StorageError> {
        let value = key_record(key);
        let record = FutureRecord::to(&self.topics.keys)
            .partition(self.partition)
            .key(agent_id)
            .payload(&value);
        let delivery = self
            .producer
            .send_result(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))?;
        self.deliveries().push(Pending {
            journal: false,
            delivery,
        });
        Ok(())
    }

    /// Adds `record` as the snapshot of `agent_id` to the open transaction,
    /// on this writer's partition of `truso.<name>.snapshots` (record layout
    /// in [`crate::KafkaSnapshots`]). A later record of the agent replaces it.
    ///
    /// Fails with [`StorageError::Config`] if `agent_id` holds U+0000.
    pub fn put_snapshot(
        &self,
        agent_id: &str,
        record: &SnapshotRecord,
    ) -> Result<(), StorageError> {
        check_agent_id(agent_id)?;
        self.send_snapshot_record(agent_id.as_bytes(), &record.encode())
    }

    /// Adds `offset` as the watermark of this writer's partition to the open
    /// transaction, on its partition of `truso.<name>.snapshots`. A later
    /// watermark replaces it, whatever its value.
    pub fn put_watermark(&self, offset: i64) -> Result<(), StorageError> {
        self.send_snapshot_record(WATERMARK_KEY, &watermark_value(offset))
    }

    fn send_snapshot_record(&self, key: &[u8], value: &[u8]) -> Result<(), StorageError> {
        let record = FutureRecord::to(&self.topics.snapshots)
            .partition(self.partition)
            .key(key)
            .payload(value);
        let delivery = self
            .producer
            .send_result(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))?;
        self.deliveries().push(Pending {
            journal: false,
            delivery,
        });
        Ok(())
    }

    /// Adds a tombstone of `agent_id` (a key record with no value) to the
    /// open transaction, on this writer's partition of `truso.<name>.keys`:
    /// once committed, the agent has no key.
    pub fn delete_key(&self, agent_id: &str) -> Result<(), StorageError> {
        let record = FutureRecord::<str, [u8]>::to(&self.topics.keys)
            .partition(self.partition)
            .key(agent_id);
        let delivery = self
            .producer
            .send_result(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))?;
        self.deliveries().push(Pending {
            journal: false,
            delivery,
        });
        Ok(())
    }

    /// Adds the offset `next_command_offset` of this writer's commands
    /// partition to the transaction, as the committed offset of `consumer`'s
    /// group, then commits it, and returns the offsets its journal records
    /// were written at.
    ///
    /// Fails with [`StorageError::RecordTooLarge`] if the broker refused a
    /// record of the transaction as too large for its topic; the transaction
    /// must then be aborted. Fails with [`StorageError::Fatal`] if the
    /// transaction committed but a journal record's delivery report is
    /// missing or failed, which the commit should have made impossible.
    pub async fn commit(
        &self,
        next_command_offset: i64,
        consumer: &CommandConsumer,
    ) -> Result<CommitInfo, StorageError> {
        let group = consumer.group_metadata()?;
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset(
                &self.topics.commands,
                self.partition,
                Offset::Offset(next_command_offset),
            )
            .map_err(kafka)?;
        // Wait for every record's delivery report first. rdkafka's
        // `commit_transaction` flushes before committing, and its flush
        // sleeps 100 ms whenever a record is still in flight, as one usually
        // is right after `send_offsets_to_transaction`: measured, this took
        // ~105 of the ~115 ms of a one-command transaction. A failed delivery
        // is not reported here: the transaction then fails to commit, and
        // the commit's error says why.
        //
        // These awaits are bounded by the transaction timeout: for a
        // producer with a `transactional.id`, librdkafka adjusts
        // `message.timeout.ms` to `transaction.timeout.ms`, and refuses an
        // explicit value above it (librdkafka CONFIGURATION.md), so every
        // record's delivery report arrives, as success or error, within it.
        let pending = std::mem::take(&mut *self.deliveries());
        let mut journal = Vec::with_capacity(pending.len());
        for record in pending {
            let report = record.delivery.await;
            if record.journal {
                journal.push(report);
            }
        }
        let p = Arc::clone(&self.producer);
        blocking(move || {
            p.send_offsets_to_transaction(&offsets, &group, TXN_TIMEOUT)
                .map_err(|e| txn_error(&p, e))?;
            p.commit_transaction(TXN_TIMEOUT)
                .map_err(|e| txn_error(&p, e))
        })
        .await?;
        let mut journal_offsets = Vec::with_capacity(journal.len());
        for report in journal {
            let offset = match report {
                Ok(Ok(d)) => d.offset,
                Ok(Err((e, _))) => {
                    return Err(StorageError::Fatal(format!(
                        "committed journal record reported as not delivered: {e}"
                    )));
                }
                Err(_) => {
                    return Err(StorageError::Fatal(
                        "committed journal record has no delivery report".into(),
                    ));
                }
            };
            journal_offsets.push(offset);
        }
        Ok(CommitInfo { journal_offsets })
    }

    /// Aborts the open transaction; none of its records become visible.
    pub async fn abort(&self) -> Result<(), StorageError> {
        self.deliveries().clear();
        let p = Arc::clone(&self.producer);
        blocking(move || {
            p.abort_transaction(TXN_TIMEOUT)
                .map_err(|e| txn_error(&p, e))
        })
        .await
    }
}
