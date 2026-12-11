//! The transactional writer: journal, outputs and command offset in one Kafka transaction.

use std::sync::Arc;
use std::time::Duration;

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{BaseRecord, DefaultProducerContext, Producer, ThreadedProducer};
use rdkafka::{Offset, TopicPartitionList};
use truso_core::{Envelope, OutputRecord};

use crate::JournalError;
use crate::config::KafkaConfig;
use crate::consumer::GroupMetadata;
use crate::dead::DeadRecord;
use crate::error::{blocking, kafka};
use crate::headers::{
    CODEC as HEADER_CODEC, DEAD_REASON as HEADER_DEAD_REASON, DEAD_SOURCE as HEADER_DEAD_SOURCE,
    DEAD_TRUNCATED as HEADER_DEAD_TRUNCATED, SEQ as HEADER_SEQ,
};
use crate::topics::TopicSet;

/// Timeout of `init_transactions`, `send_offsets_to_transaction`, commit and abort.
const TXN_TIMEOUT: Duration = Duration::from_secs(60);

type TxnProducer = ThreadedProducer<DefaultProducerContext>;

/// Maps an error of `producer`, reporting [`JournalError::Fenced`] whenever the
/// client holds a fatal fencing error. After fencing, librdkafka refuses produce
/// calls with the generic code `Fatal`; the cause is only in the client's fatal
/// error, so it is checked by code here.
fn txn_error(producer: &TxnProducer, err: KafkaError) -> JournalError {
    let fenced = producer.client().fatal_error().is_some_and(|(code, _)| {
        matches!(
            code,
            RDKafkaErrorCode::Fenced
                | RDKafkaErrorCode::ProducerFenced
                | RDKafkaErrorCode::InvalidProducerEpoch
        )
    });
    if fenced {
        JournalError::Fenced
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
}

impl TxnWriter {
    /// Creates the producer and calls `init_transactions`, fencing older writers.
    pub async fn new(cfg: &KafkaConfig, name: &str, partition: i32) -> Result<Self, JournalError> {
        let mut c = cfg.client_config();
        c.set("transactional.id", format!("truso.{name}.{partition}"))
            .set("enable.idempotence", "true")
            .set("partitioner", "murmur2_random")
            // Latency, not guarantees. Measured:
            // send_offsets_to_transaction took a median 108 ms per command
            // with the default 100 ms retry backoff, and 15 ms with this one.
            .set("retry.backoff.ms", "10")
            // The records of a step are sent at once, so they are usually
            // delivered before commit_transaction's flush, which otherwise
            // waits in steps of 100 ms.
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
        })
    }

    /// Begins a transaction.
    pub fn begin(&self) -> Result<(), JournalError> {
        self.producer
            .begin_transaction()
            .map_err(|e| txn_error(&self.producer, e))
    }

    /// Adds a journal record to the open transaction, keyed by its agent id,
    /// on this writer's partition.
    ///
    /// Fails with [`JournalError::RecordTooLarge`] if the record is over the
    /// client's `message.max.bytes`; the transaction must then be aborted.
    pub fn append_journal(&self, env: &Envelope) -> Result<(), JournalError> {
        let payload = env.encode_to_vec();
        let record = BaseRecord::to(&self.topics.journal)
            .partition(self.partition)
            .key(env.agent_id.as_str())
            .payload(&payload);
        self.producer
            .send(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))
    }

    /// Adds an output record to the open transaction, keyed by `agent_id`, on
    /// this writer's partition, with headers `truso-seq` and `truso-codec`.
    pub fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), JournalError> {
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
        let record = BaseRecord::to(&self.topics.outputs)
            .partition(self.partition)
            .key(agent_id)
            .payload(&out.payload)
            .headers(headers);
        self.producer
            .send(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))
    }

    /// Adds a dead-lettered commands record to the open transaction: to the
    /// same partition of `truso.<name>.dead`, with its key, payload and
    /// headers as received plus [`crate::headers::DEAD_REASON`],
    /// [`crate::headers::DEAD_SOURCE`] and, if the record is truncated,
    /// [`crate::headers::DEAD_TRUNCATED`].
    ///
    /// Fails with [`JournalError::Config`] if the record is not from this
    /// writer's commands partition.
    pub fn append_dead(&self, rec: &DeadRecord) -> Result<(), JournalError> {
        if rec.partition != self.partition {
            return Err(JournalError::Config(format!(
                "dead record of commands partition {} given to the writer of partition {}",
                rec.partition, self.partition
            )));
        }
        let source = rec.source(&self.topics.commands);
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
        let mut record = BaseRecord::<[u8], [u8]>::to(&self.topics.dead)
            .partition(self.partition)
            .payload(&rec.payload)
            .headers(headers);
        record.key = rec.key.as_deref();
        self.producer
            .send(record)
            .map_err(|(e, _)| txn_error(&self.producer, e))
    }

    /// Adds the consumer offset `next_command_offset` of this writer's commands
    /// partition to the transaction, then commits it.
    ///
    /// Fails with [`JournalError::RecordTooLarge`] if the broker refused a
    /// record of the transaction as too large for its topic; the transaction
    /// must then be aborted.
    pub async fn commit(
        &self,
        next_command_offset: i64,
        group: &GroupMetadata,
    ) -> Result<(), JournalError> {
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset(
                &self.topics.commands,
                self.partition,
                Offset::Offset(next_command_offset),
            )
            .map_err(kafka)?;
        let (p, group) = (Arc::clone(&self.producer), group.shared());
        blocking(move || {
            p.send_offsets_to_transaction(&offsets, &group, TXN_TIMEOUT)
                .map_err(|e| txn_error(&p, e))?;
            p.commit_transaction(TXN_TIMEOUT)
                .map_err(|e| txn_error(&p, e))
        })
        .await
    }

    /// Aborts the open transaction; none of its records become visible.
    pub async fn abort(&self) -> Result<(), JournalError> {
        let p = Arc::clone(&self.producer);
        blocking(move || {
            p.abort_transaction(TXN_TIMEOUT)
                .map_err(|e| txn_error(&p, e))
        })
        .await
    }
}
