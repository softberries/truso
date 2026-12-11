//! Sending commands, and the key-to-partition placement.

use std::time::Duration;

use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};

use crate::JournalError;
use crate::config::KafkaConfig;
use crate::error::kafka;
use crate::topics::TopicSet;

/// How long `send` waits for room in the local producer queue.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(10);

/// Idempotent producer of an agent type's commands topic.
pub struct CommandProducer {
    producer: FutureProducer,
    topic: String,
}

impl CommandProducer {
    /// Creates the producer for `truso.<name>.commands`.
    pub fn new(cfg: &KafkaConfig, name: &str) -> Result<Self, JournalError> {
        let mut c = cfg.client_config();
        c.set("enable.idempotence", "true")
            .set("partitioner", "murmur2_random");
        Ok(CommandProducer {
            producer: c.create().map_err(kafka)?,
            topic: TopicSet::new(name).commands,
        })
    }

    /// Sends a command keyed by `agent_id` with the given headers (for example
    /// `truso-kind`, `truso-codec`, `truso-call-id`, `truso-command-id`) and
    /// returns the partition and offset it was written to. The partition is
    /// [`partition_for`] of the key.
    pub async fn send(
        &self,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(i32, i64), JournalError> {
        self.send_record(None, agent_id, payload, headers).await
    }

    /// Like [`CommandProducer::send`], but writes to `partition` whatever the
    /// key hashes to. For records that must land where an agent's journal
    /// already is, such as an LLM result sent to the partition of its intent.
    pub async fn send_to_partition(
        &self,
        partition: i32,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(i32, i64), JournalError> {
        self.send_record(Some(partition), agent_id, payload, headers)
            .await
    }

    /// Sends a record exactly as given, to `partition`: no key if `key` is
    /// `None`, and header values as raw bytes. For tools and tests that need
    /// records the runtime cannot decode as commands, such as a record with no
    /// key or with a key that is not UTF-8.
    pub async fn send_raw(
        &self,
        partition: i32,
        key: Option<&[u8]>,
        payload: &[u8],
        headers: &[(&str, &[u8])],
    ) -> Result<(i32, i64), JournalError> {
        self.produce(Some(partition), key, payload, headers).await
    }

    /// Sends one record, to `partition` if given, else to the partitioner's choice.
    async fn send_record(
        &self,
        partition: Option<i32>,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(i32, i64), JournalError> {
        let headers: Vec<(&str, &[u8])> = headers.iter().map(|(k, v)| (*k, v.as_bytes())).collect();
        self.produce(partition, Some(agent_id.as_bytes()), payload, &headers)
            .await
    }

    /// Sends one record with raw key and header values.
    async fn produce(
        &self,
        partition: Option<i32>,
        key: Option<&[u8]>,
        payload: &[u8],
        headers: &[(&str, &[u8])],
    ) -> Result<(i32, i64), JournalError> {
        let owned = headers.iter().fold(
            OwnedHeaders::new_with_capacity(headers.len()),
            |h, (k, v)| {
                h.insert(Header {
                    key: k,
                    value: Some(*v),
                })
            },
        );
        let mut record = FutureRecord::<[u8], [u8]>::to(&self.topic)
            .payload(payload)
            .headers(owned);
        record.key = key;
        record.partition = partition;
        let delivery = self
            .producer
            .send(record, QUEUE_TIMEOUT)
            .await
            .map_err(|(e, _)| kafka(e))?;
        Ok((delivery.partition, delivery.offset))
    }
}

/// Java-compatible murmur2 placement of a key.
///
/// Matches the Java client's default partitioner and librdkafka's
/// `murmur2_random` for non-empty keys: `(murmur2(key) & 0x7fffffff) % partitions`.
///
/// # Panics
///
/// If `partitions` is not positive.
pub fn partition_for(key: &str, partitions: i32) -> i32 {
    assert!(partitions > 0, "partition count must be positive");
    (murmur2(key.as_bytes()) & 0x7fff_ffff) % partitions
}

/// The Java client's `Utils.murmur2`.
fn murmur2(data: &[u8]) -> i32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;

    // The Java client mixes the length in as a 32-bit int.
    let mut h = SEED ^ (data.len() as u32);
    let (blocks, tail) = data.as_chunks::<4>();
    for block in blocks {
        let mut k = u32::from_le_bytes(*block);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M) ^ k;
    }
    if !tail.is_empty() {
        for (i, b) in tail.iter().enumerate() {
            h ^= u32::from(*b) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h as i32
}
