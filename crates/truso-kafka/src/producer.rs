//! Sending commands.

use std::time::Duration;

use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use truso_storage::{StorageError, check_agent_id, check_header_names};

use crate::config::KafkaConfig;
use crate::error::kafka;
use crate::topics::TopicSet;

/// How long `send` waits for room in the local producer queue.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(10);

/// Idempotent producer of an agent type's commands topic.
pub struct CommandProducer {
    producer: FutureProducer,
    topic: String,
    /// The largest record sent: [`truso_storage::Storage::max_record_bytes`].
    max_record_bytes: usize,
}

impl CommandProducer {
    /// Creates the producer for `truso.<name>.commands`.
    pub fn new(cfg: &KafkaConfig, name: &str) -> Result<Self, StorageError> {
        let mut c = cfg.client_config();
        c.set("enable.idempotence", "true")
            .set("partitioner", "murmur2_random");
        Ok(CommandProducer {
            producer: c.create().map_err(kafka)?,
            topic: TopicSet::new(name).commands,
            max_record_bytes: cfg.max_record_bytes(),
        })
    }

    /// Sends a command keyed by `agent_id` with the given headers (for example
    /// `truso-kind`, `truso-codec`, `truso-call-id`, `truso-command-id`) and
    /// returns the partition and offset it was written to. The partition is
    /// [`truso_storage::partition_for`] of the key.
    pub async fn send(
        &self,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(i32, i64), StorageError> {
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
    ) -> Result<(i32, i64), StorageError> {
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
    ) -> Result<(i32, i64), StorageError> {
        self.produce(Some(partition), key, payload, headers).await
    }

    /// Sends one record, to `partition` if given, else to the partitioner's
    /// choice. Fails with [`StorageError::Config`], sending nothing, if
    /// `agent_id` holds U+0000 ([`truso_storage::check_agent_id`]).
    async fn send_record(
        &self,
        partition: Option<i32>,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(i32, i64), StorageError> {
        check_agent_id(agent_id)?;
        let headers: Vec<(&str, &[u8])> = headers.iter().map(|(k, v)| (*k, v.as_bytes())).collect();
        self.produce(partition, Some(agent_id.as_bytes()), payload, &headers)
            .await
    }

    /// Sends one record with raw key and header values.
    ///
    /// Fails with [`StorageError::Config`], sending nothing, if a header
    /// name holds U+0000 ([`truso_storage::check_header_names`]).
    ///
    /// Fails with [`StorageError::RecordTooLarge`], sending nothing, if its
    /// key, payload, header names and header values together are over the
    /// client's `message.max.bytes`. librdkafka refuses such a record too,
    /// with `MSG_SIZE_TOO_LARGE`, which maps to the same error; it counts
    /// its wire framing as well, so it can also refuse a record a little
    /// under the limit.
    async fn produce(
        &self,
        partition: Option<i32>,
        key: Option<&[u8]>,
        payload: &[u8],
        headers: &[(&str, &[u8])],
    ) -> Result<(i32, i64), StorageError> {
        check_header_names(headers.iter().map(|(k, _)| *k))?;
        if record_size(key, payload, headers) > self.max_record_bytes {
            return Err(StorageError::RecordTooLarge);
        }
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

/// The bytes of a record that count against the size limit: its key,
/// payload, header names and header values.
fn record_size(key: Option<&[u8]>, payload: &[u8], headers: &[(&str, &[u8])]) -> usize {
    let headers: usize = headers.iter().map(|(k, v)| k.len() + v.len()).sum();
    key.map_or(0, <[u8]>::len) + payload.len() + headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_size_counts_key_payload_and_headers() {
        assert_eq!(record_size(None, b"", &[]), 0);
        assert_eq!(record_size(Some(b"key"), b"payload", &[]), 10);
        assert_eq!(
            record_size(Some(b"k"), b"p", &[("ab", b"cde"), ("f", b"")]),
            8
        );
    }
}
