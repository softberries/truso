//! The key store: the compacted topic `truso.<name>.keys`, co-partitioned
//! with the agent type's other topics.
//!
//! A key record is keyed by the agent id. Its value is one version byte
//! ([`KEY_RECORD_VERSION`]), the 16 ASCII bytes of the key id and the
//! [`KEY_BYTES`] key bytes; a delete is a tombstone (no value). Records are
//! written by the partition's transactional producer ([`crate::TxnWriter`]),
//! so a key is stored or deleted together with the unit of work that wrote
//! it, and read with `read_committed`, so a key of an aborted or fenced
//! transaction is never loaded. A later record of an agent replaces an
//! earlier one, within a transaction too.
//!
//! A deleted key's record stays in the log until the topic is compacted
//! ([`crate::KEYS_CONFIG`] states when); a record of an aborted transaction
//! likewise until the cleaner removes it.

use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, Offset};
use truso_crypt::{AgentKey, KEY_BYTES};
use truso_storage::{AgentKeys, BoxFuture, KeyRead, StorageError};

use crate::config::KafkaConfig;
use crate::reader::read_to_end;
use crate::topics::{TopicSet, topic_partitions};

/// The version byte that starts every key record value.
const KEY_RECORD_VERSION: u8 = 1;
/// Length of a key id, in bytes.
const KEY_ID_BYTES: usize = 16;
/// Length of a key record value.
const KEY_RECORD_BYTES: usize = 1 + KEY_ID_BYTES + KEY_BYTES;

/// The value of the key record storing `key`.
pub(crate) fn key_record(key: &AgentKey) -> Vec<u8> {
    let mut value = Vec::with_capacity(KEY_RECORD_BYTES);
    value.push(KEY_RECORD_VERSION);
    value.extend_from_slice(key.id().as_bytes());
    value.extend_from_slice(key.expose());
    value
}

/// The key a key record `value` of agent `agent_id` stores. A value of
/// another version or length, or whose parts are not a valid key, is
/// [`StorageError::Fatal`] naming the agent, never the bytes.
fn parse_key_record(agent_id: &str, value: &[u8]) -> Result<AgentKey, StorageError> {
    let bad = |why: &str| StorageError::Fatal(format!("key record of agent {agent_id}: {why}"));
    if value.len() != KEY_RECORD_BYTES {
        return Err(bad(&format!(
            "value of {} bytes, expected {KEY_RECORD_BYTES}",
            value.len()
        )));
    }
    if value[0] != KEY_RECORD_VERSION {
        return Err(bad(&format!(
            "version {}, expected {KEY_RECORD_VERSION}",
            value[0]
        )));
    }
    let (id, bytes) = value[1..].split_at(KEY_ID_BYTES);
    let id = std::str::from_utf8(id).map_err(|_| bad("key id is not ASCII"))?;
    AgentKey::from_parts(id, bytes).map_err(|e| bad(&e.to_string()))
}

/// The agent id of a key record and the key it stores; `None` for a
/// tombstone.
fn decode_key_record(m: &BorrowedMessage<'_>) -> Result<(String, Option<AgentKey>), StorageError> {
    let at = || format!("key record {}/{}", m.partition(), m.offset());
    let agent_id = match m.key().map(std::str::from_utf8) {
        Some(Ok(id)) => id.to_owned(),
        Some(Err(_)) => {
            return Err(StorageError::Fatal(format!(
                "{}: agent id is not UTF-8",
                at()
            )));
        }
        None => return Err(StorageError::Fatal(format!("{}: no agent id", at()))),
    };
    let key = m
        .payload()
        .map(|value| parse_key_record(&agent_id, value))
        .transpose()?;
    Ok((agent_id, key))
}

/// The keys topic as a [`KeyRead`].
///
/// A key record is keyed by the agent id; its value is one version byte
/// (`1`), the 16 ASCII bytes of the key id and the 32 key bytes. A delete
/// is a tombstone (no value).
pub struct KafkaKeys {
    cfg: KafkaConfig,
}

impl KafkaKeys {
    /// Reads the keys topics of the cluster `cfg` reaches.
    pub fn new(cfg: KafkaConfig) -> KafkaKeys {
        KafkaKeys { cfg }
    }
}

impl KeyRead for KafkaKeys {
    /// Reads the partition of `truso.<agent_type>.keys` from its first
    /// offset still stored (wherever the log starts) to its end with
    /// `read_committed`, as a journal partition is replayed; the last
    /// record of each agent wins, and a tombstone removes the agent's key.
    ///
    /// Fails with [`StorageError::Config`] naming the topic if it does not
    /// exist (a type set up before the keys topic, not ensured since) or
    /// has no such partition, rather than wait for it: an empty map would
    /// make an agent with a key look keyless.
    fn load<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<AgentKeys, StorageError>> {
        Box::pin(async move {
            let topic = TopicSet::new(agent_type).keys;
            match topic_partitions(&self.cfg, &topic).await? {
                None => {
                    return Err(StorageError::Config(format!(
                        "topic {topic} does not exist"
                    )));
                }
                Some(n) if !(0..n).contains(&partition) => {
                    return Err(StorageError::Config(format!(
                        "topic {topic} has no partition {partition} (it has {n})"
                    )));
                }
                Some(_) => {}
            }
            let records = read_to_end(
                &self.cfg,
                agent_type,
                &topic,
                partition,
                Offset::Beginning,
                decode_key_record,
            )
            .await?;
            let mut keys = AgentKeys::new();
            for (agent_id, key) in records {
                match key {
                    Some(key) => keys.insert(agent_id, key),
                    None => keys.remove(&agent_id),
                };
            }
            Ok(keys)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_record_round_trips() {
        let key = AgentKey::generate().unwrap();
        let value = key_record(&key);
        assert_eq!(value.len(), 49);
        assert_eq!(value[0], 1);
        assert_eq!(&value[1..17], key.id().as_bytes());
        assert_eq!(parse_key_record("a", &value).unwrap(), key);
    }

    #[test]
    fn bad_key_record_is_fatal_naming_the_agent_not_the_bytes() {
        let key = AgentKey::generate().unwrap();
        let hex: String = key.expose().iter().map(|b| format!("{b:02x}")).collect();
        let mut other_version = key_record(&key);
        other_version[0] = 2;
        let mut short = key_record(&key);
        short.pop();
        let mut bad_id = key_record(&key);
        bad_id[1] = b'G';
        for value in [other_version, short, bad_id] {
            match parse_key_record("acct-7", &value) {
                Err(StorageError::Fatal(msg)) => {
                    assert!(msg.contains("acct-7"), "{msg}");
                    assert!(!msg.contains(&hex), "{msg}");
                    assert!(!msg.contains(&format!("{:?}", key.expose())), "{msg}");
                }
                other => panic!("{other:?}"),
            }
        }
    }
}
