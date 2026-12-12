//! The cluster topic: which node owns each partition of each agent type.
//!
//! Compacted topic [`CLUSTER_TOPIC`], one partition, keyed
//! `<agent type>:<partition>`, valued with the JSON of an [`Owner`]. A node
//! publishes after it opens a partition; nothing is published when it loses
//! one, the next owner overwrites the entry. An entry can therefore name a
//! dead node until its partition is taken over: readers treat it as a hint.

use std::collections::HashMap;
use std::time::Duration;

use rdkafka::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};

use crate::JournalError;
use crate::config::KafkaConfig;
use crate::error::kafka;
use crate::reader::read_to_end;
use crate::topics::topic_partitions;

/// Name of the cluster topic.
pub const CLUSTER_TOPIC: &str = "truso.cluster";

/// How long `publish` waits for room in the local producer queue.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the broker may take to acknowledge a record before `publish` fails.
const DELIVERY_TIMEOUT_MS: &str = "10000";
/// Name that `ClusterMap::load` gives its consumer group (`truso.<name>.replay`).
const READER_NAME: &str = "cluster";

/// The node that owns a partition, as it announced itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Owner {
    /// Id of the node.
    pub node_id: String,
    /// Address the node advertises for requests to its agents; may be empty.
    pub address: String,
    /// When the node opened the partition, in Unix milliseconds on its clock.
    pub since_ms: i64,
}

/// Publishes partition owners to the cluster topic.
pub struct ClusterPublisher {
    producer: FutureProducer,
}

impl ClusterPublisher {
    /// Creates the producer. The topic must exist: [`crate::ensure_cluster_topic`].
    pub fn new(cfg: &KafkaConfig) -> Result<Self, JournalError> {
        let mut c = cfg.client_config();
        c.set("enable.idempotence", "true")
            .set("message.timeout.ms", DELIVERY_TIMEOUT_MS);
        Ok(ClusterPublisher {
            producer: c.create().map_err(kafka)?,
        })
    }

    /// Records `owner` as the owner of partition `partition` of agent type
    /// `name`, replacing the previous entry once the broker has acknowledged it.
    pub async fn publish(
        &self,
        name: &str,
        partition: i32,
        owner: &Owner,
    ) -> Result<(), JournalError> {
        let key = format!("{name}:{partition}");
        let value = serde_json::to_vec(owner)
            .map_err(|e| JournalError::Fatal(format!("encode owner: {e}")))?;
        let record = FutureRecord::to(CLUSTER_TOPIC).key(&key).payload(&value);
        self.producer
            .send(record, QUEUE_TIMEOUT)
            .await
            .map_err(|(e, _)| kafka(e))?;
        Ok(())
    }
}

/// Reads the cluster topic.
pub struct ClusterMap;

impl ClusterMap {
    /// Reads the cluster topic to its end and returns the last owner
    /// published for each (agent type, partition); empty if the topic does not
    /// exist yet. A record whose key or value cannot be decoded is skipped,
    /// and an empty value (a tombstone) removes the entry.
    ///
    /// Entries are hints: see the module documentation.
    pub async fn load(cfg: &KafkaConfig) -> Result<HashMap<(String, i32), Owner>, JournalError> {
        if topic_partitions(cfg, CLUSTER_TOPIC).await?.is_none() {
            return Ok(HashMap::new());
        }
        let records = read_to_end(cfg, READER_NAME, CLUSTER_TOPIC, 0, 0, |m| {
            Ok(decode(m.key(), m.payload()))
        })
        .await?;
        let mut map = HashMap::new();
        for (key, owner) in records.into_iter().flatten() {
            match owner {
                Some(owner) => map.insert(key, owner),
                None => map.remove(&key),
            };
        }
        Ok(map)
    }
}

/// A record's (agent type, partition) and its owner, `None` for a tombstone;
/// `None` if the record is malformed.
fn decode(key: Option<&[u8]>, value: Option<&[u8]>) -> Option<((String, i32), Option<Owner>)> {
    let key = std::str::from_utf8(key?).ok()?;
    let (name, partition) = key.rsplit_once(':')?;
    let key = (name.to_owned(), partition.parse().ok()?);
    match value {
        None | Some([]) => Some((key, None)),
        Some(v) => Some((key, Some(serde_json::from_slice(v).ok()?))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner_json() -> Vec<u8> {
        serde_json::to_vec(&Owner {
            node_id: "n".into(),
            address: "a:1".into(),
            since_ms: 7,
        })
        .unwrap()
    }

    #[test]
    fn decode_splits_the_key_at_its_last_colon() {
        let (key, owner) = decode(Some(b"a:b:3"), Some(&owner_json())).unwrap();
        assert_eq!(key, ("a:b".to_owned(), 3));
        assert_eq!(owner.unwrap().node_id, "n");
    }

    #[test]
    fn decode_reads_a_tombstone_and_skips_malformed_records() {
        assert_eq!(decode(Some(b"a:1"), None), Some((("a".into(), 1), None)));
        assert_eq!(decode(None, Some(&owner_json())), None);
        assert_eq!(decode(Some(b"no-partition"), Some(&owner_json())), None);
        assert_eq!(decode(Some(b"a:x"), Some(&owner_json())), None);
        assert_eq!(decode(Some(b"a:1"), Some(b"{")), None);
        assert_eq!(decode(Some(&[0xff, b':', b'1']), Some(&owner_json())), None);
    }
}
