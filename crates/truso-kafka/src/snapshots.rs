//! The snapshot store: the compacted topic `truso.<name>.snapshots`,
//! co-partitioned with the agent type's other topics.
//!
//! A snapshot record is keyed by the agent id; its value is
//! [`SnapshotRecord::encode`]. The partition's watermark is the record keyed
//! [`WATERMARK_KEY`], whose value is one version byte
//! ([`WATERMARK_VERSION`]) and the offset as a big-endian `i64`. The key
//! starts with U+0000, which an agent id may not hold
//! ([`truso_storage::check_agent_id`]), so no agent can collide with it.
//! Records are written by the partition's transactional producer
//! ([`crate::TxnWriter`]), so a snapshot and the watermark are stored
//! together with the unit of work that wrote them, and read with
//! `read_committed`. A later record of a key replaces an earlier one. No
//! tombstone is ever written: an erased agent's snapshot is replaced by an
//! erased marker.

use std::collections::{BTreeMap, HashMap};

use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, Offset};
use truso_storage::{
    BoxFuture, PartitionSnapshots, SnapshotRead, SnapshotRecord, SnapshotScan, StorageError,
};

use crate::config::KafkaConfig;
use crate::reader::{EndConsumer, fold_to_end, next_or_end, open_at};
use crate::topics::{TopicSet, topic_partitions};

/// The key of the record that holds a partition's watermark.
pub(crate) const WATERMARK_KEY: &[u8] = b"\0truso-watermark";
/// The version byte that starts every watermark value.
const WATERMARK_VERSION: u8 = 1;
/// Length of a watermark value.
const WATERMARK_BYTES: usize = 1 + 8;

/// The value of the record storing the watermark `offset`.
pub(crate) fn watermark_value(offset: i64) -> Vec<u8> {
    let mut value = Vec::with_capacity(WATERMARK_BYTES);
    value.push(WATERMARK_VERSION);
    value.extend_from_slice(&offset.to_be_bytes());
    value
}

/// The offset a watermark `value` stores. A value of another version or
/// length is [`StorageError::Fatal`].
fn parse_watermark_value(value: &[u8]) -> Result<i64, StorageError> {
    let bad = |why: String| StorageError::Fatal(format!("watermark record: {why}"));
    if value.len() != WATERMARK_BYTES {
        return Err(bad(format!(
            "value of {} bytes, expected {WATERMARK_BYTES}",
            value.len()
        )));
    }
    if value[0] != WATERMARK_VERSION {
        return Err(bad(format!(
            "version {}, expected {WATERMARK_VERSION}",
            value[0]
        )));
    }
    let mut be = [0u8; 8];
    be.copy_from_slice(&value[1..]);
    Ok(i64::from_be_bytes(be))
}

/// A record of the snapshots topic, decoded.
enum Entry {
    Watermark(i64),
    Snapshot(String, SnapshotRecord),
}

/// Where a record of the snapshots topic is, for error messages.
struct At<'a> {
    topic: &'a str,
    partition: i32,
    offset: i64,
}

/// Decodes a record of the snapshots topic. A record without a value (a
/// tombstone, which is never written), without a key, with a key that is not
/// UTF-8 or with a value that does not decode is [`StorageError::Fatal`]
/// naming topic, partition and offset, never the bytes.
fn decode_parts(
    at: &At<'_>,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
) -> Result<Entry, StorageError> {
    let fatal = |why: &str| {
        StorageError::Fatal(format!(
            "snapshot record {}/{}/{}: {why}",
            at.topic, at.partition, at.offset
        ))
    };
    let Some(value) = value else {
        return Err(fatal("no value"));
    };
    let Some(key) = key else {
        return Err(fatal("no key"));
    };
    if key == WATERMARK_KEY {
        return parse_watermark_value(value)
            .map(Entry::Watermark)
            .map_err(|e| fatal(&e.to_string()));
    }
    let agent_id = std::str::from_utf8(key).map_err(|_| fatal("agent id is not UTF-8"))?;
    let record = SnapshotRecord::decode(value).map_err(|e| fatal(&e.to_string()))?;
    Ok(Entry::Snapshot(agent_id.to_owned(), record))
}

/// [`decode_parts`] of a consumed message.
fn decode_entry(m: &BorrowedMessage<'_>) -> Result<Entry, StorageError> {
    let at = At {
        topic: m.topic(),
        partition: m.partition(),
        offset: m.offset(),
    };
    decode_parts(&at, m.key(), m.payload())
}

/// The snapshots topic as a [`SnapshotRead`].
pub struct KafkaSnapshots {
    cfg: KafkaConfig,
}

impl KafkaSnapshots {
    /// Reads the snapshots topics of the cluster `cfg` reaches.
    pub fn new(cfg: KafkaConfig) -> KafkaSnapshots {
        KafkaSnapshots { cfg }
    }

    /// The snapshots topic of `agent_type`, once it is known to have
    /// `partition`. Fails with [`StorageError::Config`] naming the topic if
    /// it does not exist or has no such partition, rather than wait for it.
    async fn topic_of(&self, agent_type: &str, partition: i32) -> Result<String, StorageError> {
        let topic = TopicSet::new(agent_type).snapshots;
        match topic_partitions(&self.cfg, &topic).await? {
            None => Err(StorageError::Config(format!(
                "topic {topic} does not exist"
            ))),
            Some(n) if !(0..n).contains(&partition) => Err(StorageError::Config(format!(
                "topic {topic} has no partition {partition} (it has {n})"
            ))),
            Some(_) => Ok(topic),
        }
    }
}

impl SnapshotRead for KafkaSnapshots {
    /// Reads the partition of `truso.<agent_type>.snapshots` from its first
    /// offset still stored to its end with `read_committed`; the last record
    /// of each agent wins, and the last record under [`WATERMARK_KEY`] is the
    /// watermark. Snapshots come sorted by agent id.
    ///
    /// Fails with [`StorageError::Config`] naming the topic if it does not
    /// exist or has no such partition, rather than wait for it.
    fn load<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<PartitionSnapshots, StorageError>> {
        Box::pin(async move {
            let topic = self.topic_of(agent_type, partition).await?;
            // Folded as read: only the last record of each key is held, not
            // every record since the cleaner last ran.
            let (watermark, snapshots) = fold_to_end(
                &self.cfg,
                agent_type,
                &topic,
                partition,
                Offset::Beginning,
                (None, BTreeMap::new()),
                |(watermark, snapshots), m| {
                    match decode_entry(m)? {
                        Entry::Watermark(offset) => *watermark = Some(offset),
                        Entry::Snapshot(agent_id, record) => {
                            snapshots.insert(agent_id, record);
                        }
                    }
                    Ok(())
                },
            )
            .await?;
            Ok(PartitionSnapshots {
                watermark,
                snapshots: snapshots.into_iter().collect(),
            })
        })
    }

    /// Reads the partition twice: here once to its end, keeping the
    /// watermark and the offset of each agent's last record, and again while
    /// the pages are taken. A record that does not decode fails here, as it
    /// does in [`SnapshotRead::load`], whether superseded or not.
    fn scan<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Box<dyn SnapshotScan>, StorageError>> {
        Box::pin(async move {
            let topic = self.topic_of(agent_type, partition).await?;
            let (watermark, last) = fold_to_end(
                &self.cfg,
                agent_type,
                &topic,
                partition,
                Offset::Beginning,
                (None, HashMap::new()),
                |(watermark, last), m| {
                    match decode_entry(m)? {
                        Entry::Watermark(offset) => *watermark = Some(offset),
                        Entry::Snapshot(agent_id, _) => {
                            last.insert(agent_id, m.offset());
                        }
                    }
                    Ok(())
                },
            )
            .await?;
            Ok(Box::new(KafkaSnapshotScan {
                cfg: self.cfg.clone(),
                agent_type: agent_type.to_owned(),
                topic,
                partition,
                watermark,
                last,
                consumer: None,
                read: Vec::new(),
            }) as Box<dyn SnapshotScan>)
        })
    }
}

/// The second read of a [`SnapshotRead::scan`]. Holds an agent id and an
/// offset per agent not returned yet, and the snapshots of one page.
struct KafkaSnapshotScan {
    cfg: KafkaConfig,
    agent_type: String,
    topic: String,
    partition: i32,
    watermark: Option<i64>,
    /// The offset of the last record of each agent not yet in `read`.
    last: HashMap<String, i64>,
    /// Opened by the first page; `None` again after an error, so that the
    /// next page starts over for the agents still in `last`.
    consumer: Option<EndConsumer>,
    /// The page being read. Kept here, so that a page whose future is
    /// dropped or that fails loses nothing: the next one returns it.
    read: Vec<(String, SnapshotRecord)>,
}

impl KafkaSnapshotScan {
    /// Reads on until `read` holds `max` snapshots or no agent is left.
    async fn fill(&mut self, max: usize) -> Result<(), StorageError> {
        while self.read.len() < max && !self.last.is_empty() {
            let consumer = match &mut self.consumer {
                Some(consumer) => consumer,
                none => none.insert(open_at(
                    &self.cfg,
                    &self.agent_type,
                    &self.topic,
                    self.partition,
                    Offset::Beginning,
                )?),
            };
            let Some(m) = next_or_end(consumer).await? else {
                // A later record of the agent replaced the last one and the
                // cleaner removed it: only a writer that commits during the
                // scan does that. Never pass it over in silence.
                return Err(StorageError::Fatal(format!(
                    "{}/{}: the last snapshots of {} agents are gone since the scan began",
                    self.topic,
                    self.partition,
                    self.last.len()
                )));
            };
            let is_last = m
                .key()
                .and_then(|key| std::str::from_utf8(key).ok())
                .and_then(|agent_id| self.last.get(agent_id))
                == Some(&m.offset());
            if is_last && let Entry::Snapshot(agent_id, record) = decode_entry(&m)? {
                self.last.remove(&agent_id);
                self.read.push((agent_id, record));
            }
        }
        Ok(())
    }
}

impl SnapshotScan for KafkaSnapshotScan {
    fn watermark(&self) -> Option<i64> {
        self.watermark
    }

    fn next_page(
        &mut self,
        max: usize,
    ) -> BoxFuture<'_, Result<Vec<(String, SnapshotRecord)>, StorageError>> {
        Box::pin(async move {
            if max == 0 {
                return Err(StorageError::Config(
                    "a snapshot page of at most 0 entries".into(),
                ));
            }
            let filled = self.fill(max).await;
            if filled.is_err() || self.last.is_empty() {
                self.consumer = None;
            }
            filled?;
            let rest = self.read.split_off(self.read.len().min(max));
            Ok(std::mem::replace(&mut self.read, rest))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_value_round_trips() {
        for offset in [0, 1, 4242, i64::MAX, -1] {
            let value = watermark_value(offset);
            assert_eq!(value.len(), 9);
            assert_eq!(value[0], 1);
            assert_eq!(&value[1..], &offset.to_be_bytes());
            assert_eq!(parse_watermark_value(&value).unwrap(), offset);
        }
    }

    #[test]
    fn bad_watermark_value_is_fatal() {
        let mut other_version = watermark_value(5);
        other_version[0] = 2;
        let mut short = watermark_value(5);
        short.pop();
        let mut long = watermark_value(5);
        long.push(0);
        for value in [other_version, short, long, Vec::new()] {
            assert!(
                matches!(parse_watermark_value(&value), Err(StorageError::Fatal(_))),
                "{value:?}"
            );
        }
    }

    #[test]
    fn record_without_a_value_is_fatal() {
        let at = At {
            topic: "truso.t.snapshots",
            partition: 3,
            offset: 41,
        };
        match decode_parts(&at, Some(b"agent-1"), None) {
            Err(StorageError::Fatal(msg)) => {
                assert!(msg.contains("truso.t.snapshots/3/41"), "{msg}");
                assert!(msg.contains("no value"), "{msg}");
            }
            _ => panic!("expected Fatal"),
        }
    }
}
