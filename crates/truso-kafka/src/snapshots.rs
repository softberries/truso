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

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, Offset};
use truso_storage::{
    BoxFuture, PartitionSnapshots, SnapshotHead, SnapshotRead, SnapshotRecord, SnapshotScan,
    StorageError,
};

use crate::closing::CloseOffThread;
use crate::config::KafkaConfig;
use crate::error::kafka;
use crate::reader::{EndConsumer, fold_to_end, open_at};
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

    /// Reads the index of a [`SnapshotRead::scan`].
    async fn start_scan(
        &self,
        agent_type: &str,
        partition: i32,
    ) -> Result<KafkaSnapshotScan, StorageError> {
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
                    Entry::Snapshot(agent_id, record) => {
                        last.insert(agent_id, (m.offset(), record.head()));
                    }
                }
                Ok(())
            },
        )
        .await?;
        let mut index: Vec<Last> = last
            .into_iter()
            .map(|(agent_id, (offset, head))| Last {
                agent_id,
                offset,
                head,
            })
            .collect();
        index.sort_unstable_by_key(|last| last.offset);
        Ok(KafkaSnapshotScan {
            cfg: self.cfg.clone(),
            agent_type: agent_type.to_owned(),
            topic,
            partition,
            watermark,
            index,
            heads: 0,
            taken: 0,
            consumer: None,
            read: Vec::new(),
        })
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

    /// Reads the partition once to its end, keeping the watermark and, of
    /// each agent's last record, the offset and the head; the pages read it
    /// again. A record that does not decode fails here, as it does in
    /// [`SnapshotRead::load`], whether superseded or not.
    fn scan<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Box<dyn SnapshotScan>, StorageError>> {
        Box::pin(async move {
            let scan = self.start_scan(agent_type, partition).await?;
            Ok(Box::new(scan) as Box<dyn SnapshotScan>)
        })
    }
}

/// An agent's last record in the snapshots topic, less its payload.
struct Last {
    agent_id: String,
    offset: i64,
    head: SnapshotHead,
}

/// A [`SnapshotRead::scan`]. Holds an agent id, an offset and a head per
/// agent, and the snapshots of one page.
struct KafkaSnapshotScan {
    cfg: KafkaConfig,
    agent_type: String,
    topic: String,
    partition: i32,
    watermark: Option<i64>,
    /// The last record of each agent, by offset.
    index: Vec<Last>,
    /// How many of `index` were returned as heads.
    heads: usize,
    /// How many of `index` the pages have read, those in `read` included.
    taken: usize,
    /// Opened by the first page, at the first snapshot not taken yet; `None`
    /// again once every page is read, after an error and after a rewind. Not
    /// the consumer that read the index: that one is at the partition's end,
    /// and the pages start before it.
    consumer: Option<CloseOffThread<EndConsumer>>,
    /// The page being read. Kept here, so that a page whose future is
    /// dropped or that fails loses nothing: the next one returns it.
    read: Vec<(String, SnapshotRecord)>,
}

impl KafkaSnapshotScan {
    /// Reads on until `read` holds `max` snapshots or no agent is left.
    async fn fill(&mut self, max: usize) -> Result<(), StorageError> {
        while self.read.len() < max
            && let Some(last) = self.index.get(self.taken)
        {
            let consumer = match &mut self.consumer {
                Some(consumer) => consumer,
                none => none.insert(open_at(
                    &self.cfg,
                    &self.agent_type,
                    &self.topic,
                    self.partition,
                    Offset::Offset(last.offset),
                )?),
            };
            let m = match consumer.recv().await {
                Ok(m) if m.offset() <= last.offset => m,
                // A later record of the agent replaced the last one and the
                // cleaner removed it: only a writer that commits during the
                // scan does that. Never pass it over in silence.
                Ok(_)
                | Err(
                    KafkaError::PartitionEOF(_)
                    | KafkaError::MessageConsumption(RDKafkaErrorCode::AutoOffsetReset),
                ) => {
                    return Err(StorageError::Fatal(format!(
                        "{}/{}: a snapshot is gone since the scan began, with {} agents left \
                         to read",
                        self.topic,
                        self.partition,
                        self.index.len() - self.taken
                    )));
                }
                Err(e) => return Err(kafka(e)),
            };
            if m.offset() == last.offset
                && let Entry::Snapshot(agent_id, record) = decode_entry(&m)?
            {
                self.taken += 1;
                self.read.push((agent_id, record));
            }
        }
        Ok(())
    }
}

/// [`StorageError::Config`] if `max`, the size of a page, is 0.
fn check_page_size(max: usize) -> Result<(), StorageError> {
    if max == 0 {
        return Err(StorageError::Config(
            "a snapshot page of at most 0 entries".into(),
        ));
    }
    Ok(())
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
            check_page_size(max)?;
            let filled = self.fill(max).await;
            if filled.is_err() || self.taken == self.index.len() {
                self.consumer = None;
            }
            filled?;
            let rest = self.read.split_off(self.read.len().min(max));
            Ok(std::mem::replace(&mut self.read, rest))
        })
    }

    /// From the index: reads nothing.
    fn next_heads(
        &mut self,
        max: usize,
    ) -> BoxFuture<'_, Result<Vec<(String, SnapshotHead)>, StorageError>> {
        Box::pin(async move {
            check_page_size(max)?;
            let left = &self.index[self.heads..];
            let page: Vec<_> = left
                .iter()
                .take(max)
                .map(|last| (last.agent_id.clone(), last.head.clone()))
                .collect();
            self.heads += page.len();
            Ok(page)
        })
    }

    fn rewind(&mut self) {
        self.taken = 0;
        self.read.clear();
        self.consumer = None;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rdkafka::consumer::Consumer;
    use truso_storage::{ConsumerEvent, Storage};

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

    /// The heads come from the index, without a consumer, and the pages of
    /// one pass share one: a scan reads the partition once to start and once
    /// for each pass over its pages.
    #[tokio::test]
    async fn heads_read_nothing_and_the_pages_of_a_pass_share_a_consumer() {
        let kafka = truso_testkit::KafkaFixture::start().await;
        let cfg = KafkaConfig {
            bootstrap_servers: kafka.config().bootstrap_servers,
            overrides: Vec::new(),
        };
        let name = kafka.unique_name("scan-reads");
        let storage = crate::KafkaStorage::new(cfg.clone());
        storage.ensure(&name, 1).await.unwrap();
        let source = storage.commands(&name).await.unwrap();
        let assigned = source.next().await.unwrap();
        assert_eq!(assigned, ConsumerEvent::Assigned(vec![0]));
        let writer = source.open_partition(0).await.unwrap();
        writer.begin().unwrap();
        for i in 0..10 {
            // Every agent twice: only the later record counts.
            let record = SnapshotRecord::erased_marker(i, 1);
            writer
                .put_snapshot(&format!("agent-{}", i % 5), &record)
                .unwrap();
        }
        writer.commit(0).await.unwrap();

        let of = |scan: &KafkaSnapshotScan| scan.consumer.as_ref().map(|c| Arc::clone(c.context()));
        let mut scan = KafkaSnapshots::new(cfg).start_scan(&name, 0).await.unwrap();
        let heads = scan.next_heads(100).await.unwrap();
        assert_eq!(heads.len(), 5);
        assert!(heads.iter().all(|(_, head)| head.next_seq >= 5));
        assert!(of(&scan).is_none(), "the heads were read");
        for _ in 0..2 {
            assert_eq!(scan.next_page(2).await.unwrap().len(), 2);
            let first = of(&scan).expect("kept between pages");
            assert_eq!(scan.next_page(2).await.unwrap().len(), 2);
            assert!(Arc::ptr_eq(&of(&scan).unwrap(), &first));
            assert_eq!(scan.next_page(2).await.unwrap().len(), 1);
            assert!(of(&scan).is_none(), "kept after the last page");
            scan.rewind();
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
