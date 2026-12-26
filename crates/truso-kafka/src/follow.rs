//! Following one partition of the journal or the outputs topic.
//!
//! A follower is a consumer of its own, assigned to the one partition at an
//! offset settled when it is opened: it joins no group, commits no offset
//! and reads `read_committed`. Unlike the read-to-end consumers of
//! [`crate::reader`] it keeps librdkafka's default fetch wait, since it
//! spends its life at the end of its partition: the broker answers a waiting
//! fetch as soon as records are committed.

use std::collections::VecDeque;
use std::time::Duration;

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::BorrowedMessage;
use rdkafka::{Offset, TopicPartitionList};
use truso_core::Envelope;
use truso_storage::{
    BoxFuture, FollowFrom, JournalFollow, OutputFollow, OutputMessage, StorageError,
};

use crate::config::KafkaConfig;
use crate::error::{blocking, kafka};
use crate::outputs::output_message;
use crate::reader::journal_record;
use crate::topics::{TopicSet, topic_partitions};

/// Timeout of the request for the partition's first and last offset.
const OFFSETS_TIMEOUT: Duration = Duration::from_secs(30);

/// Decodes a record of the followed topic.
type Decode<T> = fn(&BorrowedMessage<'_>) -> Result<T, StorageError>;

/// A follower of one partition, of records decoded as `T`.
pub(crate) struct Follower<T> {
    /// `None` once an error has ended the follower.
    consumer: Option<StreamConsumer>,
    decode: Decode<T>,
    /// Received and not yet returned: what a call of `next` had when it was
    /// dropped, or when an error came after it.
    ready: VecDeque<T>,
    /// The error that ended the follower, returned once `ready` is empty.
    error: Option<StorageError>,
}

/// Follows partition `partition` of agent type `name`'s journal.
pub(crate) async fn follow_journal(
    cfg: &KafkaConfig,
    name: &str,
    partition: i32,
    from: FollowFrom,
) -> Result<Follower<(i64, Envelope)>, StorageError> {
    let topic = TopicSet::new(name).journal;
    open(cfg, name, topic, partition, from, journal_record).await
}

/// Follows partition `partition` of agent type `name`'s outputs.
pub(crate) async fn follow_outputs(
    cfg: &KafkaConfig,
    name: &str,
    partition: i32,
    from: FollowFrom,
) -> Result<Follower<OutputMessage>, StorageError> {
    let topic = TopicSet::new(name).outputs;
    open(cfg, name, topic, partition, from, output_message).await
}

/// Opens a follower of `topic` partition `partition`.
///
/// The end is the high watermark as a `read_committed` client is told it:
/// the last stable offset. The records of a transaction still open lie at or
/// past it, so they are delivered if it commits; the plain high watermark
/// lies past them and would skip them.
async fn open<T>(
    cfg: &KafkaConfig,
    name: &str,
    topic: String,
    partition: i32,
    from: FollowFrom,
    decode: Decode<T>,
) -> Result<Follower<T>, StorageError> {
    let partitions = topic_partitions(cfg, &topic).await?.unwrap_or(0);
    if !(0..partitions).contains(&partition) {
        return Err(StorageError::Config(format!(
            "topic {topic} has no partition {partition}: not set up"
        )));
    }
    let mut c = cfg.client_config();
    // librdkafka needs a group id to assign partitions; this one never joins
    // a group and never commits offsets.
    // `auto.offset.reset=error`: if the position leaves the log, the follower
    // fails instead of starting over or jumping to the end.
    c.set("group.id", format!("truso.{name}.follow"))
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "error");
    let consumer: StreamConsumer = c.create().map_err(kafka)?;
    let consumer = blocking(move || {
        let (start, end) = consumer
            .fetch_watermarks(&topic, partition, OFFSETS_TIMEOUT)
            .map_err(kafka)?;
        let position = match from {
            FollowFrom::End => end,
            FollowFrom::After(offset) => offset.saturating_add(1).max(start),
        };
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topic, partition, Offset::Offset(position))
            .map_err(kafka)?;
        consumer.assign(&tpl).map_err(kafka)?;
        Ok(consumer)
    })
    .await?;
    Ok(Follower {
        consumer: Some(consumer),
        decode,
        ready: VecDeque::new(),
        error: None,
    })
}

impl<T> Follower<T> {
    /// [`JournalFollow::next`]. Whatever is received goes to `ready` before
    /// the next await, so dropping the future loses nothing.
    async fn next(&mut self, max: usize) -> Result<Vec<T>, StorageError> {
        if max == 0 {
            return Err(StorageError::Config("following at most 0 records".into()));
        }
        while self.ready.len() < max {
            let Some(consumer) = &self.consumer else {
                break;
            };
            let received = if self.ready.is_empty() {
                consumer.recv().await
            } else {
                // Only what the client has already fetched.
                tokio::select! {
                    biased;
                    received = consumer.recv() => received,
                    () = std::future::ready(()) => break,
                }
            };
            match decoded(received, self.decode) {
                Ok(record) => self.ready.push_back(record),
                Err(e) => {
                    self.error = Some(e);
                    self.consumer = None;
                }
            }
        }
        if self.ready.is_empty() {
            return Err(self.error.take().unwrap_or_else(|| {
                StorageError::Fatal("the follower has failed; open another".into())
            }));
        }
        let n = max.min(self.ready.len());
        Ok(self.ready.drain(..n).collect())
    }
}

fn decoded<T>(
    received: Result<BorrowedMessage<'_>, KafkaError>,
    decode: Decode<T>,
) -> Result<T, StorageError> {
    decode(&received.map_err(kafka)?)
}

impl JournalFollow for Follower<(i64, Envelope)> {
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<(i64, Envelope)>, StorageError>> {
        Box::pin(Follower::next(self, max))
    }
}

impl OutputFollow for Follower<OutputMessage> {
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<OutputMessage>, StorageError>> {
        Box::pin(Follower::next(self, max))
    }
}
