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
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, Offset, TopicPartitionList};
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

/// Decodes a record of the followed topic, with its offset.
type Decode<T> = fn(&BorrowedMessage<'_>) -> Result<(i64, T), StorageError>;

/// A follower of one partition, of records decoded as `T`.
pub(crate) struct Follower<T> {
    /// `None` once an error has ended the follower.
    consumer: Option<StreamConsumer>,
    decode: Decode<T>,
    /// Received and not yet returned: what a call of `next` had when it was
    /// dropped, or when an error came after it.
    ready: VecDeque<(i64, T)>,
    /// The offset after the last record returned, or where the follower was
    /// opened.
    position: i64,
    /// An error received, returned once `ready` is empty.
    error: Option<StorageError>,
}

/// Follows partition `partition` of agent type `name`'s journal.
pub(crate) async fn follow_journal(
    cfg: &KafkaConfig,
    name: &str,
    partition: i32,
    from: FollowFrom,
) -> Result<Follower<Envelope>, StorageError> {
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
    open(cfg, name, topic, partition, from, |m| {
        Ok((m.offset(), output_message(m)?))
    })
    .await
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
    let (consumer, position) = blocking(move || {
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
        Ok((consumer, position))
    })
    .await?;
    Ok(Follower {
        consumer: Some(consumer),
        decode,
        ready: VecDeque::new(),
        position,
        error: None,
    })
}

impl<T> Follower<T> {
    /// [`JournalFollow::next`]. Whatever is received goes to `ready` before
    /// the next await, so dropping the future loses nothing.
    async fn next(&mut self, max: usize) -> Result<Vec<(i64, T)>, StorageError> {
        if max == 0 {
            return Err(StorageError::Config("following at most 0 records".into()));
        }
        while self.ready.len() < max && self.error.is_none() {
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
            let ends = match &received {
                Ok(_) => true, // If it cannot be decoded.
                Err(e) => !passes(e),
            };
            match received.map_err(kafka).and_then(|m| (self.decode)(&m)) {
                Ok(record) => self.ready.push_back(record),
                Err(e) => {
                    self.error = Some(e);
                    if ends {
                        self.close();
                    }
                }
            }
        }
        if self.ready.is_empty() {
            return Err(self.error.take().unwrap_or_else(|| {
                StorageError::Fatal("the follower has failed; open another".into())
            }));
        }
        let n = max.min(self.ready.len());
        let records: Vec<(i64, T)> = self.ready.drain(..n).collect();
        if let Some((last, _)) = records.last() {
            self.position = last + 1;
        }
        Ok(records)
    }

    /// Closes the consumer, if there is one, off the async executor: that
    /// waits for the client in steps of 100 ms.
    fn close(&mut self) {
        let Some(consumer) = self.consumer.take() else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(move || drop(consumer))),
            Err(_) => drop(consumer),
        }
    }
}

impl<T> Drop for Follower<T> {
    fn drop(&mut self) {
        self.close();
    }
}

/// Whether the client gets over `error` by itself and then goes on from the
/// same position: a server that cannot be reached (reported for any address
/// the client tries, also while the partition's leader is well) or a request
/// that failed for now, which the client repeats.
///
/// Any other error ends the follower, one not foreseen here included: the
/// client moves past a batch it cannot read, for one, so going on could skip
/// records, while a new follower at the same position cannot.
fn passes(error: &KafkaError) -> bool {
    matches!(
        error,
        KafkaError::MessageConsumption(
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::SSL
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::NetworkException
                | RDKafkaErrorCode::LeaderNotAvailable
                | RDKafkaErrorCode::NotLeaderForPartition
                | RDKafkaErrorCode::BrokerNotAvailable
                | RDKafkaErrorCode::ReplicaNotAvailable
                | RDKafkaErrorCode::CoordinatorLoadInProgress
                | RDKafkaErrorCode::CoordinatorNotAvailable
                | RDKafkaErrorCode::NotCoordinator
        )
    )
}

impl JournalFollow for Follower<Envelope> {
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<(i64, Envelope)>, StorageError>> {
        Box::pin(Follower::next(self, max))
    }

    fn next_offset(&self) -> i64 {
        self.position
    }
}

impl OutputFollow for Follower<OutputMessage> {
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<OutputMessage>, StorageError>> {
        Box::pin(async move {
            let records = Follower::next(self, max).await?;
            Ok(records.into_iter().map(|(_, output)| output).collect())
        })
    }

    fn next_offset(&self) -> i64 {
        self.position
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_errors_the_client_gets_over_pass() {
        use RDKafkaErrorCode as Code;
        for code in [Code::BrokerTransportFailure, Code::AllBrokersDown] {
            assert!(passes(&KafkaError::MessageConsumption(code)), "{code:?}");
            assert!(!passes(&KafkaError::MessageConsumptionFatal(code)));
        }
        for code in [
            Code::AutoOffsetReset,
            Code::OffsetOutOfRange,
            Code::BadMessage,
            Code::BadCompression,
            Code::TopicAuthorizationFailed,
            Code::GroupAuthorizationFailed,
            Code::UnknownTopicOrPartition,
            Code::UnknownPartition,
            Code::Fatal,
            Code::Unknown,
        ] {
            assert!(!passes(&KafkaError::MessageConsumption(code)), "{code:?}");
        }
    }
}
