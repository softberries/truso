//! Reading committed records of one partition to its end: journal replay, and
//! read-only views of the commands and outputs topics and of the consumer
//! group's committed offsets, for checking an agent type's history.

use std::time::{Duration, Instant};

use rdkafka::client::{ClientContext, DefaultClientContext};
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, Offset, TopicPartitionList};
use truso_core::Envelope;
use truso_storage::{CommandRecord, DeadRecord, OutputMessage, StorageError};

use crate::config::KafkaConfig;
use crate::consumer::command_record;
use crate::dead::dead_record;
use crate::error::{blocking, kafka};
use crate::outputs::output_message;
use crate::topics::{TopicSet, topic_partitions};

/// Timeout of the committed-offsets request, retries included.
const OFFSETS_TIMEOUT: Duration = Duration::from_secs(30);
/// Pause before asking again for committed offsets while the group's
/// coordinator is not ready.
const COORDINATOR_RETRY: Duration = Duration::from_millis(100);

/// Reads partitions of an agent type's topics from a given offset to their end.
pub struct JournalReader;

impl JournalReader {
    /// Reads committed records of one journal partition from `from_offset` to the end, then stops.
    ///
    /// Uses `read_committed`, so the end is the last stable offset: create the
    /// partition's [`crate::TxnWriter`] first, which aborts any transaction a
    /// previous owner left open.
    ///
    /// Fails if `from_offset` is not in the partition's log, for example when
    /// records below it were deleted: a replay never silently skips history.
    pub async fn read_partition(
        cfg: &KafkaConfig,
        name: &str,
        partition: i32,
        from_offset: i64,
    ) -> Result<Vec<(i64, Envelope)>, StorageError> {
        let topic = TopicSet::new(name).journal;
        read_to_end(
            cfg,
            name,
            &topic,
            partition,
            Offset::Offset(from_offset),
            |m| {
                let env = Envelope::decode_from(m.payload().unwrap_or_default()).map_err(|e| {
                    StorageError::Fatal(format!("journal {partition}/{}: {e}", m.offset()))
                })?;
                Ok((m.offset(), env))
            },
        )
        .await
    }

    /// The (start, end) offsets of one journal partition: its log start
    /// offset and its high watermark, the offset the next record will take.
    ///
    /// Create the partition's [`crate::TxnWriter`] first: it aborts any
    /// transaction a previous owner left open, so that the end is also where
    /// a committed read ([`JournalReader::read_partition`]) stops.
    pub async fn offsets(
        cfg: &KafkaConfig,
        name: &str,
        partition: i32,
    ) -> Result<(i64, i64), StorageError> {
        let topic = TopicSet::new(name).journal;
        let mut c = cfg.client_config();
        c.set("group.id", format!("truso.{name}.replay"))
            .set("isolation.level", "read_committed")
            .set("enable.auto.commit", "false");
        let consumer: BaseConsumer = c.create().map_err(kafka)?;
        blocking(move || {
            consumer
                .fetch_watermarks(&topic, partition, OFFSETS_TIMEOUT)
                .map_err(kafka)
        })
        .await
    }

    /// Reads every record of one commands partition, from the start to its
    /// end. A record the consumer yields as [`truso_storage::ConsumerEvent::Dead`]
    /// (no key, or a key or `truso-*` header that is not UTF-8) is an `Err`
    /// with its reason.
    pub async fn read_commands(
        cfg: &KafkaConfig,
        name: &str,
        partition: i32,
    ) -> Result<Vec<Result<CommandRecord, DeadRecord>>, StorageError> {
        let topic = TopicSet::new(name).commands;
        read_to_end(cfg, name, &topic, partition, Offset::Offset(0), |m| {
            Ok(command_record(m))
        })
        .await
    }

    /// Reads every committed record of the dead-letter topic
    /// `truso.<name>.dead`, partition by partition, each in offset order.
    ///
    /// `partition` and `offset` of each record are its position in the
    /// commands topic, from its [`truso_storage::headers::DEAD_SOURCE`] header; its
    /// headers include the two `truso-dead-*` headers. Fails with
    /// [`StorageError::Config`] if the topic does not exist.
    pub async fn read_dead(cfg: &KafkaConfig, name: &str) -> Result<Vec<DeadRecord>, StorageError> {
        let topic = TopicSet::new(name).dead;
        let partitions = topic_partitions(cfg, &topic)
            .await?
            .ok_or_else(|| StorageError::Config(format!("topic {topic} does not exist")))?;
        let mut records = Vec::new();
        for p in 0..partitions {
            records
                .extend(read_to_end(cfg, name, &topic, p, Offset::Offset(0), dead_record).await?);
        }
        Ok(records)
    }

    /// Reads every committed record of one outputs partition, from the start to its end.
    pub async fn read_outputs(
        cfg: &KafkaConfig,
        name: &str,
        partition: i32,
    ) -> Result<Vec<OutputMessage>, StorageError> {
        let topic = TopicSet::new(name).outputs;
        read_to_end(
            cfg,
            name,
            &topic,
            partition,
            Offset::Offset(0),
            output_message,
        )
        .await
    }

    /// The committed offset (the next offset to consume) of consumer group
    /// `truso.<name>` for commands partitions `0..partitions`, indexed by
    /// partition; `None` where nothing is committed.
    ///
    /// Asks for stable offsets (`read_committed`): an offset still inside an
    /// open transaction is not returned. Reads only; never joins the group.
    pub async fn committed_offsets(
        cfg: &KafkaConfig,
        name: &str,
        partitions: i32,
    ) -> Result<Vec<Option<i64>>, StorageError> {
        let topic = TopicSet::new(name).commands;
        let mut c = cfg.client_config();
        c.set("group.id", format!("truso.{name}"))
            .set("isolation.level", "read_committed")
            .set("enable.auto.commit", "false");
        let consumer: BaseConsumer = c.create().map_err(kafka)?;
        let mut tpl = TopicPartitionList::new();
        for p in 0..partitions {
            tpl.add_partition(&topic, p);
        }
        // The group's coordinator may not be ready yet, for example on a
        // fresh cluster before its offsets topic exists: retry until it is.
        // Each attempt gets only the time left, so all of them together take
        // about `OFFSETS_TIMEOUT`.
        let deadline = Instant::now() + OFFSETS_TIMEOUT;
        let committed = blocking(move || {
            loop {
                let left = deadline.saturating_duration_since(Instant::now());
                match consumer.committed_offsets(tpl.clone(), left) {
                    Err(e) if coordinator_not_ready(&e) && Instant::now() < deadline => {
                        let left = deadline.saturating_duration_since(Instant::now());
                        std::thread::sleep(COORDINATOR_RETRY.min(left));
                    }
                    res => return res.map_err(kafka),
                }
            }
        })
        .await?;
        (0..partitions)
            .map(|p| {
                let elem = committed.find_partition(&topic, p).ok_or_else(|| {
                    StorageError::Fatal(format!("no committed offset entry for {topic} {p}"))
                })?;
                elem.error().map_err(kafka)?;
                Ok(match elem.offset() {
                    Offset::Offset(o) => Some(o),
                    _ => None,
                })
            })
            .collect()
    }
}

/// Reads committed records of `topic` partition `partition` from `from` to
/// the end, decoding each with `decode`. The end is the last stable offset
/// (`read_committed`), signalled by partition EOF. Fails if `from` is an
/// offset that is not in the partition's log; [`Offset::Beginning`] starts
/// at the log's first offset, wherever it is.
pub(crate) async fn read_to_end<T>(
    cfg: &KafkaConfig,
    name: &str,
    topic: &str,
    partition: i32,
    from: Offset,
    decode: impl Fn(&BorrowedMessage<'_>) -> Result<T, StorageError>,
) -> Result<Vec<T>, StorageError> {
    fold_to_end(
        cfg,
        name,
        topic,
        partition,
        from,
        Vec::new(),
        |records, m| {
            records.push(decode(m)?);
            Ok(())
        },
    )
    .await
}

/// As [`read_to_end`], but folds each record into `acc` with `fold` as it
/// is read instead of collecting them, so only what `fold` keeps is held.
pub(crate) async fn fold_to_end<S>(
    cfg: &KafkaConfig,
    name: &str,
    topic: &str,
    partition: i32,
    from: Offset,
    mut acc: S,
    mut fold: impl FnMut(&mut S, &BorrowedMessage<'_>) -> Result<(), StorageError>,
) -> Result<S, StorageError> {
    let mut c = cfg.client_config();
    // librdkafka needs a group id to assign partitions; this one never joins
    // a group and never commits offsets.
    // `auto.offset.reset=error`: if `from` is outside the log (for
    // example below the log start of a truncated journal), the read fails
    // instead of jumping to the end and returning nothing, which would let an
    // agent restart at seq 1 on top of old history.
    c.set("group.id", format!("truso.{name}.replay"))
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "error");
    let consumer: StreamConsumer<EndIsNotAnError> =
        c.create_with_context(EndIsNotAnError).map_err(kafka)?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, from)
        .map_err(kafka)?;
    consumer.assign(&tpl).map_err(kafka)?;

    loop {
        match consumer.recv().await {
            Ok(m) => fold(&mut acc, &m)?,
            Err(KafkaError::PartitionEOF(_)) => return Ok(acc),
            Err(e) => return Err(kafka(e)),
        }
    }
}

/// Whether `error` says the consumer group's coordinator is not ready yet,
/// which passes once the broker has set it up.
pub(crate) fn coordinator_not_ready(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::NotCoordinator
                | RDKafkaErrorCode::CoordinatorLoadInProgress
                | RDKafkaErrorCode::CoordinatorNotAvailable
        )
    )
}

/// Client context of a read-to-end consumer. Partition EOF is how such a read
/// ends, yet librdkafka also reports it as a client-level error, which the
/// default context logs at ERROR; this context drops it and reports every
/// other client error as the default context does.
struct EndIsNotAnError;

impl ClientContext for EndIsNotAnError {
    fn error(&self, error: KafkaError, reason: &str) {
        if !is_partition_eof(&error) {
            DefaultClientContext.error(error, reason);
        }
    }
}

impl ConsumerContext for EndIsNotAnError {}

/// Whether `error` is the end-of-partition signal, in either of the shapes
/// rdkafka reports it: as a consumer error, or as a client-level error.
fn is_partition_eof(error: &KafkaError) -> bool {
    matches!(
        error,
        KafkaError::PartitionEOF(_) | KafkaError::Global(RDKafkaErrorCode::PartitionEOF)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coordinator_not_ready_is_recognised_and_nothing_else_is() {
        for code in [
            RDKafkaErrorCode::NotCoordinator,
            RDKafkaErrorCode::CoordinatorLoadInProgress,
            RDKafkaErrorCode::CoordinatorNotAvailable,
        ] {
            assert!(coordinator_not_ready(&KafkaError::MetadataFetch(code)));
        }
        assert!(!coordinator_not_ready(&KafkaError::MetadataFetch(
            RDKafkaErrorCode::GroupAuthorizationFailed
        )));
        assert!(!coordinator_not_ready(&KafkaError::PartitionEOF(0)));
    }

    #[test]
    fn partition_eof_is_recognised_in_both_shapes_and_nothing_else_is() {
        assert!(is_partition_eof(&KafkaError::PartitionEOF(3)));
        assert!(is_partition_eof(&KafkaError::Global(
            RDKafkaErrorCode::PartitionEOF
        )));
        assert!(!is_partition_eof(&KafkaError::Global(
            RDKafkaErrorCode::BrokerTransportFailure
        )));
        assert!(!is_partition_eof(&KafkaError::MessageConsumption(
            RDKafkaErrorCode::AutoOffsetReset
        )));
    }
}
