//! Reading committed records of one partition to its end: journal replay, and
//! read-only views of the commands and outputs topics and of the consumer
//! group's committed offsets, for checking an agent type's history.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use rdkafka::client::{ClientContext, DefaultClientContext};
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, Offset, TopicPartitionList};
use truso_core::Envelope;
use truso_storage::{
    CommandRecord, DeadRecord, JournalChunk, OutputMessage, Page, StorageError, bad_cursor,
    check_agent_id, check_agent_type, check_page_bound, cursor_position, dead_cursor,
    parse_dead_cursor, partition_for,
};

use crate::closing::CloseOffThread;
use crate::config::KafkaConfig;
use crate::consumer::command_record;
use crate::dead::dead_record;
use crate::error::{blocking, kafka};
use crate::outputs::output_message;
use crate::topics::{TopicSet, topic_partitions};

/// Timeout of the committed-offsets request, retries included, and of the
/// request for a partition's first offset ([`open_at_start`]).
const OFFSETS_TIMEOUT: Duration = Duration::from_secs(30);
/// `fetch.wait.max.ms` of a read-to-end consumer: how long the broker holds a
/// fetch that finds no record. The end of a partition is reported only when
/// such a fetch returns, so the default of 500 ms is added to every read. The
/// price is that a consumer kept at the end of its partition (the one a
/// [`ChunkReader`] keeps between chunks, the one a snapshot scan keeps
/// between pages) fetches up to 100 times a second until it is dropped. Both
/// live no longer than the recovery, or the journal listing, that opened them.
const END_FETCH_WAIT_MS: &str = "10";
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
            journal_record,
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

    /// A page of the outputs of agent `agent_id`, as
    /// [`truso_storage::JournalRead::read_agent_outputs`] states it: walks
    /// the agent's outputs partition from the cursor's offset (from the
    /// first record still stored without one, or if retention has passed the
    /// cursor), reading at most `max_scan` records.
    pub async fn read_agent_outputs(
        cfg: &KafkaConfig,
        name: &str,
        agent_id: &str,
        cursor: Option<&str>,
        limit: usize,
        max_scan: usize,
    ) -> Result<Page<OutputMessage>, StorageError> {
        check_page_bound("limit", limit)?;
        check_page_bound("max_scan", max_scan)?;
        check_agent_type(name)?;
        check_agent_id(agent_id)?;
        let from = match cursor {
            None => 0,
            Some(cursor) => cursor_position(cursor.strip_prefix('o').ok_or_else(bad_cursor)?)?,
        };
        let topic = TopicSet::new(name).outputs;
        let partitions = set_up_partitions(cfg, &topic).await?;
        let partition = partition_for(agent_id, partitions);
        let consumer = end_consumer(cfg, name)?;
        let (consumer, mut at, stored) = assign_within(consumer, &topic, partition, from).await?;
        let mut items = Vec::new();
        let mut scanned = 0;
        // Whether the read stopped at one of its bounds, not at the end.
        let mut more = false;
        if stored {
            loop {
                if items.len() == limit || scanned == max_scan {
                    more = true;
                    break;
                }
                let Some(m) = next_or_end(&consumer).await? else {
                    break;
                };
                scanned += 1;
                // Other agents' records are skipped without decoding them.
                if m.key() == Some(agent_id.as_bytes()) {
                    items.push(output_message(&m)?);
                }
                at = m.offset() + 1;
            }
        }
        Ok(Page {
            items,
            next: format!("o{at}"),
            more,
        })
    }

    /// A page of the dead-letter records, as
    /// [`truso_storage::JournalRead::read_dead_page`] states it: reads the
    /// partitions of `truso.<name>.dead` from the cursor's offsets, at most
    /// `limit` records.
    pub async fn read_dead_page(
        cfg: &KafkaConfig,
        name: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Page<DeadRecord>, StorageError> {
        check_page_bound("limit", limit)?;
        check_agent_type(name)?;
        let topic = TopicSet::new(name).dead;
        let partitions = set_up_partitions(cfg, &topic).await?;
        let mut positions = parse_dead_cursor(cursor, partitions)?;
        let mut items = Vec::new();
        // One consumer for the call, assigned to each partition in turn.
        let mut consumer = end_consumer(cfg, name)?;
        for (partition, position) in (0..partitions).zip(&mut positions) {
            if items.len() == limit {
                break;
            }
            let (back, from, stored) =
                assign_within(consumer, &topic, partition, *position).await?;
            consumer = back;
            *position = from;
            while stored && items.len() < limit {
                let Some(m) = next_or_end_of(&consumer, partition).await? else {
                    break;
                };
                items.push(dead_record(&m)?);
                *position = m.offset() + 1;
            }
        }
        Ok(Page {
            more: items.len() == limit,
            next: dead_cursor(&positions),
            items,
        })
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

/// A record of the journal topic with its offset.
pub(crate) fn journal_record(m: &BorrowedMessage<'_>) -> Result<(i64, Envelope), StorageError> {
    let env = Envelope::decode_from(m.payload().unwrap_or_default()).map_err(|e| {
        StorageError::Fatal(format!("journal {}/{}: {e}", m.partition(), m.offset()))
    })?;
    Ok((m.offset(), env))
}

/// Reads journal partitions in chunks
/// ([`truso_storage::JournalRead::read_chunk`]).
///
/// Keeps the consumer of a partition between chunks, so that a read of many
/// chunks does not connect and fetch anew for each. A consumer is kept only
/// while its partition's end has not been reached; it is dropped at the end
/// and on an error, and one left by a read that was given up stays until the
/// partition is read again or the reader is dropped. All are closed off the
/// async threads.
pub(crate) struct ChunkReader {
    cfg: KafkaConfig,
    /// At most one consumer per (agent type, partition). A chunk being read
    /// has taken its consumer out, so no lock is held while reading.
    standing: Mutex<HashMap<(String, i32), Standing>>,
}

/// A consumer that has delivered every record below `at` and none from it on.
struct Standing {
    consumer: CloseOffThread<EndConsumer>,
    at: i64,
}

impl ChunkReader {
    /// Reads the journals of the cluster `cfg` reaches.
    pub(crate) fn new(cfg: KafkaConfig) -> ChunkReader {
        ChunkReader {
            cfg,
            standing: Mutex::new(HashMap::new()),
        }
    }

    /// At most `max` committed records of the journal partition from
    /// `from_offset`, as [`JournalReader::read_partition`] reads them.
    pub(crate) async fn read(
        &self,
        name: &str,
        partition: i32,
        from_offset: i64,
        max: usize,
    ) -> Result<JournalChunk, StorageError> {
        if max == 0 {
            return Err(StorageError::Config(
                "a journal chunk of at most 0 records".into(),
            ));
        }
        let topic = TopicSet::new(name).journal;
        let key = (name.to_owned(), partition);
        let open = |at: i64| open_at(&self.cfg, name, &topic, partition, Offset::Offset(at));
        // Consumers are dropped outside the lock, which is held for the map only.
        let kept = self.lock().remove(&key);
        let kept = kept.filter(|standing| standing.at == from_offset);
        // Whether the consumer was opened by an earlier call.
        let mut continued = kept.is_some();
        let mut consumer = match kept {
            Some(standing) => standing.consumer,
            None => open(from_offset)?,
        };
        let mut records = Vec::new();
        let mut at = from_offset;
        while records.len() < max {
            match next_or_end(&consumer).await? {
                Some(m) => {
                    records.push(journal_record(&m)?);
                    at = m.offset() + 1;
                }
                // An end this consumer reached before this call: records may
                // have been committed since. Only a consumer opened by this
                // call tells the end as of now.
                None if continued => {
                    consumer = open(at)?;
                    continued = false;
                }
                None => {
                    return Ok(JournalChunk {
                        records,
                        next: None,
                    });
                }
            }
        }
        let replaced = self.lock().insert(key, Standing { consumer, at });
        drop(replaced);
        Ok(JournalChunk {
            records,
            next: Some(at),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(String, i32), Standing>> {
        self.standing.lock().unwrap_or_else(PoisonError::into_inner)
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
    let consumer = match from {
        Offset::Beginning => open_at_start(cfg, name, topic, partition).await?,
        from => open_at(cfg, name, topic, partition, from)?,
    };
    while let Some(m) = next_or_end(&consumer).await? {
        fold(&mut acc, &m)?;
    }
    Ok(acc)
}

/// The partition count of `topic`; [`StorageError::Config`] if it does not
/// exist.
async fn set_up_partitions(cfg: &KafkaConfig, topic: &str) -> Result<i32, StorageError> {
    topic_partitions(cfg, topic)
        .await?
        .ok_or_else(|| StorageError::Config(format!("topic {topic} does not exist")))
}

/// Where a read of `topic` partition `partition` from offset `from` starts:
/// `from`, or the log's start if that is past it (retention deleted
/// records). Assigns `consumer` there, in place of what it was assigned,
/// unless nothing is stored from there on. Returns the consumer, that offset
/// and whether it was assigned.
async fn assign_within(
    consumer: CloseOffThread<EndConsumer>,
    topic: &str,
    partition: i32,
    from: i64,
) -> Result<(CloseOffThread<EndConsumer>, i64, bool), StorageError> {
    let asked = topic.to_owned();
    let (consumer, start, end) = blocking(move || {
        let (start, end) = consumer
            .fetch_watermarks(&asked, partition, OFFSETS_TIMEOUT)
            .map_err(kafka)?;
        Ok((consumer, start, end))
    })
    .await?;
    let from = from.max(start);
    let stored = from < end;
    if stored {
        assign(&consumer, topic, partition, Offset::Offset(from))?;
    }
    Ok((consumer, from, stored))
}

/// As [`next_or_end`], for a consumer assigned to `partition` after another:
/// whatever it still reports of an earlier one is passed over.
async fn next_or_end_of(
    consumer: &EndConsumer,
    partition: i32,
) -> Result<Option<BorrowedMessage<'_>>, StorageError> {
    loop {
        match consumer.recv().await {
            Ok(m) if m.partition() == partition => return Ok(Some(m)),
            Err(KafkaError::PartitionEOF(p)) if p == partition => return Ok(None),
            Ok(_) | Err(KafkaError::PartitionEOF(_)) => {}
            Err(e) => return Err(kafka(e)),
        }
    }
}

/// A consumer that reports the end of its partition ([`next_or_end`]).
pub(crate) type EndConsumer = StreamConsumer<EndIsNotAnError>;

/// A consumer of the committed records of `topic` partition `partition` from
/// `from`. It joins no group. An offset that is not in the partition's log
/// fails the first [`next_or_end`], not this call.
///
/// Give a numeric offset: librdkafka resolves [`Offset::Beginning`] only
/// about half a second after the assignment ([`open_at_start`] asks for it
/// first instead).
pub(crate) fn open_at(
    cfg: &KafkaConfig,
    name: &str,
    topic: &str,
    partition: i32,
    from: Offset,
) -> Result<CloseOffThread<EndConsumer>, StorageError> {
    let consumer = end_consumer(cfg, name)?;
    assign(&consumer, topic, partition, from)?;
    Ok(consumer)
}

/// As [`open_at`], from the first offset of the partition's log: asks the
/// broker for it, then reads from that offset. If the log's start moves past
/// it before the first fetch (records deleted meanwhile), the first
/// [`next_or_end`] fails, as for any offset that is not in the log.
///
/// If the broker does not answer the question (the partition's leader is
/// moving, for one), the consumer starts at [`Offset::Beginning`] instead:
/// slower, but librdkafka then retries until it has a leader, and an error
/// that does not pass is reported by the first [`next_or_end`].
pub(crate) async fn open_at_start(
    cfg: &KafkaConfig,
    name: &str,
    topic: &str,
    partition: i32,
) -> Result<CloseOffThread<EndConsumer>, StorageError> {
    let consumer = end_consumer(cfg, name)?;
    let asked = topic.to_owned();
    let (consumer, start) = blocking(move || {
        let start = match consumer.fetch_watermarks(&asked, partition, OFFSETS_TIMEOUT) {
            Ok((start, _)) => Offset::Offset(start),
            Err(_) => Offset::Beginning,
        };
        Ok((consumer, start))
    })
    .await?;
    assign(&consumer, topic, partition, start)?;
    Ok(consumer)
}

/// A read-to-end consumer of agent type `name`, not yet assigned.
fn end_consumer(
    cfg: &KafkaConfig,
    name: &str,
) -> Result<CloseOffThread<EndConsumer>, StorageError> {
    let mut c = cfg.client_config();
    // librdkafka needs a group id to assign partitions; this one never joins
    // a group and never commits offsets.
    // `auto.offset.reset=error`: if the offset is outside the log (for
    // example below the log start of a truncated journal), the read fails
    // instead of jumping to the end and returning nothing, which would let an
    // agent restart at seq 1 on top of old history.
    c.set("group.id", format!("truso.{name}.replay"))
        .set("isolation.level", "read_committed")
        .set("enable.partition.eof", "true")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "error")
        .set("fetch.wait.max.ms", END_FETCH_WAIT_MS);
    let consumer = c.create_with_context(EndIsNotAnError).map_err(kafka)?;
    Ok(CloseOffThread::new(consumer))
}

/// Starts `consumer` at `from` of `topic` partition `partition`.
fn assign(
    consumer: &EndConsumer,
    topic: &str,
    partition: i32,
    from: Offset,
) -> Result<(), StorageError> {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, from)
        .map_err(kafka)?;
    consumer.assign(&tpl).map_err(kafka)
}

/// The next committed record of a consumer of [`open_at`], or `None` at the
/// partition's end: the last stable offset, as of when the consumer last
/// fetched. The end is reported once; a further call waits until records
/// are committed. Cancelling the future loses no record.
pub(crate) async fn next_or_end(
    consumer: &EndConsumer,
) -> Result<Option<BorrowedMessage<'_>>, StorageError> {
    match consumer.recv().await {
        Ok(m) => Ok(Some(m)),
        Err(KafkaError::PartitionEOF(_)) => Ok(None),
        Err(e) => Err(kafka(e)),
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
pub(crate) struct EndIsNotAnError;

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
    use std::sync::Arc;

    use truso_storage::{ConsumerEvent, Storage};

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

    /// The context, one per consumer, and the position of the consumer
    /// `reader` keeps, if any.
    fn standing(reader: &ChunkReader) -> Option<(Arc<EndIsNotAnError>, i64)> {
        let standing = reader.lock();
        assert!(standing.len() <= 1);
        standing
            .values()
            .next()
            .map(|s| (Arc::clone(s.consumer.context()), s.at))
    }

    /// Chunks read one after another share one consumer; another offset
    /// replaces it, and the end and an error drop it.
    #[tokio::test]
    async fn consecutive_chunks_share_a_consumer() {
        let kafka = truso_testkit::KafkaFixture::start().await;
        let cfg = KafkaConfig {
            bootstrap_servers: kafka.config().bootstrap_servers,
            overrides: Vec::new(),
        };
        let name = kafka.unique_name("chunks");
        let storage = crate::KafkaStorage::new(cfg.clone());
        storage.ensure(&name, 1).await.unwrap();
        let source = storage.commands(&name).await.unwrap();
        let assigned = source.next().await.unwrap();
        assert_eq!(assigned, ConsumerEvent::Assigned(vec![0]));
        let writer = source.open_partition(0).await.unwrap();
        writer.begin().unwrap();
        for seq in 0..10 {
            let env = Envelope {
                seq,
                ..Default::default()
            };
            writer.append_journal(&env).unwrap();
        }
        let offsets = writer.commit(0).await.unwrap().journal_offsets;

        let reader = ChunkReader::new(cfg);
        assert!(standing(&reader).is_none());
        let chunk = reader.read(&name, 0, offsets[0], 2).await.unwrap();
        assert_eq!(chunk.next, Some(offsets[2]));
        let (first, at) = standing(&reader).expect("kept after a full chunk");
        assert_eq!(at, offsets[2]);
        for i in [2, 4] {
            reader.read(&name, 0, offsets[i], 2).await.unwrap();
            let (kept, at) = standing(&reader).expect("kept after a full chunk");
            assert!(Arc::ptr_eq(&kept, &first), "another consumer");
            assert_eq!(at, offsets[i + 2]);
        }

        let chunk = reader.read(&name, 0, offsets[1], 2).await.unwrap();
        assert_eq!(chunk.records[0].0, offsets[1]);
        assert_eq!(standing(&reader).unwrap().1, offsets[3]);

        let chunk = reader.read(&name, 0, offsets[3], 100).await.unwrap();
        assert_eq!((chunk.records.len(), chunk.next), (7, None));
        assert!(standing(&reader).is_none(), "kept after the end");

        reader.read(&name, 0, offsets[0], 2).await.unwrap();
        let res = reader.read(&name, 0, 1_000_000, 2).await;
        assert!(res.is_err(), "{res:?}");
        assert!(standing(&reader).is_none(), "kept after an error");
    }

    /// A journal listing reads with a reader of its own and drops it when it
    /// ends: the consumer kept between chunks goes with it, closed on another
    /// thread than the one that drops the reader.
    #[tokio::test]
    async fn journal_listing_leaves_no_standing_consumer() {
        let kafka = truso_testkit::KafkaFixture::start().await;
        let cfg = KafkaConfig {
            bootstrap_servers: kafka.config().bootstrap_servers,
            overrides: Vec::new(),
        };
        let name = kafka.unique_name("listing");
        let storage = crate::KafkaStorage::new(cfg.clone());
        storage.ensure(&name, 1).await.unwrap();
        let source = storage.commands(&name).await.unwrap();
        let assigned = source.next().await.unwrap();
        assert_eq!(assigned, ConsumerEvent::Assigned(vec![0]));
        let writer = source.open_partition(0).await.unwrap();
        writer.begin().unwrap();
        for seq in 0..4 {
            let env = Envelope {
                seq,
                ..Default::default()
            };
            writer.append_journal(&env).unwrap();
        }
        writer.commit(0).await.unwrap();

        let reader = ChunkReader::new(cfg);
        reader.read(&name, 0, 0, 2).await.unwrap();
        let (kept, _) = standing(&reader).expect("kept after a full chunk");
        let kept = {
            let weak = Arc::downgrade(&kept);
            drop(kept);
            weak
        };
        drop(reader);
        // This test has one async thread: had it closed the consumer, the
        // consumer would be gone by now.
        assert!(kept.upgrade().is_some(), "closed on the async thread");
        let gone = async {
            while kept.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let gone = tokio::time::timeout(Duration::from_secs(30), gone).await;
        assert!(gone.is_ok(), "the consumer is still there");
    }

    /// A page reads at most `max_scan` records: among only other agents'
    /// outputs it comes back empty, with more to read and a cursor past what
    /// it read.
    #[tokio::test]
    async fn an_agent_outputs_page_stops_at_max_scan() {
        let kafka = truso_testkit::KafkaFixture::start().await;
        let cfg = KafkaConfig {
            bootstrap_servers: kafka.config().bootstrap_servers,
            overrides: Vec::new(),
        };
        let name = kafka.unique_name("scan");
        let storage = crate::KafkaStorage::new(cfg.clone());
        storage.ensure(&name, 1).await.unwrap();
        let source = storage.commands(&name).await.unwrap();
        let assigned = source.next().await.unwrap();
        assert_eq!(assigned, ConsumerEvent::Assigned(vec![0]));
        let writer = source.open_partition(0).await.unwrap();
        writer.begin().unwrap();
        for seq in 0..6 {
            let out = truso_core::OutputRecord {
                seq,
                payload: Vec::new(),
                codec: "json".into(),
            };
            writer.append_output("other", &out).unwrap();
        }
        writer.commit(0).await.unwrap();

        let page = JournalReader::read_agent_outputs(&cfg, &name, "asked", None, 10, 4)
            .await
            .unwrap();
        assert!(page.items.is_empty() && page.more, "{page:?}");
        assert_eq!(page.next, "o4");
        let page = JournalReader::read_agent_outputs(&cfg, &name, "asked", Some(&page.next), 10, 4)
            .await
            .unwrap();
        assert!(page.items.is_empty() && !page.more, "{page:?}");
    }
}
