//! Integration tests for the Kafka journal against a real Apache Kafka broker.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rdkafka::ClientConfig;
use rdkafka::admin::{
    AdminClient, AdminOptions, ConfigSource, NewTopic, ResourceSpecifier, TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Offset, TopicPartitionList};
use tokio::sync::OnceCell;
use tokio::time::timeout;
use truso_core::{Envelope, Kind, OutputRecord};
use truso_kafka::{
    CommandConsumer, CommandProducer, JournalReader, KafkaConfig, OutputTail, TopicSet, TxnWriter,
    ensure_topics, partition_count,
};
use truso_storage::{
    CommandRecord, ConsumerEvent, DeadReason, DeadRecord, StorageError, headers, partition_for,
};
use truso_testkit::KafkaFixture;

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();

async fn kafka() -> &'static KafkaFixture {
    KAFKA.get_or_init(KafkaFixture::start).await
}

const WAIT: Duration = Duration::from_secs(30);

fn env(seq: u64) -> Envelope {
    Envelope {
        schema_version: 1,
        agent_id: "agent-1".into(),
        seq,
        kind: Kind::Event as i32,
        payload: format!("{{\"n\":{seq}}}").into_bytes(),
        payload_codec: "json".into(),
        ..Default::default()
    }
}

/// Waits for the next command, skipping rebalance notifications.
async fn next_command(consumer: &CommandConsumer) -> CommandRecord {
    timeout(WAIT, async {
        loop {
            if let ConsumerEvent::Command(c) = consumer.next().await.unwrap() {
                return c;
            }
        }
    })
    .await
    .expect("no command within timeout")
}

/// Waits until the consumer has joined the group and owns partitions.
async fn wait_assigned(consumer: &CommandConsumer) {
    timeout(WAIT, async {
        loop {
            match consumer.next().await.unwrap() {
                ConsumerEvent::Assigned(p) if !p.is_empty() => return,
                ConsumerEvent::Command(c) => panic!("unexpected command before assignment: {c:?}"),
                _ => {}
            }
        }
    })
    .await
    .expect("no assignment within timeout")
}

fn admin(cfg: &KafkaConfig) -> AdminClient<DefaultClientContext> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap_servers)
        .create()
        .unwrap()
}

/// Lets the producer send its batch (librdkafka lingers a few ms), so a later
/// abort or fence acts on records written to the log, not on local ones it purges.
async fn settle() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

/// High watermark of a partition: counts data records and transaction markers.
fn high_watermark(cfg: &KafkaConfig, topic: &str, partition: i32) -> i64 {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap_servers)
        .set("group.id", "journal-tests-watermarks")
        .create()
        .unwrap();
    c.fetch_watermarks(topic, partition, Duration::from_secs(10))
        .unwrap()
        .1
}

/// Group metadata from a consumer of the agent type's group, as the runtime would hold.
async fn group_of(cfg: &KafkaConfig, name: &str) -> (CommandConsumer, truso_kafka::GroupMetadata) {
    let consumer = CommandConsumer::new(cfg, name).unwrap();
    wait_assigned(&consumer).await;
    let group = consumer.group_metadata().unwrap();
    (consumer, group)
}

#[tokio::test]
async fn ensure_topics_creates_six_co_partitioned_topics() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("create"));
    let topics = ensure_topics(&cfg, &name, 4).await.unwrap();
    let expected = TopicSet::new(&name);
    assert_eq!(topics.commands, format!("truso.{name}.commands"));
    assert_eq!(topics.journal, format!("truso.{name}.journal"));
    assert_eq!(topics.snapshots, format!("truso.{name}.snapshots"));
    assert_eq!(topics.outputs, format!("truso.{name}.outputs"));
    assert_eq!(topics.timers, format!("truso.{name}.timers"));
    assert_eq!(topics.dead, format!("truso.{name}.dead"));
    assert_eq!(topics, expected);

    let admin = admin(&cfg);
    let all = [
        &topics.commands,
        &topics.journal,
        &topics.snapshots,
        &topics.outputs,
        &topics.timers,
        &topics.dead,
    ];
    let metadata = admin
        .inner()
        .fetch_metadata(None, Duration::from_secs(10))
        .unwrap();
    for t in all {
        let m = metadata
            .topics()
            .iter()
            .find(|m| m.name() == t.as_str())
            .unwrap_or_else(|| panic!("topic {t} missing"));
        assert_eq!(m.partitions().len(), 4, "partitions of {t}");
    }

    let specs: Vec<_> = all.iter().map(|t| ResourceSpecifier::Topic(t)).collect();
    let configs = admin
        .describe_configs(&specs, &AdminOptions::new())
        .await
        .unwrap();
    let value = |i: usize, key: &str| -> String {
        let res = configs[i].as_ref().unwrap();
        res.get(key).and_then(|e| e.value.clone()).unwrap()
    };
    assert_eq!(value(0, "message.timestamp.type"), "LogAppendTime");
    assert_eq!(value(1, "retention.ms"), "-1");
    assert_eq!(value(1, "retention.bytes"), "-1");
    assert_eq!(value(1, "cleanup.policy"), "delete");
    // Set on the topic itself, not inherited from broker defaults.
    let journal = configs[1].as_ref().unwrap();
    for key in ["retention.ms", "retention.bytes", "cleanup.policy"] {
        let source = &journal.get(key).unwrap().source;
        assert_eq!(source, &ConfigSource::DynamicTopic, "source of {key}");
    }
    assert_eq!(value(0, "cleanup.policy"), "delete");
    assert_eq!(value(2, "cleanup.policy"), "compact");
    assert_eq!(value(3, "cleanup.policy"), "delete");
    assert_eq!(value(4, "cleanup.policy"), "compact");
    assert_eq!(value(5, "cleanup.policy"), "delete");
    assert_eq!(value(5, "retention.ms"), "-1");
    assert_eq!(value(5, "retention.bytes"), "-1");
}

#[tokio::test]
async fn ensure_topics_is_idempotent() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("idem"));
    ensure_topics(&cfg, &name, 4).await.unwrap();
    ensure_topics(&cfg, &name, 4).await.unwrap();
}

#[tokio::test]
async fn existing_topic_with_wrong_partition_count_is_rejected() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("mismatch"));
    ensure_topics(&cfg, &name, 4).await.unwrap();
    let err = ensure_topics(&cfg, &name, 8).await.unwrap_err();
    match err {
        StorageError::LayoutMismatch {
            topic,
            setting,
            expected,
            found,
        } => {
            assert_eq!(topic, TopicSet::new(&name).commands);
            assert_eq!(setting, "partitions");
            assert_eq!((expected.as_str(), found.as_str()), ("8", "4"));
        }
        other => panic!("{other:?}"),
    }
}

/// Creates `topic` with `partitions` partitions and the given configuration.
async fn create_topic(cfg: &KafkaConfig, topic: &str, partitions: i32, config: &[(&str, &str)]) {
    let new = config.iter().fold(
        NewTopic::new(topic, partitions, TopicReplication::Fixed(1)),
        |t, (k, v)| t.set(k, v),
    );
    let res = admin(cfg)
        .create_topics(&[new], &AdminOptions::new())
        .await
        .unwrap();
    res[0].as_ref().unwrap();
}

#[tokio::test]
async fn existing_journal_topic_with_compaction_is_rejected() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("compacted"));
    let journal = TopicSet::new(&name).journal;
    create_topic(&cfg, &journal, 4, &[("cleanup.policy", "compact")]).await;
    let err = ensure_topics(&cfg, &name, 4).await.unwrap_err();
    match err {
        StorageError::LayoutMismatch {
            topic,
            setting,
            expected,
            found,
        } => {
            assert_eq!(topic, journal);
            assert_eq!(setting, "cleanup.policy");
            assert_eq!((expected.as_str(), found.as_str()), ("delete", "compact"));
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn existing_journal_topic_with_finite_retention_is_rejected() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("retention"));
    let journal = TopicSet::new(&name).journal;
    create_topic(
        &cfg,
        &journal,
        4,
        &[("cleanup.policy", "delete"), ("retention.bytes", "-1")],
    )
    .await;
    let err = ensure_topics(&cfg, &name, 4).await.unwrap_err();
    assert!(
        matches!(&err, StorageError::LayoutMismatch { topic, setting, expected, .. }
            if *topic == journal && setting == "retention.ms" && expected == "-1"),
        "{err:?}"
    );
}

#[tokio::test]
async fn existing_topics_created_as_ensure_topics_would_are_accepted() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("precreated"));
    let journal = TopicSet::new(&name).journal;
    create_topic(
        &cfg,
        &journal,
        2,
        &[
            ("cleanup.policy", "delete"),
            ("retention.ms", "-1"),
            ("retention.bytes", "-1"),
            ("max.message.bytes", "2000"),
        ],
    )
    .await;
    ensure_topics(&cfg, &name, 2).await.unwrap();
}

#[tokio::test]
async fn committed_records_are_readable_in_order() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("ordered"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;

    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let mut reported = Vec::new();
    for seqs in [1..=3, 4..=5] {
        w.begin().unwrap();
        for seq in seqs {
            w.append_journal(&env(seq)).unwrap();
        }
        reported.extend(w.commit(0, &group).await.unwrap().journal_offsets);
    }

    let records = JournalReader::read_partition(&cfg, &name, 0, 0)
        .await
        .unwrap();
    let seqs: Vec<u64> = records.iter().map(|(_, e)| e.seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    assert!(records.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(records[0].1, env(1));
    // The commit reports where each journal record was written. The exact
    // layout is broker-specific (Redpanda writes one more record before each
    // transaction), so only relations are asserted.
    let offsets: Vec<i64> = records.iter().map(|(o, _)| *o).collect();
    assert_eq!(reported, offsets);
    assert!(offsets[0] >= 0);
    // Strictly increasing, and the first transaction's commit marker leaves a
    // gap of at least one offset before the second transaction's records.
    assert!(offsets.windows(2).all(|w| w[0] < w[1]), "{offsets:?}");
    assert!(offsets[3] - offsets[2] >= 2, "no marker gap in {offsets:?}");
    // The end is past the last record (and its commit marker).
    let (start, end) = JournalReader::offsets(&cfg, &name, 0).await.unwrap();
    assert_eq!(start, 0);
    assert!(
        end > offsets[4],
        "end {end} not past last record {offsets:?}"
    );
}

#[tokio::test]
async fn replay_of_a_truncated_journal_is_an_error() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("truncated"));
    let topics = ensure_topics(&cfg, &name, 1).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;

    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    w.begin().unwrap();
    for seq in 1..=3 {
        w.append_journal(&env(seq)).unwrap();
    }
    w.commit(0, &group).await.unwrap();
    let records = JournalReader::read_partition(&cfg, &name, 0, 0)
        .await
        .unwrap();
    let last = records.last().unwrap().0;

    // Delete the first two records: the log now starts at offset 2.
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topics.journal, 0, Offset::Offset(2))
        .unwrap();
    let deleted = admin(&cfg)
        .delete_records(&tpl, &AdminOptions::new())
        .await
        .unwrap();
    let elem = deleted.find_partition(&topics.journal, 0).unwrap();
    elem.error().unwrap();
    assert_eq!(elem.offset(), Offset::Offset(2), "log start after deletion");
    // The log starts where it was cut and ends past the last record (and its
    // commit marker).
    let (start, end) = JournalReader::offsets(&cfg, &name, 0).await.unwrap();
    assert_eq!(start, 2);
    assert!(end > last, "end {end} not past last record {last}");

    let result = timeout(WAIT, JournalReader::read_partition(&cfg, &name, 0, 0))
        .await
        .expect("replay of a truncated journal must end, not hang");
    assert!(
        matches!(result, Err(StorageError::Fatal(_))),
        "replay from offset 0 below the log start must fail, got {result:?}"
    );
}

#[tokio::test]
async fn aborted_records_are_invisible() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("aborted"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;

    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_journal(&env(2)).unwrap();
    settle().await;
    w.abort().await.unwrap();
    w.begin().unwrap();
    w.append_journal(&env(3)).unwrap();
    w.commit(0, &group).await.unwrap();

    let records = JournalReader::read_partition(&cfg, &name, 0, 0)
        .await
        .unwrap();
    let seqs: Vec<u64> = records.iter().map(|(_, e)| e.seq).collect();
    assert_eq!(seqs, vec![3]);
    // Two aborted records and the abort marker precede the committed record:
    // they were in the log and filtered by the reader, not dropped before
    // sending. (Redpanda adds one more record per transaction, so a lower
    // bound.)
    assert!(records[0].0 >= 3, "committed record at {}", records[0].0);
}

#[tokio::test]
async fn second_writer_fences_the_first() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("fence"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;

    let a = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    a.begin().unwrap();
    a.append_journal(&env(1)).unwrap();
    settle().await;
    let _b = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let res = a.commit(1, &group).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");
    assert!(
        JournalReader::read_partition(&cfg, &name, 0, 0)
            .await
            .unwrap()
            .is_empty()
    );
    // A's record reached the log and was aborted (marker after it): at least
    // the record and the marker.
    let journal = TopicSet::new(&name).journal;
    assert!(high_watermark(&cfg, &journal, 0) >= 2);
}

#[tokio::test]
async fn fenced_writer_reports_fenced_on_every_operation() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("fence-all"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;
    let out = OutputRecord {
        seq: 2,
        payload: b"{}".to_vec(),
        codec: "json".into(),
    };

    let a = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    a.begin().unwrap();
    a.append_journal(&env(1)).unwrap();
    settle().await;
    let _b = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let res = a.commit(1, &group).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "commit: {res:?}");

    // The client now holds a fatal fencing error: every later call must say Fenced.
    let res = a.append_journal(&env(2));
    assert!(
        matches!(res, Err(StorageError::Fenced)),
        "append_journal: {res:?}"
    );
    let res = a.append_output("agent-1", &out);
    assert!(
        matches!(res, Err(StorageError::Fenced)),
        "append_output: {res:?}"
    );
    let res = a.begin();
    assert!(matches!(res, Err(StorageError::Fenced)), "begin: {res:?}");
    let res = a.abort().await;
    assert!(matches!(res, Err(StorageError::Fenced)), "abort: {res:?}");
    let res = a.commit(1, &group).await;
    assert!(
        matches!(res, Err(StorageError::Fenced)),
        "commit again: {res:?}"
    );
}

#[tokio::test]
async fn offset_commits_with_the_transaction() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("offsets"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();

    // Committed transaction: the offset moves past the command.
    assert_eq!(producer.send("a", b"{}", &[]).await.unwrap(), (0, 0));
    let c1 = CommandConsumer::new(&cfg, &name).unwrap();
    let first = next_command(&c1).await;
    assert_eq!(first.offset, 0);
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.commit(first.offset + 1, &c1.group_metadata().unwrap())
        .await
        .unwrap();
    drop(c1);

    assert_eq!(producer.send("a", b"{}", &[]).await.unwrap(), (0, 1));
    let c2 = CommandConsumer::new(&cfg, &name).unwrap();
    let second = next_command(&c2).await;
    assert_eq!(second.offset, 1, "command 0 was redelivered");

    // Aborted transaction: the offset does not move, the command comes back.
    w.begin().unwrap();
    w.append_journal(&env(2)).unwrap();
    w.abort().await.unwrap();
    drop(c2);

    let c3 = CommandConsumer::new(&cfg, &name).unwrap();
    assert_eq!(next_command(&c3).await.offset, 1);
}

/// A one-command transaction (journal record, output, offset) commits
/// without waiting out rdkafka's flush poll, which sleeps in 100 ms steps
/// while a record is in flight. Measured against a local broker: ~5-15 ms
/// with the deliveries awaited first, ~110 ms without.
#[tokio::test]
async fn commit_does_not_wait_out_the_flush_poll() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("commit-latency"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let mut took = Vec::new();
    for n in 1..=20 {
        let started = std::time::Instant::now();
        w.begin().unwrap();
        w.append_journal(&env(n)).unwrap();
        let out = OutputRecord {
            seq: n,
            payload: b"{}".to_vec(),
            codec: "json".into(),
        };
        w.append_output("agent-1", &out).unwrap();
        w.commit(n as i64, &group).await.unwrap();
        took.push(started.elapsed());
    }
    took.sort();
    let median = took[took.len() / 2];
    assert!(median < Duration::from_millis(50), "{took:?}");
}

#[tokio::test]
async fn command_headers_round_trip_with_defaults() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("headers"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    producer.send("acct-1", b"{\"x\":1}", &[]).await.unwrap();
    producer
        .send(
            "acct-1",
            b"hello",
            &[
                ("truso-kind", "llm_result"),
                ("truso-codec", "text"),
                ("truso-call-id", "call-7"),
                ("truso-command-id", "cmd-9"),
                ("truso-reason", "why"),
            ],
        )
        .await
        .unwrap();

    let consumer = CommandConsumer::new(&cfg, &name).unwrap();
    let plain = next_command(&consumer).await;
    assert_eq!(plain.agent_id, "acct-1");
    assert_eq!(plain.payload, b"{\"x\":1}");
    assert_eq!(plain.kind, "command");
    assert_eq!(plain.codec, "json");
    assert_eq!(plain.call_id, None);
    assert_eq!(plain.command_id, None);
    assert_eq!(plain.reason, None);
    assert_eq!((plain.partition, plain.offset), (0, 0));

    let full = next_command(&consumer).await;
    assert_eq!(full.payload, b"hello");
    assert_eq!(full.kind, "llm_result");
    assert_eq!(full.codec, "text");
    assert_eq!(full.call_id.as_deref(), Some("call-7"));
    assert_eq!(full.command_id.as_deref(), Some("cmd-9"));
    assert_eq!(full.reason.as_deref(), Some("why"));
}

#[tokio::test]
async fn command_timestamp_is_broker_assigned() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("ts"));
    let topics = ensure_topics(&cfg, &name, 1).await.unwrap();
    let raw: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap_servers)
        .create()
        .unwrap();
    raw.send(
        FutureRecord::to(&topics.commands)
            .key("a")
            .payload("{}")
            .timestamp(1),
        Duration::from_secs(10),
    )
    .await
    .unwrap();

    let consumer = CommandConsumer::new(&cfg, &name).unwrap();
    let rec = next_command(&consumer).await;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    assert!(
        (now_ms - rec.timestamp_ms).abs() < 60_000,
        "timestamp {} is not broker time near {now_ms}",
        rec.timestamp_ms
    );
}

/// Reference: Java client's `Utils.murmur2`.
fn reference_murmur2(data: &[u8]) -> i32 {
    let seed: u32 = 0x9747_b28c;
    let m: u32 = 0x5bd1_e995;
    let r = 24;
    let len = data.len();
    let mut h: u32 = seed ^ (len as u32);
    let (blocks, tail) = data.as_chunks::<4>();
    for c in blocks {
        let mut k = u32::from_le_bytes(*c);
        k = k.wrapping_mul(m);
        k ^= k >> r;
        k = k.wrapping_mul(m);
        h = h.wrapping_mul(m);
        h ^= k;
    }
    match tail.len() {
        3 => {
            h ^= u32::from(tail[2]) << 16;
            h ^= u32::from(tail[1]) << 8;
            h ^= u32::from(tail[0]);
            h = h.wrapping_mul(m);
        }
        2 => {
            h ^= u32::from(tail[1]) << 8;
            h ^= u32::from(tail[0]);
            h = h.wrapping_mul(m);
        }
        1 => {
            h ^= u32::from(tail[0]);
            h = h.wrapping_mul(m);
        }
        _ => {}
    }
    h ^= h >> 13;
    h = h.wrapping_mul(m);
    h ^= h >> 15;
    h as i32
}

#[tokio::test]
async fn key_partition_matches_java_murmur2() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("murmur"));
    ensure_topics(&cfg, &name, 12).await.unwrap();
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    for key in ["acct-1", "acct-2", "chargeback-42"] {
        let expected = (reference_murmur2(key.as_bytes()) & 0x7fff_ffff) % 12;
        let (partition, _) = producer.send(key, b"{}", &[]).await.unwrap();
        assert_eq!(partition, expected, "broker placement of {key}");
        assert_eq!(partition_for(key, 12), expected, "partition_for({key})");
    }
}

#[tokio::test]
async fn send_to_partition_ignores_the_key_hash() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("explicit"));
    ensure_topics(&cfg, &name, 4).await.unwrap();
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    let other = (partition_for("acct-1", 4) + 1) % 4;
    let (partition, _) = producer
        .send_to_partition(
            other,
            "acct-1",
            b"{}",
            &[(truso_storage::headers::KIND, "x")],
        )
        .await
        .unwrap();
    assert_eq!(partition, other);
    let records = JournalReader::read_commands(&cfg, &name, other)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    let rec = records[0].as_ref().unwrap();
    assert_eq!(rec.agent_id, "acct-1");
    assert_eq!(rec.kind, "x");
}

/// Waits for the next record the consumer yields as dead, skipping rebalance notifications.
async fn next_dead(consumer: &CommandConsumer) -> DeadRecord {
    timeout(WAIT, async {
        loop {
            match consumer.next().await.unwrap() {
                ConsumerEvent::Dead(d) => return d,
                ConsumerEvent::Command(c) => panic!("expected a dead record, got {c:?}"),
                _ => {}
            }
        }
    })
    .await
    .expect("no dead record within timeout")
}

#[tokio::test]
async fn undecodable_commands_are_yielded_as_dead() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("undecodable"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    let bad_utf8: &[u8] = &[0xff, 0xfe];
    producer
        .send_raw(0, None, b"no key", &[("x-other", bad_utf8)])
        .await
        .unwrap();
    producer
        .send_raw(0, Some(bad_utf8), b"bad key", &[])
        .await
        .unwrap();
    producer
        .send_raw(
            0,
            Some(b"a"),
            b"bad header",
            &[(headers::COMMAND_ID, bad_utf8)],
        )
        .await
        .unwrap();
    // A non-UTF-8 value of a header the runtime does not read is no reason.
    producer
        .send_raw(0, Some(b"a"), b"fine", &[("x-other", bad_utf8)])
        .await
        .unwrap();

    let consumer = CommandConsumer::new(&cfg, &name).unwrap();
    let no_key = next_dead(&consumer).await;
    assert_eq!(
        no_key,
        DeadRecord {
            partition: 0,
            offset: 0,
            key: None,
            payload: b"no key".to_vec(),
            headers: vec![("x-other".into(), bad_utf8.to_vec())],
            reason: DeadReason::NoKey,
            truncated: None,
        }
    );
    let bad_key = next_dead(&consumer).await;
    assert_eq!(bad_key.reason, DeadReason::BadKey);
    assert_eq!(bad_key.key.as_deref(), Some(bad_utf8));
    assert_eq!(bad_key.offset, 1);
    let bad_header = next_dead(&consumer).await;
    assert_eq!(bad_header.reason, DeadReason::BadHeader);
    assert_eq!(bad_header.key.as_deref(), Some(&b"a"[..]));
    let fine = next_command(&consumer).await;
    assert_eq!((fine.offset, fine.payload.as_slice()), (3, &b"fine"[..]));
    assert_eq!(fine.headers, [("x-other".to_owned(), bad_utf8.to_vec())]);

    let read = JournalReader::read_commands(&cfg, &name, 0).await.unwrap();
    let reasons: Vec<_> = read
        .iter()
        .map(|r| r.as_ref().err().map(|d| d.reason))
        .collect();
    assert_eq!(
        reasons,
        [
            Some(DeadReason::NoKey),
            Some(DeadReason::BadKey),
            Some(DeadReason::BadHeader),
            None
        ]
    );
}

#[tokio::test]
async fn dead_record_commits_with_the_offset_and_reads_back() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("dead"));
    ensure_topics(&cfg, &name, 2).await.unwrap();
    let producer = CommandProducer::new(&cfg, &name).unwrap();
    producer
        .send_raw(1, None, b"payload", &[(headers::KIND, b"command")])
        .await
        .unwrap();
    let consumer = CommandConsumer::new(&cfg, &name).unwrap();
    let dead = next_dead(&consumer).await;
    let group = consumer.group_metadata().unwrap();
    let w = TxnWriter::new(&cfg, &name, 1).await.unwrap();

    // Aborted: nothing in the dead topic.
    w.begin().unwrap();
    w.append_dead(&dead).unwrap();
    settle().await;
    w.abort().await.unwrap();
    assert!(
        JournalReader::read_dead(&cfg, &name)
            .await
            .unwrap()
            .is_empty()
    );

    w.begin().unwrap();
    w.append_dead(&dead).unwrap();
    w.commit(dead.offset + 1, &group).await.unwrap();

    let read = JournalReader::read_dead(&cfg, &name).await.unwrap();
    assert_eq!(read.len(), 1);
    let source = format!("{}:1:0", TopicSet::new(&name).commands);
    assert_eq!(
        read[0],
        DeadRecord {
            partition: 1,
            offset: 0,
            key: None,
            payload: b"payload".to_vec(),
            headers: vec![
                (headers::KIND.into(), b"command".to_vec()),
                (headers::DEAD_REASON.into(), b"no_key".to_vec()),
                (headers::DEAD_SOURCE.into(), source.into_bytes()),
            ],
            reason: DeadReason::NoKey,
            truncated: None,
        }
    );
    let committed = JournalReader::committed_offsets(&cfg, &name, 2)
        .await
        .unwrap();
    assert_eq!(committed, [None, Some(1)]);
    // Only to the writer's own partition.
    let other = DeadRecord {
        partition: 0,
        ..dead
    };
    assert!(matches!(
        w.append_dead(&other),
        Err(StorageError::Config(_))
    ));
}

#[tokio::test]
async fn record_over_the_client_limit_is_too_large_at_append() {
    let k = kafka().await;
    let (mut cfg, name) = (k.config(), k.unique_name("too-large-client"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;
    cfg.overrides
        .push(("message.max.bytes".into(), "2000".into()));
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let mut big = env(1);
    big.payload = vec![b'x'; 5000];
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    let res = w.append_journal(&big);
    assert!(matches!(res, Err(StorageError::RecordTooLarge)), "{res:?}");
    w.abort().await.unwrap();
    // The writer stays usable.
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.commit(0, &group).await.unwrap();
    let records = JournalReader::read_partition(&cfg, &name, 0, 0)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
}

#[tokio::test]
async fn record_over_the_topic_limit_is_too_large_at_commit() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("too-large-topic"));
    create_topic(
        &cfg,
        &TopicSet::new(&name).journal,
        1,
        &[
            ("cleanup.policy", "delete"),
            ("retention.ms", "-1"),
            ("retention.bytes", "-1"),
            ("max.message.bytes", "2000"),
        ],
    )
    .await;
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let mut big = env(1);
    big.payload = vec![b'x'; 5000];
    w.begin().unwrap();
    w.append_journal(&big).unwrap();
    let res = w.commit(0, &group).await;
    assert!(matches!(res, Err(StorageError::RecordTooLarge)), "{res:?}");
    w.abort().await.unwrap();
    // The writer stays usable. Observed: after the broker refused a record,
    // the next transaction's offset commit fails once as abortable
    // ("Erroneous state") and succeeds when retried, as the runtime does.
    let mut attempt = 1;
    loop {
        w.begin().unwrap();
        w.append_journal(&env(1)).unwrap();
        match w.commit(0, &group).await {
            Ok(_) => break,
            Err(StorageError::Abortable(_)) if attempt < 5 => {
                w.abort().await.unwrap();
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("attempt {attempt}: {e:?}"),
        }
    }
    let records = JournalReader::read_partition(&cfg, &name, 0, 0)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
}

#[tokio::test]
async fn output_tail_sees_committed_outputs_only() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("outputs"));
    ensure_topics(&cfg, &name, 2).await.unwrap();
    let (_consumer, group) = group_of(&cfg, &name).await;
    let out = |seq: u64| OutputRecord {
        seq,
        payload: format!("out-{seq}").into_bytes(),
        codec: "json".into(),
    };

    let w = TxnWriter::new(&cfg, &name, 1).await.unwrap();
    w.begin().unwrap();
    w.append_output("agent-x", &out(1)).unwrap();
    settle().await;
    w.abort().await.unwrap();
    w.begin().unwrap();
    w.append_output("agent-x", &out(2)).unwrap();
    w.commit(0, &group).await.unwrap();

    let mut tail = OutputTail::new(&cfg, &name).await.unwrap();
    let msg = timeout(WAIT, tail.next()).await.unwrap().unwrap();
    assert_eq!(msg.agent_id, "agent-x");
    assert_eq!(msg.seq, 2);
    assert_eq!(msg.payload, b"out-2");
    assert_eq!(msg.codec, "json");
    assert_eq!(msg.partition, 1);
    // The aborted output and the abort marker precede it.
    assert!(msg.offset >= 2, "output at {}", msg.offset);
    assert!(
        timeout(Duration::from_secs(3), tail.next()).await.is_err(),
        "tail yielded more than the committed output"
    );
}

#[tokio::test]
async fn partition_count_reads_existing_topics() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("count"));
    ensure_topics(&cfg, &name, 4).await.unwrap();
    assert_eq!(partition_count(&cfg, &name).await.unwrap(), 4);
    assert!(
        partition_count(&cfg, &k.unique_name("missing"))
            .await
            .is_err()
    );
}
