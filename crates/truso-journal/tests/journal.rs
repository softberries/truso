//! Integration tests for the Kafka journal against a real Apache Kafka broker.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, ConfigSource, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Offset, TopicPartitionList};
use tokio::sync::OnceCell;
use tokio::time::timeout;
use truso_core::{Envelope, Kind, OutputRecord};
use truso_journal::{
    CommandConsumer, CommandProducer, CommandRecord, ConsumerEvent, JournalError, JournalReader,
    KafkaConfig, OutputTail, TopicSet, TxnWriter, ensure_topics, partition_count, partition_for,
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
async fn group_of(
    cfg: &KafkaConfig,
    name: &str,
) -> (CommandConsumer, truso_journal::GroupMetadata) {
    let consumer = CommandConsumer::new(cfg, name).unwrap();
    wait_assigned(&consumer).await;
    let group = consumer.group_metadata().unwrap();
    (consumer, group)
}

#[tokio::test]
async fn ensure_topics_creates_five_co_partitioned_topics() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("create"));
    let topics = ensure_topics(&cfg, &name, 4).await.unwrap();
    let expected = TopicSet::new(&name);
    assert_eq!(topics.commands, format!("truso.{name}.commands"));
    assert_eq!(topics.journal, format!("truso.{name}.journal"));
    assert_eq!(topics.snapshots, format!("truso.{name}.snapshots"));
    assert_eq!(topics.outputs, format!("truso.{name}.outputs"));
    assert_eq!(topics.timers, format!("truso.{name}.timers"));
    assert_eq!(topics.commands, expected.commands);

    let admin = admin(&cfg);
    let all = [
        &topics.commands,
        &topics.journal,
        &topics.snapshots,
        &topics.outputs,
        &topics.timers,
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
    assert_eq!(value(2, "cleanup.policy"), "compact");
    assert_eq!(value(4, "cleanup.policy"), "compact");
}

#[tokio::test]
async fn ensure_topics_is_idempotent() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("idem"));
    ensure_topics(&cfg, &name, 4).await.unwrap();
    ensure_topics(&cfg, &name, 4).await.unwrap();
}

#[tokio::test]
async fn ensure_topics_rejects_mismatched_partition_count() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("mismatch"));
    ensure_topics(&cfg, &name, 4).await.unwrap();
    let err = ensure_topics(&cfg, &name, 8).await.unwrap_err();
    assert!(
        matches!(
            err,
            JournalError::PartitionMismatch {
                expected: 8,
                actual: 4,
                ..
            }
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn committed_records_are_readable_in_order() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("ordered"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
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
    let seqs: Vec<u64> = records.iter().map(|(_, e)| e.seq).collect();
    assert_eq!(seqs, vec![1, 2, 3]);
    assert!(records.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(records[0].1, env(1));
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

    let result = timeout(WAIT, JournalReader::read_partition(&cfg, &name, 0, 0))
        .await
        .expect("replay of a truncated journal must end, not hang");
    assert!(
        matches!(result, Err(JournalError::Fatal(_))),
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
    // Offsets 0, 1: aborted records; 2: abort marker. The aborted records were
    // in the log and filtered by the reader, not dropped before sending.
    assert_eq!(records[0].0, 3);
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
    assert!(matches!(res, Err(JournalError::Fenced)), "{res:?}");
    assert!(
        JournalReader::read_partition(&cfg, &name, 0, 0)
            .await
            .unwrap()
            .is_empty()
    );
    // A's record reached the log (offset 0) and was aborted (marker at 1).
    let journal = TopicSet::new(&name).journal;
    assert_eq!(high_watermark(&cfg, &journal, 0), 2);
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
    assert!(matches!(res, Err(JournalError::Fenced)), "commit: {res:?}");

    // The client now holds a fatal fencing error: every later call must say Fenced.
    let res = a.append_journal(&env(2));
    assert!(
        matches!(res, Err(JournalError::Fenced)),
        "append_journal: {res:?}"
    );
    let res = a.append_output("agent-1", &out);
    assert!(
        matches!(res, Err(JournalError::Fenced)),
        "append_output: {res:?}"
    );
    let res = a.begin();
    assert!(matches!(res, Err(JournalError::Fenced)), "begin: {res:?}");
    let res = a.abort().await;
    assert!(matches!(res, Err(JournalError::Fenced)), "abort: {res:?}");
    let res = a.commit(1, &group).await;
    assert!(
        matches!(res, Err(JournalError::Fenced)),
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
            &[(truso_journal::headers::KIND, "x")],
        )
        .await
        .unwrap();
    assert_eq!(partition, other);
    let records = JournalReader::read_commands(&cfg, &name, other)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].agent_id, "acct-1");
    assert_eq!(records[0].kind, "x");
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
    // Offset 0: aborted output; 1: abort marker.
    assert_eq!(msg.offset, 2);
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
