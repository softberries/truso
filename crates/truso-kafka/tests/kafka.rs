//! Integration tests of Kafka behaviour against a real broker: topic
//! configuration, record layout, transaction latency and client limits.
//! The backend-independent contract is tested by `tests/conformance.rs`.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rdkafka::ClientConfig;
use rdkafka::admin::{
    AdminClient, AdminOptions, AlterConfig, ConfigSource, NewTopic, ResourceSpecifier,
    TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Message, Offset, TopicPartitionList};
use tokio::sync::OnceCell;
use tokio::time::timeout;
use truso_core::{Envelope, Kind, OutputRecord};
use truso_crypt::AgentKey;
use truso_kafka::{
    CLUSTER_TOPIC, CommandConsumer, CommandProducer, JournalReader, KEYS_CONFIG, KafkaConfig,
    KafkaKeys, KafkaStorage, OutputTail, TopicSet, TxnWriter, ensure_topics,
};
use truso_storage::{
    CommandRecord, ConsumerEvent, DeadReason, DeadRecord, FollowFrom, KeyRead, NewCommand,
    SNAPSHOT_FORMAT, SnapshotRecord, Storage, StorageError, partition_for,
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

/// A member of the agent type's group holding its partitions, whose group
/// the writers' commits advance, as the runtime would hold.
async fn group_of(cfg: &KafkaConfig, name: &str) -> CommandConsumer {
    let consumer = CommandConsumer::new(cfg, name).unwrap();
    wait_assigned(&consumer).await;
    consumer
}

#[tokio::test]
async fn ensure_topics_creates_seven_co_partitioned_topics() {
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
    assert_eq!(topics.keys, format!("truso.{name}.keys"));
    assert_eq!(topics, expected);

    let admin = admin(&cfg);
    let all = [
        &topics.commands,
        &topics.journal,
        &topics.snapshots,
        &topics.outputs,
        &topics.timers,
        &topics.dead,
        &topics.keys,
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
    assert_eq!(value(6, "cleanup.policy"), "compact");
}

/// The conformance case `ensure_with_another_partition_count_is_an_error`
/// checks the error; this checks that it names the commands topic.
#[tokio::test]
async fn existing_topic_with_wrong_partition_count_is_rejected() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("mismatch"));
    ensure_topics(&cfg, &name, 4).await.unwrap();
    let err = ensure_topics(&cfg, &name, 8).await.unwrap_err();
    match err {
        StorageError::LayoutMismatch {
            object,
            setting,
            expected,
            found,
        } => {
            assert_eq!(object, TopicSet::new(&name).commands);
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
            object,
            setting,
            expected,
            found,
        } => {
            assert_eq!(object, journal);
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
        matches!(&err, StorageError::LayoutMismatch { object, setting, expected, .. }
            if *object == journal && setting == "retention.ms" && expected == "-1"),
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

/// A node fails at startup, in [`KafkaStorage::ensure`], if the cluster
/// topic exists with a configuration `ensure_cluster_topic` rejects (here
/// not compacted), rather than at its first owner-map publish.
///
/// The cluster topic is one per broker. This test creates it misconfigured
/// on this binary's broker, so no other test here may use the owner map or
/// [`KafkaStorage::ensure`], which need a valid one; none does.
#[tokio::test]
async fn ensure_fails_on_a_misconfigured_cluster_topic() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("cluster-topic"));
    create_topic(&cfg, CLUSTER_TOPIC, 1, &[("cleanup.policy", "delete")]).await;
    let err = KafkaStorage::new(cfg).ensure(&name, 4).await.unwrap_err();
    match err {
        StorageError::LayoutMismatch {
            object,
            setting,
            expected,
            found,
        } => {
            assert_eq!(object, CLUSTER_TOPIC);
            assert_eq!(setting, "cleanup.policy");
            assert_eq!((expected.as_str(), found.as_str()), ("compact", "delete"));
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn committed_records_are_readable_in_order() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("ordered"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;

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
    let group = group_of(&cfg, &name).await;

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

/// A follower opened after an offset below the log's start begins at the
/// first record still stored; one opened past the log's end fails rather
/// than start over.
#[tokio::test]
async fn follower_after_an_offset_no_longer_stored_starts_at_the_first_stored() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("follow_truncated"));
    let topics = ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    w.begin().unwrap();
    for seq in 1..=5 {
        w.append_journal(&env(seq)).unwrap();
        let out = OutputRecord {
            seq,
            payload: b"{}".to_vec(),
            codec: "json".into(),
        };
        w.append_output("a", &out).unwrap();
    }
    w.commit(0, &group).await.unwrap();
    let mut tpl = TopicPartitionList::new();
    for topic in [&topics.journal, &topics.outputs] {
        tpl.add_partition_offset(topic, 0, Offset::Offset(3))
            .unwrap();
    }
    let deleted = admin(&cfg)
        .delete_records(&tpl, &AdminOptions::new())
        .await
        .unwrap();
    for elem in deleted.elements() {
        elem.error().unwrap();
    }

    let storage = KafkaStorage::new(cfg);
    for (after, first) in [(0, 3), (2, 3), (3, 4)] {
        let from = FollowFrom::After(after);
        let mut journal = storage.follow_journal(&name, 0, from).await.unwrap();
        let records = timeout(WAIT, journal.next(1)).await.unwrap().unwrap();
        assert_eq!(records[0].0, first, "journal after {after}");
        let mut outputs = storage.follow_outputs(&name, 0, from).await.unwrap();
        let records = timeout(WAIT, outputs.next(1)).await.unwrap().unwrap();
        assert_eq!(records[0].offset, first, "outputs after {after}");
    }

    let from = FollowFrom::After(1_000_000);
    let mut past = storage.follow_journal(&name, 0, from).await.unwrap();
    for _ in 0..2 {
        let res = timeout(WAIT, past.next(1)).await.expect("no hang");
        assert!(matches!(res, Err(StorageError::Fatal(_))), "{res:?}");
    }
}

/// A page of an agent's outputs starts at the first record still stored
/// when retention has deleted what the cursor, or no cursor, points at.
#[tokio::test]
async fn outputs_page_below_the_log_start_starts_at_the_first_stored() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("page_truncated"));
    let topics = ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    w.begin().unwrap();
    for seq in 1..=5 {
        let out = OutputRecord {
            seq,
            payload: b"{}".to_vec(),
            codec: "json".into(),
        };
        w.append_output("a", &out).unwrap();
    }
    w.commit(0, &group).await.unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topics.outputs, 0, Offset::Offset(3))
        .unwrap();
    let deleted = admin(&cfg)
        .delete_records(&tpl, &AdminOptions::new())
        .await
        .unwrap();
    for elem in deleted.elements() {
        elem.error().unwrap();
    }

    for (cursor, first) in [(None, 3), (Some("o0"), 3), (Some("o4"), 4)] {
        let page = JournalReader::read_agent_outputs(&cfg, &name, "a", cursor, 1, 10);
        let page = timeout(WAIT, page).await.unwrap().unwrap();
        assert_eq!(page.items[0].offset, first, "{cursor:?}");
        assert_eq!(page.next, format!("o{}", first + 1), "{cursor:?}");
    }
}

/// Runs `future`, adding to `polled` the time spent inside its `poll`: the
/// time the async thread was not free for anything else.
async fn timing_polls<T>(polled: &mut Duration, future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        let start = std::time::Instant::now();
        let result = future.as_mut().poll(cx);
        *polled += start.elapsed();
        result
    })
    .await
}

/// As [`dropping_a_follower_does_not_block`], for the consumers of page
/// reads: of an agent's outputs, on a partition with records and on an empty
/// one, and of the dead letters of partitions of which most are empty.
#[tokio::test]
async fn page_reads_do_not_block() {
    const PARTITIONS: i32 = 6;
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("page_drop"));
    ensure_topics(&cfg, &name, PARTITIONS).await.unwrap();
    let group = group_of(&cfg, &name).await;
    let written = partition_for("a", PARTITIONS);
    let empty = (0..)
        .map(|i| format!("b{i}"))
        .find(|id| partition_for(id, PARTITIONS) != written)
        .unwrap();
    for partition in [written, (written + 2) % PARTITIONS] {
        let w = TxnWriter::new(&cfg, &name, partition).await.unwrap();
        w.begin().unwrap();
        let out = OutputRecord {
            seq: 1,
            payload: b"{}".to_vec(),
            codec: "json".into(),
        };
        w.append_output("a", &out).unwrap();
        w.append_dead(&DeadRecord {
            partition,
            offset: 0,
            key: None,
            payload: Vec::new(),
            headers: Vec::new(),
            reason: DeadReason::NoKey,
            truncated: None,
        })
        .unwrap();
        w.commit(0, &group).await.unwrap();
    }

    let mut polled = Duration::ZERO;
    for (agent, items) in [("a", 1), (empty.as_str(), 0)] {
        let read = JournalReader::read_agent_outputs(&cfg, &name, agent, None, 10, 10);
        let page = timing_polls(&mut polled, read).await.unwrap();
        assert_eq!(page.items.len(), items, "{agent}");
    }
    let read = JournalReader::read_dead_page(&cfg, &name, None, 10);
    let page = timing_polls(&mut polled, read).await.unwrap();
    assert_eq!(page.items.len(), 2);
    assert!(!page.more);
    assert!(
        polled < Duration::from_millis(150),
        "page reads held the async thread for {polled:?}"
    );
}

/// A bootstrap server that cannot be reached is reported by `next` now and
/// then, although the partition's leader is healthy: the follower keeps its
/// position and goes on.
#[tokio::test]
async fn follower_goes_on_after_a_connection_error() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("follow_dead_address"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let storage = KafkaStorage::new(KafkaConfig {
        // Nothing listens on the ports of the last three.
        bootstrap_servers: format!(
            "{},127.0.0.1:1,127.0.0.1:2,127.0.0.1:3",
            cfg.bootstrap_servers
        ),
        ..cfg.clone()
    });

    // Which address a client tries first is random: open followers until
    // some have failed.
    let mut followers = Vec::new();
    let mut failed = 0;
    for _ in 0..5 {
        let mut waiting = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let mut f = storage
                .follow_journal(&name, 0, FollowFrom::End)
                .await
                .unwrap();
            waiting.spawn(async move {
                let at = f.next_offset();
                let failed = match timeout(Duration::from_secs(3), f.next(1)).await {
                    Ok(Err(StorageError::Fatal(_))) => true,
                    Ok(other) => panic!("nothing is committed: {other:?}"),
                    Err(_) => false,
                };
                assert_eq!(f.next_offset(), at, "moved by an error");
                (f, failed)
            });
        }
        for (f, f_failed) in waiting.join_all().await {
            failed += usize::from(f_failed);
            followers.push(f);
        }
        if failed > 0 {
            break;
        }
    }
    assert!(failed > 0, "no follower reported a connection error");

    w.begin().unwrap();
    w.append_journal(&env(7)).unwrap();
    w.commit(0, &group).await.unwrap();
    for f in &mut followers {
        let records = timeout(WAIT, async {
            loop {
                match f.next(10).await {
                    Ok(records) => return records,
                    Err(e) => assert!(matches!(e, StorageError::Fatal(_)), "{e:?}"),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("a follower that had failed delivers nothing");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].1.seq, 7);
        assert_eq!(f.next_offset(), records[0].0 + 1);
    }
}

/// Closing a consumer takes librdkafka about 100 ms, which must not be spent
/// on the async thread that drops the follower.
#[tokio::test]
async fn dropping_a_follower_does_not_block() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("follow_drop"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let storage = KafkaStorage::new(cfg);
    let mut followers = Vec::new();
    for _ in 0..5 {
        let from = FollowFrom::End;
        followers.push(storage.follow_journal(&name, 0, from).await.unwrap());
    }
    let start = std::time::Instant::now();
    drop(followers);
    let took = start.elapsed();
    assert!(took < Duration::from_millis(250), "5 drops took {took:?}");
}

#[tokio::test]
async fn aborted_records_are_invisible() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("aborted"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;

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
    let group = group_of(&cfg, &name).await;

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

/// A one-command transaction (journal record, output, offset) commits
/// without waiting out rdkafka's flush poll, which sleeps in 100 ms steps
/// while a record is in flight. Measured against a local broker: ~5-15 ms
/// with the deliveries awaited first, ~110 ms without.
#[tokio::test]
async fn commit_does_not_wait_out_the_flush_poll() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("commit-latency"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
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
async fn record_over_the_client_limit_is_too_large_at_append() {
    let k = kafka().await;
    let (mut cfg, name) = (k.config(), k.unique_name("too-large-client"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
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
    let group = group_of(&cfg, &name).await;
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
    let group = group_of(&cfg, &name).await;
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

/// Liveness by `next`: a member that keeps calling `next` within
/// `max.poll.interval.ms` stays in the group, one that stops calling it
/// leaves within that bound although its process (and its heartbeat
/// thread) lives on, and its partitions go to the other member. The bound
/// is scaled down here from librdkafka's default of 300 s.
#[tokio::test]
async fn source_that_stops_calling_next_loses_its_partitions() {
    const POLL_BOUND_MS: u64 = 8_000;
    let k = kafka().await;
    let mut cfg = k.config();
    cfg.overrides.extend([
        ("session.timeout.ms".into(), "6000".into()),
        ("max.poll.interval.ms".into(), POLL_BOUND_MS.to_string()),
    ]);
    let name = k.unique_name("liveness");
    // `ensure_topics`, not `Storage::ensure`: another test of this binary
    // leaves the shared broker's cluster topic misconfigured on purpose.
    ensure_topics(&cfg, &name, 2).await.unwrap();
    let a = KafkaStorage::new(cfg.clone());
    let b = KafkaStorage::new(cfg);
    let first = a.commands(&name).await.unwrap();
    let mut held_a = std::collections::BTreeSet::new();
    timeout(WAIT, async {
        while held_a.len() < 2 {
            if let ConsumerEvent::Assigned(p) = first.next().await.unwrap() {
                held_a.extend(p);
            }
        }
    })
    .await
    .expect("first source not assigned both partitions");

    // Both keep calling `next`, each call well within the bound: the
    // partitions are shared, and stay shared past the bound.
    let second = b.commands(&name).await.unwrap();
    let mut held_b = std::collections::BTreeSet::new();
    let apply = |held: &mut std::collections::BTreeSet<i32>, e: ConsumerEvent| match e {
        ConsumerEvent::Assigned(p) => held.extend(p),
        ConsumerEvent::Revoked(p) => p.iter().for_each(|p| {
            held.remove(p);
        }),
        other => panic!("unexpected {other:?}"),
    };
    let shared_until = tokio::time::Instant::now() + Duration::from_millis(2 * POLL_BOUND_MS);
    let mut shared = false;
    while tokio::time::Instant::now() < shared_until || !shared {
        tokio::select! {
            e = first.next() => apply(&mut held_a, e.unwrap()),
            e = second.next() => apply(&mut held_b, e.unwrap()),
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
        shared = held_a.len() == 1 && held_b.len() == 1;
        assert!(
            tokio::time::Instant::now() < shared_until + WAIT,
            "partitions not shared: {held_a:?} {held_b:?}"
        );
    }
    assert_eq!((held_a.len(), held_b.len()), (1, 1), "a member was dropped");

    // The first stops calling `next` but stays alive: within the bound and
    // a rebalance, the second holds both partitions.
    let stopped = tokio::time::Instant::now();
    timeout(WAIT + Duration::from_millis(POLL_BOUND_MS), async {
        while held_b.len() < 2 {
            apply(&mut held_b, second.next().await.unwrap());
        }
    })
    .await
    .expect("partitions of the stopped member not reassigned");
    assert!(
        stopped.elapsed() >= Duration::from_millis(POLL_BOUND_MS / 2),
        "reassigned before the member could be judged gone"
    );
    drop(first);
}

/// Value of each configuration key of `topic`, and whether it is set on the
/// topic itself rather than inherited.
async fn topic_config(cfg: &KafkaConfig, topic: &str) -> Vec<(String, String, bool)> {
    let described = admin(cfg)
        .describe_configs(&[ResourceSpecifier::Topic(topic)], &AdminOptions::new())
        .await
        .unwrap();
    let resource = described[0].as_ref().unwrap();
    resource
        .entries
        .iter()
        .map(|e| {
            (
                e.name.clone(),
                e.value.clone().unwrap_or_default(),
                e.source == ConfigSource::DynamicTopic,
            )
        })
        .collect()
}

/// Partition count of `topic`, or `None` if the broker does not know it.
/// Asks for every topic's metadata: a request naming the topic would let
/// the broker create it.
fn partitions_of(cfg: &KafkaConfig, topic: &str) -> Option<usize> {
    let md = admin(cfg)
        .inner()
        .fetch_metadata(None, Duration::from_secs(10))
        .unwrap();
    md.topics()
        .iter()
        .find(|t| t.name() == topic && t.error().is_none())
        .map(|t| t.partitions().len())
}

#[tokio::test]
async fn keys_topic_is_created_compacted_with_the_types_partition_count() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("keys-topic"));
    let topics = ensure_topics(&cfg, &name, 3).await.unwrap();
    assert_eq!(topics.keys, format!("truso.{name}.keys"));
    assert_eq!(partitions_of(&cfg, &topics.keys), Some(3));

    let config = topic_config(&cfg, &topics.keys).await;
    assert!(
        KEYS_CONFIG
            .iter()
            .any(|(k, v)| *k == "cleanup.policy" && *v == "compact")
    );
    for (key, value) in KEYS_CONFIG {
        let (_, found, on_topic) = config
            .iter()
            .find(|(k, _, _)| k == key)
            .unwrap_or_else(|| panic!("{key} not described"));
        assert_eq!(found, value, "{key}");
        assert!(on_topic, "{key} is not set on the topic itself");
    }
}

#[tokio::test]
async fn ensure_adds_the_keys_topic_to_a_type_created_without_it() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("keys-added"));
    let topics = TopicSet::new(&name);
    let forever = [
        ("cleanup.policy", "delete"),
        ("retention.ms", "-1"),
        ("retention.bytes", "-1"),
    ];
    let commands = [
        ("cleanup.policy", "delete"),
        ("message.timestamp.type", "LogAppendTime"),
    ];
    let compact = [("cleanup.policy", "compact")];
    let delete = [("cleanup.policy", "delete")];
    let old: [(&str, &[(&str, &str)]); 6] = [
        (&topics.commands, &commands),
        (&topics.journal, &forever),
        (&topics.snapshots, &compact),
        (&topics.outputs, &delete),
        (&topics.timers, &compact),
        (&topics.dead, &forever),
    ];
    for (topic, config) in old {
        create_topic(&cfg, topic, 2, config).await;
    }
    assert_eq!(partitions_of(&cfg, &topics.keys), None);

    ensure_topics(&cfg, &name, 2).await.unwrap();
    assert_eq!(partitions_of(&cfg, &topics.keys), Some(2));
    let config = topic_config(&cfg, &topics.keys).await;
    assert!(
        config
            .iter()
            .any(|(k, v, _)| k == "cleanup.policy" && v == "compact"),
        "{config:?}"
    );
}

#[tokio::test]
async fn ensure_refuses_a_keys_topic_with_another_cleanup_policy() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("keys-delete"));
    let keys = TopicSet::new(&name).keys;
    create_topic(&cfg, &keys, 2, &[("cleanup.policy", "delete")]).await;
    let err = ensure_topics(&cfg, &name, 2).await.unwrap_err();
    match err {
        StorageError::LayoutMismatch {
            object,
            setting,
            expected,
            found,
        } => {
            assert_eq!(object, keys);
            assert_eq!(setting, "cleanup.policy");
            assert_eq!((expected.as_str(), found.as_str()), ("compact", "delete"));
        }
        other => panic!("{other:?}"),
    }
}

/// Payloads of every record of `topic` partition `partition`, aborted ones
/// included (`read_uncommitted`), from the first to the end.
fn raw_payloads(cfg: &KafkaConfig, topic: &str, partition: i32) -> Vec<Vec<u8>> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap_servers)
        .set("group.id", "keys-tests-raw")
        .set("isolation.level", "read_uncommitted")
        .set("enable.partition.eof", "true")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, Offset::Beginning)
        .unwrap();
    c.assign(&tpl).unwrap();
    let mut payloads = Vec::new();
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        assert!(std::time::Instant::now() < deadline, "raw read of {topic}");
        match c.poll(Duration::from_millis(500)) {
            Some(Ok(m)) => payloads.extend(m.payload().map(<[u8]>::to_vec)),
            Some(Err(rdkafka::error::KafkaError::PartitionEOF(_))) => return payloads,
            Some(Err(e)) => panic!("raw read of {topic}: {e}"),
            None => {}
        }
    }
}

/// Whether `haystack` holds `needle` as a contiguous run.
fn holds(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// A deleted key's bytes leave the log once the keys topic is compacted.
/// The topic is created by hand with settings that compact within seconds
/// (`ensure` verifies only its `cleanup.policy`), and other keys are
/// written meanwhile so that segments roll.
///
/// Kafka only: Redpanda rolls a segment no sooner than its cluster setting
/// `log_segment_ms_min` (10 minutes by default) whatever the topic's
/// `segment.ms`, so it cannot compact within the test's 120 s.
#[tokio::test]
async fn deleted_key_leaves_the_log_once_compacted() {
    if std::env::var("TRUSO_TEST_BROKER").is_ok_and(|b| b == "redpanda") {
        eprintln!("skipped: Redpanda rolls segments no sooner than log_segment_ms_min (10 min)");
        return;
    }
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("keys-compacted"));
    let keys_topic = TopicSet::new(&name).keys;
    create_topic(
        &cfg,
        &keys_topic,
        1,
        &[
            ("cleanup.policy", "compact"),
            ("segment.ms", "1000"),
            ("max.compaction.lag.ms", "1000"),
            ("min.cleanable.dirty.ratio", "0.01"),
            ("delete.retention.ms", "1000"),
        ],
    )
    .await;
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();

    let gone = AgentKey::generate().unwrap();
    w.begin().unwrap();
    w.put_key("gone", &gone).unwrap();
    w.commit(0, &group).await.unwrap();
    assert!(
        raw_payloads(&cfg, &keys_topic, 0)
            .iter()
            .any(|p| holds(p, gone.expose())),
        "the put key is not in the log"
    );
    w.begin().unwrap();
    w.delete_key("gone").unwrap();
    w.commit(0, &group).await.unwrap();

    let kept = AgentKey::generate().unwrap();
    w.begin().unwrap();
    w.put_key("kept", &kept).unwrap();
    w.commit(0, &group).await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    for n in 0.. {
        let filler = AgentKey::generate().unwrap();
        w.begin().unwrap();
        w.put_key(&format!("filler-{n}"), &filler).unwrap();
        w.commit(0, &group).await.unwrap();
        let payloads = raw_payloads(&cfg, &keys_topic, 0);
        if !payloads.iter().any(|p| holds(p, gone.expose())) {
            // The compacted partition still loads: the deleted agent has
            // no key, the others theirs.
            let keys = KafkaKeys::new(cfg.clone()).load(&name, 0).await.unwrap();
            assert!(!keys.contains_key("gone"), "{keys:?}");
            assert_eq!(keys.get("kept"), Some(&kept));
            assert_eq!(keys.get(&format!("filler-{n}")), Some(&filler));
            assert_eq!(keys.len(), n + 2, "{keys:?}");
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the deleted key is still in the log after 120 s"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Lines written to the global tracing subscriber, `log` records (the
/// client's) included.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Writing, committing and loading a key, with the client's debug logging on and
/// every event down to DEBUG captured, logs neither the key bytes (as hex
/// or as a byte list) nor the record value.
///
/// Installs the binary's global subscriber; no other test here does.
#[tokio::test]
async fn key_record_value_is_not_logged_at_debug() {
    let captured = Captured::default();
    let sink = captured.clone();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .try_init()
        .expect("install the global subscriber");

    let k = kafka().await;
    let (mut cfg, name) = (k.config(), k.unique_name("keys-logged"));
    cfg.overrides
        .push(("debug".into(), "msg,protocol,eos,topic,broker".into()));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let key = AgentKey::generate().unwrap();
    w.begin().unwrap();
    w.put_key("logged", &key).unwrap();
    w.commit(0, &group).await.unwrap();
    drop(w);
    drop(group);
    // The read path too: the keys consumer gets the same debug overrides.
    let keys = KafkaKeys::new(cfg.clone()).load(&name, 0).await.unwrap();
    assert!(keys.get("logged") == Some(&key), "the key did not load");

    let text = String::from_utf8_lossy(&captured.0.lock().unwrap()).into_owned();
    assert!(
        text.contains("DEBUG"),
        "nothing captured at DEBUG: the test would prove nothing"
    );
    let hex: String = key.expose().iter().map(|b| format!("{b:02x}")).collect();
    let list = format!("{:?}", key.expose());
    let list = list.trim_start_matches('[').trim_end_matches(']');
    assert!(!text.contains(&hex), "key bytes as hex in the log");
    assert!(
        !text.contains(&hex.to_uppercase()),
        "key bytes as hex in the log"
    );
    assert!(!text.contains(list), "key bytes as a list in the log");
}

/// Keys load when the keys partition's log no longer starts at offset 0:
/// the surviving keys, and the one committed after the cut. The broker
/// refuses DeleteRecords on a compact-only topic, so the topic is first
/// given `cleanup.policy=compact,delete`, as an operator might.
#[tokio::test]
async fn keys_load_after_the_log_start_moved_past_zero() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("keys-log-start"));
    let topics = ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    let mut written = Vec::new();
    for agent in ["a", "b", "c"] {
        let key = AgentKey::generate().unwrap();
        w.begin().unwrap();
        w.put_key(agent, &key).unwrap();
        w.commit(0, &group).await.unwrap();
        written.push(key);
    }
    let keys = KafkaKeys::new(cfg.clone());
    assert_eq!(keys.load(&name, 0).await.unwrap().len(), 3);

    // Cut the log just past b's transaction: the first offset holding c's
    // record (each transaction is its record and a commit marker; Redpanda
    // may add more, so the cut is found, not assumed).
    let c_offset = {
        let c: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &cfg.bootstrap_servers)
            .set("group.id", "keys-tests-raw")
            .set("enable.auto.commit", "false")
            .create()
            .unwrap();
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&topics.keys, 0, Offset::Beginning)
            .unwrap();
        c.assign(&tpl).unwrap();
        let deadline = std::time::Instant::now() + WAIT;
        loop {
            assert!(std::time::Instant::now() < deadline, "c's record not read");
            if let Some(m) = c.poll(Duration::from_millis(500)) {
                let m = m.unwrap();
                if m.key() == Some(b"c".as_slice()) {
                    break m.offset();
                }
            }
        }
    };
    assert!(c_offset > 0);
    let policy = AlterConfig::new(ResourceSpecifier::Topic(&topics.keys))
        .set("cleanup.policy", "compact,delete");
    for res in admin(&cfg)
        .alter_configs(&[policy], &AdminOptions::new())
        .await
        .unwrap()
    {
        res.unwrap();
    }
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&topics.keys, 0, Offset::Offset(c_offset))
        .unwrap();
    let deleted = admin(&cfg)
        .delete_records(&tpl, &AdminOptions::new())
        .await
        .unwrap();
    let elem = deleted.find_partition(&topics.keys, 0).unwrap();
    elem.error().unwrap();
    assert_eq!(
        elem.offset(),
        Offset::Offset(c_offset),
        "log start after the cut"
    );

    let d = AgentKey::generate().unwrap();
    w.begin().unwrap();
    w.put_key("d", &d).unwrap();
    w.commit(0, &group).await.unwrap();

    let loaded = timeout(WAIT, keys.load(&name, 0))
        .await
        .expect("load must end")
        .expect("load after the log start moved");
    assert_eq!(loaded.len(), 2, "{loaded:?}");
    assert_eq!(loaded.get("c"), Some(&written[2]));
    assert_eq!(loaded.get("d"), Some(&d));
}

/// A read of a partition to its end does not wait out librdkafka's default
/// waits: half a second to resolve the log's start and half a second before
/// the end is reported, which made every such read take over a second however
/// few records it read. Loading a few keys is such a read, plus a metadata
/// request.
#[tokio::test]
async fn a_read_to_the_end_does_not_wait_out_the_fetch_wait() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("keys-read-time"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let group = group_of(&cfg, &name).await;
    let w = TxnWriter::new(&cfg, &name, 0).await.unwrap();
    for agent in ["a", "b", "c"] {
        w.begin().unwrap();
        w.put_key(agent, &AgentKey::generate().unwrap()).unwrap();
        w.commit(0, &group).await.unwrap();
    }
    let keys = KafkaKeys::new(cfg.clone());
    let mut took = Vec::new();
    for _ in 0..5 {
        let start = std::time::Instant::now();
        assert_eq!(keys.load(&name, 0).await.unwrap().len(), 3);
        took.push(start.elapsed());
    }
    took.sort();
    // The median, so that one slow round on a busy machine does not fail it.
    assert!(
        took[2] < Duration::from_millis(500),
        "a read to the end took {took:?}"
    );
}

/// Loading the keys of a type whose keys topic does not exist (set up
/// before the keys topic was added, and never ensured since) fails
/// promptly with an error naming the topic, rather than hanging or
/// returning no keys.
#[tokio::test]
async fn keys_load_without_the_keys_topic_is_an_error_naming_it() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("keys-missing"));
    let topics = TopicSet::new(&name);
    create_topic(
        &cfg,
        &topics.commands,
        1,
        &[
            ("cleanup.policy", "delete"),
            ("message.timestamp.type", "LogAppendTime"),
        ],
    )
    .await;
    let res = timeout(WAIT, KafkaKeys::new(cfg.clone()).load(&name, 0))
        .await
        .expect("load of a missing keys topic must end, not hang");
    match res {
        Err(StorageError::Config(msg)) => assert!(msg.contains(&topics.keys), "{msg}"),
        other => panic!(
            "expected a Config error naming {}, got {other:?}",
            topics.keys
        ),
    }
    assert_eq!(
        partitions_of(&cfg, &topics.keys),
        None,
        "load created the topic"
    );
}

/// A command for a negative partition, which librdkafka would take for "any
/// partition" (-1), is refused at the append, naming nothing of it; the unit
/// of work goes on without it.
#[tokio::test]
async fn command_to_a_negative_partition_is_refused_at_the_append() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("negative"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let storage = KafkaStorage::new(cfg);
    let source = storage.commands(&name).await.unwrap();
    let assigned = timeout(WAIT, source.next()).await.unwrap().unwrap();
    assert_eq!(assigned, ConsumerEvent::Assigned(vec![0]));
    let w = source.open_partition(0).await.unwrap();
    let command = |payload: &[u8]| NewCommand {
        agent_id: "marker-id".into(),
        payload: payload.to_vec(),
        headers: Vec::new(),
    };
    w.begin().unwrap();
    for partition in [-1, i32::MIN] {
        match w.append_command(&name, partition, &command(b"marker-body")) {
            Err(StorageError::Config(msg)) => assert!(!msg.contains("marker"), "{msg}"),
            other => panic!("partition {partition}: expected a Config error, got {other:?}"),
        }
    }
    w.append_command(&name, 0, &command(b"kept")).unwrap();
    w.commit(0).await.unwrap();
    let commands = storage.reader().read_commands(&name, 0).await.unwrap();
    let payloads: Vec<Vec<u8>> = commands.into_iter().map(|c| c.unwrap().payload).collect();
    assert_eq!(payloads, [b"kept"]);
}

/// A command for a partition the target's commands topic does not have
/// fails the unit of work, at the append or at the commit: neither its
/// journal record nor its command to a partition that exists becomes
/// visible.
#[tokio::test]
async fn command_to_a_missing_partition_fails_the_whole_transaction() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("lost"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let storage = KafkaStorage::new(cfg);
    let source = storage.commands(&name).await.unwrap();
    let assigned = timeout(WAIT, source.next()).await.unwrap().unwrap();
    assert_eq!(assigned, ConsumerEvent::Assigned(vec![0]));
    let w = source.open_partition(0).await.unwrap();
    let command = NewCommand {
        agent_id: "a".into(),
        payload: b"payload-marker".to_vec(),
        headers: Vec::new(),
    };
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_command(&name, 0, &command).unwrap();
    let res = match w.append_command(&name, 7, &command) {
        Ok(()) => w.commit(0).await.map(|_| ()),
        Err(e) => Err(e),
    };
    let error = res.expect_err("the command to a missing partition was accepted");
    assert!(!format!("{error:?}").contains("marker"), "{error:?}");
    w.abort().await.unwrap();
    let reader = storage.reader();
    assert!(reader.read_partition(&name, 0, 0).await.unwrap().is_empty());
    assert!(reader.read_commands(&name, 0).await.unwrap().is_empty());
}

/// Sets up `name` with one partition and commits a snapshot of
/// `payload_bytes` bytes for each of `agents` agents, one unit of work each.
async fn storage_with_snapshots(
    cfg: &KafkaConfig,
    name: &str,
    agents: u64,
    payload_bytes: usize,
) -> KafkaStorage {
    // Not `Storage::ensure`: it checks the cluster topic too, which another
    // test of this file misconfigures.
    ensure_topics(cfg, name, 1).await.unwrap();
    let storage = KafkaStorage::new(cfg.clone());
    let source = storage.commands(name).await.unwrap();
    let assigned = timeout(WAIT, source.next()).await.unwrap().unwrap();
    assert_eq!(assigned, ConsumerEvent::Assigned(vec![0]));
    let w = source.open_partition(0).await.unwrap();
    for i in 0..agents {
        let record = SnapshotRecord {
            next_seq: i,
            schema_version: 1,
            format: SNAPSHOT_FORMAT,
            erased: false,
            key_id: None,
            encryption: None,
            payload: vec![b'x'; payload_bytes],
            blob: None,
        };
        w.begin().unwrap();
        w.put_snapshot(&format!("agent-{i}"), &record).unwrap();
        w.commit(0).await.unwrap();
    }
    storage
}

/// A page whose future is dropped while it waits for the broker loses no
/// snapshot: the pages after it return every agent once.
#[tokio::test]
async fn a_cancelled_snapshot_page_loses_nothing() {
    const AGENTS: u64 = 40;
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("scan-cancel"));
    // Several fetches' worth, so that pages wait in the middle.
    let storage = storage_with_snapshots(&cfg, &name, AGENTS, 300_000).await;
    let mut scan = storage.snapshots().scan(&name, 0).await.unwrap();
    let mut cancelled = 0;
    let page = timeout(WAIT, async {
        loop {
            match timeout(Duration::from_millis(1), scan.next_page(1_000)).await {
                Ok(page) => break page.unwrap(),
                Err(_) => cancelled += 1,
            }
        }
    })
    .await
    .expect("no page within timeout");
    assert!(cancelled > 1, "no page was cancelled");
    let mut seqs: Vec<u64> = page.iter().map(|(_, r)| r.next_seq).collect();
    seqs.sort_unstable();
    assert_eq!(seqs, (0..AGENTS).collect::<Vec<_>>());
}

/// A scan rewound while its consumer holds records fetched for the pages
/// before returns every snapshot once from the first, none left over.
#[tokio::test]
async fn a_scan_rewound_in_the_middle_starts_over() {
    const AGENTS: u64 = 40;
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("scan-rewind"));
    let storage = storage_with_snapshots(&cfg, &name, AGENTS, 300_000).await;
    let mut scan = storage.snapshots().scan(&name, 0).await.unwrap();
    for taken in [1, 7, 20, 39] {
        let page = timeout(WAIT, scan.next_page(taken)).await.expect("page");
        assert_eq!(page.unwrap().len(), taken);
        scan.rewind();
    }
    let page = timeout(WAIT, scan.next_page(1_000)).await.expect("page");
    let seqs: Vec<u64> = page.unwrap().iter().map(|(_, r)| r.next_seq).collect();
    assert_eq!(seqs, (0..AGENTS).collect::<Vec<_>>());
}

/// Snapshots that are gone from the topic when their page is read (as after
/// the cleaner removed records a writer replaced during the scan) fail the
/// scan; it never ends as if every agent had been returned.
#[tokio::test]
async fn snapshots_gone_during_a_scan_fail_it() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("scan-gone"));
    let storage = storage_with_snapshots(&cfg, &name, 4, 10).await;
    let topic = TopicSet::new(&name).snapshots;
    let mut scan = storage.snapshots().scan(&name, 0).await.unwrap();

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap_servers)
        .create()
        .unwrap();
    // The broker refuses to delete records of a compacted topic otherwise.
    let policy =
        AlterConfig::new(ResourceSpecifier::Topic(&topic)).set("cleanup.policy", "compact,delete");
    for res in admin
        .alter_configs([&policy], &AdminOptions::new())
        .await
        .unwrap()
    {
        res.unwrap();
    }
    let mut below = TopicPartitionList::new();
    below
        .add_partition_offset(&topic, 0, Offset::Offset(3))
        .unwrap();
    let deleted = admin
        .delete_records(&below, &AdminOptions::new())
        .await
        .unwrap();
    deleted.find_partition(&topic, 0).unwrap().error().unwrap();

    for attempt in 0..2 {
        let res = timeout(WAIT, scan.next_page(10)).await.expect("page");
        match res {
            Err(StorageError::Fatal(msg)) => assert!(msg.contains("gone"), "{msg}"),
            other => panic!("attempt {attempt}: expected Fatal, got {other:?}"),
        }
    }
}
