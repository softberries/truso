//! Kafka with its broker frozen: what a writer does without I/O.
//!
//! A binary of its own, with a broker of its own: pausing the broker stops
//! every client of it, so no other test may share it.

use std::time::{Duration, Instant};

use tokio::time::timeout;
use truso_core::{Envelope, Kind, OutputRecord};
use truso_kafka::{KafkaStorage, ensure_topics};
use truso_storage::{ConsumerEvent, Storage};
use truso_testkit::KafkaFixture;

/// How long a step may take with the broker up.
const WAIT: Duration = Duration::from_secs(60);
/// Records appended while the broker is frozen.
const APPENDS: u64 = 100;
/// Bound on `begin` plus every append with the broker frozen. A call that
/// waited for the broker would wait for a client timeout, seconds at least.
const NO_IO_BOUND: Duration = Duration::from_millis(500);
/// How long the commit is given with the broker frozen.
const COMMIT_WAIT: Duration = Duration::from_secs(5);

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

/// Clause 4 of the storage contract: `begin` and the appends do not block
/// on I/O. With the broker frozen they all return at once, and only the
/// commit, which needs the broker, does not succeed.
#[tokio::test]
async fn begin_and_appends_return_at_once_with_the_broker_paused() {
    let k = KafkaFixture::start().await;
    let (cfg, name) = (k.config(), k.unique_name("paused"));
    ensure_topics(&cfg, &name, 1).await.unwrap();
    let storage = KafkaStorage::new(cfg);
    let source = storage.commands(&name).await.unwrap();
    timeout(WAIT, async {
        while !matches!(source.next().await.unwrap(), ConsumerEvent::Assigned(p) if !p.is_empty()) {
        }
    })
    .await
    .expect("no assignment within timeout");
    let w = source.open_partition(0).await.unwrap();
    // A first unit of work with the broker up: connections are open and
    // the producer has every metadata it needs.
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.commit(0).await.unwrap();

    k.pause();
    let started = Instant::now();
    w.begin().unwrap();
    for seq in 2..2 + APPENDS {
        w.append_journal(&env(seq)).unwrap();
        let out = OutputRecord {
            seq,
            payload: b"out".to_vec(),
            codec: "json".into(),
        };
        w.append_output("agent-1", &out).unwrap();
    }
    let took = started.elapsed();
    let commit = timeout(COMMIT_WAIT, w.commit(0)).await;
    k.unpause();

    assert!(
        took < NO_IO_BOUND,
        "begin and {} appends took {took:?} with the broker paused",
        2 * APPENDS
    );
    assert!(
        !matches!(commit, Ok(Ok(_))),
        "commit succeeded with the broker paused: {commit:?}"
    );
}
