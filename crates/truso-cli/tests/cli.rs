//! Runs the built `truso` binary against a real Kafka broker and checks its
//! output and exit codes.

use std::process::Output;
use std::sync::Arc;
use std::time::{Duration, Instant};

use counter::Counter;
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_kafka::{CommandProducer, JournalReader, KafkaConfig, KafkaStorage, ensure_topics};
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_storage::partition_for;
use truso_testkit::KafkaFixture;

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();

async fn kafka() -> &'static KafkaFixture {
    KAFKA.get_or_init(KafkaFixture::start).await
}

/// Partition count of every agent type in these tests.
const PARTITIONS: i32 = 4;
/// Upper bound on any wait for the node, the broker or the binary.
const T: Duration = Duration::from_secs(120);
/// An `Add` command for the counter.
const ADD_2: &str = r#"{"Add":{"amount":2}}"#;

/// Runs the binary against `bootstrap`, with `TRUSO_KAFKA_BOOTSTRAP` otherwise unset.
async fn truso_with_bootstrap(bootstrap: &str, args: &[&str]) -> Output {
    run(Some(bootstrap), args).await
}

/// Runs the binary against the fixture's broker.
async fn truso(cfg: &KafkaConfig, args: &[&str]) -> Output {
    run(Some(&cfg.bootstrap_servers), args).await
}

async fn run(bootstrap: Option<&str>, args: &[&str]) -> Output {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_truso"));
    cmd.args(args).env_remove("TRUSO_KAFKA_BOOTSTRAP");
    if let Some(b) = bootstrap {
        cmd.env("TRUSO_KAFKA_BOOTSTRAP", b);
    }
    timeout(T, cmd.output())
        .await
        .expect("truso did not exit")
        .expect("spawn truso")
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// Creates the counter's topics and runs a node on them until dropped via `stop`.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

impl Running {
    async fn stop(self) {
        self.stop.send(()).unwrap();
        timeout(T, self.handle)
            .await
            .expect("node did not stop")
            .unwrap()
            .unwrap();
    }
}

/// A counter agent type with topics created and a node processing it.
async fn counter_node(prefix: &str) -> (KafkaConfig, String, Running) {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name(prefix));
    ensure_topics(&cfg, &name, PARTITIONS).await.unwrap();
    let node = Node::builder()
        .storage(Arc::new(KafkaStorage::new(cfg.clone())))
        .node_id("cli-node")
        .advertise("127.0.0.1:7000")
        .register::<Counter>(AgentOptions::new(PARTITIONS).name(&name))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    (cfg, name, Running { stop, handle })
}

/// Sends `Add{2}` to the agent through the CLI and waits for its output.
async fn add_and_wait(cfg: &KafkaConfig, name: &str, agent: &str) {
    let out = truso(cfg, &["send", name, agent, ADD_2]).await;
    assert!(out.status.success(), "send failed: {}", stderr(&out));
    let out = truso(
        cfg,
        &[
            "outputs",
            name,
            "--agent",
            agent,
            "--max",
            "1",
            "--timeout",
            "90",
        ],
    )
    .await;
    assert_eq!(stdout(&out).lines().count(), 1, "stderr: {}", stderr(&out));
}

#[tokio::test]
async fn send_then_outputs_shows_the_result() {
    let (cfg, name, node) = counter_node("cli-send").await;
    let out = truso(&cfg, &["send", &name, "acct-1", ADD_2]).await;
    assert!(out.status.success() && stdout(&out).starts_with("sent partition="));
    let p = partition_for("acct-1", PARTITIONS);
    assert!(stdout(&out).starts_with(&format!("sent partition={p} offset=0")));
    let out = truso(&cfg, &["outputs", &name, "--max", "1", "--timeout", "90"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(stdout(&out).trim(), r#"acct-1 seq=3 {"value":2}"#);
    node.stop().await;
}

#[tokio::test]
async fn journal_prints_decoded_records_in_order() {
    let (cfg, name, node) = counter_node("cli-journal").await;
    add_and_wait(&cfg, &name, "acct-1").await;
    add_and_wait(&cfg, &name, "acct-2").await;
    let out = truso(&cfg, &["journal", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let lines: Vec<_> = stdout(&out).lines().map(str::to_owned).collect();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(
        lines[0].starts_with("1 InputReceived ") && lines[0].ends_with(ADD_2),
        "{}",
        lines[0]
    );
    assert!(lines[1].starts_with("2 Event ") && lines[2].starts_with("3 OutputEmitted "));
    assert!(lines[0].contains(" cause="), "{}", lines[0]);
    assert!(lines.iter().all(|l| !l.contains("acct-2")));
    node.stop().await;
}

#[tokio::test]
async fn journal_json_is_one_object_per_line() {
    let (cfg, name, node) = counter_node("cli-json").await;
    add_and_wait(&cfg, &name, "acct-1").await;
    let out = truso(&cfg, &["journal", &name, "acct-1", "--json"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let lines: Vec<_> = stdout(&out).lines().map(str::to_owned).collect();
    assert_eq!(lines.len(), 3);
    for (i, line) in lines.iter().enumerate() {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        for key in ["seq", "kind", "time", "cause", "payload"] {
            assert!(v.get(key).is_some(), "{key} missing in {line}");
        }
        assert_eq!(v["seq"], i as u64 + 1);
    }
    let first: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
    assert_eq!(first["kind"], "InputReceived");
    assert_eq!(first["payload"], ADD_2);
    node.stop().await;
}

#[tokio::test]
async fn journal_for_unknown_agent_is_empty_success() {
    let (cfg, name, node) = counter_node("cli-empty").await;
    let out = truso(&cfg, &["journal", &name, "nobody"]).await;
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).is_empty());
    node.stop().await;
}

#[tokio::test]
async fn outputs_filters_by_agent_and_times_out() {
    let (cfg, name, node) = counter_node("cli-filter").await;
    add_and_wait(&cfg, &name, "acct-1").await;
    let started = Instant::now();
    let out = truso(
        &cfg,
        &["outputs", &name, "--agent", "nobody", "--timeout", "2"],
    )
    .await;
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).is_empty());
    assert!(started.elapsed() < Duration::from_secs(5));
    node.stop().await;
}

#[tokio::test]
async fn send_with_command_id_sets_the_header() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("cli-cmdid"));
    ensure_topics(&cfg, &name, PARTITIONS).await.unwrap();
    let out = truso(&cfg, &["send", &name, "a", ADD_2, "--command-id", "c-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let p = partition_for("a", PARTITIONS);
    let records = timeout(T, JournalReader::read_commands(&cfg, &name, p))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(records.len(), 1);
    let rec = records[0].as_ref().unwrap();
    assert_eq!(rec.command_id.as_deref(), Some("c-1"));
    assert_eq!(rec.payload, ADD_2.as_bytes());
}

#[tokio::test]
async fn invalid_json_is_a_usage_error() {
    let out = truso_with_bootstrap("localhost:1", &["send", "counter", "a", "{not json"]).await;
    assert_eq!(out.status.code(), Some(2));
    assert!(stderr(&out).contains("not valid JSON"), "{}", stderr(&out));
}

#[tokio::test]
async fn raw_skips_json_validation() {
    let k = kafka().await;
    let (cfg, name) = (k.config(), k.unique_name("cli-raw"));
    ensure_topics(&cfg, &name, PARTITIONS).await.unwrap();
    let out = truso(&cfg, &["send", &name, "a", "{not json", "--raw"]).await;
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).starts_with("sent partition="));
}

#[tokio::test]
async fn missing_bootstrap_is_a_usage_error_naming_the_variable() {
    let out = run(None, &["journal", "counter", "a"]).await;
    assert_eq!(out.status.code(), Some(2));
    assert!(
        stderr(&out).contains("TRUSO_KAFKA_BOOTSTRAP"),
        "{}",
        stderr(&out)
    );
}

#[tokio::test]
async fn unknown_agent_type_is_a_runtime_error() {
    let k = kafka().await;
    let cfg = k.config();
    let out = truso(&cfg, &["journal", "no-such-type", "a"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("no-such-type"), "{}", stderr(&out));
}

#[tokio::test]
async fn dead_prints_one_line_per_dead_lettered_record() {
    let (cfg, name, node) = counter_node("cli-dead").await;
    let out = truso(&cfg, &["dead", &name]).await;
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).is_empty());

    let producer = CommandProducer::new(&cfg, &name).unwrap();
    let misplaced = (partition_for("acct-1", PARTITIONS) + 1) % PARTITIONS;
    let (_, offset) = producer
        .send_to_partition(misplaced, "acct-1", ADD_2.as_bytes(), &[])
        .await
        .unwrap();
    let (_, keyless) = producer.send_raw(0, None, b"x", &[]).await.unwrap();
    let deadline = Instant::now() + T;
    while JournalReader::read_dead(&cfg, &name).await.unwrap().len() < 2 {
        assert!(Instant::now() < deadline, "records were not dead-lettered");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    node.stop().await;

    let out = truso(&cfg, &["dead", &name]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let mut lines: Vec<_> = stdout(&out).lines().map(str::to_owned).collect();
    lines.sort();
    let mut expected = vec![
        format!(
            "partition={misplaced} offset={offset} reason=misplaced key=\"acct-1\" payload={} bytes",
            ADD_2.len()
        ),
        format!("partition=0 offset={keyless} reason=no_key key=none payload=1 bytes"),
    ];
    expected.sort();
    assert_eq!(lines, expected);
}

#[tokio::test]
async fn dead_for_unknown_agent_type_is_a_runtime_error() {
    let k = kafka().await;
    let out = truso(&k.config(), &["dead", "no-such-type"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("no-such-type"), "{}", stderr(&out));
}

#[tokio::test]
async fn owners_prints_the_node_of_each_partition_sorted() {
    let (cfg, name, node) = counter_node("cli-owners").await;
    let expected: String = (0..PARTITIONS)
        .map(|p| format!("{p}  cli-node  127.0.0.1:7000\n"))
        .collect();
    // The node publishes as it opens each partition: poll until all are there.
    let printed = timeout(T, async {
        loop {
            let out = truso(&cfg, &["owners", &name]).await;
            assert!(out.status.success(), "stderr: {}", stderr(&out));
            if stdout(&out).lines().count() == PARTITIONS as usize {
                return stdout(&out);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("owners never listed every partition");
    assert_eq!(printed, expected);
    node.stop().await;
}

#[tokio::test]
async fn owners_for_unknown_agent_type_is_a_runtime_error() {
    let k = kafka().await;
    let out = truso(&k.config(), &["owners", &k.unique_name("cli-no-such")]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("agent type"), "{}", stderr(&out));
}
