//! Runs the built `truso` binary against the storage of `TRUSO_TEST_STORAGE`
//! and checks its output and exit codes.

use std::process::Output;
use std::sync::Arc;
use std::time::{Duration, Instant};

use counter::Counter;
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_blob::{BlobRef, ObjectBlobStore};
use truso_runtime::{AgentOptions, BlobOptions, Node, RuntimeError};
use truso_storage::partition_for;
use truso_testkit::StorageFixture;

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Partition count of every agent type in these tests.
const PARTITIONS: i32 = 4;
/// Upper bound on any wait for the node, the broker or the binary.
const T: Duration = Duration::from_secs(120);
/// An `Add` command for the counter.
const ADD_2: &str = r#"{"Add":{"amount":2}}"#;

/// The variables that choose and configure the binary's storage.
const STORAGE_VARS: [&str; 5] = [
    "TRUSO_STORAGE",
    "TRUSO_KAFKA_BOOTSTRAP",
    "TRUSO_POSTGRES_URL",
    "TRUSO_POSTGRES_SCHEMA",
    "TRUSO_LIVENESS_TIMEOUT_MS",
];

/// Runs the binary against the Kafka `bootstrap`, with `TRUSO_STORAGE` unset.
async fn truso_with_bootstrap(bootstrap: &str, args: &[&str]) -> Output {
    run(&[("TRUSO_KAFKA_BOOTSTRAP", bootstrap)], args).await
}

/// Runs the binary against the fixture's storage.
async fn truso(f: &StorageFixture, args: &[&str]) -> Output {
    let env = f.node_env();
    let env: Vec<_> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    run(&env, args).await
}

/// Runs the binary with `env`, and otherwise none of the storage variables
/// ([`STORAGE_VARS`]) set.
async fn run(env: &[(&str, &str)], args: &[&str]) -> Output {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_truso"));
    cmd.args(args);
    for var in STORAGE_VARS {
        cmd.env_remove(var);
    }
    cmd.envs(env.iter().copied());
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

/// A node processing an agent type, until `stop`.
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

/// A counter agent type with its storage set up and a node processing it.
async fn counter_node(prefix: &str) -> (&'static StorageFixture, String, Running) {
    let f = fixture().await;
    let name = f.unique_name(prefix);
    let storage = f.storage();
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let node = Node::builder()
        .storage(storage)
        .node_id("cli-node")
        .advertise("127.0.0.1:7000")
        .register::<Counter>(AgentOptions::new(PARTITIONS).name(&name))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    (f, name, Running { stop, handle })
}

/// A counter agent type with its storage set up and a node processing it
/// that moves every journal payload over 16 bytes to a local blob store in
/// a new directory, returned too.
async fn counter_node_with_blobs(
    prefix: &str,
) -> (&'static StorageFixture, String, Running, tempfile::TempDir) {
    let f = fixture().await;
    let name = f.unique_name(prefix);
    let storage = f.storage();
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = Arc::new(ObjectBlobStore::local(dir.path()).unwrap());
    let node = Node::builder()
        .storage(storage)
        .node_id("cli-node")
        .blob_store(blobs)
        .blob_options(BlobOptions { threshold: 16 })
        .register::<Counter>(AgentOptions::new(PARTITIONS).name(&name))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    (f, name, Running { stop, handle }, dir)
}

/// The first journal record of `agent`, as stored, and the blob it names.
async fn first_record_blob(f: &StorageFixture, name: &str, agent: &str) -> BlobRef {
    let p = partition_for(agent, PARTITIONS);
    let records = timeout(T, f.storage().reader().read_partition(name, p, 0))
        .await
        .unwrap()
        .unwrap();
    let (_, first) = records
        .into_iter()
        .find(|(_, env)| env.agent_id == agent && env.seq == 1)
        .expect("the agent's first record");
    assert!(first.payload.is_empty(), "payload left in the record");
    let wire = first.blob.expect("the record holds a blob reference");
    BlobRef {
        hash: wire.hash.as_slice().try_into().unwrap(),
        size: wire.size,
        media_type: wire.media_type,
    }
}

/// Sends `Add{2}` to the agent through the CLI and waits for its output.
async fn add_and_wait(f: &StorageFixture, name: &str, agent: &str) {
    let out = truso(f, &["send", name, agent, ADD_2]).await;
    assert!(out.status.success(), "send failed: {}", stderr(&out));
    let out = truso(
        f,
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
    let (f, name, node) = counter_node("cli-send").await;
    let out = truso(f, &["send", &name, "acct-1", ADD_2]).await;
    assert!(out.status.success() && stdout(&out).starts_with("sent partition="));
    let p = partition_for("acct-1", PARTITIONS);
    assert!(stdout(&out).starts_with(&format!("sent partition={p} offset=0")));
    let out = truso(f, &["outputs", &name, "--max", "1", "--timeout", "90"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(stdout(&out).trim(), r#"acct-1 seq=3 {"value":2}"#);
    node.stop().await;
}

#[tokio::test]
async fn journal_prints_decoded_records_in_order() {
    let (f, name, node) = counter_node("cli-journal").await;
    add_and_wait(f, &name, "acct-1").await;
    add_and_wait(f, &name, "acct-2").await;
    let out = truso(f, &["journal", &name, "acct-1"]).await;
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
    let (f, name, node) = counter_node("cli-json").await;
    add_and_wait(f, &name, "acct-1").await;
    let out = truso(f, &["journal", &name, "acct-1", "--json"]).await;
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
async fn journal_prints_a_blob_ref() {
    let (f, name, node, _dir) = counter_node_with_blobs("cli-blob-ref").await;
    add_and_wait(f, &name, "acct-1").await;
    node.stop().await;
    let blob = first_record_blob(f, &name, "acct-1").await;
    assert_eq!(blob.size, ADD_2.len() as u64);

    let out = truso(f, &["journal", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let lines: Vec<_> = stdout(&out).lines().map(str::to_owned).collect();
    assert_eq!(lines.len(), 3, "{lines:?}");
    let expected = format!(" blob={}:{}", blob.hex(), blob.size);
    assert!(
        lines[0].starts_with("1 InputReceived ") && lines[0].ends_with(&expected),
        "{}",
        lines[0]
    );
    assert!(!lines[0].contains(ADD_2), "{}", lines[0]);
    // The 11-byte output stays in its record.
    assert!(lines[2].ends_with(r#"{"value":2}"#), "{}", lines[2]);

    let out = truso(f, &["journal", &name, "acct-1", "--json"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let lines: Vec<serde_json::Value> = stdout(&out)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines[0]["payload"], serde_json::Value::Null);
    assert_eq!(
        lines[0]["blob"],
        serde_json::json!({
            "hash": blob.hex(),
            "size": blob.size,
            "media_type": "application/json",
        })
    );
    assert_eq!(lines[2]["blob"], serde_json::Value::Null);
    assert_eq!(lines[2]["payload"], r#"{"value":2}"#);
}

#[tokio::test]
async fn journal_with_blob_dir_prints_the_payload() {
    let (f, name, node, dir) = counter_node_with_blobs("cli-blob-dir").await;
    add_and_wait(f, &name, "acct-1").await;
    node.stop().await;
    let dir = dir.path().to_str().unwrap();

    let out = truso(f, &["journal", &name, "acct-1", "--blob-dir", dir]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let lines: Vec<_> = stdout(&out).lines().map(str::to_owned).collect();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(
        lines[0].starts_with("1 InputReceived ") && lines[0].ends_with(ADD_2),
        "{}",
        lines[0]
    );
    assert!(!lines[0].contains("blob="), "{}", lines[0]);

    let out = truso(
        f,
        &["--blob-dir", dir, "journal", &name, "acct-1", "--json"],
    )
    .await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let first: serde_json::Value =
        serde_json::from_str(stdout(&out).lines().next().unwrap()).unwrap();
    assert_eq!(first["payload"], ADD_2);
    assert_eq!(first["blob"], serde_json::Value::Null);

    // A directory without the blob: a runtime error naming the record.
    let empty = tempfile::tempdir().unwrap();
    let empty = empty.path().to_str().unwrap();
    let out = truso(f, &["journal", &name, "acct-1", "--blob-dir", empty]).await;
    assert_eq!(out.status.code(), Some(1), "stdout: {}", stdout(&out));
    assert!(stderr(&out).contains("seq 1"), "{}", stderr(&out));
}

#[tokio::test]
async fn journal_for_unknown_agent_is_empty_success() {
    let (f, name, node) = counter_node("cli-empty").await;
    let out = truso(f, &["journal", &name, "nobody"]).await;
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).is_empty());
    node.stop().await;
}

#[tokio::test]
async fn outputs_filters_by_agent_and_times_out() {
    let (f, name, node) = counter_node("cli-filter").await;
    add_and_wait(f, &name, "acct-1").await;
    let started = Instant::now();
    let out = truso(
        f,
        &["outputs", &name, "--agent", "nobody", "--timeout", "2"],
    )
    .await;
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).is_empty());
    assert!(started.elapsed() < Duration::from_secs(5));
    node.stop().await;
}

/// `outputs` without `--timeout` follows until it is asked to stop: on
/// SIGTERM, as on Ctrl-C, it stops and exits with success. The signal is
/// sent once it has printed an output, so its handlers are installed.
#[tokio::test]
async fn outputs_stops_with_success_on_sigterm() {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let (f, name, node) = counter_node("cli-sigterm").await;
    add_and_wait(f, &name, "acct-1").await;
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_truso"));
    cmd.args(["outputs", &name]);
    for var in STORAGE_VARS {
        cmd.env_remove(var);
    }
    cmd.envs(f.node_env())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd.spawn().expect("spawn truso");
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let first = timeout(T, lines.next_line()).await.expect("no output line");
    assert!(first.unwrap().is_some(), "outputs ended before an output");
    let pid = child.id().expect("pid of a running child").to_string();
    let killed = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .expect("run kill");
    assert!(killed.success());
    let status = timeout(T, child.wait())
        .await
        .expect("truso did not stop on SIGTERM")
        .unwrap();
    assert_eq!(status.code(), Some(0), "{status}");
    node.stop().await;
}

#[tokio::test]
async fn send_with_command_id_sets_the_header() {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name("cli-cmdid"));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let out = truso(f, &["send", &name, "a", ADD_2, "--command-id", "c-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let p = partition_for("a", PARTITIONS);
    let records = timeout(T, storage.reader().read_commands(&name, p))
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
    let f = fixture().await;
    let name = f.unique_name("cli-raw");
    f.storage().ensure(&name, PARTITIONS).await.unwrap();
    let out = truso(f, &["send", &name, "a", "{not json", "--raw"]).await;
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).starts_with("sent partition="));
}

#[tokio::test]
async fn missing_bootstrap_is_a_usage_error_naming_the_variable() {
    let out = run(&[], &["journal", "counter", "a"]).await;
    assert_eq!(out.status.code(), Some(2));
    assert!(
        stderr(&out).contains("TRUSO_KAFKA_BOOTSTRAP"),
        "{}",
        stderr(&out)
    );
}

#[tokio::test]
async fn unknown_storage_is_a_usage_error() {
    let out = run(
        &[("TRUSO_STORAGE", "no-such-storage")],
        &["journal", "counter", "a"],
    )
    .await;
    assert_eq!(out.status.code(), Some(2));
    assert!(
        stderr(&out).contains("no-such-storage") && stderr(&out).contains("`kafka`"),
        "{}",
        stderr(&out)
    );
}

#[tokio::test]
async fn storage_postgres_is_accepted() {
    // Nothing listens on port 1: the backend is accepted, its settings are
    // read and the connection is tried and fails (a runtime error, after
    // the 1 s liveness timeout bounds the connection attempts).
    let password = "s3cret-pw";
    let url = format!("postgres://truso:{password}@127.0.0.1:1/truso");
    for (storage_env, args) in [
        (
            vec![("TRUSO_STORAGE", "postgres")],
            vec!["journal", "counter", "a"],
        ),
        (
            vec![],
            vec!["--storage", "postgres", "journal", "counter", "a"],
        ),
    ] {
        let mut env = storage_env;
        env.push(("TRUSO_POSTGRES_URL", url.as_str()));
        env.push(("TRUSO_LIVENESS_TIMEOUT_MS", "1000"));
        let out = run(&env, &args).await;
        let err = stderr(&out);
        assert_eq!(out.status.code(), Some(1), "{err}");
        assert!(!err.contains("unknown storage"), "{err}");
        assert!(!err.contains(password), "{err}");
        assert!(!err.contains(&url), "{err}");
        assert!(err.contains("connection"), "{err}");
    }
}

#[tokio::test]
async fn unknown_agent_type_is_a_runtime_error() {
    let f = fixture().await;
    let out = truso(f, &["journal", "no-such-type", "a"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("no-such-type"), "{}", stderr(&out));
}

#[tokio::test]
async fn dead_prints_one_line_per_dead_lettered_record() {
    let (f, name, node) = counter_node("cli-dead").await;
    let out = truso(f, &["dead", &name]).await;
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).is_empty());

    let storage = f.storage();
    let producer = storage.command_sink(&name).unwrap();
    let misplaced = (partition_for("acct-1", PARTITIONS) + 1) % PARTITIONS;
    let (_, offset) = producer
        .send_to_partition(misplaced, "acct-1", ADD_2.as_bytes(), &[])
        .await
        .unwrap();
    let (_, keyless) = producer.send_raw(0, None, b"x", &[]).await.unwrap();
    let deadline = Instant::now() + T;
    while storage.reader().read_dead(&name).await.unwrap().len() < 2 {
        assert!(Instant::now() < deadline, "records were not dead-lettered");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    node.stop().await;

    let out = truso(f, &["dead", &name]).await;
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
    let f = fixture().await;
    let out = truso(f, &["dead", "no-such-type"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("no-such-type"), "{}", stderr(&out));
}

#[tokio::test]
async fn owners_prints_the_node_of_each_partition_sorted() {
    let (f, name, node) = counter_node("cli-owners").await;
    let expected: String = (0..PARTITIONS)
        .map(|p| format!("{p}  cli-node  127.0.0.1:7000\n"))
        .collect();
    // The node publishes as it opens each partition: poll until all are there.
    let printed = timeout(T, async {
        loop {
            let out = truso(f, &["owners", &name]).await;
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
    let f = fixture().await;
    let out = truso(f, &["owners", &f.unique_name("cli-no-such")]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("agent type"), "{}", stderr(&out));
}
