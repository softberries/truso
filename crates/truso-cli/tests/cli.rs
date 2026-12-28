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
use truso_core::{Envelope, Kind};
use truso_runtime::{AgentOptions, BlobOptions, Node, RuntimeError};
use truso_storage::{DeadReason, headers, partition_for};
use truso_testkit::{StorageFixture, change_keys};

/// The gateway end to end, with the helpers of this file.
#[path = "cli/gateway.rs"]
mod gateway;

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

// ---- Encryption and erase ----------------------------------------------------

/// An `Add` command whose amount is [`MARK`]: it is in the input record's
/// payload, the event's and the output's.
const ADD_MARKED: &str = r#"{"Add":{"amount":731953}}"#;
/// What [`ADD_MARKED`] holds that must not be printed for an agent whose
/// records cannot be opened.
const MARK: &str = "731953";

/// An encrypted counter agent type with its storage set up and a node
/// processing it.
async fn encrypted_counter_node(prefix: &str) -> (&'static StorageFixture, String, Running) {
    let f = fixture().await;
    let name = f.unique_name(prefix);
    let storage = f.storage();
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let node = Node::builder()
        .storage(storage)
        .node_id("cli-node")
        .register::<Counter>(AgentOptions::new(PARTITIONS).name(&name).encrypted(true))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    (f, name, Running { stop, handle })
}

/// Sends `payload` to the agent through the CLI and waits for its output.
async fn send_and_wait(f: &StorageFixture, name: &str, agent: &str, payload: &str) {
    let out = truso(f, &["send", name, agent, payload]).await;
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

/// The journal records of `agent`, as stored, in seq order.
async fn stored(f: &StorageFixture, name: &str, agent: &str) -> Vec<Envelope> {
    let p = partition_for(agent, PARTITIONS);
    let records = timeout(T, f.storage().reader().read_partition(name, p, 0))
        .await
        .unwrap()
        .unwrap();
    let mut of: Vec<Envelope> = records
        .into_iter()
        .map(|(_, env)| env)
        .filter(|env| env.agent_id == agent)
        .collect();
    of.sort_by_key(|env| env.seq);
    of
}

/// Waits until the journal of `agent` holds its `Erased` record.
async fn wait_erased(f: &StorageFixture, name: &str, agent: &str) {
    timeout(T, async {
        while !stored(f, name, agent)
            .await
            .iter()
            .any(|env| env.kind() == Kind::Erased)
        {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the agent was not erased");
}

/// `bytes` as lowercase hex.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Asserts that `printed` holds no ciphertext of `records` as text: the
/// hex of any sealed payload, or a sealed payload read as text.
fn assert_no_ciphertext(printed: &str, records: &[Envelope]) {
    for env in records.iter().filter(|env| env.encryption.is_some()) {
        assert!(!printed.contains(&hex(&env.payload)), "{printed}");
        let lossy = String::from_utf8_lossy(&env.payload);
        assert!(!printed.contains(lossy.as_ref()), "{printed}");
    }
}

#[tokio::test]
async fn erase_command_erases_the_agent() {
    let (f, name, node) = encrypted_counter_node("cli-erase").await;
    send_and_wait(f, &name, "acct-1", ADD_MARKED).await;
    let out = truso(f, &["erase", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    // The add was the partition's first command, the erase its second.
    let p = partition_for("acct-1", PARTITIONS);
    assert_eq!(
        stdout(&out),
        format!("erase command sent to {name}/acct-1 (partition {p}, offset 1)\n")
    );
    wait_erased(f, &name, "acct-1").await;
    let records = stored(f, &name, "acct-1").await;
    let last = records.last().unwrap();
    assert_eq!((last.seq, last.kind()), (4, Kind::Erased));
    // Caused by the command the CLI sent (its payload and headers are
    // blanked by the erase on PostgreSQL, so they are not read back).
    let cause = last.cause.as_ref().expect("a cause");
    assert_eq!((cause.partition, cause.offset), (p, 1));
    node.stop().await;
}

/// The header value `key` of a stored command record, as text.
fn header<'a>(rec: &'a truso_storage::CommandRecord, key: &str) -> Option<&'a str> {
    rec.headers
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| std::str::from_utf8(v).unwrap())
}

#[tokio::test]
async fn regenerate_command_sends_the_control_record() {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name("cli-regen"));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let p = partition_for("acct-1", PARTITIONS);

    let out = truso(f, &["regenerate", &name, "acct-1", "--generator", "other"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(
        stdout(&out),
        format!("regenerate command sent to {name}/acct-1 (partition {p}, offset 0)\n")
    );
    let out = truso(f, &["regenerate", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(
        stdout(&out),
        format!("regenerate command sent to {name}/acct-1 (partition {p}, offset 1)\n")
    );

    let records = timeout(T, storage.reader().read_commands(&name, p))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(records.len(), 2);
    let (with, without) = (records[0].as_ref().unwrap(), records[1].as_ref().unwrap());
    for rec in [with, without] {
        assert_eq!(rec.agent_id, "acct-1");
        assert!(rec.payload.is_empty());
        assert_eq!(
            header(rec, headers::CONTROL),
            Some(headers::CONTROL_REGENERATE)
        );
    }
    assert_eq!(header(with, headers::GENERATOR), Some("other"));
    assert_eq!(header(without, headers::GENERATOR), None);

    let out = truso(f, &["regenerate", "no-such-type", "a"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("agent type no-such-type"),
        "{}",
        stderr(&out)
    );
}

#[tokio::test]
async fn regenerate_help_lists_the_outcomes() {
    let out = run(&[], &["regenerate", "--help"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let help = stdout(&out);
    assert!(help.contains("does not wait"), "{help}");
    for kind in [
        "LlmResult",
        "ContextViewUpdated",
        "LlmFailed",
        "InputRejected",
    ] {
        assert!(help.contains(kind), "{kind}: {help}");
    }
    assert!(help.contains("could not use the result"), "{help}");
    for reason in [
        "no_view",
        "unknown_generator",
        "compaction_running",
        "journal_truncated",
        "journal_unreadable",
        "summary_unusable",
        "key_missing",
        "nothing_to_summarise",
        "provider_failed",
    ] {
        assert!(help.contains(reason), "{reason}: {help}");
    }
}

#[tokio::test]
async fn reply_command_sends_the_human_input_record() {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name("cli-reply"));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let p = partition_for("acct-1", PARTITIONS);

    let out = truso(
        f,
        &["reply", &name, "acct-1", "acct-1:w3", r#"{"ok":true}"#],
    )
    .await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    assert_eq!(
        stdout(&out),
        format!("reply sent to {name}/acct-1 wait acct-1:w3 (partition {p}, offset 0)\n")
    );

    let records = timeout(T, storage.reader().read_commands(&name, p))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(records.len(), 1);
    let rec = records[0].as_ref().unwrap();
    assert_eq!(rec.agent_id, "acct-1");
    assert_eq!(rec.payload, br#"{"ok":true}"#);
    assert_eq!(header(rec, headers::KIND), Some(headers::KIND_HUMAN_INPUT));
    assert_eq!(header(rec, headers::WAIT_ID), Some("acct-1:w3"));

    let out = truso(f, &["reply", "no-such-type", "a", "a:w1", "{}"]).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("agent type no-such-type"),
        "{}",
        stderr(&out)
    );
}

#[tokio::test]
async fn reply_refuses_invalid_json() {
    let out = truso_with_bootstrap(
        "localhost:1",
        &["reply", "counter", "a", "a:w1", "{secret-not-json"],
    )
    .await;
    assert_eq!(out.status.code(), Some(2));
    let err = stderr(&out);
    assert!(err.contains("not valid JSON"), "{err}");
    assert!(!err.contains("secret-not-json"), "{err}");
}

#[tokio::test]
async fn reply_help_names_the_outcomes() {
    let out = run(&[], &["reply", "--help"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let help = stdout(&out);
    for text in [
        "does not wait",
        "InputRejected",
        "wait_not_open",
        "leaves the wait open",
        "truso journal",
    ] {
        assert!(help.contains(text), "{text}: {help}");
    }
}

#[tokio::test]
async fn erase_help_says_it_is_asynchronous() {
    let out = run(&[], &["erase", "--help"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let help = stdout(&out);
    assert!(help.contains("does not wait"), "{help}");
    assert!(help.contains("truso journal"), "{help}");
}

#[tokio::test]
async fn journal_prints_decrypted_payloads_of_a_live_encrypted_agent() {
    let (f, name, node) = encrypted_counter_node("cli-enc-live").await;
    send_and_wait(f, &name, "acct-1", ADD_MARKED).await;
    node.stop().await;
    // Stored sealed.
    let records = stored(f, &name, "acct-1").await;
    assert_eq!(records.len(), 3);
    assert!(records.iter().all(|env| env.encryption.is_some()));
    assert!(
        records
            .iter()
            .all(|env| !String::from_utf8_lossy(&env.payload).contains(MARK))
    );

    let out = truso(f, &["journal", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let lines: Vec<_> = stdout(&out).lines().map(str::to_owned).collect();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(
        lines[0].starts_with("1 InputReceived ") && lines[0].ends_with(ADD_MARKED),
        "{}",
        lines[0]
    );
    assert!(lines[2].ends_with(r#"{"value":731953}"#), "{}", lines[2]);
    assert_no_ciphertext(&stdout(&out), &records);

    let out = truso(f, &["journal", &name, "acct-1", "--json"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let first: serde_json::Value =
        serde_json::from_str(stdout(&out).lines().next().unwrap()).unwrap();
    assert_eq!(first["payload"], ADD_MARKED);
}

#[tokio::test]
async fn journal_prints_erased_for_an_erased_agent() {
    let (f, name, node) = encrypted_counter_node("cli-enc-erased").await;
    send_and_wait(f, &name, "acct-1", ADD_MARKED).await;
    let sealed = stored(f, &name, "acct-1").await;
    let out = truso(f, &["erase", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    wait_erased(f, &name, "acct-1").await;
    node.stop().await;

    let out = truso(f, &["journal", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let printed = stdout(&out);
    let lines: Vec<_> = printed.lines().collect();
    assert_eq!(lines.len(), 4, "{lines:?}");
    // Every record before `Erased` too.
    for line in &lines[..3] {
        assert!(line.ends_with(" <erased>"), "{line}");
    }
    assert!(lines[3].starts_with("4 Erased "), "{}", lines[3]);
    assert!(!printed.contains(MARK), "{printed}");
    assert!(!printed.contains("<encrypted>"), "{printed}");
    assert_no_ciphertext(&printed, &sealed);

    let out = truso(f, &["journal", &name, "acct-1", "--json"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let first: serde_json::Value =
        serde_json::from_str(stdout(&out).lines().next().unwrap()).unwrap();
    assert_eq!(first["payload"], "<erased>");
}

#[tokio::test]
async fn journal_prints_encrypted_when_the_key_is_missing_without_erase() {
    let (f, name, node) = encrypted_counter_node("cli-enc-lost").await;
    send_and_wait(f, &name, "acct-1", ADD_MARKED).await;
    node.stop().await;
    let sealed = stored(f, &name, "acct-1").await;
    let p = partition_for("acct-1", PARTITIONS);
    change_keys(f.storage().as_ref(), &name, PARTITIONS, p, |w| {
        w.delete_key("acct-1")
    })
    .await;

    let out = truso(f, &["journal", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let printed = stdout(&out);
    let lines: Vec<_> = printed.lines().collect();
    assert_eq!(lines.len(), 3, "{lines:?}");
    for line in &lines {
        assert!(line.ends_with(" <encrypted>"), "{line}");
    }
    assert!(!printed.contains(MARK), "{printed}");
    assert!(!printed.contains("<erased>"), "{printed}");
    assert_no_ciphertext(&printed, &sealed);
}

#[tokio::test]
async fn journal_prints_rejection_code_of_an_encrypted_type_without_keys() {
    let (f, name, node) = encrypted_counter_node("cli-enc-code").await;
    for _ in 0..2 {
        let out = truso(
            f,
            &["send", &name, "acct-1", ADD_MARKED, "--command-id", "c-1"],
        )
        .await;
        assert!(out.status.success(), "send failed: {}", stderr(&out));
    }
    timeout(T, async {
        while !stored(f, &name, "acct-1")
            .await
            .iter()
            .any(|env| env.kind() == Kind::InputRejected)
        {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the duplicate was not rejected");
    node.stop().await;
    let sealed = stored(f, &name, "acct-1").await;
    let p = partition_for("acct-1", PARTITIONS);
    change_keys(f.storage().as_ref(), &name, PARTITIONS, p, |w| {
        w.delete_key("acct-1")
    })
    .await;

    let out = truso(f, &["journal", &name, "acct-1"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let printed = stdout(&out);
    let lines: Vec<_> = printed.lines().collect();
    assert_eq!(lines.len(), 4, "{lines:?}");
    assert!(lines[3].starts_with("4 InputRejected "), "{}", lines[3]);
    assert!(
        lines[3].ends_with(r#" reason="duplicate_command" <encrypted>"#),
        "{}",
        lines[3]
    );
    assert!(!printed.contains(MARK), "{printed}");
    assert_no_ciphertext(&printed, &sealed);

    let out = truso(f, &["journal", &name, "acct-1", "--json"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let last: serde_json::Value =
        serde_json::from_str(stdout(&out).lines().last().unwrap()).unwrap();
    assert_eq!(last["reason"], "duplicate_command");
    assert_eq!(last["payload"], "<encrypted>");
}

#[tokio::test]
async fn dead_prints_decrypted_or_placeholder() {
    let (f, name, node) = encrypted_counter_node("cli-enc-dead").await;
    let storage = f.storage();
    let sink = storage.command_sink(&name).unwrap();
    // A command naming a blob by an invalid reference is dead-lettered
    // `blob_missing`, its payload sealed with its agent's key.
    let (live, erased, lost) = ("live-1", "erased-1", "lost-1");
    for agent in [live, erased, lost] {
        sink.send(
            agent,
            ADD_MARKED.as_bytes(),
            &[(headers::BLOB, "not-a-ref")],
        )
        .await
        .unwrap();
    }
    let dead = timeout(T, async {
        loop {
            let dead = storage.reader().read_dead(&name).await.unwrap();
            if dead.len() >= 3 {
                return dead;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("three dead letters");
    for rec in &dead {
        assert_eq!(rec.reason, DeadReason::BlobMissing);
        assert!(rec.headers.iter().any(|(k, _)| k == headers::DEAD_ENC));
        assert!(!String::from_utf8_lossy(&rec.payload).contains(MARK));
    }
    let out = truso(f, &["erase", &name, erased]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    wait_erased(f, &name, erased).await;
    node.stop().await;
    let p = partition_for(lost, PARTITIONS);
    change_keys(storage.as_ref(), &name, PARTITIONS, p, |w| {
        w.delete_key(lost)
    })
    .await;

    let out = truso(f, &["dead", &name]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let printed = stdout(&out);
    let line_of = |agent: &str| {
        let key = format!("key=\"{agent}\"");
        printed
            .lines()
            .find(|l| l.contains(&key))
            .unwrap_or_else(|| panic!("no line of {agent}: {printed}"))
            .to_owned()
    };
    let shown = line_of(live);
    assert!(
        shown.ends_with(&format!(" decrypted={ADD_MARKED:?}")),
        "{shown}"
    );
    assert!(line_of(erased).ends_with(" <erased>"), "{printed}");
    assert!(line_of(lost).ends_with(" <encrypted>"), "{printed}");
    assert_eq!(printed.matches(MARK).count(), 1, "{printed}");
    for rec in &dead {
        assert!(!printed.contains(&hex(&rec.payload)), "{printed}");
        let lossy = String::from_utf8_lossy(&rec.payload);
        assert!(!printed.contains(lossy.as_ref()), "{printed}");
    }
}

/// The `token: …` and `sha256: …` that `truso gateway token` prints.
async fn gateway_token() -> (String, String) {
    let out = run(&[], &["gateway", "token"]).await;
    assert!(out.status.success(), "stderr: {}", stderr(&out));
    let printed = stdout(&out);
    let lines: Vec<_> = printed.lines().collect();
    assert_eq!(lines.len(), 2, "two lines");
    let token = lines[0].strip_prefix("token: ").expect("token line");
    let sha = lines[1].strip_prefix("sha256: ").expect("sha256 line");
    (token.to_owned(), sha.to_owned())
}

fn is_lower_hex_64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[tokio::test]
async fn gateway_token_prints_a_token_and_its_hash() {
    let (token, sha) = gateway_token().await;
    assert!(is_lower_hex_64(
        token.strip_prefix("truso_").expect("prefix")
    ));
    assert!(is_lower_hex_64(&sha));
    assert_ne!(gateway_token().await.0, token);
}

#[tokio::test]
async fn gateway_refuses_to_start_without_tokens() {
    // No storage is configured: the refusal comes before it is opened.
    let out = run(&[], &["gateway", "--types", "counter"]).await;
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(2), "{err}");
    assert!(
        err.contains("--tokens") && err.contains("--insecure-no-auth"),
        "{err}"
    );
    assert!(!err.contains("TRUSO_KAFKA_BOOTSTRAP"), "{err}");

    // A bad tokens file is refused without quoting it.
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("tokens.toml");
    let sha = "a".repeat(64);
    std::fs::write(
        &file,
        format!("[[token]]\nname = \"app\"\nsha256 = \"{sha}"),
    )
    .unwrap();
    let file = file.to_str().unwrap();
    let out = run(&[], &["gateway", "--types", "counter", "--tokens", file]).await;
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(2), "{err}");
    assert!(err.contains("line 3") && !err.contains("aaaa"), "{err}");
}

#[tokio::test]
async fn gateway_refuses_no_auth_on_a_non_loopback_address() {
    let f = fixture().await;
    let name = f.unique_name("cli-gw-open");
    f.storage().ensure(&name, PARTITIONS).await.unwrap();
    let args = [
        "gateway",
        "--listen",
        "0.0.0.0:0",
        "--types",
        &name,
        "--insecure-no-auth",
    ];
    let out = truso(f, &args).await;
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("loopback"), "{err}");
}

#[tokio::test]
async fn gateway_refuses_an_unknown_type() {
    let f = fixture().await;
    let args = [
        "gateway",
        "--listen",
        "127.0.0.1:0",
        "--types",
        "no-such-type",
        "--insecure-no-auth",
    ];
    let out = truso(f, &args).await;
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("no-such-type"), "{err}");
}

/// The status and body of `GET path` at `addr`; `None` if nothing answers.
async fn http_get(addr: &str, path: &str) -> Option<(u16, String)> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut socket = tokio::net::TcpStream::connect(addr).await.ok()?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    socket.write_all(request.as_bytes()).await.ok()?;
    let mut response = String::new();
    timeout(T, socket.read_to_string(&mut response))
        .await
        .expect("no response")
        .ok()?;
    let status = response.split(' ').nth(1)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n")?.1.to_owned();
    Some((status, body))
}

#[tokio::test]
async fn gateway_serves_healthz_and_stops_on_sigterm() {
    let f = fixture().await;
    let name = f.unique_name("cli-gw");
    f.storage().ensure(&name, PARTITIONS).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("tokens.toml");
    let (_, sha) = gateway_token().await;
    std::fs::write(
        &file,
        format!(
            "[[token]]\nname = \"app\"\nsha256 = \"{sha}\"\nroles = [\"send\"]\ntypes = [\"*\"]\n"
        ),
    )
    .unwrap();
    // The CLI cannot report a port it chose: take one that is free now.
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_truso"));
    cmd.args(["gateway", "--listen", &addr, "--types", &name, "--tokens"])
        .arg(&file);
    for var in STORAGE_VARS {
        cmd.env_remove(var);
    }
    cmd.envs(f.node_env()).kill_on_drop(true);
    let mut child = cmd.spawn().expect("spawn truso");
    let deadline = Instant::now() + T;
    let health = loop {
        if let Some(response) = http_get(&addr, "/healthz").await {
            break response;
        }
        assert!(
            child.try_wait().unwrap().is_none(),
            "the gateway exited before answering"
        );
        assert!(Instant::now() < deadline, "no /healthz");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(health, (200, r#"{"status":"ok"}"#.to_owned()));
    // Ready once it follows every partition.
    loop {
        let (status, body) = http_get(&addr, "/readyz").await.expect("readyz");
        if status == 200 {
            break;
        }
        assert_eq!(status, 503, "{body}");
        assert!(body.contains(r#""code":"not_ready""#), "{body}");
        assert!(Instant::now() < deadline, "not ready");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (status, body) = http_get(&addr, "/v1/nothing").await.expect("an answer");
    assert_eq!(status, 404);
    assert!(body.contains(r#""code":"not_found""#), "{body}");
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
}

/// SIGTERM while the gateway still asks an unreachable storage about its
/// types ends the process: not only once the storage call gives up.
#[tokio::test]
async fn gateway_stops_on_sigterm_during_startup() {
    let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_truso"));
    cmd.args(["gateway", "--listen", "127.0.0.1:0", "--types", "counter"])
        .arg("--insecure-no-auth");
    for var in STORAGE_VARS {
        cmd.env_remove(var);
    }
    // Nothing listens on port 1: the question is never answered.
    cmd.env("TRUSO_KAFKA_BOOTSTRAP", "127.0.0.1:1")
        .kill_on_drop(true);
    let mut child = cmd.spawn().expect("spawn truso");
    // Nothing tells us the signal handlers are installed: give it time.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(child.try_wait().unwrap().is_none(), "the gateway exited");
    let pid = child.id().expect("pid of a running child").to_string();
    let killed = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .expect("run kill");
    assert!(killed.success());
    let status = timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("truso did not stop on SIGTERM")
        .unwrap();
    assert_eq!(status.code(), Some(0), "{status}");
}
