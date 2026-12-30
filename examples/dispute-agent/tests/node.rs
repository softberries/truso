//! The demo's processes, for real: `world`, `dispute-node` and
//! `truso gateway` on the storage `TRUSO_TEST_STORAGE` selects (which needs
//! Docker), driven by the `feeder`. The `truso` binary is the one `TRUSO_BIN`
//! names, or else it is built once.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use dispute_agent::amount_cents;
use dispute_agent::world::PROOF_BYTES;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep, timeout};
use truso_client::{Client, PageOptions, SendOptions, Wait};
use truso_testkit::{StorageFixture, free_address};

/// The deadline of every wait but the ones below.
const T: Duration = Duration::from_secs(90);
/// Building the `truso` binary from nothing.
const BUILD: Duration = Duration::from_secs(1200);

const SEED: u64 = 7;
const COUNT: usize = 20;
const MERCHANTS: usize = 3;
/// What every cardholder name holds.
const MARKER: &str = "CARDHOLDER-";

fn dispute_id(n: usize) -> String {
    format!("cb-{SEED}-{n}")
}

/// A child process with its stdout and stderr in one file, killed on drop.
struct Service {
    name: &'static str,
    child: Child,
    log: PathBuf,
}

impl Service {
    fn spawn(name: &'static str, dir: &Path, mut command: Command) -> Service {
        let log = dir.join(format!("{name}.log"));
        let file = File::create(&log).expect("a log file");
        let child = command
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .stdin(Stdio::null())
            .stdout(file.try_clone().expect("a log file"))
            .stderr(file)
            .kill_on_drop(true)
            .spawn()
            .unwrap_or_else(|e| panic!("{name} does not start: {e}"));
        Service { name, child, log }
    }

    fn output(&self) -> String {
        String::from_utf8_lossy(&fs::read(&self.log).unwrap_or_default()).into_owned()
    }

    /// The `address=` of the first log line that holds `message`.
    async fn address(&mut self, message: &str) -> String {
        let deadline = Instant::now() + T;
        loop {
            let found = self.output().lines().find_map(|line| {
                let (_, rest) = line.split_once(message)?;
                let (_, address) = rest.split_once("address=")?;
                Some(address.split_whitespace().next()?.to_owned())
            });
            if let Some(address) = found {
                return address;
            }
            let ended = self.child.try_wait().expect("the child's status");
            assert!(
                ended.is_none() && Instant::now() < deadline,
                "{} did not say {message:?} ({ended:?}):\n{}",
                self.name,
                self.output()
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// Stops it with SIGTERM and expects a clean exit.
    async fn stop(&mut self) {
        let pid = self.child.id().expect("running").to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status().await;
        assert!(sent.expect("kill").success());
        let status = timeout(T, self.child.wait()).await;
        let status = status.expect("does not stop").expect("status");
        assert!(
            status.success(),
            "{}: {status}\n{}",
            self.name,
            self.output()
        );
    }
}

/// The `truso` binary of this workspace.
async fn truso_binary() -> PathBuf {
    if let Some(named) = std::env::var_os("TRUSO_BIN") {
        return PathBuf::from(named);
    }
    let build = Command::new(env!("CARGO"))
        .args(["build", "-p", "truso-cli", "--message-format=json"])
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .output();
    let built = timeout(BUILD, build).await;
    let built = built.expect("not built in time").expect("cargo");
    assert!(built.status.success(), "truso-cli does not build");
    String::from_utf8_lossy(&built.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|message| message["target"]["name"] == "truso")
        .find_map(|message| message["executable"].as_str().map(PathBuf::from))
        .expect("cargo named no executable")
}

/// Runs `command` to its end; returns its exit status, stdout and stderr.
async fn run(mut command: Command) -> (bool, String, String) {
    let done = command.stdin(Stdio::null()).kill_on_drop(true).output();
    let done = timeout(T * 3, done)
        .await
        .expect("does not end")
        .expect("run");
    (
        done.status.success(),
        String::from_utf8_lossy(&done.stdout).into_owned(),
        String::from_utf8_lossy(&done.stderr).into_owned(),
    )
}

/// The outputs stored for an agent, as JSON.
async fn outputs(client: &Client, agent_type: &str, id: &str) -> Vec<Value> {
    let agent = client.agent(agent_type, id);
    let mut stream = agent.outputs(PageOptions::default()).into_stream();
    let mut found = Vec::new();
    while let Some(item) = timeout(T, stream.next()).await.expect("a listing") {
        let payload = item.expect("an output").payload.expect("a JSON payload");
        found.push(payload.to_value().expect("JSON"));
    }
    found
}

/// The outputs of an agent, once `done` holds of them.
async fn outputs_until(
    client: &Client,
    agent_type: &str,
    id: &str,
    what: &str,
    done: impl Fn(&[Value]) -> bool,
) -> Vec<Value> {
    let deadline = Instant::now() + T;
    loop {
        let found = outputs(client, agent_type, id).await;
        if done(&found) {
            return found;
        }
        assert!(Instant::now() < deadline, "{what} of {id}: {found:?}");
        sleep(Duration::from_millis(200)).await;
    }
}

fn types(outputs: &[Value]) -> Vec<&str> {
    outputs.iter().filter_map(|o| o["type"].as_str()).collect()
}

async fn get(url: &str) -> String {
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client");
    let response = client.get(url).timeout(T).send().await.expect("an answer");
    assert_eq!(response.status().as_u16(), 200, "{url}");
    response.text().await.expect("a body")
}

/// Every file under `dir`.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).expect("a directory") {
        let path = entry.expect("an entry").path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.push(path);
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread")]
async fn the_demo_processes_handle_the_feeders_chargebacks() {
    let truso = truso_binary().await;
    let fixture = StorageFixture::start().await;
    let backend = fixture.node_env();
    let dir =
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("node-{}", std::process::id()));
    let (state, blobs) = (dir.join("state"), dir.join("blobs"));
    fs::create_dir_all(&state).expect("a directory");

    let mut command = Command::new(env!("CARGO_BIN_EXE_world"));
    command.env("WORLD_LISTEN", "127.0.0.1:0");
    let mut world = Service::spawn("world", &dir, command);
    let world_url = format!("http://{}", world.address("world is listening").await);

    let mut command = Command::new(env!("CARGO_BIN_EXE_dispute-node"));
    command
        .envs(backend.clone())
        .env_remove("TRUSO_MODEL")
        .env_remove("TRUSO_STORE")
        .env("TRUSO_LLM", "scripted")
        .env("TRUSO_PARTITIONS", "4")
        .env("TRUSO_NODE_ID", "node-under-test")
        .env("TRUSO_STATE_DIR", &state)
        .env("WORLD_URL", &world_url)
        .env("DEMO_BLOB_DIR", &blobs)
        .env("DEMO_METRICS_LISTEN", "127.0.0.1:0")
        .env("DEMO_IDLE_AFTER_S", "2")
        .env("DEMO_SNAPSHOT_EVERY", "5")
        .env("DEMO_MAX_TURNS", "4")
        .env("DEMO_DIGEST_EVERY_S", "3");
    let mut node = Service::spawn("node", &dir, command);
    let metrics = format!(
        "http://{}/metrics",
        node.address("metrics are served").await
    );

    let (token, sha256) = truso_gateway::new_token();
    let tokens = dir.join("tokens.toml");
    let file = format!(
        "[[token]]\nname = \"test\"\nsha256 = \"{sha256}\"\nroles = [\"send\", \"read\"]\n\
         types = [\"dispute\", \"merchant\"]\n"
    );
    fs::write(&tokens, file).expect("the tokens file");

    // The gateway refuses to start until the node has set the types up, and
    // its port is probed before it binds it: try again on a new one.
    let deadline = Instant::now() + T;
    let (mut gateway, url) = loop {
        let address = free_address();
        let mut command = Command::new(&truso);
        command
            .envs(backend.clone())
            .args(["gateway", "--types", "dispute,merchant"])
            .args(["--listen", &address.to_string(), "--tokens"])
            .arg(&tokens);
        let mut gateway = Service::spawn("gateway", &dir, command);
        let url = format!("http://{address}");
        let client = Client::new(&url, None).expect("a client");
        loop {
            if gateway.child.try_wait().expect("status").is_some() {
                break;
            }
            if client.ready().await {
                break;
            }
            assert!(Instant::now() < deadline, "{}", gateway.output());
            sleep(Duration::from_millis(100)).await;
        }
        if gateway.child.try_wait().expect("status").is_none() {
            break (gateway, url);
        }
        assert!(Instant::now() < deadline, "{}", gateway.output());
        sleep(Duration::from_millis(500)).await;
    };

    let feeder = |token: &str, count: usize| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_feeder"));
        command
            .env("DEMO_TOKEN", token)
            .args(["--gateway", &url, "--token-env", "DEMO_TOKEN"])
            .args(["--count", &count.to_string()])
            .args(["--merchants", &MERCHANTS.to_string()])
            .args(["--seed", &SEED.to_string()])
            .args(["--duplicates", "--shuffle"]);
        command
    };
    let (ok, stdout, stderr) = run(feeder(&token, COUNT)).await;
    let feeder_output = format!("{stdout}{stderr}");
    assert!(ok, "the feeder failed:\n{feeder_output}");
    let mut outcomes: HashMap<String, Vec<String>> = HashMap::new();
    for line in stdout.lines() {
        let line: Value = serde_json::from_str(line).expect("a JSON line");
        outcomes
            .entry(line["event_id"].as_str().expect("event_id").to_owned())
            .or_default()
            .push(line["outcome"].as_str().expect("outcome").to_owned());
    }
    assert_eq!(outcomes.len(), COUNT, "{outcomes:?}");
    for (event, mut seen) in outcomes {
        seen.sort();
        assert_eq!(seen, ["accepted", "duplicate"], "{event}");
    }

    let client = Client::new(&url, Some(&token)).expect("a client");
    let mut classes: BTreeMap<&str, usize> = BTreeMap::new();
    for n in 0..COUNT {
        let id = dispute_id(n);
        let amount = amount_cents(&id);
        let (class, last) = match amount {
            ..2_500 => ("accept", "decided"),
            2_500..=50_000 => ("fight", "submitted"),
            _ => ("wait", "needs_merchant"),
        };
        *classes.entry(class).or_default() += 1;
        let found =
            outputs_until(&client, "dispute", &id, last, |o| types(o).contains(&last)).await;
        let seen = types(&found);
        assert_eq!(
            seen.iter().filter(|t| **t == "opened").count(),
            1,
            "{found:?}"
        );
        assert!(!seen.contains(&"needs_human"), "{id}: {found:?}");
        if class == "accept" {
            assert!(!seen.contains(&"submitted"), "{id}: {found:?}");
        }
    }
    assert_eq!(
        classes,
        BTreeMap::from([("accept", 4), ("fight", 8), ("wait", 8)])
    );

    // A long exchange is compacted: the model is asked for a summary.
    let waiting = client.agent("dispute", &dispute_id(6));
    for n in 0..4 {
        let note = json!({"MerchantNote": {"text": format!("question {n}")}});
        let options = SendOptions::default().wait(Wait::Processed);
        let sent = timeout(T, waiting.send(note, options)).await;
        sent.expect("in time").expect("a note");
        outputs_until(&client, "dispute", &dispute_id(6), "an answer", |o| {
            types(o).iter().filter(|t| **t == "note_answered").count() > n
        })
        .await;
    }
    let ledger: Value =
        serde_json::from_str(&get(&format!("{world_url}/ledger")).await).expect("the ledger");
    let llm = ledger["llm"].as_array().expect("llm calls");
    assert!(llm.iter().any(|c| c["kind"] == "summary"), "{llm:?}");

    // Which state version the node binary was built at.
    let options = SendOptions::default().wait(Wait::Processed);
    let sent = timeout(T, waiting.send(json!("Report"), options)).await;
    sent.expect("in time").expect("a report");
    let found = outputs_until(&client, "dispute", &dispute_id(6), "report", |o| {
        types(o).contains(&"report")
    })
    .await;
    let report = found
        .iter()
        .find(|o| o["type"] == "report")
        .expect("report");
    assert_eq!(report.get("risk_band").is_some(), cfg!(feature = "v2"));

    // The merchant's recurring digest, at the configured interval.
    outputs_until(&client, "merchant", "merchant-0", "a digest", |o| {
        types(o).contains(&"digest")
    })
    .await;

    // The proof of delivery went through the blob store, sealed, and its
    // dispute completed (asserted above: cb-7-2 is fought directly).
    let mut command = Command::new(&truso);
    command
        .envs(backend.clone())
        .args(["journal", "dispute", &dispute_id(2), "--json"]);
    let (ok, journal, errors) = run(command).await;
    assert!(ok, "{errors}");
    let large: Vec<(String, usize)> = journal
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("a record"))
        .filter(|record| record["kind"] == "ToolResult")
        .filter_map(|record| {
            let hash = record["blob"]["hash"].as_str()?.to_owned();
            let size = usize::try_from(record["blob"]["size"].as_u64()?).ok()?;
            Some((hash, size))
        })
        .filter(|(_, size)| *size > PROOF_BYTES)
        .collect();
    assert_eq!(large.len(), 1, "one large blob, the shipment's:\n{journal}");
    let stored = files(&blobs);
    for (hash, size) in &large {
        let file = stored
            .iter()
            .find(|path| path.to_string_lossy().contains(hash.as_str()))
            .unwrap_or_else(|| panic!("blob {hash} is not in {stored:?}"));
        let bytes = fs::read(file).expect("a blob");
        assert_eq!(bytes.len(), *size);
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains("PROOF OF DELIVERY") && !text.contains(MARKER));
    }

    // Idle disputes leave memory.
    let deadline = Instant::now() + T;
    loop {
        let text = get(&metrics).await;
        if text.contains("truso_resident_agents") && text.contains("truso_passivated_total") {
            break;
        }
        assert!(Instant::now() < deadline, "metrics:\n{text}");
        sleep(Duration::from_millis(200)).await;
    }

    // A refused feeder fails, and says why without the token.
    let (wrong, _) = truso_gateway::new_token();
    let (ok, stdout, stderr) = run(feeder(&wrong, 1)).await;
    let refused = format!("{stdout}{stderr}");
    assert!(!ok, "a wrong token was accepted:\n{refused}");
    assert!(refused.contains("unauthorized"), "{refused}");

    node.stop().await;
    gateway.stop().await;
    world.stop().await;
    for (name, output) in [
        ("node", node.output()),
        ("gateway", gateway.output()),
        ("world", world.output()),
        ("feeder", feeder_output),
        ("refused feeder", refused),
    ] {
        for secret in [token.as_str(), wrong.as_str(), MARKER] {
            assert!(!output.contains(secret), "{name} printed a secret");
        }
    }
    let _ = fs::remove_dir_all(&dir);
}
