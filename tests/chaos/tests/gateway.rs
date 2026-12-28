//! Sends through HTTP gateways while nodes are killed with SIGKILL, a gateway
//! is stopped and restarted, or the storage backend goes away. A client that
//! repeats a send with its `Idempotency-Key`, through whichever gateway, until
//! it learns that the command was taken must have it applied once.
//!
//! `TRUSO_CHAOS_AGENTS` (default 1,000) and `TRUSO_CHAOS_KILLS` (default 2)
//! size the tests, `TRUSO_STORE` names the nodes' state store (default redb)
//! and `TRUSO_CHAOS_SEED` replays a run's random choices, as in `cluster.rs`,
//! whose kill schedule and replacement of killed nodes these tests use.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use assignment::owned;
use common::{
    OutputCount, T, all_outputs, assert_store_trusted, assert_store_used, field, fixture, setup,
    store,
};
use counter::Cmd;
use counter_values::last_values;
use env_usize::env_usize;
use reqwest::{Client, Response};
use rng::Rng;
use serde_json::Value;
use settled::is_settled;
use tokio::sync::{Mutex, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout;
use truso_gateway::{GatewayConfig, serve};
use truso_storage::{Storage, partition_for};
use truso_testkit::{Backend, JournalChecker, NodeHandle, ProcessCluster};

#[path = "common/assignment.rs"]
mod assignment;
mod common;
mod counter_values;
#[path = "common/env_usize.rs"]
mod env_usize;
mod rng;
#[path = "common/settled.rs"]
mod settled;

/// The node binary.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
const PARTITIONS: i32 = 8;
/// Nodes running at any time in the tests that kill them.
const NODES: usize = 3;
/// Agents of the stream, unless `TRUSO_CHAOS_AGENTS` says otherwise.
const AGENTS: usize = 1_000;
/// Kills, unless `TRUSO_CHAOS_KILLS` says otherwise.
const KILLS: usize = 2;
/// Liveness timeout of the nodes, in milliseconds: a killed node keeps its
/// partitions until it expires (Kafka: the broker's default minimum).
const LIVENESS_MS: &str = "6000";
/// Increments sent to each agent of the stream.
const PER_AGENT: usize = 3;
/// The stream lasts this long per kill, as in `cluster.rs`.
const STREAM_PER_KILL: Duration = Duration::from_secs(25);
/// The stream's length without kills.
const STREAM_MIN: Duration = Duration::from_secs(10);
/// The kills come within this share of the stream.
const KILL_SHARE: f64 = 0.9;
/// The stream is started a slice this often.
const SEND_TICK: Duration = Duration::from_millis(100);
/// How often a condition is looked at while it is waited for.
const POLL: Duration = Duration::from_millis(50);
/// Pause before a send is repeated.
const RETRY: Duration = Duration::from_millis(100);
/// Longest a client waits for an answer: longer than any wait it asks for.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(150);

/// The agent the increments sent while a gateway is down go to, and how many.
const WHILE_DOWN: &str = "while-down";
const DOWN_SENDS: usize = 3;

/// Agents that send throughout `output_wait_survives_a_takeover`.
const STEADY: usize = 20;
/// Agents of which those of the killed node have a wait open at the kill.
const HELD: usize = 100;

/// Waits held open while the backend goes away.
const HELD_WAITS: usize = 10;
/// How long the backend stays away, at least.
const OUTAGE: Duration = Duration::from_secs(10);

/// Held by each test for its whole run: they time node work on one backend,
/// and one of them takes it away.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// An address free now, below the ports outgoing connections are given: the
/// clients open many while a gateway is down.
fn free_address() -> SocketAddr {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let first = (std::process::id() % 20_000) as u16;
    for _ in 0..20_000 {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let address = SocketAddr::from(([127, 0, 0, 1], 10_000 + (first + n % 20_000) % 20_000));
        if TcpListener::bind(address).is_ok() {
            return address;
        }
    }
    panic!("no free port");
}

/// A gateway in this process, on a storage instance of its own.
struct Gateway {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    serving: JoinHandle<()>,
}

impl Gateway {
    /// Starts one that serves agent type `name` at `address`, and waits until
    /// it is ready.
    async fn start(address: SocketAddr, name: &str, client: &Client) -> Gateway {
        let config = GatewayConfig {
            listen: address,
            types: vec![name.to_owned()],
            ..GatewayConfig::default()
        };
        let storage = fixture().await.storage();
        let (stop, stopped) = oneshot::channel::<()>();
        let serving = tokio::spawn(async move {
            let served = serve(storage, config, async {
                let _ = stopped.await;
            });
            served.await.expect("the gateway failed");
        });
        let gateway = Gateway {
            address,
            stop,
            serving,
        };
        gateway.wait_ready(client).await;
        gateway
    }

    /// The status of `GET /readyz`; `None` without an answer.
    async fn readyz(&self, client: &Client) -> Option<u16> {
        assert!(!self.serving.is_finished(), "the gateway stopped");
        let url = format!("http://{}/readyz", self.address);
        let answer = client.get(url).send().await.ok()?;
        Some(answer.status().as_u16())
    }

    async fn wait_ready(&self, client: &Client) {
        let deadline = Instant::now() + T;
        while self.readyz(client).await != Some(200) {
            assert!(Instant::now() < deadline, "the gateway is not ready");
            tokio::time::sleep(POLL).await;
        }
    }

    /// Stops it and waits until it has ended.
    async fn stop(self) {
        let _ = self.stop.send(());
        let ended = timeout(T, self.serving).await;
        ended.expect("the gateway did not stop").unwrap();
    }
}

/// What became of one request.
#[derive(Debug)]
enum Answer {
    /// With the value of the output it carries, if any.
    Accepted(Option<i64>),
    Duplicate,
    Rejected,
    Pending,
    Stored,
    /// An error: its status and code.
    Refused(u16, String),
    /// No answer, or a broken one.
    Unreachable,
}

/// How often a send got each answer before it was settled.
#[derive(Debug, Default)]
struct Tally {
    accepted: usize,
    duplicate: usize,
    pending: usize,
    unreachable: usize,
    refused: BTreeMap<String, usize>,
}

impl Tally {
    fn add(&mut self, other: Tally) {
        self.accepted += other.accepted;
        self.duplicate += other.duplicate;
        self.pending += other.pending;
        self.unreachable += other.unreachable;
        for (code, n) in other.refused {
            *self.refused.entry(code).or_default() += n;
        }
    }

    /// Panics if a request was answered with another error than those that
    /// say "not now".
    fn assert_only_passing_errors(&self, seed: u64) {
        let passing = ["503 not_ready", "503 overloaded", "503 storage_unavailable"];
        assert!(
            self.refused.keys().all(|code| passing.contains(&&**code)),
            "an answer that is neither a result nor a passing refusal; seed {seed}: {self:?}"
        );
    }

    /// As [`Tally::assert_only_passing_errors`], for sends to gateways that
    /// run all along: panics also if one was not answered.
    fn assert_all_answered(&self, seed: u64) {
        self.assert_only_passing_errors(seed);
        assert_eq!(self.unreachable, 0, "unanswered; seed {seed}: {self:?}");
    }
}

/// Sends to agent type `name` through the gateways at `gateways`.
#[derive(Clone)]
struct Sender {
    client: Client,
    gateways: Vec<SocketAddr>,
    name: String,
}

impl Sender {
    fn new(gateways: &[SocketAddr], name: &str) -> Sender {
        let client = Client::builder().no_proxy().timeout(CLIENT_TIMEOUT);
        Sender {
            client: client.build().unwrap(),
            gateways: gateways.to_vec(),
            name: name.to_owned(),
        }
    }

    /// The same through one gateway only.
    fn only(&self, gateway: SocketAddr) -> Sender {
        Sender {
            gateways: vec![gateway],
            ..self.clone()
        }
    }

    /// Asks `gateway` once to add 1 to `agent`.
    async fn ask(&self, gateway: SocketAddr, agent: &str, key: &str, query: &str) -> Answer {
        let name = &self.name;
        let url = format!("http://{gateway}/v1/types/{name}/agents/{agent}/commands?{query}");
        let request = self
            .client
            .post(url)
            .header("content-type", "application/json")
            .header("idempotency-key", key)
            .body(serde_json::to_vec(&Cmd::Add { amount: 1 }).unwrap());
        let Ok(response) = request.send().await else {
            return Answer::Unreachable;
        };
        let status = response.status().as_u16();
        let Ok(body) = response.bytes().await else {
            return Answer::Unreachable;
        };
        let body: Value = serde_json::from_slice(&body).expect("the answer is not JSON");
        match (status, body["status"].as_str()) {
            (200, Some("accepted")) => {
                Answer::Accepted(body["output"]["payload"]["value"].as_i64())
            }
            (200, Some("duplicate")) => Answer::Duplicate,
            (202, Some("pending")) => Answer::Pending,
            (202, Some("stored")) => Answer::Stored,
            (_, Some("rejected")) => Answer::Rejected,
            _ => Answer::Refused(
                status,
                body["error"]["code"].as_str().unwrap_or("?").to_owned(),
            ),
        }
    }

    /// Adds 1 to `agent`: asks a gateway picked at random, and again with the
    /// same key until the command is known to be taken. Returns the answers
    /// and the value of the output, if the last answer had one.
    ///
    /// # Panics
    ///
    /// If the command is rejected or not taken within [`T`].
    async fn deliver(
        &self,
        agent: &str,
        key: &str,
        query: &str,
        rng: &mut Rng,
    ) -> (Tally, Option<i64>) {
        let deadline = Instant::now() + T;
        let mut tally = Tally::default();
        loop {
            let gateway = self.gateways[rng.range(0, self.gateways.len() as u64) as usize];
            match self.ask(gateway, agent, key, query).await {
                Answer::Accepted(value) => {
                    tally.accepted += 1;
                    return (tally, value);
                }
                Answer::Duplicate => {
                    tally.duplicate += 1;
                    return (tally, None);
                }
                Answer::Rejected => panic!("an increment of {agent} was rejected"),
                Answer::Stored => panic!("a request that waits was answered `stored`"),
                Answer::Pending => tally.pending += 1,
                Answer::Unreachable => tally.unreachable += 1,
                Answer::Refused(status, code) => {
                    *tally.refused.entry(format!("{status} {code}")).or_default() += 1;
                }
            }
            assert!(
                Instant::now() < deadline,
                "an increment of {agent} was not taken within {T:?}: {tally:?}"
            );
            tokio::time::sleep(RETRY).await;
        }
    }

    /// The values of the outputs of `agent` that a listing through `gateway`
    /// returns.
    async fn listed(&self, gateway: SocketAddr, agent: &str) -> Vec<i64> {
        let name = &self.name;
        let url = format!("http://{gateway}/v1/types/{name}/agents/{agent}/outputs");
        let page = self.client.get(url).send().await.expect("no listing");
        assert_eq!(page.status().as_u16(), 200, "listing");
        let page: Value = serde_json::from_slice(&page.bytes().await.unwrap()).unwrap();
        let items = page["items"].as_array().expect("items").iter();
        items.map(|out| value_of(out).expect("a value")).collect()
    }

    /// The status and error code with which `gateway` refuses to answer
    /// `GET` of `listing`, a path below the agent type.
    async fn refused_listing(&self, gateway: SocketAddr, listing: &str) -> (u16, String) {
        let name = &self.name;
        let url = format!("http://{gateway}/v1/types/{name}/{listing}");
        let answer = self.client.get(url).send().await.expect("no answer");
        let status = answer.status().as_u16();
        let body: Value = serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
        let code = body["error"]["code"].as_str().expect("an error code");
        (status, code.to_owned())
    }

    /// The live outputs of `agent` through `gateway`.
    async fn stream(&self, gateway: SocketAddr, agent: &str) -> Events {
        let name = &self.name;
        let url = format!("http://{gateway}/v1/types/{name}/agents/{agent}/outputs");
        // Without the time limit of the sends: it is open for a whole test.
        let request = Client::builder().no_proxy().build().unwrap().get(url);
        let request = request.header("accept", "text/event-stream");
        let response = request.send().await.expect("no stream");
        assert_eq!(response.status().as_u16(), 200, "stream");
        Events {
            response,
            read: Vec::new(),
        }
    }
}

/// The counter value in an output of an answer.
fn value_of(output: &Value) -> Option<i64> {
    output["payload"]["value"].as_i64()
}

/// The server-sent events of a response.
struct Events {
    response: Response,
    read: Vec<u8>,
}

impl Events {
    /// The value of the next output.
    async fn next(&mut self) -> i64 {
        let found = async {
            loop {
                while let Some(end) = self.read.windows(2).position(|w| w == b"\n\n") {
                    let event: Vec<u8> = self.read.drain(..end + 2).collect();
                    let event = String::from_utf8(event).expect("UTF-8");
                    let field = |name: &str| event.lines().find_map(|l| l.strip_prefix(name));
                    // Else a heartbeat.
                    if let Some(kind) = field("event: ") {
                        assert_eq!(kind, "output", "event");
                        let data = field("data: ").expect("data");
                        let output = serde_json::from_str(data).expect("JSON data");
                        return value_of(&output).expect("a value");
                    }
                }
                let chunk = self.response.chunk().await.expect("the stream failed");
                self.read
                    .extend_from_slice(&chunk.expect("the stream ended"));
            }
        };
        timeout(T, found).await.expect("no output event")
    }
}

/// A running node and the state directory it opened.
struct Live {
    handle: NodeHandle,
    label: String,
}

/// Node processes that run the counter agent as type `name`.
struct Nodes {
    cluster: ProcessCluster,
    live: Vec<Live>,
    /// Every state directory used.
    labels: BTreeSet<String>,
    kills: usize,
    name: String,
    echo: String,
    store: String,
}

impl Nodes {
    async fn start(count: usize, name: &str, echo: &str) -> Nodes {
        let mut nodes = Nodes {
            cluster: ProcessCluster::new(Path::new(NODE), fixture().await),
            live: Vec::new(),
            labels: BTreeSet::new(),
            kills: 0,
            name: name.to_owned(),
            echo: echo.to_owned(),
            store: store("redb"),
        };
        for i in 0..count {
            nodes.spawn(format!("n{i}"));
        }
        nodes.settle().await;
        nodes
    }

    fn spawn(&mut self, label: String) {
        let dir = self.cluster.state_dir(&label);
        let handle = self.cluster.spawn(&[
            ("TRUSO_PARTITIONS", &PARTITIONS.to_string()),
            ("TRUSO_COUNTER_NAME", &self.name),
            ("TRUSO_ECHO_LLM_NAME", &self.echo),
            ("TRUSO_LIVENESS_TIMEOUT_MS", LIVENESS_MS),
            ("TRUSO_STORE", &self.store),
            ("TRUSO_STATE_DIR", dir.to_str().expect("UTF-8 state dir")),
        ]);
        self.labels.insert(label.clone());
        self.live.push(Live { handle, label });
    }

    /// The partitions node `index` owns.
    fn owned(&self, index: usize) -> BTreeSet<i32> {
        owned(&self.cluster.log(&self.live[index].handle), &self.name)
    }

    /// Waits until every node owns a partition and together they own all.
    async fn settle(&mut self) {
        let deadline = Instant::now() + T;
        loop {
            for n in &self.live {
                assert!(
                    self.cluster.is_running(&n.handle),
                    "node {} exited although the test did not kill it",
                    n.handle.id()
                );
            }
            let all: Vec<_> = (0..self.live.len()).map(|i| self.owned(i)).collect();
            if is_settled(&all, PARTITIONS) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "not settled within {T:?}: {all:?}"
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// Kills node `index` with SIGKILL and starts its replacement, on the
    /// killed node's state directory after an odd numbered kill and on a
    /// fresh one after an even numbered kill.
    fn replace(&mut self, index: usize) {
        let victim = self.live.swap_remove(index);
        self.cluster.kill9(victim.handle);
        self.kills += 1;
        self.spawn(if self.kills % 2 == 1 {
            victim.label
        } else {
            format!("r{}", self.kills)
        });
    }

    /// Checks that each agent's counter is what `model` says and that the
    /// history holds one output per increment and is clean.
    async fn assert_applied_once(
        &mut self,
        storage: &dyn Storage,
        outputs: &mut OutputCount,
        model: &BTreeMap<String, i64>,
        seed: u64,
    ) {
        let expected = model.values().sum::<i64>() as usize;
        let handles: Vec<&NodeHandle> = self.live.iter().map(|n| &n.handle).collect();
        outputs
            .wait_for(expected, "every increment", &mut self.cluster, &handles)
            .await;
        let outs = all_outputs(storage, &self.name, PARTITIONS).await;
        assert_eq!(
            &last_values(&outs),
            model,
            "a counter is not the number of increments sent to its agent; seed {seed}"
        );
        assert_eq!(
            outs.len(),
            expected,
            "an output is missing or was committed twice; seed {seed}"
        );
        JournalChecker::check(storage, &self.name, PARTITIONS)
            .await
            .unwrap()
            .assert_clean();
        for label in &self.labels {
            let dir = self.cluster.state_dir(label);
            assert_store_used(&self.store, dir.to_str().unwrap(), &self.name);
        }
        assert_store_trusted(&self.store, &self.cluster);
    }
}

/// How many commands are stored for the agents in `agents`.
async fn stored_for(storage: &dyn Storage, name: &str, agents: &BTreeSet<String>) -> usize {
    let reader = storage.reader();
    let mut stored = 0;
    for p in 0..PARTITIONS {
        let commands = reader.read_commands(name, p).await.unwrap();
        let commands = commands.iter().flatten();
        stored += commands.filter(|c| agents.contains(&c.agent_id)).count();
    }
    stored
}

/// Waits until at least `n` commands are stored for the agents in `agents`.
async fn wait_stored(storage: &dyn Storage, name: &str, agents: &BTreeSet<String>, n: usize) {
    let deadline = Instant::now() + T;
    while stored_for(storage, name, agents).await < n {
        assert!(Instant::now() < deadline, "{n} commands not stored");
        tokio::time::sleep(POLL).await;
    }
}

/// Stops `gateway`, sends increments to [`WHILE_DOWN`] through the gateway at
/// `other`, restarts the first and checks that a listing through it returns
/// their outputs.
async fn restart(
    gateway: Gateway,
    other: SocketAddr,
    sender: Sender,
    mut rng: Rng,
    seed: u64,
) -> (Gateway, Tally) {
    let address = gateway.address;
    gateway.stop().await;
    let mut tally = Tally::default();
    for i in 0..DOWN_SENDS {
        let key = format!("down-{i}");
        let sent = sender
            .only(other)
            .deliver(WHILE_DOWN, &key, "wait=processed&timeout_ms=2000", &mut rng)
            .await;
        tally.add(sent.0);
    }
    let gateway = Gateway::start(address, &sender.name, &sender.client).await;
    let expected: Vec<i64> = (1..=DOWN_SENDS as i64).collect();
    assert_eq!(
        sender.listed(address, WHILE_DOWN).await,
        expected,
        "outputs written while the gateway was down; seed {seed}"
    );
    (gateway, tally)
}

#[tokio::test(flavor = "multi_thread")]
async fn sends_through_gateways_with_retries_are_applied_once() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let agents = env_usize("TRUSO_CHAOS_AGENTS", AGENTS);
    let kills = env_usize("TRUSO_CHAOS_KILLS", KILLS);
    let total = agents * PER_AGENT;
    let mut rng = Rng::new("sends_through_gateways_with_retries_are_applied_once");
    let seed = rng.seed;
    let (storage, [name, echo]) = setup(["gw-kill", "gw-kill-echo"], PARTITIONS).await;
    let mut outputs = OutputCount::follow(storage.as_ref(), &name).await;
    let mut nodes = Nodes::start(NODES, &name, &echo).await;
    let addresses = [free_address(), free_address()];
    let sender = Sender::new(&addresses, &name);
    let first = Gateway::start(addresses[0], &name, &sender.client).await;
    let second = Gateway::start(addresses[1], &name, &sender.client).await;

    // One kill at a random point of each of `kills` equal slots.
    let slot = total as f64 * KILL_SHARE / kills as f64;
    let kill_points: Vec<usize> = (0..kills)
        .map(|i| ((i as f64 + rng.range(0, 1000) as f64 / 1000.0) * slot) as usize)
        .collect();
    eprintln!("{total} increments to {agents} agents, kills at {kill_points:?}");

    // Starts the increments at an even pace, each in a task of its own.
    let begun = Arc::new(AtomicUsize::new(0));
    let stream = {
        let (sender, begun) = (sender.clone(), Arc::clone(&begun));
        let mut seeds = Rng::from_seed(rng.next());
        let lasts = (STREAM_PER_KILL * kills as u32).max(STREAM_MIN);
        let ticks = (lasts.as_millis() / SEND_TICK.as_millis()) as usize;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(SEND_TICK);
            let mut sends = JoinSet::new();
            let mut next = 0;
            for t in 1..=ticks {
                tick.tick().await;
                while next < total * t / ticks {
                    let (sender, n) = (sender.clone(), next);
                    let mut rng = Rng::from_seed(seeds.next());
                    sends.spawn(async move {
                        let (agent, key) = (format!("agent-{}", n % agents), format!("add-{n}"));
                        let query = "wait=processed&timeout_ms=2000";
                        sender.deliver(&agent, &key, query, &mut rng).await.0
                    });
                    next += 1;
                }
                begun.store(next, Ordering::Relaxed);
            }
            let mut tally = Tally::default();
            while let Some(sent) = sends.join_next().await {
                tally.add(sent.expect("an increment failed"));
            }
            tally
        })
    };

    let reach = |point: usize| {
        let begun = Arc::clone(&begun);
        async move {
            while begun.load(Ordering::Relaxed) < point {
                tokio::time::sleep(POLL).await;
            }
        }
    };
    let half = reach(total / 2);
    let restarted = {
        let (sender, rng) = (sender.clone(), Rng::from_seed(rng.next()));
        tokio::spawn(async move {
            half.await;
            restart(second, addresses[0], sender, rng, seed).await
        })
    };
    for point in kill_points {
        nodes.settle().await;
        reach(point).await;
        let index = rng.range(0, nodes.live.len() as u64) as usize;
        nodes.replace(index);
        let at = begun.load(Ordering::Relaxed);
        eprintln!("killed a node at {at} of {total} increments");
        assert!(at < total, "a kill came after the stream; seed {seed}");
    }
    let tally = stream.await.expect("the stream failed");
    let (second, while_down) = restarted.await.expect("the restart failed");
    eprintln!("answers: {tally:?}; while a gateway was down: {while_down:?}");

    let mut model: BTreeMap<String, i64> = (0..agents)
        .map(|a| (format!("agent-{a}"), PER_AGENT as i64))
        .collect();
    model.insert(WHILE_DOWN.to_owned(), DOWN_SENDS as i64);
    nodes
        .assert_applied_once(storage.as_ref(), &mut outputs, &model, seed)
        .await;
    // Else nothing here was retried after it had been applied.
    assert!(
        kills == 0 || tally.pending > 0 && tally.duplicate > 0,
        "no increment was sent again after it had been stored; seed {seed}"
    );
    assert!(tally.unreachable > 0, "no send met the stopped gateway");
    tally.assert_only_passing_errors(seed);
    while_down.assert_all_answered(seed);
    first.stop().await;
    second.stop().await;
    eprintln!(
        "sends_through_gateways_with_retries_are_applied_once: TRUSO_CHAOS_SEED={seed}: \
         {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// Delivers increment `n` (from 1) of `agent`, waiting for its output. An
/// answer with an output has that of this increment: the agent has no other
/// client.
async fn deliver_for_output(sender: &Sender, agent: &str, n: i64, rng: &mut Rng) -> Tally {
    let query = "wait=output&timeout_ms=30000";
    let key = format!("{agent}-{n}");
    let (tally, value) = sender.deliver(agent, &key, query, rng).await;
    if tally.accepted > 0 {
        assert_eq!(value, Some(n), "the output of an accepted increment");
    }
    tally
}

#[tokio::test(flavor = "multi_thread")]
async fn output_wait_survives_a_takeover() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let kills = env_usize("TRUSO_CHAOS_KILLS", KILLS);
    let mut rng = Rng::new("output_wait_survives_a_takeover");
    let seed = rng.seed;
    let (storage, [name, echo]) = setup(["gw-output", "gw-output-echo"], PARTITIONS).await;
    let mut outputs = OutputCount::follow(storage.as_ref(), &name).await;
    let mut nodes = Nodes::start(NODES, &name, &echo).await;
    let addresses = [free_address(), free_address()];
    let sender = Sender::new(&addresses, &name);
    let first = Gateway::start(addresses[0], &name, &sender.client).await;
    let second = Gateway::start(addresses[1], &name, &sender.client).await;
    let mut model: BTreeMap<String, i64> = BTreeMap::new();
    let mut tally = Tally::default();

    // Agents that are sent one increment after the other all along.
    let done = Arc::new(AtomicBool::new(false));
    let mut steady = JoinSet::new();
    for i in 0..STEADY {
        let (sender, done) = (sender.clone(), Arc::clone(&done));
        let mut rng = Rng::from_seed(rng.next());
        steady.spawn(async move {
            let agent = format!("steady-{i}");
            let (mut sent, mut tally) = (0, Tally::default());
            while !done.load(Ordering::Relaxed) {
                sent += 1;
                tally.add(deliver_for_output(&sender, &agent, sent, &mut rng).await);
                tokio::time::sleep(RETRY).await;
            }
            (agent, sent, tally)
        });
    }

    // Each kill: the node is stopped first, so that the increments then sent
    // to its agents are all being waited for when it is killed.
    for kill in 1..=kills {
        nodes.settle().await;
        let index = rng.range(0, nodes.live.len() as u64) as usize;
        let partitions = nodes.owned(index);
        let held: BTreeSet<String> = (0..HELD)
            .map(|i| format!("held-{i}"))
            .filter(|a| partitions.contains(&partition_for(a, PARTITIONS)))
            .collect();
        assert!(!held.is_empty(), "no agent on partitions {partitions:?}");
        let before = stored_for(storage.as_ref(), &name, &held).await;
        nodes.cluster.pause(&nodes.live[index].handle);
        let mut waits = JoinSet::new();
        for agent in held.clone() {
            let n = model.entry(agent.clone()).or_default();
            *n += 1;
            let (sender, n) = (sender.clone(), *n);
            let mut rng = Rng::from_seed(rng.next());
            waits.spawn(async move { deliver_for_output(&sender, &agent, n, &mut rng).await });
        }
        wait_stored(storage.as_ref(), &name, &held, before + held.len()).await;
        assert!(
            waits.try_join_next().is_none(),
            "a wait ended before the kill"
        );
        nodes.replace(index);
        let killed_at = Instant::now();
        let mut answers = Tally::default();
        while let Some(answer) = waits.join_next().await {
            answers.add(answer.expect("a wait failed"));
        }
        eprintln!(
            "kill {kill}: {} open waits answered within {:.1} s: {answers:?}",
            held.len(),
            killed_at.elapsed().as_secs_f64()
        );
        assert!(
            answers.accepted > 0,
            "no wait outlived the kill; seed {seed}"
        );
        tally.add(answers);
    }
    done.store(true, Ordering::Relaxed);
    while let Some(ended) = steady.join_next().await {
        let (agent, sent, answers) = ended.expect("a steady client failed");
        model.insert(agent, sent);
        tally.add(answers);
    }
    eprintln!("answers: {tally:?}");
    tally.assert_all_answered(seed);
    nodes
        .assert_applied_once(storage.as_ref(), &mut outputs, &model, seed)
        .await;
    first.stop().await;
    second.stop().await;
    eprintln!(
        "output_wait_survives_a_takeover: TRUSO_CHAOS_SEED={seed}: {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// The backend goes away while a gateway follows it, holds waits open and
/// streams, and comes back: PostgreSQL ends every session and refuses new
/// ones, as in a restart (`PostgresFixture::refuse_connections`), Kafka's
/// broker is restarted. The gateway is not.
#[tokio::test(flavor = "multi_thread")]
async fn gateway_goes_on_after_a_backend_restart() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let f = fixture().await;
    if f.backend() == Backend::Kafka
        && std::env::var("TRUSO_TEST_BROKER").is_ok_and(|b| b == "redpanda")
    {
        let _ = writeln!(
            std::io::stderr().lock(),
            "skipped on redpanda: it cannot be restarted with its data"
        );
        return;
    }
    let mut rng = Rng::new("gateway_goes_on_after_a_backend_restart");
    let seed = rng.seed;
    let (storage, [name, echo]) = setup(["gw-outage", "gw-outage-echo"], PARTITIONS).await;
    let mut nodes = Nodes::start(1, &name, &echo).await;
    let address = free_address();
    let sender = Sender::new(&[address], &name);
    let gateway = Gateway::start(address, &name, &sender.client).await;
    let mut streamed = sender.stream(address, "streamed").await;
    let query = "wait=output&timeout_ms=120000";
    let (sent, value) = sender.deliver("streamed", "s1", query, &mut rng).await;
    sent.assert_all_answered(seed);
    assert_eq!((value, streamed.next().await), (Some(1), 1));

    // Without a node the waits stay open until the backend is back.
    let node = nodes.live.pop().unwrap();
    nodes.cluster.kill9(node.handle);
    let held: BTreeSet<String> = (0..HELD_WAITS).map(|i| format!("held-{i}")).collect();
    let mut waits = JoinSet::new();
    for agent in held.clone() {
        let sender = sender.clone();
        waits.spawn(async move { sender.ask(address, &agent, &agent, query).await });
    }
    wait_stored(storage.as_ref(), &name, &held, HELD_WAITS).await;

    let refused = f.postgres().map(|pg| pg.refuse_connections());
    let stopped = f.kafka().map(|kafka| kafka.stop_broker());
    let away = Instant::now();
    eprintln!("the backend is away");
    // A client goes on sending one increment until it is stored.
    let during = {
        let sender = sender.clone();
        tokio::spawn(async move {
            let mut tally = Tally::default();
            loop {
                match sender.ask(address, "during", "during", "wait=stored").await {
                    Answer::Stored => return tally,
                    Answer::Refused(status, code) => {
                        *tally.refused.entry(format!("{status} {code}")).or_default() += 1;
                    }
                    other => panic!("a send that does not wait was answered {other:?}"),
                }
                tokio::time::sleep(RETRY).await;
            }
        })
    };
    // Until followers have failed for good: they are opened again later.
    let mut not_ready = false;
    while away.elapsed() < OUTAGE || !not_ready {
        not_ready |= gateway.readyz(&sender.client).await == Some(503);
        assert!(away.elapsed() < T, "the gateway stayed ready");
        tokio::time::sleep(POLL).await;
    }
    assert!(!during.is_finished(), "a send was stored in the outage");
    assert!(waits.try_join_next().is_none(), "a wait ended");
    if let Some(refused) = refused {
        for listing in ["agents/a/journal", "agents/a/outputs", "dead", "owners"] {
            let answer = sender.refused_listing(address, listing).await;
            let expected = (503, "storage_unavailable".to_owned());
            assert_eq!(answer, expected, "{listing} in the outage");
        }
        refused.restore();
    }
    if let Some(stopped) = stopped {
        stopped.start();
    }
    eprintln!(
        "the backend is back after {:.1} s",
        away.elapsed().as_secs_f64()
    );

    nodes.spawn(node.label);
    nodes.settle().await;
    gateway.wait_ready(&sender.client).await;
    let sent = timeout(T, during).await.expect("no send after the outage");
    let during = sent.expect("the sender failed");
    eprintln!("answers in the outage: {during:?}");
    during.assert_all_answered(seed);
    let (sent, value) = sender.deliver("streamed", "s2", query, &mut rng).await;
    sent.assert_all_answered(seed);
    assert_eq!(value, Some(2), "the output of a send after the outage");
    assert_eq!(streamed.next().await, 2, "the stream goes on");
    while let Some(answer) = waits.join_next().await {
        let answer = answer.expect("a wait failed");
        assert!(
            matches!(answer, Answer::Accepted(Some(1))),
            "a wait held through the outage was answered {answer:?}; seed {seed}"
        );
    }

    let mut model: BTreeMap<String, i64> = held.into_iter().map(|a| (a, 1)).collect();
    model.extend([("streamed".to_owned(), 2), ("during".to_owned(), 1)]);
    // From the first: a reader from before the outage may have ended.
    let mut outputs = OutputCount::follow(storage.as_ref(), &name).await;
    nodes
        .assert_applied_once(storage.as_ref(), &mut outputs, &model, seed)
        .await;
    gateway.stop().await;
}
