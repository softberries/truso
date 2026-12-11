//! Kill -9 recovery: real node processes are killed with SIGKILL, or abort at
//! fail points, while they process commands. Afterwards a clean node must
//! finish the work, and the committed history must hold no lost, duplicated
//! or out-of-order records.
//!
//! Set `TRUSO_CHAOS_SEED` to replay a run's random choices; every test prints
//! the seed it used.

use std::collections::BTreeMap;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use counter::{Cmd, Output};
use tokio::sync::{Mutex, OnceCell, watch};
use tokio::task::JoinHandle;
use truso_journal::{JournalReader, KafkaConfig, OutputMessage, OutputTail, ensure_topics};
use truso_testkit::{CommandClient, JournalChecker, KafkaFixture, ProcessCluster};

const AGENTS: usize = 50;
/// Commands of the random-point test. Few enough that kills spread over the
/// whole stream within about ten minutes: every restart costs about 13 s,
/// and a restarted node commits about 9 commands before it is killed.
const COMMANDS: usize = 400;
const PARTITIONS: i32 = 8;
/// The random-point test kills nodes until this many commands are committed.
const KILL_UNTIL: usize = COMMANDS * 95 / 100;
/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// Upper bound on any wait for a node or the broker.
const T: Duration = Duration::from_secs(180);
/// `SIGABRT`, what `std::process::abort` raises at a fail point.
const SIGABRT: i32 = 6;

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();
/// Held by each test for its whole run: the tests time node work on a shared
/// broker, so they run one at a time even without `--test-threads=1`.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

async fn kafka() -> &'static KafkaFixture {
    KAFKA.get_or_init(KafkaFixture::start).await
}

/// The two agent types a chaos node runs, under names unique to one test.
struct Names {
    counter: String,
    echo: String,
}

impl Names {
    /// Environment for a node running both types.
    fn env(&self) -> Vec<(&str, &str)> {
        vec![
            ("TRUSO_PARTITIONS", "8"),
            // A killed node holds its partitions until its group session
            // expires; 6 s is the broker's default minimum.
            ("TRUSO_SESSION_TIMEOUT_MS", "6000"),
            ("TRUSO_COUNTER_NAME", &self.counter),
            ("TRUSO_ECHO_LLM_NAME", &self.echo),
        ]
    }
}

/// Creates both agent types' topics, so commands sent before a node starts
/// do not auto-create them.
async fn setup(prefix: &str) -> (KafkaConfig, Names) {
    assert_eq!(PARTITIONS.to_string(), "8", "Names::env hard-codes 8");
    let k = kafka().await;
    let cfg = k.config();
    let names = Names {
        counter: k.unique_name(prefix),
        echo: k.unique_name(&format!("{prefix}-echo")),
    };
    ensure_topics(&cfg, &names.counter, PARTITIONS)
        .await
        .unwrap();
    ensure_topics(&cfg, &names.echo, PARTITIONS).await.unwrap();
    (cfg, names)
}

fn cluster(cfg: &KafkaConfig) -> ProcessCluster {
    ProcessCluster::new(Path::new(NODE), cfg)
}

/// A small seeded PRNG (xorshift64*), so a failing run can be replayed.
struct Rng {
    state: u64,
    /// The seed this generator started from.
    seed: u64,
}

impl Rng {
    /// Seeded from `TRUSO_CHAOS_SEED`, else from the clock; prints the seed.
    fn new(test: &str) -> Rng {
        let seed = std::env::var("TRUSO_CHAOS_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as u64
            });
        eprintln!("{test}: TRUSO_CHAOS_SEED={seed}");
        Rng::from_seed(seed)
    }

    fn from_seed(seed: u64) -> Rng {
        Rng {
            state: seed | 1,
            seed,
        }
    }

    fn next(&mut self) -> u64 {
        self.state ^= self.state >> 12;
        self.state ^= self.state << 25;
        self.state ^= self.state >> 27;
        self.state.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Uniform in `lo..hi`.
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo)
    }
}

/// Follows an outputs topic in the background and publishes how many
/// committed outputs it has read.
struct OutputCount {
    count: watch::Receiver<usize>,
    task: JoinHandle<()>,
}

impl OutputCount {
    async fn follow(cfg: &KafkaConfig, name: &str) -> OutputCount {
        let mut tail = OutputTail::new(cfg, name).await.unwrap();
        let (tx, count) = watch::channel(0);
        let task = tokio::spawn(async move {
            loop {
                tail.next().await.expect("read output");
                tx.send_modify(|n| *n += 1);
            }
        });
        OutputCount { count, task }
    }

    fn get(&self) -> usize {
        *self.count.borrow()
    }

    /// Waits until at least `n` outputs are committed.
    ///
    /// # Panics
    ///
    /// If that does not happen within `T`.
    async fn wait_for(&mut self, n: usize, what: &str) {
        let reached = tokio::time::timeout(T, self.count.wait_for(|c| *c >= n))
            .await
            .is_ok_and(|r| r.is_ok());
        assert!(
            reached,
            "{what}: {n} outputs not committed within {T:?} (have {})",
            self.get()
        );
    }
}

impl Drop for OutputCount {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Every committed output of agent type `name`, read to the end.
async fn all_outputs(cfg: &KafkaConfig, name: &str) -> Vec<OutputMessage> {
    let mut all = Vec::new();
    for p in 0..PARTITIONS {
        all.extend(JournalReader::read_outputs(cfg, name, p).await.unwrap());
    }
    all
}

/// Each counter agent's last value (the output with the highest seq).
fn last_values(outs: &[OutputMessage]) -> BTreeMap<String, i64> {
    let mut last: BTreeMap<String, (u64, i64)> = BTreeMap::new();
    for o in outs {
        let value = serde_json::from_slice::<Output>(&o.payload).unwrap().value;
        let e = last.entry(o.agent_id.clone()).or_insert((0, 0));
        if o.seq > e.0 {
            *e = (o.seq, value);
        }
    }
    last.into_iter().map(|(a, (_, v))| (a, v)).collect()
}

/// Sends `Add` to `agent` and records it in `model`.
async fn add(client: &CommandClient, model: &mut BTreeMap<String, i64>, agent: &str, amount: i64) {
    client.send_json(agent, &Cmd::Add { amount }).await;
    *model.entry(agent.to_owned()).or_default() += amount;
}

/// Checks every counter agent's final value against `model` (C4) and the
/// committed history (C1, C2, C3, C6).
async fn assert_counter_history(
    cfg: &KafkaConfig,
    name: &str,
    model: &BTreeMap<String, i64>,
    outputs: usize,
) {
    let outs = all_outputs(cfg, name).await;
    assert_eq!(
        outs.len(),
        outputs,
        "an output is missing or was committed twice"
    );
    assert_eq!(
        &last_values(&outs),
        model,
        "a final value differs from the model"
    );
    JournalChecker::check(cfg, name, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();
}

/// The M0 done-when test.
#[tokio::test(flavor = "multi_thread")]
async fn kill9_at_random_points_loses_and_duplicates_nothing() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let (cfg, names) = setup("kill9").await;
    let mut rng = Rng::new("kill9_at_random_points");
    let mut outputs = OutputCount::follow(&cfg, &names.counter).await;
    let mut cluster = cluster(&cfg);

    // Sends COMMANDS Adds to random agents, recording the expected sum per agent.
    let sender = {
        let client = CommandClient::new(cfg.clone(), &names.counter);
        let mut rng = Rng::from_seed(rng.next());
        tokio::spawn(async move {
            let mut model = BTreeMap::new();
            for _ in 0..COMMANDS {
                let agent = format!("agent-{}", rng.range(0, AGENTS as u64));
                add(&client, &mut model, &agent, rng.range(1, 10) as i64).await;
            }
            model
        })
    };

    // Starts a node, waits until it commits an output, lets it run for a
    // random 200..1500 ms, kills it with SIGKILL; repeats until the stream is
    // nearly drained, so kills land across the whole stream. Records how many
    // outputs were committed at each kill.
    let mut kills_at = Vec::new();
    while outputs.get() < KILL_UNTIL {
        let before = outputs.get();
        let node = cluster.spawn(&names.env());
        outputs.wait_for(before + 1, "restarted node").await;
        tokio::time::sleep(Duration::from_millis(rng.range(200, 1500))).await;
        cluster.kill9(node);
        kills_at.push(outputs.get());
    }
    let mut model = sender.await.unwrap();
    eprintln!(
        "kill9_at_random_points: TRUSO_CHAOS_SEED={}: {} kills at committed outputs {kills_at:?}",
        rng.seed,
        kills_at.len()
    );
    assert!(
        kills_at.iter().any(|n| *n > COMMANDS / 2),
        "no kill after half of the commands were processed: {kills_at:?}"
    );

    // A final node finishes the work, then proves it is live with one more command.
    let _node = cluster.spawn(&names.env());
    outputs.wait_for(COMMANDS, "final node").await;
    let client = CommandClient::new(cfg.clone(), &names.counter);
    add(&client, &mut model, "agent-0", 1).await;
    outputs
        .wait_for(COMMANDS + 1, "final node, probe command")
        .await;

    assert_counter_history(&cfg, &names.counter, &model, COMMANDS + 1).await;
    eprintln!(
        "kill9_at_random_points: {} commands, {} kills, {:.1} s",
        COMMANDS + 1,
        kills_at.len(),
        started.elapsed().as_secs_f64()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn kill_at_every_fail_point() {
    let _turn = ONE_AT_A_TIME.lock().await;
    const SENT: usize = 20;
    let started = Instant::now();
    let mut rng = Rng::new("kill_at_every_fail_point");
    for fp in [
        "before_txn_begin",
        "after_send_before_commit",
        "after_commit_before_apply",
    ] {
        for n in [1, 2, 7] {
            let (cfg, names) = setup(&format!("fp-{n}")).await;
            let mut outputs = OutputCount::follow(&cfg, &names.counter).await;
            let mut cluster = cluster(&cfg);
            let client = CommandClient::new(cfg.clone(), &names.counter);
            let spec = format!("{fp}:{n}");
            let mut env = names.env();
            env.push(("TRUSO_FAILPOINT", &spec));

            let node = cluster.spawn(&env);
            let mut model = BTreeMap::new();
            for i in 0..SENT {
                add(
                    &client,
                    &mut model,
                    &format!("fp-agent-{}", i % 3),
                    rng.range(1, 10) as i64,
                )
                .await;
            }
            let status = cluster.wait_exit(node, T);
            assert_eq!(
                status.signal(),
                Some(SIGABRT),
                "{spec}: node did not abort: {status:?}"
            );
            // Each command commits one output; the n-th command's transaction
            // committed only if the node aborted after its commit.
            let committed = if fp == "after_commit_before_apply" {
                n
            } else {
                n - 1
            };
            assert_eq!(
                all_outputs(&cfg, &names.counter).await.len(),
                committed,
                "{spec}: outputs committed before the abort"
            );

            let _node = cluster.spawn(&names.env());
            outputs.wait_for(SENT, &spec).await;
            add(&client, &mut model, "fp-agent-0", 1).await;
            outputs.wait_for(SENT + 1, &spec).await;
            assert_counter_history(&cfg, &names.counter, &model, SENT + 1).await;
        }
    }
    eprintln!(
        "kill_at_every_fail_point: 9 aborts, {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn kill9_with_llm_calls_in_flight() {
    let _turn = ONE_AT_A_TIME.lock().await;
    const ECHO_AGENTS: usize = 20;
    const ASKS: usize = 200;
    const KILLS: usize = 5;
    let started = Instant::now();
    let (cfg, names) = setup("llm-kill9").await;
    let mut rng = Rng::new("kill9_with_llm_calls_in_flight");
    let mut outputs = OutputCount::follow(&cfg, &names.echo).await;
    let mut cluster = cluster(&cfg);
    let client = CommandClient::new(cfg.clone(), &names.echo);
    let mut asked: BTreeMap<String, usize> = BTreeMap::new();
    let ask = async |rng: &mut Rng, asked: &mut BTreeMap<String, usize>| {
        let agent = format!("chat-{}", rng.range(0, ECHO_AGENTS as u64));
        let text = format!("q{}", asked.values().sum::<usize>());
        client.send_json(&agent, &echo_llm::Cmd::Ask { text }).await;
        *asked.entry(agent).or_default() += 1;
    };

    // Each round sends a batch of asks, waits for the node to answer one,
    // then kills it a little later, while calls are still being executed.
    for _ in 0..KILLS {
        let before = outputs.get();
        let node = cluster.spawn(&names.env());
        for _ in 0..ASKS / KILLS {
            ask(&mut rng, &mut asked).await;
        }
        outputs.wait_for(before + 1, "restarted node").await;
        tokio::time::sleep(Duration::from_millis(rng.range(0, 300))).await;
        cluster.kill9(node);
    }

    let _node = cluster.spawn(&names.env());
    outputs.wait_for(ASKS, "final node").await;
    ask(&mut rng, &mut asked).await;
    outputs.wait_for(ASKS + 1, "final node, probe ask").await;

    let outs = all_outputs(&cfg, &names.echo).await;
    let mut answered: BTreeMap<String, usize> = BTreeMap::new();
    for o in &outs {
        // A failed call also emits an output; the fake LLM never fails, so
        // every output must be an answer.
        serde_json::from_slice::<echo_llm::Output>(&o.payload).unwrap_or_else(|e| {
            panic!(
                "output of {} is not an answer ({e}): {}",
                o.agent_id,
                String::from_utf8_lossy(&o.payload)
            )
        });
        *answered.entry(o.agent_id.clone()).or_default() += 1;
    }
    assert_eq!(
        answered, asked,
        "answers per agent differ from asks per agent"
    );
    JournalChecker::check(&cfg, &names.echo, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();
    eprintln!(
        "kill9_with_llm_calls_in_flight: {} asks, {KILLS} kills, {:.1} s",
        ASKS + 1,
        started.elapsed().as_secs_f64()
    );
}
