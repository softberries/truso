//! A database outage on PostgreSQL: a node is processing commands when the
//! database goes away for longer than the liveness timeout. The node must
//! stop with an error (fail-stop: decided 2026-12-15; operators run nodes
//! under a supervisor that restarts them). Once the database is back, a
//! new node finishes the work, and every command stored, sent before,
//! during (whatever sends were stored) and after the outage, is processed
//! exactly once.
//!
//! Two kinds of outage:
//! - The database refuses connections and ends every session, as a server
//!   shutdown or restart does (`PostgresFixture::refuse_connections`; the
//!   container is not stopped, since a restarted container gets another
//!   host port). Runs by default.
//! - The server is frozen (`docker pause`): nothing is refused, nothing is
//!   answered, as with a black-holed network. Ignored: the node does not
//!   stop. A statement other than a heartbeat or a leave has no bound on
//!   the client's clock, so a runner waiting on one (a commit, a poll)
//!   waits as long as the freeze lasts, and the node with it. Recorded as
//!   an open question for the owner; run it with `--ignored` to see it.
//!
//! PostgreSQL only. The tests take the server their fixture started away,
//! so they live in a test binary of their own, and run one at a time.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

use counter::Cmd;
use counter_values::last_values;
use tokio::sync::{Mutex, OnceCell};
use truso_storage::{OutputMessage, Storage};
use truso_testkit::{
    Backend, CommandClient, JournalChecker, Paused, PostgresFixture, ProcessCluster, Refused,
    StorageFixture, skip_unless,
};

mod counter_values;

/// Upper bound on the waits for outputs.
const T: Duration = Duration::from_secs(180);

const PARTITIONS: i32 = 4;
/// Counter agents the commands go to.
const AGENTS: usize = 20;
/// Commands sent before the outage, before the node starts.
const BEFORE: usize = 3000;
/// The outage starts once this many of [`BEFORE`] are committed, so that
/// the node is processing when it happens.
const OUTAGE_AT: i64 = 300;
/// Commands tried while the database is away.
const DURING: usize = 10;
/// How long a send tried during the outage is waited for. A send that runs
/// out may still be stored once the database is back.
const DURING_SEND_WAIT: Duration = Duration::from_millis(500);
/// Commands sent after the outage, to the new node.
const AFTER: usize = 100;
/// Liveness timeout of the nodes.
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(3);
/// How long the outage lasts at least: longer than the liveness timeout.
const OUTAGE: Duration = Duration::from_secs(7);
/// How long the node may take to stop once the database is away: its
/// heartbeats fail for the liveness timeout, each bounded by it.
const EXIT_WAIT: Duration = Duration::from_secs(60);
/// How often committed outputs are counted while waiting.
const POLL: Duration = Duration::from_millis(200);
/// How often the committed positions are read while waiting to start the
/// outage.
const FAST_POLL: Duration = Duration::from_millis(5);
/// The node binary.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

/// Held by each test for its whole run: an outage affects every client of
/// the server.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// The storage fixture, chosen by `TRUSO_TEST_STORAGE`. (This file does not
/// use the shared `common` module: most of it would be unused here.)
async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Every committed output of agent type `name`.
async fn all_outputs(storage: &dyn Storage, name: &str) -> Vec<OutputMessage> {
    let reader = storage.reader();
    let mut all = Vec::new();
    for p in 0..PARTITIONS {
        all.extend(reader.read_outputs(name, p).await.unwrap());
    }
    all
}

/// Waits until agent type `name` has at least `n` committed outputs.
async fn wait_outputs(storage: &dyn Storage, name: &str, n: usize, what: &str) {
    let start = Instant::now();
    loop {
        let have = all_outputs(storage, name).await.len();
        if have >= n {
            return;
        }
        assert!(
            start.elapsed() < T,
            "{what}: {n} outputs not committed within {T:?} (have {have})"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Every stored command of `name`, counted per agent id. A dead-lettered
/// record counts for no agent: none is expected.
async fn stored_per_agent(storage: &dyn Storage, name: &str) -> BTreeMap<String, i64> {
    let reader = storage.reader();
    let mut stored = BTreeMap::new();
    for p in 0..PARTITIONS {
        for c in reader.read_commands(name, p).await.unwrap() {
            let c = c.unwrap_or_else(|d| panic!("a command was dead-lettered: {d:?}"));
            *stored.entry(c.agent_id).or_insert(0) += 1;
        }
    }
    stored
}

/// How the database goes away.
#[derive(Clone, Copy, Debug)]
enum Outage {
    /// Connections refused and sessions ended, as by a server shutdown.
    Refused,
    /// The server frozen: nothing answered.
    Frozen,
}

/// An outage under way; ended by [`Away::end`] or, failing that, on drop.
enum Away<'a> {
    Refused(Refused<'a>),
    Frozen(Paused<'a>),
}

impl Outage {
    /// Takes the database away.
    fn start(self, pg: &PostgresFixture) -> Away<'_> {
        match self {
            Outage::Refused => Away::Refused(pg.refuse_connections()),
            Outage::Frozen => Away::Frozen(pg.pause()),
        }
    }
}

impl Away<'_> {
    /// Brings the database back.
    fn end(self) {
        match self {
            Away::Refused(r) => r.restore(),
            Away::Frozen(p) => p.resume(),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn node_stops_when_the_database_goes_away_and_nothing_is_lost_or_duplicated() {
    outage(Outage::Refused).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "known: the node does not stop while the server is frozen (open question)"]
async fn node_stops_when_the_database_is_frozen_and_nothing_is_lost_or_duplicated() {
    outage(Outage::Frozen).await;
}

/// The test of the module documentation, with the database taken away by
/// `kind`.
async fn outage(kind: Outage) {
    let f = fixture().await;
    if skip_unless(f, Backend::Postgres, "takes the PostgreSQL server away") {
        return;
    }
    let _one = ONE_AT_A_TIME.lock().await;
    let pg = f.postgres().expect("PostgreSQL fixture");
    let storage = f.storage();
    let [counter, echo] = ["outage", "outage-echo"].map(|p| f.unique_name(p));
    for name in [&counter, &echo] {
        storage.ensure(name, PARTITIONS).await.unwrap();
    }
    let client = CommandClient::new(storage.clone(), &counter);
    let liveness_ms = LIVENESS_TIMEOUT.as_millis().to_string();
    let parts = PARTITIONS.to_string();
    let env = [
        ("TRUSO_PARTITIONS", parts.as_str()),
        ("TRUSO_COUNTER_NAME", counter.as_str()),
        ("TRUSO_ECHO_LLM_NAME", echo.as_str()),
        ("TRUSO_LIVENESS_TIMEOUT_MS", liveness_ms.as_str()),
        ("TRUSO_STORE", "memory"),
    ];
    let mut cluster = ProcessCluster::new(Path::new(NODE), f);
    // Commands each agent was sent with a send that returned `Ok`, and
    // those whose send ran out during the outage (stored or not).
    let mut acked: BTreeMap<String, i64> = BTreeMap::new();
    let mut unknown: BTreeMap<String, i64> = BTreeMap::new();
    let agent = |i: usize| format!("agent-{}", i % AGENTS);
    let add = Cmd::Add { amount: 1 };

    for i in 0..BEFORE {
        client.send_json(&agent(i), &add).await;
        *acked.entry(agent(i)).or_default() += 1;
    }
    let a = cluster.spawn(&env);
    // The committed commands: the sum of the committed positions (offsets
    // start at 0 in each partition, and every command is processed).
    let reader = storage.reader();
    let start = Instant::now();
    let committed_before = loop {
        let committed: i64 = reader
            .committed_offsets(&counter, PARTITIONS)
            .await
            .unwrap()
            .into_iter()
            .flatten()
            .sum();
        if committed >= OUTAGE_AT {
            break committed;
        }
        assert!(
            start.elapsed() < T,
            "{OUTAGE_AT} commands not committed within {T:?}"
        );
        tokio::time::sleep(FAST_POLL).await;
    };
    let away = kind.start(pg);
    let away_at = Instant::now();
    // Sends during the outage, on a storage instance of their own. Each is
    // given up after a short wait; one that fails or runs out may still
    // have been stored.
    let sink = f.storage().command_sink(&counter).unwrap();
    let payload = serde_json::to_vec(&add).unwrap();
    for i in 0..DURING {
        let id = format!("during-{i}");
        match tokio::time::timeout(DURING_SEND_WAIT, sink.send(&id, &payload, &[])).await {
            Ok(Ok(_)) => *acked.entry(id).or_default() += 1,
            _ => *unknown.entry(id).or_default() += 1,
        }
    }
    let a_log = cluster.log_dir().join(format!("node-{}.log", a.id()));
    let status = cluster.wait_exit(a, EXIT_WAIT);
    let stopped_after = away_at.elapsed();
    let log = std::fs::read_to_string(&a_log).expect("read node A's log");
    let tail: Vec<&str> = log.lines().rev().take(4).collect();
    let failure = tail.into_iter().rev().collect::<Vec<_>>().join(" | ");
    let acked_during = DURING - unknown.len();
    // The run's shape, shown next to the test's `ok`.
    let _ = writeln!(
        std::io::stderr().lock(),
        "outage ({kind:?}): {committed_before} of {BEFORE} committed when it began; node A \
         exited {status} after {stopped_after:?}; {acked_during} of {DURING} sends during \
         the outage acknowledged; node A's last log lines: {failure}"
    );
    assert!(
        !status.success(),
        "the node exited with success during the outage: {status}"
    );
    // Away for longer than the liveness timeout, whatever the node did.
    tokio::time::sleep(OUTAGE.saturating_sub(away_at.elapsed())).await;
    away.end();
    drop(sink);

    let b = cluster.spawn(&env);
    for i in 0..AFTER {
        let id = format!("after-{}", i % AGENTS);
        client.send_json(&id, &add).await;
        *acked.entry(id).or_default() += 1;
    }

    // A send given up during the outage may still be stored once the
    // server reads it; by now it has had the time the sends above took,
    // and this pause on top. The stored commands are read again at the end.
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Exactly once: every stored command has one output, so the outputs
    // reach the stored count and no more.
    let stored = stored_per_agent(storage.as_ref(), &counter).await;
    let total: i64 = stored.values().sum();
    let total = usize::try_from(total).unwrap();
    wait_outputs(storage.as_ref(), &counter, total, "after the outage").await;
    // Quiet: the node has nothing left; let a stray commit show if any.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let outputs = all_outputs(storage.as_ref(), &counter).await;
    assert_eq!(
        outputs.len(),
        total,
        "outputs differ from the stored commands: one was lost or committed twice"
    );
    let committed = storage
        .reader()
        .committed_offsets(&counter, PARTITIONS)
        .await
        .unwrap();
    assert!(
        committed.iter().all(Option::is_some),
        "a partition has no committed position: {committed:?}"
    );

    // Each agent's value is the number of its stored commands (amount 1
    // each): none lost, none applied twice. Every acknowledged send is
    // stored; a send given up during the outage may or may not be.
    let values = last_values(&outputs);
    assert_eq!(
        values, stored,
        "a final value differs from the stored commands"
    );
    for (id, n) in &acked {
        let got = stored.get(id).copied().unwrap_or(0);
        let maybe = unknown.get(id).copied().unwrap_or(0);
        assert!(
            *n <= got && got <= n + maybe,
            "{id}: {got} stored, {n} acknowledged, {maybe} unknown"
        );
    }
    for id in stored.keys() {
        assert!(
            acked.contains_key(id) || unknown.contains_key(id),
            "{id} stored but never sent"
        );
    }
    assert_eq!(
        stored_per_agent(storage.as_ref(), &counter).await,
        stored,
        "a command was stored after the counts were taken"
    );
    JournalChecker::check(storage.as_ref(), &counter, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();

    cluster.terminate(&b);
    let status = cluster.wait_exit(b, EXIT_WAIT);
    assert!(status.success(), "node B did not stop cleanly: {status}");
}
