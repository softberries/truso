//! Zombie fencing: a node stopped with SIGSTOP inside an open transaction,
//! longer than its group session, loses its partitions to another node. When
//! it resumes, it must not land a single record: its commit fails as fenced,
//! it keeps running, and the committed history stays clean.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use counter::{Cmd, Output};
use tokio::sync::{OnceCell, watch};
use tokio::task::JoinHandle;
use truso_journal::{JournalReader, KafkaConfig, OutputMessage, OutputTail, ensure_topics};
use truso_testkit::{CommandClient, JournalChecker, KafkaFixture, NodeHandle, ProcessCluster};

const AGENTS: usize = 20;
const PARTITIONS: i32 = 4;
/// Commands sent before the held node resumes.
const FIRST: usize = 200;
/// Commands sent after it resumed.
const SECOND: usize = 40;
/// The held node stops inside its 25th transaction: 24 commands are committed.
const HOLD_AT: usize = 25;
/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// Upper bound on any wait for a node or the broker.
const T: Duration = Duration::from_secs(180);
/// Transaction timeout of the held node, well above `T`. The broker aborts a
/// transaction open longer than this, which fences its writer as well: with
/// the default 60 s, a run whose takeover did not fence the held writer could
/// still pass once the broker timed the transaction out. With this one, it
/// fails waiting for node B, whose outputs stay invisible behind the open
/// transaction.
const HELD_TXN_TIMEOUT_MS: &str = "600000";
/// How long the resumed node may take to report its fenced commit.
const FENCE_WAIT: Duration = Duration::from_secs(30);
/// How often a node's log is read while waiting for a line.
const LOG_POLL: Duration = Duration::from_millis(100);
/// What the fail point prints when it starts holding.
const HOLD_LINE: &str = "failpoint-hold after_send_before_commit";
/// Message of the runner's warning for a fenced writer.
const FENCED: &str = "writer fenced";
/// Message of the runner's debug line for a committed transaction.
const COMMITTED: &str = "transaction committed";
/// Message of the runner's line for a consumer assignment.
const ASSIGNED: &str = "partitions assigned";

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();

async fn kafka() -> &'static KafkaFixture {
    KAFKA.get_or_init(KafkaFixture::start).await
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
            *self.count.borrow()
        );
    }
}

impl Drop for OutputCount {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Waits up to `timeout` until `node`'s log satisfies `found`, and returns the log.
///
/// # Panics
///
/// If it does not within `timeout`.
async fn wait_log(
    cluster: &ProcessCluster,
    node: &NodeHandle,
    timeout: Duration,
    what: &str,
    found: impl Fn(&str) -> bool,
) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        let log = cluster.log(node);
        if found(&log) {
            return log;
        }
        assert!(
            Instant::now() < deadline,
            "node {} did not log {what} within {timeout:?}:\n{log}",
            node.id()
        );
        tokio::time::sleep(LOG_POLL).await;
    }
}

/// Value of field `key` in a log line of the fmt subscriber (`key=value`,
/// quotes removed), if present.
fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let start = line.find(&format!(" {key}="))? + key.len() + 2;
    let rest = &line[start..];
    let value = if let Some(list) = rest.strip_prefix('[') {
        &list[..list.find(']')?]
    } else {
        rest.split(' ').next()?
    };
    Some(value.trim_matches('"'))
}

/// One line of a runner's log that this test reads.
#[derive(Debug, PartialEq, Eq)]
enum Event {
    /// The fail point started holding.
    Hold,
    /// A transaction of `partition` committed.
    Committed { partition: i32 },
    /// The writer of `partition` was fenced.
    Fenced { partition: i32 },
    /// The consumer was assigned `partitions`.
    Assigned { partitions: Vec<i32> },
}

/// The events of `log` for agent type `agent_type`, in order.
fn events(log: &str, agent_type: &str) -> Vec<Event> {
    let partition = |line: &str| -> i32 {
        field(line, "partition")
            .and_then(|p| p.parse().ok())
            .unwrap_or_else(|| panic!("no partition in {line:?}"))
    };
    log.lines()
        .filter_map(|line| {
            if line.contains(HOLD_LINE) {
                return Some(Event::Hold);
            }
            if field(line, "agent_type") != Some(agent_type) {
                return None;
            }
            if line.contains(FENCED) {
                Some(Event::Fenced {
                    partition: partition(line),
                })
            } else if line.contains(ASSIGNED) {
                let list = field(line, "partitions").expect("assigned partitions");
                let partitions = list
                    .split(',')
                    .filter(|p| !p.trim().is_empty())
                    .map(|p| p.trim().parse().expect("partition number"))
                    .collect();
                Some(Event::Assigned { partitions })
            } else if line.contains(&format!(" {COMMITTED} ")) {
                Some(Event::Committed {
                    partition: partition(line),
                })
            } else {
                None
            }
        })
        .collect()
}

/// The partition of the first fenced line after the hold line, if logged.
fn held_partition(events: &[Event]) -> Option<i32> {
    let hold = events.iter().position(|e| *e == Event::Hold)?;
    events[hold..].iter().find_map(|e| match e {
        Event::Fenced { partition } => Some(*partition),
        _ => None,
    })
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

/// Sends `count` Adds, the i-th to `agent-<(offset + i) % AGENTS>` with
/// amount `1 + (offset + i) % 7`, and records them in `model`.
async fn send(
    client: &CommandClient,
    model: &mut BTreeMap<String, i64>,
    offset: usize,
    count: usize,
) {
    for i in offset..offset + count {
        let agent = format!("agent-{}", i % AGENTS);
        let amount = 1 + (i % 7) as i64;
        client.send_json(&agent, &Cmd::Add { amount }).await;
        *model.entry(agent).or_default() += amount;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn paused_owner_is_fenced_after_takeover() {
    let started = Instant::now();
    let k = kafka().await;
    let cfg = k.config();
    let counter = k.unique_name("zombie");
    let echo = k.unique_name("zombie-echo");
    ensure_topics(&cfg, &counter, PARTITIONS).await.unwrap();
    ensure_topics(&cfg, &echo, PARTITIONS).await.unwrap();
    assert_eq!(PARTITIONS.to_string(), "4", "env hard-codes 4");
    let env = vec![
        ("TRUSO_PARTITIONS", "4"),
        // A stopped node holds its partitions until its group session
        // expires; 6 s is the broker's default minimum.
        ("TRUSO_SESSION_TIMEOUT_MS", "6000"),
        ("TRUSO_COUNTER_NAME", counter.as_str()),
        ("TRUSO_ECHO_LLM_NAME", echo.as_str()),
    ];
    let mut outputs = OutputCount::follow(&cfg, &counter).await;
    let mut cluster = ProcessCluster::new(Path::new(NODE), &cfg);
    let release = cluster.log_dir().join("release");
    let release_str = release.to_str().expect("UTF-8 log dir").to_owned();
    let hold_spec = format!("after_send_before_commit:{HOLD_AT}:hold");

    // 1. Node A holds inside the transaction of its 25th command.
    let mut a_env = env.clone();
    a_env.extend([
        ("TRUSO_FAILPOINT", hold_spec.as_str()),
        ("TRUSO_FAILPOINT_RELEASE", release_str.as_str()),
        ("TRUSO_TRANSACTION_TIMEOUT_MS", HELD_TXN_TIMEOUT_MS),
        ("RUST_LOG", "info,truso_runtime=debug"),
    ]);
    let a = cluster.spawn(&a_env);
    let client = CommandClient::new(cfg.clone(), &counter);
    let mut model = BTreeMap::new();
    send(&client, &mut model, 0, FIRST).await;

    // 2. Once A holds, stop it.
    wait_log(&cluster, &a, T, HOLD_LINE, |log| log.contains(HOLD_LINE)).await;
    cluster.pause(&a);
    outputs
        .wait_for(HOLD_AT - 1, "node A before the hold")
        .await;

    // 3. B takes over once A's session expires and commits every command,
    //    the one A holds open included.
    let _b = cluster.spawn(&env);
    outputs.wait_for(FIRST, "node B").await;

    // 4. A resumes: its held commit must fail as fenced.
    std::fs::write(&release, b"").expect("create release file");
    cluster.resume(&a);
    let log = wait_log(&cluster, &a, FENCE_WAIT, "a fenced writer", |log| {
        held_partition(&events(log, &counter)).is_some()
    })
    .await;
    let held = held_partition(&events(&log, &counter)).unwrap();

    // 5. The cluster still works, A included.
    send(&client, &mut model, FIRST, SECOND).await;
    outputs.wait_for(FIRST + SECOND, "after the resume").await;

    // 6. A is alive, landed nothing after the takeover, and the history is clean.
    assert!(cluster.is_running(&a), "node A exited after being fenced");
    let outs = all_outputs(&cfg, &counter).await;
    assert_eq!(
        outs.len(),
        FIRST + SECOND,
        "an output is missing or was committed twice"
    );
    assert_eq!(
        last_values(&outs),
        model,
        "a final value differs from the model"
    );
    JournalChecker::check(&cfg, &counter, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();

    let log = cluster.log(&a);
    let events = events(&log, &counter);
    let hold = events.iter().position(|e| *e == Event::Hold).unwrap();
    let committed_before = events[..hold]
        .iter()
        .filter(|e| matches!(e, Event::Committed { .. }))
        .count();
    assert_eq!(
        committed_before,
        HOLD_AT - 1,
        "committed lines before the hold:\n{log}"
    );
    // Between the hold and the fence, A commits nothing: the runner is
    // sequential, so the held transaction's outcome is its next event.
    let fence = hold
        + events[hold..]
            .iter()
            .position(|e| matches!(e, Event::Fenced { .. }))
            .unwrap();
    assert!(
        !events[hold..fence]
            .iter()
            .any(|e| matches!(e, Event::Committed { .. })),
        "node A committed between the hold and the fence:\n{log}"
    );
    // After the fence, A commits on the held partition only once the
    // partition was assigned to it again: a new writer, which fences B.
    for e in &events[fence..] {
        match e {
            Event::Assigned { partitions } if partitions.contains(&held) => break,
            Event::Committed { partition } => assert_ne!(
                *partition, held,
                "node A committed on fenced partition {held} before it was assigned again:\n{log}"
            ),
            _ => {}
        }
    }
    eprintln!(
        "paused_owner_is_fenced_after_takeover: held partition {held}, {:.1} s",
        started.elapsed().as_secs_f64()
    );
}
