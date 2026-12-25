//! Messages between agents, asks and command ids with real node processes
//! and real time: nodes killed with SIGKILL while they send and receive,
//! and the previous release's node on a journal that holds message records.
//!
//! The first test runs the chaos node's `caller` and `callee` agents
//! (`src/pair.rs`), every node both types. The test sends every caller one
//! round per volley, twice with one command id: a few numbered messages and
//! an ask to one callee. A volley is paced so that the nodes are at work
//! all through it, and in each volley but the last a node with messages sent
//! and not yet handled is killed. Every message must then have exactly one
//! output of its callee, in order per pair, every ask one end, and every
//! record of a message sent one input of its target, the replies included.
//!
//! What the kills proved is read from the nodes' debug logs: for each kill,
//! messages whose `MessageSent` record the killed node committed (its
//! `transaction committed` line covers the record's command) and whose
//! receiver's unit of work another node committed well after the kill
//! ([`HANDLED_AFTER`]).
//!
//! `TRUSO_CHAOS_AGENTS` (default 1,000) and `TRUSO_CHAOS_KILLS` (default 4)
//! size the first test; `TRUSO_CHAOS_SEED` replays a run's random choices
//! (the test prints the seed it used). No failure prints a message's number
//! or text, or a command id: agents, seqs and counts only.
//! `TRUSO_MAX_RESIDENT` runs it with at most that many agents of a
//! type in memory per partition, and checks that the nodes evicted callers
//! and read them back (`common/passivation.rs`). `TRUSO_IDLE_AFTER_MS`
//! with it also has agents evicted that are not used for that long, and
//! checks that some were.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::{
    Follower, Step, T, all_outputs, assert_store_trusted, assert_store_used, field, fixture, setup,
    store,
};
use env_usize::env_usize;
use history::{assert_clean, journals, snapshots};
use mixed::{NO_SNAPSHOTS, Subject, previous_node_refuses};
use nodes::{
    COMMITTED, Commits, Live, assert_all_running, log_of, logged_at, number, stop_all, wait_settled,
};
use pair::{Called, Callee, Caller, CallerCmd, Calls, End, Handled, Heard, say_text};
use passivation::{assert_passivation_happened, limit_for, node_logs};
use rng::Rng;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::{Mutex, Notify};
use tokio::task::JoinSet;
use truso_core::{Agent, AgentCell, AgentId, Envelope, Kind, apply_journal};
use truso_storage::Storage;
use truso_testkit::{CommandClient, ProcessCluster};

#[path = "common/assignment.rs"]
mod assignment;
mod common;
#[path = "common/env_usize.rs"]
mod env_usize;
#[path = "common/history.rs"]
mod history;
#[path = "common/mixed.rs"]
mod mixed;
#[path = "common/nodes.rs"]
mod nodes;
#[path = "../src/pair.rs"]
mod pair;
#[path = "common/passivation.rs"]
mod passivation;
mod rng;
#[path = "common/settled.rs"]
mod settled;
mod takeover;

/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// The chaos node's variable that registers the caller agent.
const CALLER_VARIABLE: &str = "TRUSO_CALLER_AGENT_NAME";
/// The chaos node's variable that registers the callee agent.
const CALLEE_VARIABLE: &str = "TRUSO_CALLEE_AGENT_NAME";
/// Partitions of the agent types of the kill test.
const PARTITIONS: i32 = 8;
/// Nodes running at any time in the kill test.
const NODES: usize = 2;
/// Callers, unless `TRUSO_CHAOS_AGENTS` says otherwise.
const AGENTS: usize = 1_000;
/// Kills, unless `TRUSO_CHAOS_KILLS` says otherwise.
const KILLS: usize = 4;
/// Callees: each is sent messages by many callers.
const CALLEES: usize = 64;
/// Liveness timeout of the nodes: a killed node's partitions are free after
/// it (6 s is the broker's default minimum).
const LIVENESS_MS: &str = "6000";
/// Messages of a round, before its ask.
const MESSAGES: u32 = 4;
/// Timeout of the asks of half the callers: shorter than a takeover, so
/// that some replies come too late.
const SHORT_TIMEOUT: Duration = Duration::from_secs(4);
/// Timeout of the asks of the other half: longer than a takeover, so that a
/// reply still finds its ask open after one.
const LONG_TIMEOUT: Duration = Duration::from_secs(20);
/// Every unit of work snapshots the agents it touches, so that the last
/// snapshot of each agent is its node's own cell after its last input.
const EVERY_RECORD: &str = "1:100000";
/// Commands per transaction, few and hardly waited for: a callee gets
/// several times the commands a caller does, so the messages of a volley
/// come faster than the callees take them, and a killed node leaves some
/// that are sent and not handled. Replaces a `TRUSO_BATCH` given to the
/// test.
const SMALL_BATCHES: &str = "4:1";
/// How long a volley takes to send: short enough that commands arrive
/// faster than the nodes commit them one by one, so that both are at work
/// whenever one is killed.
const VOLLEY: Duration = Duration::from_secs(4);
/// The sender sends a slice of a volley this often.
const SEND_TICK: Duration = Duration::from_millis(20);
/// Kills happen between these shares of a volley (in callers sent to).
const KILL_FROM: f64 = 0.2;
/// See [`KILL_FROM`].
const KILL_TO: f64 = 0.7;
/// The sender sends no more than this share of a volley before its kill has
/// happened, however long the nodes take to build up a backlog: every
/// kill comes with rounds still to send.
const HOLD_AT: f64 = 0.9;
/// How long, once the sender holds and a node sends messages, a node has to
/// build up the backlog a kill wants before the largest there is will do
/// ([`sending_node`]). Measured on Kafka: about 1.5 s to 300 messages.
const HELD_GRACE: Duration = Duration::from_secs(3);
/// A kill comes up to this long after the victim's log shows its backlog, so
/// that it falls at any point of a unit of work.
const KILL_JITTER: Duration = Duration::from_millis(40);
/// How long after a kill a receiver's unit of work must be logged for the
/// message to count as handled after it: far longer than a step and its
/// commit, which precede the line.
const HANDLED_AFTER: Duration = Duration::from_secs(1);
/// How often node logs are read while a message is awaited.
const POLL: Duration = Duration::from_millis(20);
/// How long the wait for outputs goes on without a new one: longer than a
/// takeover and than any ask's timeout.
const STALLED: Duration = Duration::from_secs(45);
/// How long the nodes run on after the last output awaited, for a duplicate
/// to show.
const QUIET: Duration = Duration::from_secs(3);
/// Message of the runner's debug line for a message whose transaction is
/// committed.
const SENT: &str = "message sent";
/// A text every message body, reply body and command id of these tests
/// holds, and nothing else does.
const SECRET: &str = "qz7";
/// Held by each test for its whole run: the tests time node work on a shared
/// backend, so they run one at a time even without `--test-threads=1`.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// The id of the `i`-th caller.
fn caller(i: usize) -> String {
    format!("caller-{i}")
}

/// The callee of round `round` (from 0) of the `i`-th caller: every other
/// round goes to the same one.
fn callee(i: usize, round: usize) -> String {
    format!("callee-{}", (i + round % 2) % CALLEES)
}

/// The command id of round `round` of the `i`-th caller.
fn command_id(i: usize, round: usize) -> String {
    format!("{SECRET}-{i}-{round}")
}

/// The JSON of round `round` of the `i`-th caller, to a callee of type
/// `callees`.
fn round_json(callees: &str, i: usize, round: usize) -> Vec<u8> {
    // Independent of whether the second copy comes at once (`copies`).
    let timeout = if i % 4 < 2 {
        SHORT_TIMEOUT
    } else {
        LONG_TIMEOUT
    };
    let command = CallerCmd::Round {
        n: MESSAGES,
        to: format!("{callees}/{}", callee(i, round)),
        timeout_ms: timeout.as_millis() as u64,
    };
    serde_json::to_vec(&command).expect("encode a round")
}

/// The rounds the `i`-th caller is sent in volley `volley` of `rounds`
/// (the one after the last sends second copies only), in order. An odd
/// caller gets both copies of a round at once; an even one the second with
/// the next volley, after the kill between them.
fn copies(i: usize, volley: usize, rounds: usize) -> Vec<usize> {
    let mut sends = Vec::new();
    if i.is_multiple_of(2) {
        sends.extend(volley.checked_sub(1));
    }
    if volley < rounds {
        sends.push(volley);
        if !i.is_multiple_of(2) {
            sends.push(volley);
        }
    }
    sends
}

/// Where the copies of each round went, by caller and round: partition and
/// offset, in the order sent.
type Sent = BTreeMap<(usize, usize), Vec<(i32, i64)>>;

/// What a volley's sender and the kill during it tell each other.
#[derive(Default)]
struct Hold {
    /// The sender has come to [`HOLD_AT`] and waits for the kill.
    held: AtomicBool,
    /// Notified once the kill has happened.
    killed: Notify,
}

/// Sends volley `volley` of `rounds` to `agents` callers at an even pace
/// and returns where each command went; `progress` holds how many callers
/// were sent theirs. With `hold`, stops at [`HOLD_AT`] until the kill.
async fn send_volley(
    client: Arc<CommandClient>,
    callees: String,
    agents: usize,
    volley: usize,
    rounds: usize,
    progress: Arc<AtomicUsize>,
    mut hold: Option<Arc<Hold>>,
) -> Vec<((usize, usize), (i32, i64))> {
    let ticks = (VOLLEY.as_millis() / SEND_TICK.as_millis()) as usize;
    let mut tick = tokio::time::interval(SEND_TICK);
    let (mut next, mut sent) = (0, Vec::new());
    for t in 1..=ticks {
        tick.tick().await;
        if t as f64 > ticks as f64 * HOLD_AT
            && let Some(hold) = hold.take()
        {
            hold.held.store(true, Ordering::Relaxed);
            hold.killed.notified().await;
        }
        let mut sends = JoinSet::new();
        while next < agents * t / ticks {
            let (client, callees, i) = (Arc::clone(&client), callees.clone(), next);
            sends.spawn(async move {
                let mut sent = Vec::new();
                for round in copies(i, volley, rounds) {
                    let json = round_json(&callees, i, round);
                    let at = client
                        .send_with_id(&caller(i), &json, &command_id(i, round))
                        .await
                        .expect("send a round");
                    sent.push(((i, round), at));
                }
                sent
            });
            next += 1;
        }
        while let Some(result) = sends.join_next().await {
            sent.extend(result.expect("send task"));
        }
        progress.store(next, Ordering::Relaxed);
    }
    sent
}

/// The time now, in Unix milliseconds.
fn unix_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.expect("a clock after 1970").as_millis() as i64
}

/// What the logs say of the messages to callees each node sent.
#[derive(Default)]
struct Outgoing {
    /// How many it sent.
    sent: usize,
    /// How many of them no callee has handled yet: those among the last
    /// messages sent, as many as were sent and not handled in all. An
    /// estimate, as only a partition's messages are handled in order.
    unhandled: usize,
}

/// Reads [`Outgoing`] of each of `nodes`, which are all that ever ran, from
/// their logs; `callees` is the callees' type.
fn outgoing(cluster: &ProcessCluster, nodes: &[u64], callees: &str) -> BTreeMap<u64, Outgoing> {
    let (mut sends, mut handled) = (Vec::new(), 0);
    for &node in nodes {
        let log = log_of(cluster, node);
        // Not the line that a running node may be writing.
        let whole = log.rfind('\n').map_or("", |end| &log[..end]);
        for line in whole.lines() {
            if line.contains(SENT) && field(line, "target_type") == Some(callees) {
                sends.push((logged_at(line), node));
            } else if line.contains(COMMITTED) && field(line, "agent_type") == Some(callees) {
                handled += number(line, "commands") as usize;
            }
        }
    }
    sends.sort_unstable();
    let mut by_node: BTreeMap<u64, Outgoing> =
        nodes.iter().map(|n| (*n, Outgoing::default())).collect();
    for (i, (_, node)) in sends.iter().enumerate() {
        let of = by_node.get_mut(node).expect("a node of `nodes`");
        of.sent += 1;
        of.unhandled += usize::from(i >= handled);
    }
    by_node
}

/// The node [`sending_node`] chose.
struct Chosen {
    /// Its index among the live nodes.
    index: usize,
    /// How many of its messages are unhandled.
    unhandled: usize,
    /// Chosen for the largest backlog there was, not for one of the size
    /// wanted.
    fallback: bool,
}

/// Waits until a node of `live` has sent messages to agents of type
/// `callees` since the call and has `backlog` of its messages unhandled, and
/// returns it (a random one of those that do, if several do in the same
/// look).
///
/// Once `hold` is held no more rounds come, and the backlog grows only until
/// the callers have handled theirs. If no node reaches `backlog` then, the
/// one with the largest is returned, if that is at least `least`: as soon as
/// the largest has fallen by a quarter from the most it was, or
/// [`HELD_GRACE`] after the first look that found the sender holding and a
/// node sending. `dead` are the nodes killed before.
///
/// # Panics
///
/// If a node exits, or none gets there within `T`.
async fn sending_node(
    cluster: &mut ProcessCluster,
    live: &[Live],
    dead: &[u64],
    callees: &str,
    (backlog, least): (usize, usize),
    hold: &Hold,
    rng: &mut Rng,
) -> Chosen {
    let running: Vec<u64> = live.iter().map(|n| n.handle.id()).collect();
    let nodes = [dead, &running].concat();
    let before = outgoing(cluster, &nodes, callees);
    let deadline = Instant::now() + T;
    // When the sender was first seen to hold with a node sending, and the
    // largest backlog since.
    let (mut held, mut most) = (None, 0);
    loop {
        assert_all_running(cluster, live, rng.seed);
        let now = outgoing(cluster, &nodes, callees);
        let sending: Vec<(usize, usize)> = running
            .iter()
            .enumerate()
            .filter(|(_, id)| now[id].sent > before[id].sent)
            .map(|(index, id)| (index, now[id].unhandled))
            .collect();
        let mut loaded = sending.clone();
        loaded.retain(|(_, unhandled)| *unhandled >= backlog);
        if !loaded.is_empty() {
            let (index, unhandled) = loaded[rng.range(0, loaded.len() as u64) as usize];
            return Chosen {
                index,
                unhandled,
                fallback: false,
            };
        }
        let largest = sending.into_iter().max_by_key(|(_, unhandled)| *unhandled);
        if hold.held.load(Ordering::Relaxed)
            && let Some((index, unhandled)) = largest
        {
            let held = held.get_or_insert_with(Instant::now);
            most = most.max(unhandled);
            let falling = unhandled * 4 <= most * 3;
            if unhandled >= least && (falling || held.elapsed() > HELD_GRACE) {
                return Chosen {
                    index,
                    unhandled,
                    fallback: true,
                };
            }
        }
        assert!(
            Instant::now() < deadline,
            "no node had {backlog} messages sent and not handled within {T:?}, nor {least} once \
             the sender held, when the most was {most}; now {:?}; seed {}",
            running
                .iter()
                .map(|id| now[id].unhandled)
                .collect::<Vec<_>>(),
            rng.seed
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Waits until `outputs` has counted `n` outputs, or no new one came for
/// [`STALLED`]: the checks that follow then say what is missing.
///
/// # Panics
///
/// If a node of `live` exits or the reader stops.
async fn drain(
    outputs: &mut Follower<usize>,
    n: usize,
    cluster: &mut ProcessCluster,
    live: &[Live],
    seed: u64,
) {
    let (mut seen, mut since) = (*outputs.get(), Instant::now());
    loop {
        match outputs.wait_step(POLL * 10, |count| *count >= n).await {
            Step::Reached => return,
            Step::ReaderStopped(error) => panic!("the output reader stopped: {error}"),
            Step::Pending => {}
        }
        assert_all_running(cluster, live, seed);
        let now = *outputs.get();
        if now > seen {
            (seen, since) = (now, Instant::now());
        } else if since.elapsed() > STALLED {
            eprintln!("{now} of {n} outputs, and none for {STALLED:?}; seed {seed}");
            return;
        }
    }
}

/// Follows how many outputs agent type `name` has committed.
async fn count(storage: &dyn Storage, name: &str) -> Follower<usize> {
    Follower::follow(storage, name, 0, |n, _| {
        *n += 1;
        true
    })
    .await
}

/// Every committed output of agent type `name`, by agent, in seq order.
async fn outputs_of<O: DeserializeOwned>(
    storage: &dyn Storage,
    name: &str,
    partitions: i32,
) -> BTreeMap<String, Vec<O>> {
    let mut all = all_outputs(storage, name, partitions).await;
    all.sort_by_key(|out| out.seq);
    let mut by_agent: BTreeMap<String, Vec<O>> = BTreeMap::new();
    for out in all {
        let value = serde_json::from_slice(&out.payload)
            // Not the error: it may quote the output.
            .unwrap_or_else(|_| panic!("an output of {} does not decode", out.agent_id));
        by_agent.entry(out.agent_id).or_default().push(value);
    }
    by_agent
}

/// Asserts that every numbered message has exactly one output, of the
/// callee it was sent to, and that the messages of each caller to each
/// callee are in the order sent.
fn assert_heard_once(
    heard: &BTreeMap<String, Vec<Heard>>,
    callers: &str,
    agents: usize,
    rounds: usize,
    seed: u64,
) {
    let mut times: BTreeMap<(String, String, u32, bool), usize> = BTreeMap::new();
    let mut last: BTreeMap<(&str, &str), u32> = BTreeMap::new();
    let mut disordered = Vec::new();
    for (callee, outs) in heard {
        for out in outs {
            assert_eq!(out.from.agent_type, callers, "{callee}: a sender's type");
            let from = out.from.id.as_str();
            *times
                .entry((from.to_owned(), callee.clone(), out.number, out.ask))
                .or_default() += 1;
            let before = last.insert((from, callee), out.number);
            if before.is_some_and(|before| before >= out.number) {
                disordered.push((from, callee.as_str()));
            }
        }
    }
    let mut missing = Vec::new();
    let mut repeated = Vec::new();
    for i in 0..agents {
        for round in 0..rounds {
            let (from, to) = (caller(i), callee(i, round));
            for n in 1..=MESSAGES + 1 {
                let number = round as u32 * (MESSAGES + 1) + n;
                let key = (from.clone(), to.clone(), number, n > MESSAGES);
                match times.remove(&key) {
                    Some(1) => {}
                    Some(_) => repeated.push((from.clone(), to.clone())),
                    None => missing.push((from.clone(), to.clone())),
                }
            }
        }
    }
    assert!(
        missing.is_empty() && repeated.is_empty() && times.is_empty() && disordered.is_empty(),
        "of {} messages: {} have no output of their callee {:?}, {} have more than one {:?}, {} \
         outputs are of no message sent, {} outputs are out of order {:?} (the first pairs of \
         caller and callee each); seed {seed}",
        agents * rounds * (MESSAGES as usize + 1),
        missing.len(),
        &missing[..missing.len().min(5)],
        repeated.len(),
        &repeated[..repeated.len().min(5)],
        times.len(),
        disordered.len(),
        &disordered[..disordered.len().min(5)],
    );
}

/// Asserts that every ask has exactly one end, a reply or a timeout, and
/// that a reply holds its own ask's number. Returns how many were answered
/// and how many timed out.
fn assert_ended_once(
    called: &BTreeMap<String, Vec<Called>>,
    agents: usize,
    rounds: usize,
    seed: u64,
) -> (usize, usize) {
    let (mut answered, mut timed_out, mut wrong) = (0, 0, Vec::new());
    for i in 0..agents {
        let agent = caller(i);
        let outs = called.get(&agent).map_or(&[][..], Vec::as_slice);
        let mut good = outs.len() == rounds;
        for round in 0..rounds {
            // A round opens one wait, and its ask is its last message.
            let ask = format!("{agent}:w{}", round + 1);
            let number = (round as u32 + 1) * (MESSAGES + 1);
            let ends: Vec<&Called> = outs.iter().filter(|out| out.ask == ask).collect();
            match ends[..] {
                [out] if out.end == End::Answered && out.number == Some(number) => answered += 1,
                [out] if out.end == End::TimedOut => timed_out += 1,
                _ => good = false,
            }
        }
        if !good {
            wrong.push((agent, outs.iter().map(|out| out.end).collect::<Vec<_>>()));
        }
    }
    assert!(
        wrong.is_empty() && called.len() == agents,
        "{} of {agents} callers have an ask without exactly one end, or with a wrong one, the \
         first (caller, ends of its {rounds} asks): {:?}; {} callers have outputs; seed {seed}",
        wrong.len(),
        &wrong[..wrong.len().min(5)],
        called.len()
    );
    (answered, timed_out)
}

/// Asserts that of the two commands sent with each id one was handled and
/// the other journaled as rejected with `duplicate_command`.
fn assert_ids_handled_once(sent: &Sent, journals: &BTreeMap<String, Vec<Envelope>>, seed: u64) {
    let mut wrong = Vec::new();
    for (&(i, round), at) in sent {
        assert_eq!(at.len(), 2, "copies of a round of {} sent", caller(i));
        let id = command_id(i, round);
        let mut inputs: Vec<(Kind, Option<&str>)> = journals[&caller(i)]
            .iter()
            .filter(|env| {
                let cause = env.cause.as_ref().expect("a cause");
                matches!(env.kind(), Kind::InputReceived | Kind::InputRejected)
                    && at.contains(&(cause.partition, cause.offset))
            })
            .map(|env| (env.kind(), env.reason.as_deref()))
            .collect();
        inputs.sort_by_key(|(kind, _)| *kind as i32);
        let mut expected = [
            (Kind::InputReceived, None),
            (Kind::InputRejected, Some("duplicate_command")),
        ];
        expected.sort_by_key(|(kind, _)| *kind as i32);
        let handled = journals[&caller(i)]
            .iter()
            .filter(|env| {
                env.kind() == Kind::InputReceived && env.command_id.as_deref() == Some(&id)
            })
            .count();
        if inputs != expected || handled != 1 {
            wrong.push((caller(i), round, handled, inputs));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {} command ids without one handled input and one duplicate, the first (caller, \
         round, inputs handled with the id, inputs of its two commands): {:?}; seed {seed}",
        wrong.len(),
        sent.len(),
        &wrong[..wrong.len().min(5)]
    );
}

/// What a message between agents is known by, on both sides: its sender,
/// its target, and which of the sender's it is.
type Key = (Party, Party, Which);

/// An agent: its type's name and its id.
type Party = (String, String);

/// See [`Key`].
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Which {
    /// The message or ask of this number.
    Numbered(u64),
    /// The reply to this ask.
    ReplyTo(String),
}

/// The number in the body of a message to a callee.
fn numbered(body: &Value) -> Which {
    let number = body["Say"]["number"].as_u64();
    Which::Numbered(number.expect("a message without its number"))
}

/// Adds the messages the `journals` of agent type `name` say were sent
/// (their `MessageSent` records) and received (their input records with a
/// peer).
fn messages<'a>(
    name: &str,
    journals: &'a BTreeMap<String, Vec<Envelope>>,
    sent: &mut BTreeMap<Key, Vec<&'a Envelope>>,
    received: &mut BTreeMap<Key, Vec<&'a Envelope>>,
) {
    for env in journals.values().flatten() {
        let own = (name.to_owned(), env.agent_id.clone());
        let json = || -> Value {
            serde_json::from_slice(&env.payload).unwrap_or_else(|_| {
                panic!(
                    "{}: the payload of seq {} is not JSON",
                    env.agent_id, env.seq
                )
            })
        };
        if env.kind() == Kind::MessageSent {
            let value = json();
            let to = &value["to"];
            let to = [&to["type"], &to["id"]].map(|v| v.as_str().expect("a target").to_owned());
            let which = match value["what"].as_str() {
                Some("message" | "ask") => numbered(&value["body"]),
                _ => Which::ReplyTo(value["ask"].as_str().expect("an ask").to_owned()),
            };
            sent.entry((own, to.into(), which)).or_default().push(env);
        } else if let Some(peer) = &env.peer {
            // One record stands for the input: a rejection after the answer
            // of a reply would be a second, but no agent here rejects one.
            let from = (peer.agent_type.clone(), peer.agent_id.clone());
            let which = match peer.outcome {
                Some(_) => Which::ReplyTo(peer.ask.clone().expect("a reply without its ask")),
                None => numbered(&json()),
            };
            received.entry((from, own, which)).or_default().push(env);
        }
    }
}

/// Asserts that every message sent was received once and every message
/// received was sent once.
fn assert_delivered_once(
    sent: &BTreeMap<Key, Vec<&Envelope>>,
    received: &BTreeMap<Key, Vec<&Envelope>>,
    seed: u64,
) {
    // Sender and target of the messages of `of` that `other` lacks.
    let lacking = |of: &BTreeMap<Key, Vec<&Envelope>>, other: &BTreeMap<Key, Vec<&Envelope>>| {
        of.keys()
            .filter(|key| !other.contains_key(key))
            .map(|(from, to, _)| (from.1.clone(), to.1.clone()))
            .collect::<Vec<_>>()
    };
    let repeated = |of: &BTreeMap<Key, Vec<&Envelope>>| of.values().filter(|v| v.len() > 1).count();
    let (lost, unsent) = (lacking(sent, received), lacking(received, sent));
    let (sent_again, received_again) = (repeated(sent), repeated(received));
    assert!(
        lost.is_empty() && unsent.is_empty() && sent_again == 0 && received_again == 0,
        "of {} messages journaled as sent, replies included: {} were never received {:?}, \
         {sent_again} were sent more than once, {received_again} received more than once; {} \
         received were never journaled as sent {:?} (the first pairs of sender and target); \
         seed {seed}",
        sent.len(),
        lost.len(),
        &lost[..lost.len().min(5)],
        unsent.len(),
        &unsent[..unsent.len().min(5)],
    );
}

/// The cell every agent in `journals`, of type `name`, has when its journal
/// is folded, after asserting that its committed snapshot, as recovery
/// opens it, holds the same.
async fn cells<A: Agent>(
    storage: &dyn Storage,
    name: &str,
    journals: &BTreeMap<String, Vec<Envelope>>,
    seed: u64,
) -> BTreeMap<String, AgentCell<A>>
where
    A::State: PartialEq,
{
    let mut committed = BTreeMap::new();
    for p in 0..PARTITIONS {
        committed.extend(snapshots(storage, name, p).await.snapshots);
    }
    let mut cells = BTreeMap::new();
    for (agent, records) in journals {
        let mut fold = AgentCell::<A>::default();
        for env in records {
            apply_journal(&mut fold, env)
                .unwrap_or_else(|e| panic!("{agent}: seq {} does not fold: {e}", env.seq));
        }
        let snapshot = committed
            .remove(agent)
            .unwrap_or_else(|| panic!("{agent} has no snapshot"));
        let cell = truso_runtime::golden::restore::<A>(&AgentId::from(agent.as_str()), snapshot)
            .expect("the snapshot opens")
            .expect("the snapshot is at the node's schema version");
        // Not `assert_eq`: a cell prints its command ids.
        assert!(
            cell == fold,
            "{agent}: the node's cell is not the fold of its journal (next seq {} and {}); \
             seed {seed}",
            cell.next_seq,
            fold.next_seq
        );
        cells.insert(agent.clone(), fold);
    }
    cells
}

/// How many inputs of `journals` were rejected, by reason.
fn rejections(journals: &BTreeMap<String, Vec<Envelope>>) -> BTreeMap<String, usize> {
    let mut rejected = BTreeMap::new();
    for env in journals.values().flatten() {
        if env.kind() == Kind::InputRejected {
            let reason = env.reason.clone().unwrap_or_default();
            *rejected.entry(reason).or_default() += 1;
        }
    }
    rejected
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_asks_and_command_ids_survive_kills() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let agents = env_usize("TRUSO_CHAOS_AGENTS", AGENTS);
    let kills = env_usize("TRUSO_CHAOS_KILLS", KILLS);
    // The last round has no kill, and there are two at least, so that the
    // second copies of the first come after others.
    let rounds = (kills + 1).max(2);
    // A victim is killed only once this many of its messages wait for their
    // callee; a volley leads to 5 per caller. The nodes may begin to work
    // late (on a new Kafka broker, several seconds after they get their
    // partitions), when the sender already holds at `HOLD_AT`: they then
    // have only the rounds sent so far to build it up from, and if they do
    // not, the largest backlog there is will do, down to `least`.
    let backlog = (agents * 3 / 10).max(1);
    let least = (agents / 10).max(1);
    let store = store("redb");
    let limit = limit_for(&store, agents);
    let mut rng = Rng::new("messages_asks_and_command_ids_survive_kills");
    let seed = rng.seed;
    let (storage, [callers, callees, counter, echo]) = setup(
        ["callers", "callees", "pair-counter", "pair-echo"],
        PARTITIONS,
    )
    .await;
    eprintln!("{agents} callers, {rounds} rounds, {kills} kills, store {store}");

    let mut cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
    eprintln!("node logs in {}", cluster.log_dir().display());
    let partitions = PARTITIONS.to_string();
    let mut ids: BTreeSet<u64> = BTreeSet::new();
    let mut labels: BTreeSet<String> = BTreeSet::new();
    let mut spawn = |cluster: &mut ProcessCluster, label: String| -> Live {
        let dir = cluster.state_dir(&label);
        let handle = cluster.spawn(&[
            ("TRUSO_PARTITIONS", partitions.as_str()),
            (CALLER_VARIABLE, callers.as_str()),
            (CALLEE_VARIABLE, callees.as_str()),
            ("TRUSO_COUNTER_NAME", counter.as_str()),
            ("TRUSO_ECHO_LLM_NAME", echo.as_str()),
            ("TRUSO_LIVENESS_TIMEOUT_MS", LIVENESS_MS),
            ("TRUSO_BATCH", SMALL_BATCHES),
            ("TRUSO_SNAPSHOTS", EVERY_RECORD),
            ("TRUSO_STORE", store.as_str()),
            ("TRUSO_STATE_DIR", dir.to_str().expect("UTF-8 state dir")),
            // The lines `Commits`, `sending_node` and `passivation` read.
            ("RUST_LOG", "info,truso_runtime::runner=debug"),
        ]);
        ids.insert(handle.id());
        labels.insert(label.clone());
        Live { handle, label }
    };
    let mut live: Vec<Live> = (0..NODES)
        .map(|i| spawn(&mut cluster, format!("n{i}")))
        .collect();
    let mut heard = count(storage.as_ref(), &callees).await;
    let mut called = count(storage.as_ref(), &callers).await;
    let client = Arc::new(CommandClient::new(Arc::clone(&storage), &callers));

    // Each volley starts once every node owns partitions of both types.
    // During each of the first `kills`, a node that sends messages, with a
    // backlog of them, is killed and its replacement started, on the killed node's state
    // directory after an odd numbered kill and on a fresh one after an even
    // numbered kill. The volley after the last round sends second copies.
    let mut sent = Sent::new();
    let mut killed: BTreeMap<u64, i64> = BTreeMap::new();
    for volley in 0..=rounds {
        for name in [&callers, &callees] {
            wait_settled(&mut cluster, &live, name, PARTITIONS, seed).await;
        }
        let progress = Arc::new(AtomicUsize::new(0));
        let hold = Arc::new(Hold::default());
        let sender = tokio::spawn(send_volley(
            Arc::clone(&client),
            callees.clone(),
            agents,
            volley,
            rounds,
            Arc::clone(&progress),
            (volley < kills).then(|| Arc::clone(&hold)),
        ));
        if volley < kills {
            let kill = volley + 1;
            let share = KILL_FROM + (KILL_TO - KILL_FROM) * rng.range(0, 1000) as f64 / 1000.0;
            let point = (agents as f64 * share) as usize;
            while progress.load(Ordering::Relaxed) < point {
                assert!(!sender.is_finished(), "the sender stopped early");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let dead: Vec<u64> = killed.keys().copied().collect();
            let sizes = (backlog, least);
            let chosen =
                sending_node(&mut cluster, &live, &dead, &callees, sizes, &hold, &mut rng).await;
            let jitter = rng.range(0, KILL_JITTER.as_micros() as u64);
            tokio::time::sleep(Duration::from_micros(jitter)).await;
            let victim = live.swap_remove(chosen.index);
            let node = victim.handle.id();
            cluster.kill9(victim.handle);
            killed.insert(node, unix_ms());
            let at = progress.load(Ordering::Relaxed);
            eprintln!(
                "kill {kill}: node {node} at {at} of {agents} rounds sent, about {} of its messages \
                 unhandled{}, at {:.1} s",
                chosen.unhandled,
                if chosen.fallback {
                    " (the largest backlog there was)"
                } else {
                    ""
                },
                started.elapsed().as_secs_f64()
            );
            assert!(
                at < agents,
                "kill {kill} came after its volley was sent; seed {seed}"
            );
            let label = if kill % 2 == 1 {
                victim.label
            } else {
                format!("r{kill}")
            };
            live.push(spawn(&mut cluster, label));
            hold.killed.notify_one();
        }
        for (round, at) in sender.await.expect("the sender failed") {
            sent.entry(round).or_default().push(at);
        }
    }

    // One output per ask of the callers, one per message and ask of the
    // callees.
    let asks = agents * rounds;
    let numbered = asks * (MESSAGES as usize + 1);
    drain(&mut heard, numbered, &mut cluster, &live, seed).await;
    drain(&mut called, asks, &mut cluster, &live, seed).await;
    eprintln!(
        "{} outputs of callees and {} of callers at {:.1} s",
        *heard.get(),
        *called.get(),
        started.elapsed().as_secs_f64()
    );
    tokio::time::sleep(QUIET).await;
    for name in [&callers, &callees] {
        wait_settled(&mut cluster, &live, name, PARTITIONS, seed).await;
    }
    // Stopped, so that the journals and the snapshots read below are of the
    // same moment.
    stop_all(&mut cluster, live, seed);
    assert_eq!(killed.len(), kills, "kills performed; seed {seed}");

    // The outputs, exactly once each.
    let storage = storage.as_ref();
    let heard = outputs_of::<Heard>(storage, &callees, PARTITIONS).await;
    assert_heard_once(&heard, &callers, agents, rounds, seed);
    let called = outputs_of::<Called>(storage, &callers, PARTITIONS).await;
    let (answered, timed_out) = assert_ended_once(&called, agents, rounds, seed);
    assert!(
        answered > 0 && timed_out > 0,
        "{answered} asks answered and {timed_out} timed out: one end is not covered; seed {seed}"
    );

    // The histories are clean, every command id was handled once, every
    // message journaled as sent was received once, and each journal folds to
    // the cell its last node held.
    for name in [&callers, &callees] {
        assert_clean(storage, name, PARTITIONS).await;
    }
    let caller_journals = journals(storage, &callers, PARTITIONS).await;
    let callee_journals = journals(storage, &callees, PARTITIONS).await;
    assert_eq!(caller_journals.len(), agents, "callers with a journal");
    assert_eq!(sent.len(), asks, "command ids sent");
    assert_ids_handled_once(&sent, &caller_journals, seed);
    let (mut sends, mut receipts) = (BTreeMap::new(), BTreeMap::new());
    messages(&callers, &caller_journals, &mut sends, &mut receipts);
    messages(&callees, &callee_journals, &mut sends, &mut receipts);
    assert_delivered_once(&sends, &receipts, seed);
    for (agent, cell) in cells::<Caller>(storage, &callers, &caller_journals, seed).await {
        let outs = &called[&agent];
        let ended = |end| outs.iter().filter(|out| out.end == end).count() as u32;
        let expected = Calls {
            sent: rounds as u32 * (MESSAGES + 1),
            answered: ended(End::Answered),
            rejected: 0,
            timed_out: ended(End::TimedOut),
        };
        assert_eq!(cell.state, expected, "{agent}: the fold has other counts");
        assert!(
            cell.waits.is_empty() && cell.asks.is_empty(),
            "{agent}: the fold still holds an open ask"
        );
    }
    for (agent, cell) in cells::<Callee>(storage, &callees, &callee_journals, seed).await {
        let outs = &heard[&agent];
        let expected = Handled {
            messages: outs.len() as u32,
            asks: outs.iter().filter(|out| out.ask).count() as u32,
        };
        assert_eq!(cell.state, expected, "{agent}: the fold has other counts");
    }
    // Besides the duplicates, only a reply that came too late and a timeout
    // sent more than once may be rejected, and nothing by a callee.
    let rejected = rejections(&caller_journals);
    assert!(
        rejected
            .keys()
            .all(|r| r == "duplicate_command" || r == "wait_not_open")
            && rejected.get("duplicate_command") == Some(&asks),
        "inputs of callers rejected, by reason: {rejected:?}, {asks} duplicates sent; seed {seed}"
    );
    let refused = rejections(&callee_journals);
    assert!(
        refused.is_empty(),
        "inputs of callees rejected, by reason: {refused:?}; seed {seed}"
    );
    for label in &labels {
        let dir = cluster.state_dir(label);
        for name in [&callers, &callees] {
            assert_store_used(&store, dir.to_str().expect("UTF-8 state dir"), name);
        }
    }
    assert_store_trusted(&store, &cluster);
    for &id in &ids {
        let lines = log_of(&cluster, id).matches(SECRET).count();
        assert_eq!(
            lines, 0,
            "node {id} logged a message's text or a command id"
        );
    }

    // For each kill, messages the killed node sent and another node handled
    // after it was dead.
    let caller_commits = Commits::read(&cluster, &ids, &callers);
    let callee_commits = Commits::read(&cluster, &ids, &callees);
    let mut outlived: BTreeMap<u64, usize> = killed.keys().map(|id| (*id, 0)).collect();
    for (key, records) in &sends {
        if key.0.0 != callers {
            continue;
        }
        if let Some((sender, _)) = caller_commits.of(records[0])
            && let Some(dead) = killed.get(&sender)
            && let Some((receiver, at)) = callee_commits.of(receipts[key][0])
            && receiver != sender
            && at > dead + HANDLED_AFTER.as_millis() as i64
            && let Some(n) = outlived.get_mut(&sender)
        {
            *n += 1;
        }
    }
    eprintln!(
        "messages_asks_and_command_ids_survive_kills: TRUSO_CHAOS_SEED={seed}: {numbered} \
         messages, {} with replies, {answered} asks answered, {timed_out} timed out, {} kills, \
         inputs rejected {rejected:?}, messages sent by each killed node and handled by another \
         after its death {outlived:?}, {:.1} s",
        sends.len(),
        killed.len(),
        started.elapsed().as_secs_f64()
    );
    // Under a limit, callers were evicted and read back. The callees are
    // `CALLEES` whatever the run's size, too few per partition to reach one.
    if let Some(limit) = limit {
        let logs = node_logs(cluster.log_dir(), NODES);
        assert_passivation_happened(&logs, &callers, limit, agents, seed);
    }
    assert!(
        !outlived.is_empty() && outlived.values().all(|n| *n > 0),
        "unproven: not every kill left a message sent and not yet handled ({} kills, messages \
         sent by each killed node and handled after it {outlived:?}); seed {seed}",
        killed.len()
    );
}

/// The caller, as the refusal test runs it: each command sends one ask to
/// the caller itself, which takes no messages, so that the runtime answers
/// it as rejected. The test needs no second agent type for that.
const CALLER: Subject = Subject {
    variable: CALLER_VARIABLE,
    command: |name, agent, _| {
        let round = CallerCmd::Round {
            n: 0,
            to: format!("{name}/{agent}"),
            timeout_ms: Duration::from_secs(60 * 60).as_millis() as u64,
        };
        (
            serde_json::to_value(round).expect("encode a round"),
            say_text(0),
        )
    },
    // The end of the ask.
    outputs: 1,
    unknown: Kind::MessageSent,
};

#[tokio::test(flavor = "multi_thread")]
async fn previous_node_refuses_message_records() {
    let _one = ONE_AT_A_TIME.lock().await;
    // No snapshot and no watermark: the previous node replays the journal
    // and meets the first message record.
    let run = previous_node_refuses(
        "messages-prev-records",
        CALLER,
        NO_SNAPSHOTS,
        |snaps| snaps.snapshots.is_empty() && snaps.watermark.is_none(),
        "unsupported journal record: unknown kind 26",
    )
    .await;
    // Each command, before the refusal and after it, had its output once.
    let by_agent = outputs_of::<Called>(run.storage.as_ref(), &run.name, run.partitions).await;
    assert_eq!(by_agent.len(), run.sent.len(), "agents with outputs");
    for (agent, sent) in &run.sent {
        let asks: Vec<(End, String)> = by_agent[agent]
            .iter()
            .map(|out| (out.end, out.ask.clone()))
            .collect();
        let expected: Vec<(End, String)> = (1..=sent.len())
            .map(|n| (End::Rejected, format!("{agent}:w{n}")))
            .collect();
        assert_eq!(asks, expected, "{agent}: outputs");
    }
}
