//! Helpers of the node tests of timers and human waits (`waits.rs`): the
//! [`Sleeper`] agent, its nodes on a shared [`ManualClock`] with batching
//! off ([`Setup`], [`start`]), the output and journal readers.
//!
//! Included by path from `waits.rs` only, so that every item here is used
//! and the other test crates do not build it.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::SemaphorePermit;
use tokio::time::timeout;
use truso_core::{Agent, AgentCell, Ctx, Decision, Envelope, Input, WaitId};
use truso_runtime::{AgentOptions, Passivation, SnapshotPolicy};
use truso_storage::{Storage, headers};
use truso_testkit::{CommandClient, JournalChecker, ManualClock};

use crate::node::{
    EVERY_RECORD, NO_BATCH, QUIET, Running, T, cell_in, fixture, fold, journal_of,
    journal_of_until, recovered_n, run, slot, snapshot_of,
};
use crate::support::{Log, Recovery};

/// Partition count of the agent type in these tests.
pub const PARTITIONS: i32 = 2;
/// The agent every test talks to.
pub const AGENT: &str = "sleeper";
/// One day.
pub const DAY: Duration = Duration::from_secs(24 * 60 * 60);

// ---- The agent -------------------------------------------------------------

/// A command of [`Sleeper`].
#[derive(Serialize, Deserialize)]
pub enum Cmd {
    /// Asks a human `question`, with a timeout if `timeout_ms` is given.
    Ask {
        /// The wait's request.
        question: String,
        /// The wait's timeout, in milliseconds.
        timeout_ms: Option<u64>,
    },
    /// Schedules (or reschedules) the timer `id`, due in `after_ms`.
    Timer {
        /// The timer's id.
        id: String,
        /// Its delay, in milliseconds.
        after_ms: u64,
    },
    /// Cancels the timer `id`.
    Cancel {
        /// The timer's id.
        id: String,
    },
}

/// How many firings, answers and timeouts [`Sleeper`] accepted.
#[derive(Serialize, Deserialize, Default, Clone, Copy, Debug, PartialEq)]
pub struct Counts {
    /// Timers fired.
    pub fired: u32,
    /// Replies accepted.
    pub answered: u32,
    /// Waits timed out.
    pub timed_out: u32,
}

/// What [`Sleeper`] records: one of the inputs it counts.
#[derive(Serialize, Deserialize, Clone, Copy)]
pub enum Ev {
    /// A timer fired.
    Fired,
    /// A reply was accepted.
    Answered,
    /// A wait timed out.
    TimedOut,
}

/// What [`Sleeper`] emits for each firing, accepted reply and timeout.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Note {
    /// `"fired"`, `"answered"` or `"timed_out"`.
    pub what: String,
    /// The timer id or the wait id.
    pub id: String,
    /// The due time of a firing or a timeout, in milliseconds.
    pub due: Option<i64>,
    /// The reply, for an answer.
    pub reply: Option<Value>,
    /// The counts once this input is recorded.
    pub counts: Counts,
}

/// Test agent: `Ask` opens a wait, `Timer` schedules a timer, `Cancel`
/// cancels one. Each timer firing, accepted reply and timeout is counted
/// and emitted as a [`Note`]. A reply that is a string starting with
/// `"refuse"` is rejected, which leaves the wait open.
pub struct Sleeper;

impl Sleeper {
    /// Records `ev` and emits its [`Note`].
    fn note(
        state: &Counts,
        ctx: &mut Ctx,
        ev: Ev,
        id: String,
        due: Option<i64>,
        reply: Option<Value>,
    ) -> Decision<Ev> {
        let mut counts = *state;
        Sleeper::apply(&mut counts, &ev);
        let what = match ev {
            Ev::Fired => "fired",
            Ev::Answered => "answered",
            Ev::TimedOut => "timed_out",
        };
        ctx.emit(&Note {
            what: what.into(),
            id,
            due,
            reply,
            counts,
        });
        Decision::Accept(vec![ev])
    }
}

impl Agent for Sleeper {
    const TYPE: &'static str = "sleeper";
    type State = Counts;
    type Command = Cmd;
    type Event = Ev;

    fn handle(state: &Counts, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Ev> {
        match input {
            Input::Command(Cmd::Ask {
                question,
                timeout_ms,
            }) => {
                ctx.await_human(&question, timeout_ms.map(Duration::from_millis));
                Decision::Accept(vec![])
            }
            Input::Command(Cmd::Timer { id, after_ms }) => {
                ctx.schedule(&id, Duration::from_millis(after_ms));
                Decision::Accept(vec![])
            }
            Input::Command(Cmd::Cancel { id }) => {
                ctx.cancel(&id);
                Decision::Accept(vec![])
            }
            Input::TimerFired(fired) => {
                let due = Some(fired.due.as_millis());
                Sleeper::note(state, ctx, Ev::Fired, fired.id, due, None)
            }
            Input::HumanInput(input) => {
                if input
                    .reply
                    .as_str()
                    .is_some_and(|r| r.starts_with("refuse"))
                {
                    return Decision::Reject("refused".into());
                }
                let reply = Some(input.reply);
                Sleeper::note(state, ctx, Ev::Answered, input.wait.0, None, reply)
            }
            Input::WaitTimedOut(out) => {
                let due = Some(out.due.as_millis());
                Sleeper::note(state, ctx, Ev::TimedOut, out.wait.0, due, None)
            }
            _ => Decision::Reject("unexpected input".into()),
        }
    }

    fn apply(state: &mut Counts, event: &Ev) {
        match event {
            Ev::Fired => state.fired += 1,
            Ev::Answered => state.answered += 1,
            Ev::TimedOut => state.timed_out += 1,
        }
    }
}

// ---- Nodes -----------------------------------------------------------------

/// How a test node runs [`Sleeper`].
#[derive(Clone, Copy, Default)]
pub struct Setup {
    /// Whether the agent type is encrypted.
    pub encrypted: bool,
    /// The snapshot policy, if any.
    pub snapshots: Option<SnapshotPolicy>,
    /// When agents leave memory.
    pub passivation: Passivation,
}

impl Setup {
    /// No encryption, no snapshots, the default passivation.
    pub fn plain() -> Setup {
        Setup::default()
    }

    /// The agent type is encrypted.
    pub fn encrypted(mut self) -> Setup {
        self.encrypted = true;
        self
    }

    /// No encryption; every unit of work snapshots the agents it touches,
    /// for [`node_cell`]. A node reads snapshots only when it recovers a
    /// partition without a local store: one that must replay the journal
    /// runs with this only if the nodes before it ran without.
    pub fn snapshotting() -> Setup {
        Setup {
            snapshots: Some(EVERY_RECORD),
            ..Setup::default()
        }
    }

    /// Agents leave memory by `policy`.
    pub fn passivation(mut self, policy: Passivation) -> Setup {
        self.passivation = policy;
        self
    }
}

/// Starts node `label` running [`Sleeper`] as agent type `name` on `clock`,
/// batching off, its state stores in `dir`, with its own storage clients.
pub fn start(name: &str, label: &str, dir: &Path, setup: &Setup, clock: &ManualClock) -> Running {
    let opts = AgentOptions::new(PARTITIONS)
        .encrypted(setup.encrypted)
        .snapshots(setup.snapshots)
        .passivation(setup.passivation)
        .batch(NO_BATCH);
    run::<Sleeper>(name, label, dir, opts, clock, &[])
}

/// Waits until node `label` has recovered every partition; returns the
/// recoveries.
pub async fn recovered(name: &str, label: &str) -> Vec<Recovery> {
    recovered_n(name, label, PARTITIONS as usize).await
}

/// The partitions node `label` recovered so far, in order.
pub fn recovered_partitions(name: &str, label: &str) -> Vec<i32> {
    Log::global()
        .lines(name, label, "partition recovered")
        .iter()
        .map(|l| l["partition"].parse().expect("a partition number"))
        .collect()
}

/// Sets up a new agent type once a slot is free; returns a storage instance
/// for readers, its name, a client, and the slot, to hold while the test
/// runs.
pub async fn setup(
    prefix: &str,
) -> (
    Arc<dyn Storage>,
    String,
    CommandClient,
    SemaphorePermit<'static>,
) {
    Log::global();
    let slot = slot().await;
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client, slot)
}

// ---- Commands and outputs --------------------------------------------------

/// Sends [`AGENT`] an `Ask` of `question`.
pub async fn ask(client: &CommandClient, question: &str, timeout: Option<Duration>) {
    let cmd = Cmd::Ask {
        question: question.into(),
        timeout_ms: timeout.map(|t| t.as_millis() as u64),
    };
    client.send_json(AGENT, &cmd).await;
}

/// Sends [`AGENT`] a `Timer` of `id`, due in `after`.
pub async fn timer(client: &CommandClient, id: &str, after: Duration) {
    let cmd = Cmd::Timer {
        id: id.into(),
        after_ms: after.as_millis() as u64,
    };
    client.send_json(AGENT, &cmd).await;
}

/// Sends [`AGENT`] a `Cancel` of `id`.
pub async fn cancel(client: &CommandClient, id: &str) {
    client
        .send_json(AGENT, &Cmd::Cancel { id: id.into() })
        .await;
}

/// Sends [`AGENT`] a firing of timer `id` due at `due_ms`, as a node's
/// wheel does: an empty command with the firing's headers.
pub async fn send_firing(storage: &Arc<dyn Storage>, name: &str, id: &str, due_ms: i64) {
    let firing = (headers::KIND_TIMER_FIRED, headers::TIMER_ID, id);
    send(storage, name, firing, due_ms).await;
}

/// Sends [`AGENT`] a timeout of wait `wait` due at `due_ms`, as a node's
/// wheel does.
pub async fn send_wait_timeout(storage: &Arc<dyn Storage>, name: &str, wait: &WaitId, due_ms: i64) {
    let firing = (
        headers::KIND_WAIT_TIMED_OUT,
        headers::WAIT_ID,
        wait.0.as_str(),
    );
    send(storage, name, firing, due_ms).await;
}

/// Sends [`AGENT`] an empty command of kind `kind` with `(id_header, id)`
/// and the due time `due_ms`.
async fn send(
    storage: &Arc<dyn Storage>,
    name: &str,
    (kind, id_header, id): (&str, &str, &str),
    due_ms: i64,
) {
    let due = due_ms.to_string();
    let firing = [
        (headers::KIND, kind),
        (id_header, id),
        (headers::DUE, due.as_str()),
    ];
    let sink = storage.command_sink(name).unwrap();
    sink.send(AGENT, &[], &firing).await.unwrap();
}

/// The outputs emitted so far, in seq order, waiting up to `wait` for `n`;
/// may return fewer.
pub async fn outputs(client: &CommandClient, n: usize, wait: Duration) -> Vec<Value> {
    let mut outs = client.outputs::<Value>(n, wait).await;
    outs.sort_by_key(|(_, seq, _)| *seq);
    outs.into_iter().map(|(_, _, v)| v).collect()
}

/// Asserts that exactly `n` outputs are emitted: `n` arrive, and no other
/// within [`QUIET`]; returns them in seq order.
pub async fn exactly(client: &CommandClient, n: usize) -> Vec<Value> {
    let got = outputs(client, n, T).await;
    assert_eq!(got.len(), n, "outputs: {got:?}");
    let more = outputs(client, n + 1, QUIET).await;
    assert_eq!(more.len(), n, "an output too many: {more:?}");
    got
}

/// The [`Note`]s among `outputs`, in order; the others are wait requests.
pub fn notes(outputs: &[Value]) -> Vec<Note> {
    outputs
        .iter()
        .filter(|o| o.get("what").is_some())
        .map(|o| serde_json::from_value(o.clone()).expect("a note"))
        .collect()
}

/// A [`Note`].
pub fn note(what: &str, id: &str, due: Option<i64>, reply: Option<Value>, counts: Counts) -> Note {
    Note {
        what: what.into(),
        id: id.into(),
        due,
        reply,
        counts,
    }
}

// ---- Storage readers -------------------------------------------------------

/// Every journal record of [`AGENT`], in seq order.
pub async fn agent_journal(storage: &Arc<dyn Storage>, name: &str) -> Vec<Envelope> {
    journal_of(storage, name, PARTITIONS, AGENT).await
}

/// Waits until the journal of [`AGENT`] satisfies `done`; returns it then.
pub async fn journal_until(
    storage: &Arc<dyn Storage>,
    name: &str,
    done: impl Fn(&[Envelope]) -> bool,
) -> Vec<Envelope> {
    journal_of_until(storage, name, PARTITIONS, AGENT, done).await
}

/// The node's own cell of [`AGENT`] after the last input of a node run with
/// [`Setup::snapshotting`]: its committed snapshot, opened as recovery
/// opens it.
pub async fn node_cell(storage: &Arc<dyn Storage>, name: &str) -> AgentCell<Sleeper> {
    cell_in(AGENT, snapshot_of(storage, name, PARTITIONS, AGENT).await)
}

/// Asserts that the node's cell ([`node_cell`]) is the fold of the whole
/// journal `records`: state, timers, waits, wait counter and all else a
/// cell holds. The snapshot must reach the journal's end, so no record is
/// folded onto it that could hide a difference. Returns the cell.
pub async fn assert_cell_is_the_fold(
    storage: &Arc<dyn Storage>,
    name: &str,
    records: &[Envelope],
) -> AgentCell<Sleeper> {
    let cell = node_cell(storage, name).await;
    let end = records.last().expect("a journal record").seq + 1;
    assert_eq!(cell.next_seq, end, "the snapshot is not at the journal end");
    assert_eq!(cell, fold(records), "the node's cell is not the fold");
    cell
}

/// Asserts that the journal `records` folds to the counts of `last`, the
/// last [`Note`] emitted, with no timer held and no wait open.
///
/// This does not look at the node's cell: `last` holds what `handle`
/// counted before its step was applied, and the timers and waits are the
/// fold's own. [`assert_cell_is_the_fold`] compares the two.
pub fn assert_fold(records: &[Envelope], last: &Note) {
    let cell = fold::<Sleeper>(records);
    assert_eq!(cell.state, last.counts, "the fold has other counts");
    assert!(cell.timers.is_empty(), "the fold holds a timer");
    assert!(cell.waits.is_empty(), "the fold holds an open wait");
}

/// Asserts that the journal checker finds the history of `name` clean.
pub async fn assert_checked(storage: &Arc<dyn Storage>, name: &str) {
    let check = JournalChecker::check(storage.as_ref(), name, PARTITIONS);
    let report = timeout(T, check)
        .await
        .expect("the check did not end")
        .unwrap();
    report.assert_clean();
}

/// The dead letters of `name`, by reason, once `n` are there; returns them.
pub async fn dead_letters(
    storage: &Arc<dyn Storage>,
    name: &str,
    n: usize,
) -> BTreeMap<String, usize> {
    timeout(T, async {
        loop {
            let dead = storage.reader().read_dead(name).await.unwrap();
            if dead.len() >= n {
                let mut by_reason = BTreeMap::new();
                for d in dead {
                    *by_reason.entry(format!("{:?}", d.reason)).or_default() += 1;
                }
                return by_reason;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the dead letters did not arrive")
}
