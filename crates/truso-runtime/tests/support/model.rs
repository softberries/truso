//! The [`Model`] agent, which uses every feature that names an agent later
//! (timers, human waits, asks, tool calls), its tool ([`Echo`]), and the
//! driver of the model test: the same pseudo-random operations ([`drive`])
//! on a run that evicts agents and on one that does not, and what each run
//! leaves behind ([`Trace`]), to be compared.
//!
//! Included by path from `messages.rs` only.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use metrics_util::debugging::Snapshotter;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::timeout;
use truso_core::{
    Agent, AgentRef, Ctx, Decision, Envelope, Input, Kind, Peer, ReplyOutcome, ToolOutcome, WaitId,
};
use truso_effects::{Semantics, Tool, ToolCall, ToolError};
use truso_runtime::{Clock, Passivation};
use truso_storage::{DeadReason, OutputSource, partition_for};
use truso_testkit::JournalChecker;

use crate::message::{Party, Setup, World};
use crate::node::{QUIET, Running, T, activated, has, passivated, resident, state_dir, stop};

// ---- The agent -------------------------------------------------------------

/// The [`Model`] agent that never answers an ask; every other one does, at
/// once.
pub const SILENT: &str = "silent";
/// The agent the driver asks for an answer.
const ANSWERER: &str = "answerer";
/// Name of the tool [`ModelCmd::Tool`] calls.
const ECHO: &str = "echo";
const HOUR: Duration = Duration::from_secs(60 * 60);

/// A command of [`Model`].
#[derive(Serialize, Deserialize)]
pub enum ModelCmd {
    /// Adds `n` to the sum. Also the message of every ask.
    Add {
        /// How much.
        n: u32,
    },
    /// Schedules (or reschedules) the timer `id`, due in `after_h` hours.
    Timer {
        /// The timer's id.
        id: String,
        /// Its delay, in hours.
        after_h: u32,
    },
    /// Cancels the timer `id`, held or not.
    Cancel {
        /// The timer's id.
        id: String,
    },
    /// Waits for a human, `timeout_h` hours at most if given.
    Wait {
        /// The wait's timeout, in hours.
        timeout_h: Option<u32>,
    },
    /// Asks another agent, `timeout_h` hours at most.
    Ask {
        /// The agent asked.
        to: AgentRef,
        /// The ask's timeout, in hours.
        timeout_h: u32,
    },
    /// Calls the tool [`ECHO`] with `n`.
    Tool {
        /// The argument.
        n: u32,
    },
}

/// What a [`Model`] holds.
#[derive(Serialize, Deserialize, Default, Clone, PartialEq)]
pub struct ModelState {
    /// Inputs handled.
    count: u32,
    /// Sum of the numbers they held.
    sum: u64,
}

/// What [`Model`] records for each input: the number it held.
#[derive(Serialize, Deserialize)]
pub struct Took {
    n: u32,
}

/// What [`Model`] emits for each input it handles; for [`ModelCmd::Wait`] it
/// is the request of the wait's own output.
#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct Did {
    /// The input's kind.
    pub kind: String,
    /// The inputs the agent handled, this one included.
    pub count: u32,
}

/// Test agent: every input is recorded, and emits exactly one output.
pub struct Model;

impl Agent for Model {
    const TYPE: &'static str = "model";
    type State = ModelState;
    type Command = ModelCmd;
    type Event = Took;

    fn handle(state: &ModelState, input: Input<ModelCmd>, ctx: &mut Ctx) -> Decision<Took> {
        let count = state.count + 1;
        let (kind, n) = match input {
            Input::Command(ModelCmd::Add { n }) => ("add", n),
            Input::Command(ModelCmd::Timer { id, after_h }) => {
                ctx.schedule(&id, after_h * HOUR);
                ("timer", 0)
            }
            Input::Command(ModelCmd::Cancel { id }) => {
                ctx.cancel(&id);
                ("cancel", 0)
            }
            Input::Command(ModelCmd::Wait { timeout_h }) => {
                let kind = "wait".to_owned();
                ctx.await_human(&Did { kind, count }, timeout_h.map(|h| h * HOUR));
                return Decision::Accept(vec![Took { n: 0 }]);
            }
            Input::Command(ModelCmd::Ask { to, timeout_h }) => {
                let question = ModelCmd::Add { n: count };
                ctx.ask(&to.agent_type, &to.id, &question, timeout_h * HOUR);
                ("ask", 0)
            }
            Input::Command(ModelCmd::Tool { n }) => {
                ctx.call_tool(ECHO, &serde_json::json!({ "n": n }));
                ("tool", 0)
            }
            Input::Message(message) => {
                let ModelCmd::Add { n } = message.body else {
                    return Decision::Reject("not a question".into());
                };
                if let Some(to) = &message.reply_to
                    && ctx.agent_id().as_str() != SILENT
                {
                    ctx.reply(to, &count);
                }
                ("asked", n)
            }
            Input::TimerFired(_) => ("fired", 0),
            Input::HumanInput(input) => ("human", number(&input.reply)),
            Input::WaitTimedOut(_) => ("wait timed out", 0),
            Input::Reply(reply) => match reply.outcome {
                ReplyOutcome::Answered(value) => ("answered", number(&value)),
                ReplyOutcome::Rejected => ("refused", 0),
            },
            Input::AskTimedOut(_) => ("ask timed out", 0),
            Input::ToolResult(result) => match result.outcome {
                ToolOutcome::Ok(value) => ("result", number(&value["n"])),
                _ => ("no result", 0),
            },
            _ => return Decision::Reject("unexpected input".into()),
        };
        let kind = kind.to_owned();
        ctx.emit(&Did { kind, count });
        Decision::Accept(vec![Took { n }])
    }

    fn apply(state: &mut ModelState, event: &Took) {
        state.count += 1;
        state.sum += u64::from(event.n);
    }
}

/// The number `value` is, 0 if it is none.
fn number(value: &Value) -> u32 {
    value
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .unwrap_or(0)
}

/// The tool [`ECHO`]: returns its arguments once its gate is open. It is
/// idempotent, so a new owner of a pending call runs it again.
pub struct Echo {
    gate: watch::Sender<bool>,
    calls: AtomicU32,
}

impl Echo {
    /// The tool, its gate open or closed.
    pub fn new(open: bool) -> Arc<Echo> {
        Arc::new(Echo {
            gate: watch::Sender::new(open),
            calls: AtomicU32::new(0),
        })
    }

    /// Opens the gate: the calls waiting at it return.
    pub fn open(&self) {
        self.gate.send_replace(true);
    }

    /// Waits until the tool was called `n` times.
    pub async fn called(&self, n: u32) {
        let reached = timeout(T, async {
            while self.calls.load(Ordering::SeqCst) < n {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        reached.await.expect("the tool was not called");
        assert_eq!(self.calls.load(Ordering::SeqCst), n, "calls of the tool");
    }
}

impl Tool for Echo {
    fn name(&self) -> &str {
        ECHO
    }

    fn semantics(&self) -> Semantics {
        Semantics::Idempotent
    }

    fn schema(&self) -> Value {
        serde_json::json!({"type": "object", "properties": {"n": {"type": "integer"}}})
    }

    /// In real time: longer than any test keeps the gate closed.
    fn timeout(&self) -> Duration {
        HOUR
    }

    fn call<'a>(
        &'a self,
        call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = Result<Value, ToolError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut gate = self.gate.subscribe();
        Box::pin(async move {
            let open = gate.wait_for(|open| *open).await;
            open.expect("the tool holds the gate");
            Ok(call.args.clone())
        })
    }
}

// ---- The operations --------------------------------------------------------

/// Partition count of the agent type in each run.
const PARTITIONS: i32 = 2;
/// Operations of a run.
const OPERATIONS: usize = 200;
/// The agents that get the commands.
const AGENTS: [&str; 6] = ["m-0", "m-1", "m-2", "m-3", "m-4", "m-5"];
/// Most agents erased in a run.
const MAX_ERASED: usize = 2;
/// The operations after which an evicting run restarts its node on the same
/// state directory.
const RESTART_AFTER: [usize; 3] = [50, 100, 150];

/// SplitMix64: the operations depend on the seed alone.
struct Rng(u64);

impl Rng {
    /// A number below `n`; the bias is of no matter here.
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }

    fn pick<T: Clone>(&mut self, of: &[T]) -> T {
        of[self.below(of.len())].clone()
    }
}

/// What an operation makes the nodes do.
#[derive(Default)]
struct Expected {
    /// Outputs, of any agent.
    outputs: usize,
    /// Dead letters.
    dead: usize,
}

/// What one agent holds, as the driver knows it. Due times are in whole
/// hours after the start of the run's clock.
#[derive(Default)]
struct Held {
    timers: BTreeMap<String, u32>,
    /// The open human waits, by number.
    waits: BTreeMap<u64, Option<u32>>,
    /// The due times of the open asks: those of [`SILENT`].
    asks: Vec<u32>,
    /// Waits and asks opened so far.
    opened: u64,
}

impl Held {
    /// Drops what is due by `hour`; returns how much that was.
    fn expire(&mut self, hour: u32) -> usize {
        let count = |held: &Held| held.timers.len() + held.waits.len() + held.asks.len();
        let before = count(self);
        self.timers.retain(|_, due| *due > hour);
        self.waits.retain(|_, due| due.is_none_or(|due| due > hour));
        self.asks.retain(|due| *due > hour);
        before - count(self)
    }
}

/// The run as the driver knows it: what is open, and how far its clock is.
struct Driver<'a> {
    world: &'a World,
    party: &'a Party<Model>,
    rng: Rng,
    held: BTreeMap<&'static str, Held>,
    /// Journals of the erased agents as they were before the erase, opened
    /// with the key that is gone now.
    erased: BTreeMap<&'static str, Vec<Envelope>>,
    /// Times the clock was moved: 30 minutes, then an hour each.
    advances: u32,
    /// The kinds of operation made.
    made: BTreeSet<&'static str>,
}

impl Driver<'_> {
    /// Whole hours the clock has moved; what is due by then has fired. The
    /// clock is half an hour past it, so the real time a run takes, which
    /// the due times include, decides nothing.
    fn hour(&self) -> u32 {
        self.advances.saturating_sub(1)
    }

    /// Makes the next operation; returns what must follow it.
    async fn operate(&mut self) -> Expected {
        let id = self.rng.pick(&AGENTS);
        // Most operations are commands, so that agents take turns in memory.
        let kind = match self.rng.below(100) {
            0..12 => "add",
            12..32 => "timer",
            32..40 => "cancel",
            40..52 => "wait",
            52..60 => "ask answerer",
            60..66 => "ask silent",
            66..75 => "tool",
            75..85 => "reply",
            85..88 => "erase",
            _ => "advance",
        };
        // One with nothing to act on is an `Add`.
        let open: Vec<(&'static str, u64)> = self
            .held
            .iter()
            .flat_map(|(id, held)| held.waits.keys().map(|n| (*id, *n)))
            .collect();
        let kind = match kind {
            "reply" if open.is_empty() => "add",
            "erase" if self.erased.len() == MAX_ERASED || self.erased.contains_key(id) => "add",
            kind => kind,
        };
        self.made.insert(kind);
        match kind {
            "reply" => {
                let (id, n) = self.rng.pick(&open);
                let wait = WaitId(format!("{id}:w{n}"));
                let reply = self.rng.below(100).to_string();
                let sent = self.party.client.reply(id, &wait, reply.as_bytes()).await;
                sent.unwrap();
                self.held.get_mut(id).unwrap().waits.remove(&n);
                return Expected {
                    outputs: 1,
                    dead: 0,
                };
            }
            "erase" => {
                self.erase(id).await;
                return Expected::default();
            }
            "advance" => {
                let by = if self.advances == 0 { HOUR / 2 } else { HOUR };
                self.world.clock.advance(by);
                self.advances += 1;
                let hour = self.hour();
                let due = self.held.values_mut().map(|held| held.expire(hour)).sum();
                return Expected {
                    outputs: due,
                    dead: 0,
                };
            }
            _ => {}
        }
        let (command, outputs) = self.command(id, kind);
        self.party.client.send_json(id, &command).await;
        if self.erased.contains_key(id) {
            return Expected {
                outputs: 0,
                dead: 1,
            };
        }
        Expected { outputs, dead: 0 }
    }

    /// The command `kind` for `id`, noted as held unless the agent is
    /// erased, and the outputs it gives.
    fn command(&mut self, id: &'static str, kind: &str) -> (ModelCmd, usize) {
        let hour = self.hour();
        // A delay counts from the real time, which is the start of the
        // clock: hours after it, not after what the clock shows.
        let later = hour + 1 + self.rng.below(4) as u32;
        let timer = format!("t{}", self.rng.below(3));
        let n = self.rng.below(1_000) as u32;
        // Overdue as soon as it is set; before the first advance the clock
        // is not past the start for certain.
        let overdue = self.advances > 0 && self.rng.below(5) == 0;
        let forever = self.rng.below(2) == 0;
        let mut unused = Held::default();
        let held = if self.erased.contains_key(id) {
            &mut unused
        } else {
            self.held.entry(id).or_default()
        };
        match kind {
            "timer" => {
                let after_h = if overdue { hour } else { later };
                held.timers.insert(timer.clone(), after_h);
                let command = ModelCmd::Timer { id: timer, after_h };
                (command, 1 + held.expire(hour))
            }
            "cancel" => {
                held.timers.remove(&timer);
                (ModelCmd::Cancel { id: timer }, 1)
            }
            "wait" => {
                let timeout_h = (!forever).then_some(later);
                held.opened += 1;
                held.waits.insert(held.opened, timeout_h);
                (ModelCmd::Wait { timeout_h }, 1)
            }
            "ask answerer" => {
                held.opened += 1;
                let to = self.party.agent(ANSWERER);
                let timeout_h = later;
                // The ask, the question and the answer.
                (ModelCmd::Ask { to, timeout_h }, 3)
            }
            "ask silent" => {
                held.opened += 1;
                held.asks.push(later);
                let to = self.party.agent(SILENT);
                let timeout_h = later;
                (ModelCmd::Ask { to, timeout_h }, 2)
            }
            "tool" => (ModelCmd::Tool { n }, 2),
            _ => (ModelCmd::Add { n }, 1),
        }
    }

    /// Erases `id` and waits until it is; keeps its journal as it was, whose
    /// records nobody can open afterwards.
    async fn erase(&mut self, id: &'static str) {
        let before = opened(self.world, self.party, id).await;
        self.party.client.erase(id).await.unwrap();
        self.party.journal_until(id, has(Kind::Erased, 1)).await;
        self.held.remove(id);
        self.erased.insert(id, before);
    }
}

/// The journal of `id`, its records opened with its key.
async fn opened(world: &World, party: &Party<Model>, id: &str) -> Vec<Envelope> {
    let mut records = party.journal(id).await;
    let p = partition_for(id, PARTITIONS);
    let keys = world.storage.keys().load(&party.name, p).await.unwrap();
    let sealed = JournalChecker::decrypt(&keys, &mut records);
    assert!(sealed.is_empty(), "records of {id} do not open");
    records
}

// ---- A run and its trace ---------------------------------------------------

/// A journal record without what differs between two runs of the same
/// operations: broker timestamps, commands' positions, the type's name.
#[derive(PartialEq)]
pub struct Record {
    seq: u64,
    kind: Kind,
    reason: Option<String>,
    peer: Option<Peer>,
    payload: Value,
}

/// What a run leaves behind.
#[derive(Default, PartialEq)]
pub struct Trace {
    /// The journal of each agent, in order.
    pub journals: BTreeMap<String, Vec<Record>>,
    /// The outputs of each agent, in order.
    pub outputs: BTreeMap<String, Vec<(u64, Value)>>,
    /// The agent and reason of each dead letter, by agent.
    pub dead: Vec<(String, String)>,
}

/// What a run did to its agents in memory.
pub struct Memory {
    /// Agents evicted by `max_resident`.
    pub passivated: u64,
    /// Agents read back from the store.
    pub activated: u64,
}

/// Replaces in `value`, the payload of a record of agent type `name`, that
/// name, and every `due` by its whole hours after `start_ms`. A due time is
/// a few seconds or minutes past the whole hour, the real time the run took
/// so far; if the broker's clock is behind this one, it is just before it.
/// So it is rounded, not cut.
fn normalise(value: &mut Value, name: &str, start_ms: i64) {
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                match value.as_i64() {
                    Some(due) if key == "due" => {
                        let hour = HOUR.as_millis() as i64;
                        *value = (due - start_ms + hour / 2).div_euclid(hour).into();
                    }
                    _ => normalise(value, name, start_ms),
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                normalise(item, name, start_ms);
            }
        }
        Value::String(text) if text == name => *text = Model::TYPE.to_owned(),
        _ => {}
    }
}

/// The [`Record`] of `env`.
fn record(env: Envelope, name: &str, start_ms: i64) -> Record {
    // The payload of a firing and of an erase is empty.
    let mut payload = if env.payload.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&env.payload).expect("a plaintext JSON payload")
    };
    normalise(&mut payload, name, start_ms);
    let kind = env.kind();
    let peer = env.peer.map(|mut peer| {
        assert_eq!(peer.agent_type, name, "a peer of another type");
        peer.agent_type = Model::TYPE.to_owned();
        peer
    });
    Record {
        seq: env.seq,
        kind,
        reason: env.reason,
        peer,
        payload,
    }
}

/// Makes the [`OPERATIONS`] of `seed` on a new agent type running [`Model`],
/// which evicts by `passivation`, and returns what they left behind. After
/// each one it waits for all that must follow, so every agent gets its
/// inputs in the same order in every run. If the policy evicts, the node is
/// restarted on its state directory after each of [`RESTART_AFTER`].
///
/// The type is encrypted, as an erase needs a key. Ends with
/// [`Party::assert_sound`].
pub async fn drive(
    seed: u64,
    passivation: Passivation,
    snapshotter: &Snapshotter,
) -> (Trace, Memory) {
    let world = World::new().await;
    let party: Party<Model> = world.party("model", PARTITIONS).await;
    let evicts = passivation != Passivation::off();
    let run = format!("seed {seed}, evicting: {evicts}");
    let start_ms = world.clock.now().as_millis();
    let dir = state_dir();
    let start = |label: &str| start(&party, label, dir.path(), passivation);
    let mut node = start("n-0");
    let mut outputs = world.storage.outputs(&party.name).await.unwrap();
    let mut trace = Trace::default();
    let mut dead = 0;
    let mut driver = Driver {
        world: &world,
        party: &party,
        rng: Rng(seed),
        held: BTreeMap::new(),
        erased: BTreeMap::new(),
        advances: 0,
        made: BTreeSet::new(),
    };
    for n in 1..=OPERATIONS {
        let expected = driver.operate().await;
        collect(outputs.as_mut(), expected.outputs, &mut trace, &run, n).await;
        dead += expected.dead;
        if expected.dead > 0 {
            party.dead_until(dead).await;
        }
        if evicts {
            settle(snapshotter, &party.name).await;
            if RESTART_AFTER.contains(&n) {
                stop(node).await;
                let label = format!("n-{n}");
                node = start(&label);
                for r in party.recovered(&label).await {
                    let kept = r.replayed == 0 && r.from_snapshots == 0 && !r.wiped;
                    assert!(kept, "{run}, after operation {n}: {r:?}");
                }
            }
        }
    }
    let more = timeout(QUIET, outputs.next()).await;
    assert!(more.is_err(), "{run}: an output too many");
    assert_eq!(driver.made.len(), 10, "{run}: an operation was left out");
    let memory = Memory {
        passivated: passivated(snapshotter, &party.name, "count"),
        activated: activated(snapshotter, &party.name),
    };
    stop(node).await;

    let mut erased = driver.erased;
    for id in AGENTS.into_iter().chain([ANSWERER, SILENT]) {
        let records = match erased.remove(id) {
            Some(mut records) => {
                let after = party.journal(id).await;
                let new = after.into_iter().skip(records.len());
                records.extend(new);
                records
            }
            None => opened(&world, &party, id).await,
        };
        let records = records
            .into_iter()
            .map(|e| record(e, &party.name, start_ms));
        trace.journals.insert(id.to_owned(), records.collect());
    }
    for letter in party.dead().await {
        let agent = String::from_utf8(letter.key.expect("a key")).unwrap();
        assert_eq!(letter.reason, DeadReason::Erased);
        trace.dead.push((agent, format!("{:?}", letter.reason)));
    }
    trace.dead.sort();
    assert_eq!(trace.dead.len(), dead, "{run}: dead letters");
    party.assert_sound().await;
    (trace, memory)
}

/// Starts node `label` of `party` for [`drive`].
fn start(party: &Party<Model>, label: &str, dir: &Path, passivation: Passivation) -> Running {
    let setup = Setup::snapshotting().encrypted().passivation(passivation);
    party.start_with(label, dir, setup, vec![Echo::new(true)])
}

/// Reads the `count` outputs of operation `n` into `trace`.
async fn collect(
    source: &mut dyn OutputSource,
    count: usize,
    trace: &mut Trace,
    run: &str,
    n: usize,
) {
    for i in 0..count {
        let next = timeout(T, source.next()).await;
        let output =
            next.unwrap_or_else(|_| panic!("{run}, operation {n}: {i} outputs instead of {count}"));
        let output = output.unwrap();
        let value = serde_json::from_slice(&output.payload).expect("a JSON output");
        let of = trace.outputs.entry(output.agent_id).or_default();
        of.push((output.seq, value));
    }
}

/// Waits until no more agents of `name` are in memory than one per
/// partition: the limit holds once a unit's store write is done, soon after
/// its outputs are seen.
async fn settle(snapshotter: &Snapshotter, name: &str) {
    let settled = timeout(T, async {
        while resident(snapshotter, name) > PARTITIONS as u64 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    settled.await.expect("more agents than the limit in memory");
}
