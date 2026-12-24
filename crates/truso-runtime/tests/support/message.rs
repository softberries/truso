//! Helpers of the node tests of messages between agents (`messages.rs`):
//! the [`Desk`] agent, which sends and asks, the [`Clerk`] agent, which
//! handles and answers, and an agent type of a test ([`Party`]) with its
//! nodes, client, readers and the check every test ends with.
//!
//! Included by path from `messages.rs` only, so that every item here is
//! used and the other test crates do not build it. Neither the helpers nor
//! the agents' outputs print a message's text: `Debug` shows its length.

use std::collections::BTreeSet;
use std::fmt;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::SemaphorePermit;
use tokio::time::timeout;
use truso_core::{
    Agent, AgentCell, AgentRef, Ctx, Decision, Envelope, Input, Kind, ReplyOutcome, ReplyTo,
};
use truso_crypt::Aad;
use truso_effects::Tool;
use truso_runtime::{AgentOptions, BatchOptions, Passivation, SnapshotPolicy};
use truso_storage::{CommandRecord, DeadRecord, Storage};
use truso_testkit::{CommandClient, DedupeRule, JournalChecker, ManualClock};

use crate::node::{
    EVERY_RECORD, NO_BATCH, QUIET, Running, T, cell_in, fixture, fold, journal_of,
    journal_of_until, recovered_n, run, slot, snapshot_of,
};
use crate::support::{Log, Recovery};

// ---- The agents ------------------------------------------------------------

/// A command of [`Desk`]. Every message it sends is a [`ClerkCmd::Say`].
#[derive(Serialize, Deserialize)]
pub enum DeskCmd {
    /// Sends `text` to an agent.
    Tell {
        /// The target's agent type.
        to_type: String,
        /// The target's id.
        to_id: String,
        /// The text.
        text: String,
    },
    /// Asks an agent `text`.
    Ask {
        /// The target's agent type.
        to_type: String,
        /// The target's id.
        to_id: String,
        /// The text.
        text: String,
        /// The ask's timeout, in milliseconds.
        timeout_ms: u64,
    },
    /// Sends an agent `n` messages, of the texts `0` to `n - 1`.
    Burst {
        /// The target's agent type.
        to_type: String,
        /// The target's id.
        to_id: String,
        /// How many.
        n: u32,
    },
}

/// How many replies, rejections and timeouts [`Desk`] accepted.
#[derive(Serialize, Deserialize, Default, Clone, Copy, Debug, PartialEq)]
pub struct Counts {
    /// Asks answered.
    pub answered: u32,
    /// Asks rejected.
    pub rejected: u32,
    /// Asks timed out.
    pub timed_out: u32,
}

/// What [`Desk`] records: how an ask ended.
#[derive(Serialize, Deserialize, Clone, Copy)]
pub enum DeskEvent {
    /// It was answered.
    Answered,
    /// It was rejected.
    Rejected,
    /// It timed out.
    TimedOut,
}

/// What [`Desk`] emits for each reply, rejection and timeout.
#[derive(Serialize, Deserialize, Clone, PartialEq)]
pub struct Note {
    /// `"answered"`, `"rejected"` or `"timed_out"`.
    pub what: String,
    /// The ask's id.
    pub ask: String,
    /// The agent that replied; none for a timeout.
    pub from: Option<AgentRef>,
    /// The due time of a timeout, in milliseconds.
    pub due: Option<i64>,
    /// The text of an answer.
    pub text: Option<String>,
    /// The counts once this input is recorded.
    pub counts: Counts,
}

/// The text's length only.
impl fmt::Debug for Note {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Note")
            .field("what", &self.what)
            .field("ask", &self.ask)
            .field("from", &self.from)
            .field("due", &self.due)
            .field("text_len", &self.text.as_ref().map(String::len))
            .field("counts", &self.counts)
            .finish()
    }
}

/// The default dedupe window ([`Agent::DEDUPE_WINDOW`]), in seconds.
const DAY_S: u64 = 24 * 60 * 60;

/// Test agent: `Tell`, `Ask` and `Burst` send messages; the end of each ask
/// is counted and emitted as a [`Note`]. Remembers command ids for
/// `WINDOW_S` seconds.
pub struct Desk<const WINDOW_S: u64 = DAY_S>;

impl<const WINDOW_S: u64> Agent for Desk<WINDOW_S> {
    const TYPE: &'static str = "desk";
    const DEDUPE_WINDOW: Duration = Duration::from_secs(WINDOW_S);
    type State = Counts;
    type Command = DeskCmd;
    type Event = DeskEvent;

    fn handle(state: &Counts, input: Input<DeskCmd>, ctx: &mut Ctx) -> Decision<DeskEvent> {
        let (event, ask, from, due, text) = match input {
            Input::Command(DeskCmd::Tell {
                to_type,
                to_id,
                text,
            }) => {
                ctx.send(&to_type, &to_id, &ClerkCmd::Say { text });
                return Decision::Accept(vec![]);
            }
            Input::Command(DeskCmd::Ask {
                to_type,
                to_id,
                text,
                timeout_ms,
            }) => {
                let timeout = Duration::from_millis(timeout_ms);
                ctx.ask(&to_type, &to_id, &ClerkCmd::Say { text }, timeout);
                return Decision::Accept(vec![]);
            }
            Input::Command(DeskCmd::Burst { to_type, to_id, n }) => {
                for i in 0..n {
                    let text = i.to_string();
                    ctx.send(&to_type, &to_id, &ClerkCmd::Say { text });
                }
                return Decision::Accept(vec![]);
            }
            Input::Reply(reply) => match reply.outcome {
                ReplyOutcome::Answered(value) => {
                    let text = value.as_str().map(str::to_owned);
                    let from = Some(reply.from);
                    (DeskEvent::Answered, reply.ask, from, None, text)
                }
                ReplyOutcome::Rejected => {
                    let from = Some(reply.from);
                    (DeskEvent::Rejected, reply.ask, from, None, None)
                }
            },
            Input::AskTimedOut(out) => {
                let due = Some(out.due.as_millis());
                (DeskEvent::TimedOut, out.ask, None, due, None)
            }
            _ => return Decision::Reject("unexpected input".into()),
        };
        let mut counts = *state;
        Self::apply(&mut counts, &event);
        let what = match event {
            DeskEvent::Answered => "answered",
            DeskEvent::Rejected => "rejected",
            DeskEvent::TimedOut => "timed_out",
        };
        ctx.emit(&Note {
            what: what.into(),
            ask: ask.0,
            from,
            due,
            text,
            counts,
        });
        Decision::Accept(vec![event])
    }

    fn apply(state: &mut Counts, event: &DeskEvent) {
        match event {
            DeskEvent::Answered => state.answered += 1,
            DeskEvent::Rejected => state.rejected += 1,
            DeskEvent::TimedOut => state.timed_out += 1,
        }
    }
}

/// A command of [`Clerk`].
#[derive(Serialize, Deserialize)]
pub enum ClerkCmd {
    /// A message of [`Desk`].
    Say {
        /// Its text.
        text: String,
    },
    /// Answers every ask put off, from a client.
    Flush,
}

/// What a [`Clerk`] holds.
#[derive(Serialize, Deserialize, Default, Clone, PartialEq)]
pub struct ClerkState {
    /// Messages handled.
    handled: u32,
    /// The asks put off, with their texts, oldest first.
    later: Vec<(ReplyTo, String)>,
}

/// What [`Clerk`] records.
#[derive(Serialize, Deserialize)]
pub enum ClerkEvent {
    /// A message was handled.
    Handled,
    /// The ask of the message just handled was put off.
    PutOff(ReplyTo, String),
    /// The asks put off were answered.
    Flushed,
}

/// What [`Clerk`] emits for each message handled.
#[derive(Serialize, Deserialize, Clone, PartialEq)]
pub struct Heard {
    /// The sender.
    pub from: AgentRef,
    /// The message's text.
    pub text: String,
}

/// The text's length only.
impl fmt::Debug for Heard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Heard")
            .field("from", &self.from)
            .field("text_len", &self.text.len())
            .finish()
    }
}

/// The answer of [`Clerk`] to an ask of `text`.
pub fn answer_to(text: &str) -> String {
    format!("re: {text}")
}

/// Test agent: handles messages, emitting a [`Heard`] for each. By the
/// first word of its text, a message is rejected (`refuse`, nothing is
/// emitted), or its ask is answered on the next `Flush` (`later`), never
/// (`silent`), or, for any other word, at once.
pub struct Clerk;

impl Agent for Clerk {
    const TYPE: &'static str = "clerk";
    type State = ClerkState;
    type Command = ClerkCmd;
    type Event = ClerkEvent;

    fn handle(state: &ClerkState, input: Input<ClerkCmd>, ctx: &mut Ctx) -> Decision<ClerkEvent> {
        let message = match input {
            Input::Command(ClerkCmd::Flush) => {
                for (to, text) in &state.later {
                    ctx.reply(to, &answer_to(text));
                }
                return Decision::Accept(vec![ClerkEvent::Flushed]);
            }
            Input::Message(message) => message,
            _ => return Decision::Reject("unexpected input".into()),
        };
        let ClerkCmd::Say { text } = message.body else {
            return Decision::Reject("not a message".into());
        };
        let mut events = vec![ClerkEvent::Handled];
        match (text.split(' ').next(), message.reply_to) {
            (Some("refuse"), _) => return Decision::Reject(format!("refused: {text}")),
            (Some("later"), Some(to)) => events.push(ClerkEvent::PutOff(to, text.clone())),
            (Some("silent"), _) | (_, None) => {}
            (_, Some(to)) => ctx.reply(&to, &answer_to(&text)),
        }
        ctx.emit(&Heard {
            from: message.from,
            text,
        });
        Decision::Accept(events)
    }

    fn apply(state: &mut ClerkState, event: &ClerkEvent) {
        match event {
            ClerkEvent::Handled => state.handled += 1,
            ClerkEvent::PutOff(to, text) => state.later.push((to.clone(), text.clone())),
            ClerkEvent::Flushed => state.later.clear(),
        }
    }
}

// ---- Agent types and their nodes -------------------------------------------

/// How the nodes of a [`Party`] run its agent type.
#[derive(Clone, Copy)]
pub struct Setup {
    encrypted: bool,
    snapshots: Option<SnapshotPolicy>,
    batch: BatchOptions,
    passivation: Passivation,
}

impl Setup {
    /// No encryption, no snapshots, batching off, the default passivation.
    pub fn plain() -> Setup {
        Setup {
            encrypted: false,
            snapshots: None,
            batch: NO_BATCH,
            passivation: Passivation::default(),
        }
    }

    /// As [`Setup::plain`], but every unit of work snapshots the agents it
    /// touches, for [`Party::assert_sound`]. A node reads snapshots only
    /// when it recovers a partition without a local store: one that must
    /// replay the journal runs with this only if those before it ran
    /// without.
    pub fn snapshotting() -> Setup {
        Setup {
            snapshots: Some(EVERY_RECORD),
            ..Setup::plain()
        }
    }

    /// The agent type is encrypted.
    pub fn encrypted(mut self) -> Setup {
        self.encrypted = true;
        self
    }

    /// Default batching. A batch's deadline is on the node's clock, so the
    /// test must keep it moving.
    pub fn batched(mut self) -> Setup {
        self.batch = BatchOptions::default();
        self
    }

    /// Agents leave memory by `policy`.
    pub fn passivation(mut self, policy: Passivation) -> Setup {
        self.passivation = policy;
        self
    }
}

/// What the agent types of one test share: the storage and the clock.
pub struct World {
    /// The storage of the clients and readers; each node has its own
    /// instance of the same backend.
    pub storage: Arc<dyn Storage>,
    /// The clock of every node; it starts at the real time.
    pub clock: ManualClock,
    /// Held while the test runs.
    _slot: SemaphorePermit<'static>,
}

impl World {
    /// Waits for a free slot ([`slot`]), then for the backend.
    pub async fn new() -> World {
        Log::global();
        let slot = slot().await;
        World {
            storage: fixture().await.storage(),
            clock: ManualClock::starting_now(),
            _slot: slot,
        }
    }

    /// A name for an agent type, which is not set up.
    pub async fn unused_name(&self, prefix: &str) -> String {
        fixture().await.unique_name(prefix)
    }

    /// Sets up a new agent type running `A`, with `partitions` partitions.
    pub async fn party<A: Agent>(&self, prefix: &str, partitions: i32) -> Party<A> {
        let name = self.unused_name(prefix).await;
        self.party_named(name, partitions).await
    }

    /// As [`World::party`], under `name`.
    pub async fn party_named<A: Agent>(&self, name: String, partitions: i32) -> Party<A> {
        self.storage.ensure(&name, partitions).await.unwrap();
        Party {
            client: CommandClient::new(Arc::clone(&self.storage), &name),
            storage: Arc::clone(&self.storage),
            clock: self.clock.clone(),
            name,
            partitions,
            agent: PhantomData,
        }
    }
}

/// An agent type of a test, running `A`.
pub struct Party<A> {
    /// Sends it commands.
    pub client: CommandClient,
    /// Its name.
    pub name: String,
    storage: Arc<dyn Storage>,
    clock: ManualClock,
    partitions: i32,
    agent: PhantomData<A>,
}

impl<A: Agent> Party<A> {
    /// Starts node `label` of the agent type, its state stores in `dir`.
    pub fn start(&self, label: &str, dir: &Path, setup: Setup) -> Running {
        self.start_with(label, dir, setup, Vec::new())
    }

    /// As [`Party::start`], with `tools`, which the agents may call.
    pub fn start_with(
        &self,
        label: &str,
        dir: &Path,
        setup: Setup,
        tools: Vec<Arc<dyn Tool>>,
    ) -> Running {
        let opts = AgentOptions::new(self.partitions)
            .encrypted(setup.encrypted)
            .snapshots(setup.snapshots)
            .passivation(setup.passivation)
            .batch(setup.batch)
            .tools(tools.iter().map(|tool| tool.name()));
        run::<A>(&self.name, label, dir, opts, &self.clock, &tools)
    }

    /// Waits until node `label` has recovered every partition; returns the
    /// recoveries.
    pub async fn recovered(&self, label: &str) -> Vec<Recovery> {
        recovered_n(&self.name, label, self.partitions as usize).await
    }

    /// The agent `id` of this type.
    pub fn agent(&self, id: &str) -> AgentRef {
        AgentRef {
            agent_type: self.name.clone(),
            id: id.to_owned(),
        }
    }

    /// Every journal record of `agent`, in seq order.
    pub async fn journal(&self, agent: &str) -> Vec<Envelope> {
        journal_of(&self.storage, &self.name, self.partitions, agent).await
    }

    /// Waits until the journal of `agent` satisfies `done`; returns it then.
    pub async fn journal_until(
        &self,
        agent: &str,
        done: impl Fn(&[Envelope]) -> bool,
    ) -> Vec<Envelope> {
        journal_of_until(&self.storage, &self.name, self.partitions, agent, done).await
    }

    /// Asserts that exactly `n` outputs are emitted by the agents of the
    /// type: `n` arrive, and no other within [`QUIET`]; returns them with
    /// their agents, by agent and seq.
    pub async fn exactly<O: DeserializeOwned>(&self, n: usize) -> Vec<(String, O)> {
        let got = self.client.outputs::<O>(n, T).await.len();
        assert_eq!(got, n, "outputs of {}", self.name);
        let mut outs = self.client.outputs::<O>(n + 1, QUIET).await;
        assert_eq!(outs.len(), n, "an output of {} too many", self.name);
        outs.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
        outs.into_iter()
            .map(|(agent, _, out)| (agent, out))
            .collect()
    }

    /// Every command ever sent to the type, partition by partition.
    pub async fn commands(&self) -> Vec<CommandRecord> {
        let (reader, mut all) = (self.storage.reader(), Vec::new());
        for p in 0..self.partitions {
            let read = timeout(T, reader.read_commands(&self.name, p));
            let records = read.await.expect("commands read did not end").unwrap();
            all.extend(records.into_iter().map(|record| {
                // Not `expect`: a dead record prints its payload.
                record.unwrap_or_else(|_| panic!("a record that is not a command"))
            }));
        }
        all
    }

    /// The type's dead letters.
    pub async fn dead(&self) -> Vec<DeadRecord> {
        self.storage.reader().read_dead(&self.name).await.unwrap()
    }

    /// The type's dead letters, once there are `n`.
    pub async fn dead_until(&self, n: usize) -> Vec<DeadRecord> {
        timeout(T, async {
            loop {
                let dead = self.dead().await;
                if dead.len() >= n {
                    return dead;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the dead letters did not arrive")
    }

    /// The agents of the type that have journal records.
    async fn agents(&self) -> BTreeSet<String> {
        let (reader, mut agents) = (self.storage.reader(), BTreeSet::new());
        for p in 0..self.partitions {
            let read = timeout(T, reader.read_partition(&self.name, p, 0));
            let records = read.await.expect("journal read did not end").unwrap();
            agents.extend(records.into_iter().map(|(_, env)| env.agent_id));
        }
        agents
    }

    /// Asserts that `agent` is erased in its snapshot, or that its cell in
    /// the snapshot, unsealed if need be, is the fold of its whole journal:
    /// state, waits, asks, command ids and all else a cell holds. The
    /// snapshot must reach the journal's end. Returns the cell.
    pub async fn assert_cell_is_the_fold(&self, agent: &str) -> AgentCell<A>
    where
        A::State: PartialEq,
    {
        let mut records = self.journal(agent).await;
        let last = records.last().expect("a journal record");
        let (end, erased) = (last.seq + 1, last.kind() == Kind::Erased);
        let mut snapshot = snapshot_of(&self.storage, &self.name, self.partitions, agent).await;
        assert_eq!(
            (snapshot.next_seq, snapshot.erased),
            (end, erased),
            "the snapshot of {agent} is not at the journal end"
        );
        if erased {
            return cell_in(agent, snapshot);
        }
        let p = truso_storage::partition_for(agent, self.partitions);
        let keys = self.storage.keys().load(&self.name, p).await.unwrap();
        let sealed = JournalChecker::decrypt(&keys, &mut records);
        assert!(sealed.is_empty(), "records of {agent} do not open");
        if let Some(seal) = snapshot.encryption.take() {
            let aad = Aad::Snapshot {
                agent_id: agent,
                next_seq: snapshot.next_seq,
            };
            snapshot.payload =
                truso_crypt::open(&keys[agent], &aad, &seal.nonce, &snapshot.payload)
                    .expect("the snapshot unseals");
            snapshot.key_id = None;
        }
        let cell = cell_in(agent, snapshot);
        // Not `assert_eq`: a cell prints its command ids.
        assert!(
            cell == fold(&records),
            "the cell of {agent} is not the fold"
        );
        cell
    }

    /// What every test ends with, once the nodes are stopped: the cell of
    /// every agent of the type is the fold of its journal
    /// ([`Party::assert_cell_is_the_fold`]), and the journal checker, told
    /// the type's dedupe window, finds its history clean.
    pub async fn assert_sound(&self)
    where
        A::State: PartialEq,
    {
        for agent in self.agents().await {
            self.assert_cell_is_the_fold(&agent).await;
        }
        self.assert_checked().await;
    }

    /// Asserts that the journal checker, told the type's dedupe window,
    /// finds its history clean.
    pub async fn assert_checked(&self) {
        let dedupe = DedupeRule {
            window: A::DEDUPE_WINDOW,
            max_ids: A::DEDUPE_MAX_IDS,
        };
        let storage = self.storage.as_ref();
        let check = JournalChecker::check_with_dedupe(storage, &self.name, self.partitions, dedupe);
        let report = timeout(T, check).await.expect("the check did not end");
        report.unwrap().assert_clean();
    }
}

impl<const WINDOW_S: u64> Party<Desk<WINDOW_S>> {
    /// Sends `desk` a `Tell` of `text` to `to`.
    pub async fn tell(&self, desk: &str, to: &AgentRef, text: &str) {
        self.client.send_json(desk, &tell(to, text)).await;
    }

    /// As [`Party::tell`], with a command id.
    pub async fn tell_with_id(&self, desk: &str, to: &AgentRef, text: &str, command_id: &str) {
        let cmd = serde_json::to_vec(&tell(to, text)).unwrap();
        let sent = self.client.send_with_id(desk, &cmd, command_id).await;
        sent.unwrap();
    }

    /// Sends `desk` an `Ask` of `text` to `to`.
    pub async fn ask(&self, desk: &str, to: &AgentRef, text: &str, timeout: Duration) {
        let cmd = DeskCmd::Ask {
            to_type: to.agent_type.clone(),
            to_id: to.id.clone(),
            text: text.into(),
            timeout_ms: timeout.as_millis() as u64,
        };
        self.client.send_json(desk, &cmd).await;
    }

    /// Sends `desk` a `Burst` of `n` messages to `to`.
    pub async fn burst(&self, desk: &str, to: &AgentRef, n: u32) {
        let cmd = DeskCmd::Burst {
            to_type: to.agent_type.clone(),
            to_id: to.id.clone(),
            n,
        };
        self.client.send_json(desk, &cmd).await;
    }
}

impl Party<Clerk> {
    /// Sends `clerk` a `Flush`.
    pub async fn flush(&self, clerk: &str) {
        self.client.send_json(clerk, &ClerkCmd::Flush).await;
    }
}

/// A `Tell` of `text` to `to`.
fn tell(to: &AgentRef, text: &str) -> DeskCmd {
    DeskCmd::Tell {
        to_type: to.agent_type.clone(),
        to_id: to.id.clone(),
        text: text.into(),
    }
}
