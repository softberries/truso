//! Helpers of the node tests of the runtime-kept conversation
//! (`conversation.rs`, `regeneration.rs`): the [`Talker`] agent, the
//! scripted [`Llm`], test nodes ([`Setup`], [`start`], [`stop`]) and the
//! journal readers.
//!
//! Included by path from those two test crates only, so that every item
//! here is used by both and the other test crates do not build it.

use std::collections::VecDeque;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::sync::{Notify, OnceCell, Semaphore, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_blob::BlobStore;
use truso_core::{
    Agent, AgentCell, AgentId, Block, CallId, ConversationPolicy, ConverseRequest, Ctx, Decision,
    Envelope, Input, Kind, LlmFailure, LlmOutput, LlmRequest, Message, Role, RollingSummariser,
    StopReason, Summariser, Usage, apply_journal,
};
use truso_effects::{LlmError, LlmProvider};
use truso_runtime::{AgentOptions, BlobOptions, Node, RuntimeError, SnapshotPolicy};
use truso_storage::{DeadReason, DeadRecord, Storage, partition_for};
use truso_testkit::{CommandClient, JournalChecker, StorageFixture};

use crate::support::{Log, MARKER, Recovery, node_id};

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

/// The storage fixture of the test process, started on first use.
pub async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Partition count of the agent type in these tests.
pub const PARTITIONS: i32 = 2;
/// Upper bound on any wait for the node or the backend.
pub const T: Duration = Duration::from_secs(60);
/// How long a test waits for an output that must not come.
pub const QUIET: Duration = Duration::from_secs(3);
/// The agent every test talks to.
pub const AGENT: &str = "chat";
/// Model of the summary calls.
pub const SUM: &str = "sum";
/// Model of the conversation calls.
pub const CONV: &str = "m";

// ---- The agent -------------------------------------------------------------

/// A command of [`Talker`].
#[derive(Serialize, Deserialize)]
pub enum Cmd {
    /// Appends the user's `text` and makes a conversation call.
    Say {
        /// The user's text.
        text: String,
    },
}

/// What [`Talker`] emits for each answer of a conversation call.
#[derive(Serialize, Deserialize, Debug, PartialEq)]
pub struct Reply {
    /// The answer's text.
    pub reply: String,
}

/// The state of [`Talker`]: none, its conversation is in the cell.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct Quiet {}

/// [`Talker`] records no event.
#[derive(Serialize, Deserialize)]
pub enum Never {}

/// Test agent that keeps its conversation in the runtime: a `Say` appends
/// the user's text and converses; an LLM result is appended and emitted as
/// a [`Reply`]; a failed conversation call retracts the user's turn.
pub struct Talker;

/// The request of every conversation call.
pub fn req() -> ConverseRequest {
    ConverseRequest {
        model: CONV.into(),
        system: Some("Be brief.".into()),
        tools: vec![],
        max_tokens: 64,
        params: serde_json::Map::new(),
    }
}

impl Agent for Talker {
    const TYPE: &'static str = "talker";
    type State = Quiet;
    type Command = Cmd;
    type Event = Never;

    fn handle(_state: &Quiet, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Never> {
        match input {
            Input::Command(Cmd::Say { text }) => {
                ctx.append(Message::user(text));
                ctx.converse(req());
                Decision::Accept(vec![])
            }
            Input::LlmResult(result) => {
                let reply = result.text();
                ctx.append(result.output.message);
                ctx.emit(&Reply { reply });
                Decision::Accept(vec![])
            }
            _ => Decision::Reject("unexpected input".into()),
        }
    }

    fn on_llm_failed(_state: &Quiet, _failure: LlmFailure, ctx: &mut Ctx) -> Decision<Never> {
        ctx.retract(1);
        Decision::Accept(vec![])
    }

    fn apply(_state: &mut Quiet, event: &Never) {
        match *event {}
    }
}

/// Compacts past 4 turns, keeping 2, with the rolling summariser on
/// model [`SUM`].
pub fn policy() -> ConversationPolicy {
    ConversationPolicy {
        max_input_tokens: None,
        max_turns: Some(4),
        keep_recent: 2,
        summariser: Arc::new(RollingSummariser {
            model: SUM.into(),
            max_tokens: 256,
        }),
        others: Vec::new(),
    }
}

// ---- The LLM ---------------------------------------------------------------

/// What a script does with one call.
#[derive(Clone)]
pub enum Step {
    /// Answers at once.
    Answer,
    /// Signals `started`, then answers once a permit of `release` is added.
    Hold,
    /// Fails with a permanent error of this reason.
    Fail(String),
}

/// How one model answers: the steps queued, then `otherwise` for every
/// further call; the answer's text is `text` of the request. Every request
/// is kept in `requests`, in the order the calls were made.
pub struct Script {
    steps: Mutex<VecDeque<Step>>,
    otherwise: Mutex<Step>,
    text: Box<dyn Fn(&LlmRequest) -> String + Send + Sync>,
    calls: AtomicUsize,
    started: Notify,
    release: Semaphore,
    /// The requests of every call made, in order.
    pub requests: Mutex<Vec<LlmRequest>>,
}

impl Script {
    /// Answers every call at once with `text` of its request.
    pub fn new(text: impl Fn(&LlmRequest) -> String + Send + Sync + 'static) -> Script {
        Script {
            steps: Mutex::default(),
            otherwise: Mutex::new(Step::Answer),
            text: Box::new(text),
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            release: Semaphore::new(0),
            requests: Mutex::default(),
        }
    }

    /// Queues `steps` before the current `otherwise`.
    pub fn then(&self, steps: impl IntoIterator<Item = Step>) {
        self.steps.lock().unwrap().extend(steps);
    }

    /// What every call does once the queue is empty.
    pub fn otherwise(&self, step: Step) {
        *self.otherwise.lock().unwrap() = step;
    }

    /// Waits until a held call has started.
    pub async fn held(&self) {
        timeout(T, self.started.notified())
            .await
            .expect("no call was held");
    }

    /// Lets one held call answer.
    pub fn release(&self) {
        self.release.add_permits(1);
    }

    /// How many calls were made.
    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    async fn run(&self, req: &LlmRequest) -> Result<LlmOutput, LlmError> {
        self.requests.lock().unwrap().push(req.clone());
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| self.otherwise.lock().unwrap().clone());
        match step {
            Step::Answer => {}
            Step::Hold => {
                self.started.notify_one();
                self.release
                    .acquire()
                    .await
                    .expect("the semaphore is never closed")
                    .forget();
            }
            Step::Fail(reason) => return Err(LlmError::Permanent(reason)),
        }
        Ok(LlmOutput {
            message: Message {
                role: Role::Assistant,
                content: vec![Block::Text {
                    text: (self.text)(req),
                }],
            },
            stop: StopReason::EndTurn,
            usage: Usage::default(),
            model: req.model.clone(),
            latency_ms: 0,
        })
    }
}

/// The text of the request's last user message.
fn last_user_text(req: &LlmRequest) -> String {
    req.messages
        .iter()
        .rev()
        .find(|m| m.role == Role::User)
        .map(Message::text)
        .unwrap_or_default()
}

/// A provider answering model [`SUM`] from `sum` and model [`CONV`] from
/// `conv`, which echoes the last user message as `"echo: {text}"`.
pub struct Llm {
    /// The summary calls.
    pub sum: Script,
    /// The conversation calls.
    pub conv: Script,
}

impl Llm {
    /// Summaries are `summary`; every call is answered at once until a test
    /// says otherwise.
    pub fn new(summary: impl Into<String>) -> Arc<Llm> {
        let summary = summary.into();
        Arc::new(Llm {
            sum: Script::new(move |_| summary.clone()),
            conv: Script::new(|req| format!("echo: {}", last_user_text(req))),
        })
    }
}

impl LlmProvider for Llm {
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        Box::pin(async move {
            match req.model.as_str() {
                SUM => self.sum.run(req).await,
                CONV => self.conv.run(req).await,
                _ => Err(LlmError::Permanent("unknown model".into())),
            }
        })
    }
}

// ---- Nodes -----------------------------------------------------------------

/// A node running in a spawned task.
pub struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// How a test node runs [`Talker`].
#[derive(Clone)]
pub struct Setup {
    /// The conversation policy, if any.
    pub conversation: Option<ConversationPolicy>,
    /// Summarisers registered with [`AgentOptions::summariser`], in order.
    pub summarisers: Vec<Arc<dyn Summariser>>,
    /// The snapshot policy, if any.
    pub snapshots: Option<SnapshotPolicy>,
    /// Whether the agent type is encrypted.
    pub encrypted: bool,
    /// The blob store and its options, if any.
    pub blobs: Option<(Arc<dyn BlobStore>, BlobOptions)>,
}

impl Setup {
    /// With [`policy`] and no other summariser, no snapshots, no
    /// encryption, no blob store.
    pub fn compacting() -> Setup {
        Setup {
            conversation: Some(policy()),
            summarisers: Vec::new(),
            snapshots: None,
            encrypted: false,
            blobs: None,
        }
    }

    /// The agent type is encrypted.
    pub fn encrypted(mut self) -> Setup {
        self.encrypted = true;
        self
    }

    /// Snapshots are taken by `policy`.
    pub fn snapshots(mut self, policy: SnapshotPolicy) -> Setup {
        self.snapshots = Some(policy);
        self
    }

    /// Payloads over `opts.threshold` go to `store`.
    pub fn blobs(mut self, store: Arc<dyn BlobStore>, opts: BlobOptions) -> Setup {
        self.blobs = Some((store, opts));
        self
    }
}

/// Starts node `label` running [`Talker`] as agent type `name` with `llm`,
/// its state stores in `dir`.
pub async fn start(name: &str, label: &str, dir: &Path, setup: &Setup, llm: &Arc<Llm>) -> Running {
    let mut opts = AgentOptions::new(PARTITIONS)
        .name(name)
        .encrypted(setup.encrypted)
        .snapshots(setup.snapshots);
    if let Some(policy) = &setup.conversation {
        opts = opts.conversation(policy.clone());
    }
    for summariser in &setup.summarisers {
        opts = opts.summariser(Arc::clone(summariser));
    }
    let llm: Arc<dyn LlmProvider> = llm.clone();
    let mut builder = Node::builder()
        .storage(fixture().await.storage())
        .node_id(node_id(name, label))
        .state_dir(dir)
        .llm(llm);
    if let Some((store, blob_opts)) = &setup.blobs {
        builder = builder
            .blob_store(Arc::clone(store))
            .blob_options(*blob_opts);
    }
    let node = builder.register::<Talker>(opts).build().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

/// Stops `node` and waits until its run has ended cleanly.
pub async fn stop(node: Running) {
    node.stop.send(()).unwrap();
    timeout(T, node.handle)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();
}

/// Waits until node `label` has recovered every partition; returns the
/// recoveries.
pub async fn recovered(name: &str, label: &str) -> Vec<Recovery> {
    timeout(T, async {
        loop {
            let found = Log::global().recovered(name, label);
            if found.len() >= PARTITIONS as usize {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the node did not recover its partitions")
}

/// The state directory of a node.
pub fn state_dir() -> TempDir {
    tempfile::tempdir().expect("a state directory")
}

/// Sets up a new agent type; returns a storage instance for readers, its
/// name and a client.
pub async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, CommandClient) {
    Log::global();
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client)
}

// ---- Commands and outputs --------------------------------------------------

/// The text of the `i`-th `Say`.
pub fn said(i: usize) -> String {
    format!("say-{i}")
}

/// The reply to the `i`-th `Say`.
pub fn echoed(i: usize) -> String {
    format!("echo: {}", said(i))
}

/// Sends [`AGENT`] a `Say` of `text`.
pub async fn say(client: &CommandClient, text: String) {
    client.send_json(AGENT, &Cmd::Say { text }).await;
}

/// The replies emitted so far, in seq order, waiting for `n`; asserts there
/// are `n`.
pub async fn replies(client: &CommandClient, n: usize) -> Vec<String> {
    let mut outs = client.outputs::<Reply>(n, T).await;
    assert_eq!(outs.len(), n, "replies: {outs:?}");
    outs.sort_by_key(|(_, seq, _)| *seq);
    outs.into_iter().map(|(_, _, r)| r.reply).collect()
}

/// Asserts that exactly `n` replies are emitted: `n` arrive, and no other
/// within [`QUIET`].
pub async fn exactly_replies(client: &CommandClient, n: usize) -> Vec<String> {
    let got = replies(client, n).await;
    let more = client.outputs::<Reply>(n + 1, QUIET).await;
    assert_eq!(more.len(), n, "a reply was emitted twice: {more:?}");
    got
}

/// Sends `Say`s `from..=to` (texts from `text`), each once the reply to the
/// one before is emitted.
pub async fn talk(client: &CommandClient, from: usize, to: usize, text: impl Fn(usize) -> String) {
    for i in from..=to {
        say(client, text(i)).await;
        replies(client, i).await;
    }
}

// ---- Storage readers -------------------------------------------------------

/// Every journal record of [`AGENT`], in seq order.
pub async fn agent_journal(storage: &Arc<dyn Storage>, name: &str) -> Vec<Envelope> {
    let p = partition_for(AGENT, PARTITIONS);
    let records = timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap();
    let mut of: Vec<Envelope> = records
        .into_iter()
        .map(|(_, env)| env)
        .filter(|env| env.agent_id == AGENT)
        .collect();
    of.sort_by_key(|env| env.seq);
    of
}

/// Waits until the journal of [`AGENT`] satisfies `done`; returns it then.
pub async fn journal_until(
    storage: &Arc<dyn Storage>,
    name: &str,
    done: impl Fn(&[Envelope]) -> bool,
) -> Vec<Envelope> {
    timeout(T, async {
        loop {
            let records = agent_journal(storage, name).await;
            if done(&records) {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the journal did not reach the expected state")
}

/// Whether `records` hold one of `kind`.
pub fn has(kind: Kind) -> impl Fn(&[Envelope]) -> bool {
    move |records| records.iter().any(|e| e.kind() == kind)
}

/// The records of `kind` in `records`, in order.
pub fn of_kind(records: &[Envelope], kind: Kind) -> Vec<&Envelope> {
    records.iter().filter(|e| e.kind() == kind).collect()
}

/// How many records of `kind` name call `call_id`.
pub fn count(records: &[Envelope], kind: Kind, call_id: &CallId) -> usize {
    records
        .iter()
        .filter(|e| e.kind() == kind && e.call_id.as_deref() == Some(call_id.as_str()))
        .count()
}

/// The payload of a plaintext record, decoded.
pub fn decode<T: serde::de::DeserializeOwned>(env: &Envelope) -> T {
    serde_json::from_slice(&env.payload).expect("a plaintext JSON payload")
}

/// The cell of [`AGENT`] folded from `records`, from the default cell.
pub fn fold(records: &[Envelope]) -> AgentCell<Talker> {
    fold_onto(AgentCell::default(), records)
}

/// `cell` with the records of `records` from its `next_seq` folded in.
pub fn fold_onto(mut cell: AgentCell<Talker>, records: &[Envelope]) -> AgentCell<Talker> {
    let from = cell.next_seq;
    for env in records.iter().filter(|e| e.seq >= from) {
        apply_journal(&mut cell, env).unwrap();
    }
    cell
}

/// The committed snapshot record of [`AGENT`], if any.
pub async fn snapshot(
    storage: &Arc<dyn Storage>,
    name: &str,
) -> Option<truso_storage::SnapshotRecord> {
    let p = partition_for(AGENT, PARTITIONS);
    let loaded = timeout(T, storage.snapshots().load(name, p))
        .await
        .expect("the snapshot load did not end")
        .unwrap();
    loaded
        .snapshots
        .into_iter()
        .find_map(|(agent, record)| (agent == AGENT).then_some(record))
}

/// Asserts that the latest snapshot of [`AGENT`], opened as recovery opens
/// it and folded with the journal from its `next_seq`, is the fold of the
/// whole journal; returns that cell.
pub async fn assert_snapshot_matches_the_journal(
    storage: &Arc<dyn Storage>,
    name: &str,
) -> AgentCell<Talker> {
    let record = snapshot(storage, name)
        .await
        .expect("a snapshot of the agent");
    let opened = truso_runtime::golden::restore::<Talker>(&AgentId::from(AGENT), record)
        .expect("the snapshot opens")
        .expect("the snapshot is at the node's schema version");
    let records = agent_journal(storage, name).await;
    let from_snapshot = fold_onto(opened.clone(), &records);
    let full = fold(&records);
    assert_eq!(
        from_snapshot, full,
        "snapshot + journal differs from the journal"
    );
    opened
}

/// Waits until the dead letters of `name` hold one of reason `erased`;
/// returns them then.
pub async fn dead_erased(storage: &Arc<dyn Storage>, name: &str) -> Vec<DeadRecord> {
    timeout(T, async {
        loop {
            let dead = storage.reader().read_dead(name).await.unwrap();
            let erased: Vec<DeadRecord> = dead
                .into_iter()
                .filter(|d| d.reason == DeadReason::Erased)
                .collect();
            if !erased.is_empty() {
                return erased;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("no dead letter of reason erased")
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

/// Whether `bytes` hold [`MARKER`].
pub fn holds_marker(bytes: &[u8]) -> bool {
    bytes.windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
}
