//! The runtime-kept conversation and its inline compaction (M3c) on a node,
//! on the storage of `TRUSO_TEST_STORAGE`, through the public API only.
//!
//! The tests try to break the claims: a compaction delays the conversation
//! call and sends it once, with the summary, under its own call id; a node
//! that stops at either point of a compaction (summary call out, or summary
//! journaled and the delayed call out) leaves a journal on which a fresh
//! node resolves each call once; a failing summary sends the call
//! uncompacted and the next call compacts again; a snapshot taken mid
//! compaction opens to the fold of the journal; an erase during a
//! compaction leaves no view and no key; an encrypted type's turns and
//! summaries are sealed and never logged; an offloaded summary is read back
//! at recovery; and a node without a policy never compacts.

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
use truso_blob::{BlobStore, ObjectBlobStore};
use truso_core::{
    Agent, AgentCell, AgentId, Block, CallId, Compaction, ConversationChange, ConversationPolicy,
    ConverseRequest, Ctx, Decision, Envelope, Input, Kind, LlmOutput, LlmRequest, Message, Role,
    RollingSummariser, StopReason, Usage, apply_journal,
};
use truso_effects::{LlmError, LlmProvider};
use truso_runtime::{AgentOptions, BlobOptions, Node, RuntimeError, SnapshotPolicy};
use truso_storage::{DeadReason, DeadRecord, Storage, partition_for};
use truso_testkit::{CommandClient, JournalChecker, StorageFixture};

mod support;
use support::{Log, MARKER, node_id};

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Partition count of the agent type in these tests.
const PARTITIONS: i32 = 2;
/// Upper bound on any wait for the node or the backend.
const T: Duration = Duration::from_secs(60);
/// How long a test waits for an output that must not come.
const QUIET: Duration = Duration::from_secs(3);
/// The agent every test talks to.
const AGENT: &str = "chat";
/// Model of the summary calls.
const SUM: &str = "sum";
/// Model of the conversation calls.
const CONV: &str = "m";

// ---- The agent -------------------------------------------------------------

/// A command of [`Talker`].
#[derive(Serialize, Deserialize)]
enum Cmd {
    /// Appends the user's `text` and makes a conversation call.
    Say { text: String },
}

/// What [`Talker`] emits for each answer of a conversation call.
#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct Reply {
    reply: String,
}

/// The state of [`Talker`]: none, its conversation is in the cell.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
struct Quiet {}

/// [`Talker`] records no event.
#[derive(Serialize, Deserialize)]
enum Never {}

/// Test agent that keeps its conversation in the runtime: a `Say` appends
/// the user's text and converses; an LLM result is appended and emitted as
/// a [`Reply`].
struct Talker;

/// The request of every conversation call.
fn req() -> ConverseRequest {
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

    fn apply(_state: &mut Quiet, event: &Never) {
        match *event {}
    }
}

/// Compacts past 4 turns, keeping 2, with the rolling summariser on
/// model [`SUM`].
fn policy() -> ConversationPolicy {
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
enum Step {
    /// Answers at once.
    Answer,
    /// Signals `started`, then answers once a permit of `release` is added.
    Hold,
    /// Fails with a permanent error of this reason.
    Fail(String),
}

/// How one model answers: the steps queued, then `otherwise` for every
/// further call; the answer's text is `text` of the request.
struct Script {
    steps: Mutex<VecDeque<Step>>,
    otherwise: Mutex<Step>,
    text: Box<dyn Fn(&LlmRequest) -> String + Send + Sync>,
    calls: AtomicUsize,
    started: Notify,
    release: Semaphore,
}

impl Script {
    fn new(text: impl Fn(&LlmRequest) -> String + Send + Sync + 'static) -> Script {
        Script {
            steps: Mutex::default(),
            otherwise: Mutex::new(Step::Answer),
            text: Box::new(text),
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            release: Semaphore::new(0),
        }
    }

    /// Queues `steps` before the current `otherwise`.
    fn then(&self, steps: impl IntoIterator<Item = Step>) {
        self.steps.lock().unwrap().extend(steps);
    }

    /// What every call does once the queue is empty.
    fn otherwise(&self, step: Step) {
        *self.otherwise.lock().unwrap() = step;
    }

    /// Waits until a held call has started.
    async fn held(&self) {
        timeout(T, self.started.notified())
            .await
            .expect("no call was held");
    }

    /// Lets one held call answer.
    fn release(&self) {
        self.release.add_permits(1);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    async fn run(&self, req: &LlmRequest) -> Result<LlmOutput, LlmError> {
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
struct Llm {
    sum: Script,
    conv: Script,
}

impl Llm {
    /// Summaries are `summary`; every call is answered at once until a test
    /// says otherwise.
    fn new(summary: impl Into<String>) -> Arc<Llm> {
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
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// How a test node runs [`Talker`].
#[derive(Clone)]
struct Setup {
    conversation: Option<ConversationPolicy>,
    snapshots: Option<SnapshotPolicy>,
    encrypted: bool,
    blobs: Option<(Arc<dyn BlobStore>, BlobOptions)>,
}

impl Setup {
    /// With [`policy`], no snapshots, no encryption, no blob store.
    fn compacting() -> Setup {
        Setup {
            conversation: Some(policy()),
            snapshots: None,
            encrypted: false,
            blobs: None,
        }
    }

    /// No conversation policy: nothing is compacted.
    fn without_policy(mut self) -> Setup {
        self.conversation = None;
        self
    }

    fn encrypted(mut self) -> Setup {
        self.encrypted = true;
        self
    }

    fn snapshots(mut self, policy: SnapshotPolicy) -> Setup {
        self.snapshots = Some(policy);
        self
    }

    fn blobs(mut self, store: Arc<dyn BlobStore>, opts: BlobOptions) -> Setup {
        self.blobs = Some((store, opts));
        self
    }
}

/// Starts node `label` running [`Talker`] as agent type `name` with `llm`,
/// its state stores in `dir`.
async fn start(name: &str, label: &str, dir: &Path, setup: &Setup, llm: &Arc<Llm>) -> Running {
    let mut opts = AgentOptions::new(PARTITIONS)
        .name(name)
        .encrypted(setup.encrypted)
        .snapshots(setup.snapshots);
    if let Some(policy) = &setup.conversation {
        opts = opts.conversation(policy.clone());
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

async fn stop(node: Running) {
    node.stop.send(()).unwrap();
    timeout(T, node.handle)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();
}

/// Waits until node `label` has recovered every partition; returns the
/// recoveries.
async fn recovered(name: &str, label: &str) -> Vec<support::Recovery> {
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
fn state_dir() -> TempDir {
    tempfile::tempdir().expect("a state directory")
}

/// Sets up a new agent type; returns a storage instance for readers, its
/// name and a client.
async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, CommandClient) {
    Log::global();
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client)
}

// ---- Commands and outputs --------------------------------------------------

/// The text of the `i`-th `Say`.
fn said(i: usize) -> String {
    format!("say-{i}")
}

/// The reply to the `i`-th `Say`.
fn echoed(i: usize) -> String {
    format!("echo: {}", said(i))
}

async fn say(client: &CommandClient, text: String) {
    client.send_json(AGENT, &Cmd::Say { text }).await;
}

/// The replies emitted so far, in seq order, waiting for `n`; asserts there
/// are `n`.
async fn replies(client: &CommandClient, n: usize) -> Vec<String> {
    let mut outs = client.outputs::<Reply>(n, T).await;
    assert_eq!(outs.len(), n, "replies: {outs:?}");
    outs.sort_by_key(|(_, seq, _)| *seq);
    outs.into_iter().map(|(_, _, r)| r.reply).collect()
}

/// Asserts that exactly `n` replies are emitted: `n` arrive, and no other
/// within [`QUIET`].
async fn exactly_replies(client: &CommandClient, n: usize) -> Vec<String> {
    let got = replies(client, n).await;
    let more = client.outputs::<Reply>(n + 1, QUIET).await;
    assert_eq!(more.len(), n, "a reply was emitted twice: {more:?}");
    got
}

/// Sends `Say`s `from..=to` (texts from `text`), each once the reply to the
/// one before is emitted.
async fn talk(client: &CommandClient, from: usize, to: usize, text: impl Fn(usize) -> String) {
    for i in from..=to {
        say(client, text(i)).await;
        replies(client, i).await;
    }
}

// ---- Storage readers -------------------------------------------------------

/// Every journal record of [`AGENT`], in seq order.
async fn agent_journal(storage: &Arc<dyn Storage>, name: &str) -> Vec<Envelope> {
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
async fn journal_until(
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
fn has(kind: Kind) -> impl Fn(&[Envelope]) -> bool {
    move |records| records.iter().any(|e| e.kind() == kind)
}

fn of_kind(records: &[Envelope], kind: Kind) -> Vec<&Envelope> {
    records.iter().filter(|e| e.kind() == kind).collect()
}

/// How many records of `kind` name call `call_id`.
fn count(records: &[Envelope], kind: Kind, call_id: &CallId) -> usize {
    records
        .iter()
        .filter(|e| e.kind() == kind && e.call_id.as_deref() == Some(call_id.as_str()))
        .count()
}

/// The payload of a plaintext record, decoded.
fn decode<T: serde::de::DeserializeOwned>(env: &Envelope) -> T {
    serde_json::from_slice(&env.payload).expect("a plaintext JSON payload")
}

/// The compactions started in `records`, in order.
fn compactions(records: &[Envelope]) -> Vec<Compaction> {
    of_kind(records, Kind::CompactionStarted)
        .into_iter()
        .map(decode)
        .collect()
}

/// The single compaction started in `records`.
fn the_compaction(records: &[Envelope]) -> Compaction {
    let mut all = compactions(records);
    assert_eq!(all.len(), 1, "compactions started: {}", all.len());
    all.remove(0)
}

/// The cell of [`AGENT`] folded from `records`, from the default cell.
fn fold(records: &[Envelope]) -> AgentCell<Talker> {
    fold_onto(AgentCell::default(), records)
}

/// `cell` with the records of `records` from its `next_seq` folded in.
fn fold_onto(mut cell: AgentCell<Talker>, records: &[Envelope]) -> AgentCell<Talker> {
    let from = cell.next_seq;
    for env in records.iter().filter(|e| e.seq >= from) {
        apply_journal(&mut cell, env).unwrap();
    }
    cell
}

/// The committed snapshot record of [`AGENT`], if any.
async fn snapshot(storage: &Arc<dyn Storage>, name: &str) -> Option<truso_storage::SnapshotRecord> {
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
async fn assert_snapshot_matches_the_journal(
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
async fn dead_erased(storage: &Arc<dyn Storage>, name: &str) -> Vec<DeadRecord> {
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
async fn assert_checked(storage: &Arc<dyn Storage>, name: &str) {
    let check = JournalChecker::check(storage.as_ref(), name, PARTITIONS);
    let report = timeout(T, check)
        .await
        .expect("the check did not end")
        .unwrap();
    report.assert_clean();
}

fn holds_marker(bytes: &[u8]) -> bool {
    bytes.windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
}

// ---- Tests -----------------------------------------------------------------

#[tokio::test]
async fn compaction_on_a_node() {
    let (storage, name, client) = setup("conv-compaction").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &Setup::compacting(), &llm).await;
    talk(&client, 1, 6, said).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    let started = of_kind(&records, Kind::CompactionStarted);
    assert!(!started.is_empty(), "no compaction started");
    assert!(
        !of_kind(&records, Kind::ContextViewUpdated).is_empty(),
        "no view was written"
    );
    for start in started {
        let call_id = CallId::from(start.call_id.clone().expect("a call id").as_str());
        let intent = records
            .iter()
            .find(|e| e.kind() == Kind::LlmIntent && e.call_id == start.call_id);
        let intent = intent.expect("the delayed call was never sent");
        assert!(intent.seq > start.seq, "the delayed call came first");
        assert_eq!(count(&records, Kind::LlmResult, &call_id), 1, "{call_id}");
        let compaction: Compaction = decode(start);
        assert_eq!(
            count(&records, Kind::LlmResult, &compaction.summary_call),
            1
        );
    }
    let expected: Vec<String> = (1..=6).map(echoed).collect();
    assert_eq!(exactly_replies(&client, 6).await, expected);
    let cell = fold(&records);
    let view = cell.conversation.view.as_ref().expect("a view");
    assert!(view.version >= 1, "{view:?}");
    assert_eq!(view.summary, "the summary");
    assert_eq!(llm.sum.calls() as u64, view.version);
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn crash_after_compaction_started_resolves_the_call_once() {
    let (storage, name, client) = setup("conv-crash-started").await;
    let (first, second) = (state_dir(), state_dir());

    // The third `Say` compacts; its summary never comes back on this node.
    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(&name, "a", first.path(), &Setup::compacting(), &llm).await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    let records = journal_until(&storage, &name, has(Kind::CompactionStarted)).await;
    llm.sum.held().await;
    stop(node).await;
    let compaction = the_compaction(&records);
    let records = agent_journal(&storage, &name).await;
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        0
    );

    // A fresh node sends the summary call again and the delayed call once.
    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(&name, "b", second.path(), &Setup::compacting(), &llm).await;
    llm.sum.held().await;
    llm.sum.release();
    let got = exactly_replies(&client, 3).await;
    assert_eq!(got, [echoed(1), echoed(2), echoed(3)]);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(the_compaction(&records), compaction);
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        1
    );
    let deferred = &compaction.deferred.as_ref().unwrap().call_id;
    assert_eq!(count(&records, Kind::LlmIntent, deferred), 1);
    assert_eq!(count(&records, Kind::LlmResult, deferred), 1);
    assert_eq!(of_kind(&records, Kind::ContextViewUpdated).len(), 1);
    assert_eq!((llm.sum.calls(), llm.conv.calls()), (1, 1));
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn crash_after_the_summary_result_resolves_the_call_once() {
    let (storage, name, client) = setup("conv-crash-summarised").await;
    let (first, second) = (state_dir(), state_dir());

    // The third `Say` compacts; its delayed call never comes back on this
    // node.
    let llm = Llm::new("the summary");
    llm.conv.then([Step::Answer, Step::Answer]);
    llm.conv.otherwise(Step::Hold);
    let node = start(&name, "a", first.path(), &Setup::compacting(), &llm).await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    let records = journal_until(&storage, &name, has(Kind::ContextViewUpdated)).await;
    llm.conv.held().await;
    stop(node).await;
    let compaction = the_compaction(&records);
    let deferred = &compaction.deferred.as_ref().unwrap().call_id;
    let records = agent_journal(&storage, &name).await;
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        1
    );
    assert_eq!(count(&records, Kind::LlmIntent, deferred), 1);
    assert_eq!(count(&records, Kind::LlmResult, deferred), 0);

    // A fresh node sends the delayed call again, and not the summary call.
    let llm = Llm::new("the summary");
    llm.conv.otherwise(Step::Hold);
    let node = start(&name, "b", second.path(), &Setup::compacting(), &llm).await;
    llm.conv.held().await;
    llm.conv.release();
    let got = exactly_replies(&client, 3).await;
    assert_eq!(got, [echoed(1), echoed(2), echoed(3)]);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(count(&records, Kind::LlmResult, deferred), 1);
    assert_eq!(count(&records, Kind::LlmIntent, deferred), 1);
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        1
    );
    assert_eq!(of_kind(&records, Kind::ContextViewUpdated).len(), 1);
    assert_eq!((llm.sum.calls(), llm.conv.calls()), (0, 1));
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn summary_failure_sends_the_call_uncompacted_and_retries_later() {
    let (storage, name, client) = setup("conv-summary-fails").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Fail("summary refused".into()));
    let node = start(&name, "a", dir.path(), &Setup::compacting(), &llm).await;
    talk(&client, 1, 3, said).await;
    let records = agent_journal(&storage, &name).await;
    let compaction = the_compaction(&records);
    assert_eq!(
        count(&records, Kind::LlmFailed, &compaction.summary_call),
        1
    );
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        0
    );
    assert!(of_kind(&records, Kind::ContextViewUpdated).is_empty());

    // The delayed call holds every turn up to its `upto_seq`.
    let upto = compaction.deferred.as_ref().unwrap().upto_seq;
    let turns: Vec<Message> = of_kind(&records, Kind::ConversationChanged)
        .into_iter()
        .filter(|e| e.seq <= upto)
        .filter_map(|e| match decode(e) {
            ConversationChange::Append(message) => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(turns.len(), 5);
    let intent = records
        .iter()
        .find(|e| {
            e.kind() == Kind::LlmIntent
                && e.call_id.as_deref()
                    == Some(compaction.deferred.as_ref().unwrap().call_id.as_str())
        })
        .expect("the delayed call was not sent");
    let request: LlmRequest = decode(intent);
    assert_eq!(request.messages, turns);
    assert_eq!(request.system.as_deref(), Some("Be brief."));
    let failed = records
        .iter()
        .find(|e| {
            e.kind() == Kind::LlmFailed
                && e.call_id.as_deref() == Some(compaction.summary_call.as_str())
        })
        .expect("the summary failure was not recorded");
    assert!(
        failed.seq < intent.seq,
        "the delayed call ({}) was sent before the summary failed ({})",
        intent.seq,
        failed.seq
    );

    // The next `Say` compacts again.
    talk(&client, 4, 4, said).await;
    stop(node).await;
    let records = agent_journal(&storage, &name).await;
    let all = compactions(&records);
    assert_eq!(all.len(), 2);
    assert!(all[1].deferred.as_ref().unwrap().upto_seq > intent.seq);
    assert_eq!(
        exactly_replies(&client, 4).await,
        (1..=4).map(echoed).collect::<Vec<_>>()
    );
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn snapshot_mid_compaction_recovers_like_full_replay() {
    let (storage, name, client) = setup("conv-snapshot").await;
    let (first, second) = (state_dir(), state_dir());
    let every_record = SnapshotPolicy {
        every: 1,
        max_lag: 100_000,
    };
    let setup = Setup::compacting().snapshots(every_record);

    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(&name, "a", first.path(), &setup, &llm).await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    journal_until(&storage, &name, has(Kind::CompactionStarted)).await;
    llm.sum.held().await;
    stop(node).await;
    let opened = assert_snapshot_matches_the_journal(&storage, &name).await;
    assert!(
        opened.conversation.compacting.is_some(),
        "the snapshot was not taken mid compaction"
    );
    let journaled = agent_journal(&storage, &name).await.len();

    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(&name, "b", second.path(), &setup, &llm).await;
    let recoveries = recovered(&name, "b").await;
    let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
    assert_eq!(from_snapshots, 1, "{recoveries:?}");
    assert!(recoveries.iter().all(|r| !r.wiped), "{recoveries:?}");
    let replayed: usize = recoveries.iter().map(|r| r.replayed).sum();
    assert!(replayed < journaled, "{recoveries:?}");
    llm.sum.held().await;
    llm.sum.release();
    let got = exactly_replies(&client, 3).await;
    assert_eq!(got, [echoed(1), echoed(2), echoed(3)]);
    stop(node).await;

    let cell = assert_snapshot_matches_the_journal(&storage, &name).await;
    assert!(cell.conversation.compacting.is_none());
    assert_eq!(cell.conversation.view.map(|v| v.version), Some(1));
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn erase_during_compaction_leaves_no_view_and_no_key() {
    let (storage, name, client) = setup("conv-erase").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(
        &name,
        "a",
        dir.path(),
        &Setup::compacting().encrypted(),
        &llm,
    )
    .await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    journal_until(&storage, &name, has(Kind::CompactionStarted)).await;
    llm.sum.held().await;

    client.erase(AGENT).await.unwrap();
    let erased = journal_until(&storage, &name, has(Kind::Erased)).await;
    llm.sum.release();
    let dead = dead_erased(&storage, &name).await;
    assert!(
        dead.iter()
            .any(|d| d.key.as_deref() == Some(AGENT.as_bytes())),
        "the summary result was not dead-lettered"
    );
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(records, erased, "a record was written after the erase");
    assert_eq!(records.last().map(Envelope::kind), Some(Kind::Erased));
    assert!(of_kind(&records, Kind::ContextViewUpdated).is_empty());
    assert_eq!(
        of_kind(&records, Kind::LlmIntent).len(),
        3,
        "two conversation calls and the summary call"
    );
    let record = snapshot(&storage, &name).await.expect("the erased marker");
    assert!(record.erased && record.payload.is_empty(), "{record:?}");
    let p = partition_for(AGENT, PARTITIONS);
    let keys = storage.keys().load(&name, p).await.unwrap();
    assert!(
        !keys.contains_key(AGENT),
        "the key of the agent is still stored"
    );
    assert_eq!(exactly_replies(&client, 2).await, [echoed(1), echoed(2)]);
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn encrypted_conversation_is_sealed_and_never_logged() {
    let (storage, name, client) = setup("conv-encrypted").await;
    let dir = state_dir();
    let llm = Llm::new(format!("summary {MARKER}"));
    // The first summary fails with the marker in its reason; the others
    // answer.
    llm.sum.then([Step::Fail(format!("refused {MARKER}"))]);
    let marked = |i: usize| format!("{} {MARKER}", said(i));
    let node = start(
        &name,
        "a",
        dir.path(),
        &Setup::compacting().encrypted(),
        &llm,
    )
    .await;
    talk(&client, 1, 6, marked).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert!(of_kind(&records, Kind::CompactionStarted).len() >= 2);
    assert!(!of_kind(&records, Kind::LlmFailed).is_empty());
    assert!(!of_kind(&records, Kind::ContextViewUpdated).is_empty());
    for env in &records {
        assert!(
            !holds_marker(&env.payload),
            "plaintext payload, seq {}",
            env.seq
        );
        assert!(
            !env.reason.as_deref().is_some_and(|r| r.contains(MARKER)),
            "plaintext reason, seq {}",
            env.seq
        );
        if matches!(
            env.kind(),
            Kind::ConversationChanged | Kind::CompactionStarted | Kind::ContextViewUpdated
        ) {
            assert!(env.encryption.is_some(), "unsealed record, seq {}", env.seq);
        }
    }

    // Folding the sealed records fails without plaintext in the error.
    let mut cell = AgentCell::<Talker>::default();
    let err = records
        .iter()
        .find_map(|env| apply_journal(&mut cell, env).err())
        .expect("a sealed record folded without its key");
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains(MARKER), "an error text holds the marker");
    }
    // Opened with the key, the conversation holds the marker, and the
    // cell's `Debug` does not.
    let p = partition_for(AGENT, PARTITIONS);
    let keys = storage.keys().load(&name, p).await.unwrap();
    let mut opened = records.clone();
    assert!(JournalChecker::decrypt(&keys, &mut opened).is_empty());
    let cell = fold(&opened);
    let view = cell.conversation.view.as_ref().expect("a view");
    assert!(view.summary.contains(MARKER));
    assert!(
        cell.conversation
            .turns
            .iter()
            .any(|t| t.message.text().contains(MARKER))
    );
    assert!(
        !format!("{cell:?}").contains(MARKER),
        "the cell's Debug holds the marker"
    );

    let leaks = Log::global().leaks();
    assert!(leaks.is_empty(), "the log holds the marker: {leaks:?}");
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn large_summary_is_offloaded_and_read_back_at_recovery() {
    let (storage, name, client) = setup("conv-blob").await;
    let (first, second, blob_dir) = (state_dir(), state_dir(), state_dir());
    let blobs: Arc<dyn BlobStore> = Arc::new(ObjectBlobStore::local(blob_dir.path()).unwrap());
    let opts = BlobOptions { threshold: 1024 };
    // No trailing blank: the rolling summariser trims the summary.
    let summary = format!("LARGE-SUMMARY{}", " of the turns".repeat(400));
    assert!(summary.len() > 4 * opts.threshold);

    let llm = Llm::new(summary.clone());
    let setup = Setup::compacting().blobs(Arc::clone(&blobs), opts);
    let node = start(&name, "a", first.path(), &setup, &llm).await;
    talk(&client, 1, 3, said).await;
    stop(node).await;
    let records = agent_journal(&storage, &name).await;
    let views = of_kind(&records, Kind::ContextViewUpdated);
    assert_eq!(views.len(), 1);
    assert!(
        views[0].blob.is_some() && views[0].payload.is_empty(),
        "the view was not offloaded"
    );

    // A fresh node without a policy replays the journal and sends the
    // recovered summary.
    let llm = Llm::new("unused");
    let node = start(
        &name,
        "b",
        second.path(),
        &setup.clone().without_policy(),
        &llm,
    )
    .await;
    talk(&client, 4, 4, said).await;
    stop(node).await;
    let mut records = agent_journal(&storage, &name).await;
    JournalChecker::resolve(blobs.as_ref(), &mut records)
        .await
        .unwrap();
    let last = records
        .iter()
        .rev()
        .find(|e| e.kind() == Kind::LlmIntent)
        .unwrap();
    let request: LlmRequest = decode(last);
    assert_eq!(request.model, CONV);
    let system = request.system.expect("a system text");
    assert_eq!(
        system,
        format!("Be brief.\n\nSummary of the earlier conversation:\n{summary}")
    );
    assert_eq!(llm.sum.calls(), 0);
    let check =
        JournalChecker::check_with_blobs(storage.as_ref(), &name, PARTITIONS, blobs.as_ref());
    timeout(T, check).await.unwrap().unwrap().assert_clean();
}

#[tokio::test]
async fn node_without_a_policy_converses_without_compacting() {
    let (storage, name, client) = setup("conv-no-policy").await;
    let dir = state_dir();
    let llm = Llm::new("unused");
    let setup = Setup::compacting().without_policy();
    let node = start(&name, "a", dir.path(), &setup, &llm).await;
    talk(&client, 1, 10, said).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert!(of_kind(&records, Kind::CompactionStarted).is_empty());
    assert!(of_kind(&records, Kind::ContextViewUpdated).is_empty());
    let intents = of_kind(&records, Kind::LlmIntent);
    assert_eq!(intents.len(), 10);
    for (i, intent) in intents.into_iter().enumerate() {
        let request: LlmRequest = decode(intent);
        let texts: Vec<String> = request.messages.iter().map(Message::text).collect();
        let expected: Vec<String> = (1..=i + 1)
            .flat_map(|k| [said(k), echoed(k)])
            .take(2 * i + 1)
            .collect();
        assert_eq!(texts, expected, "request {}", i + 1);
    }
    assert_eq!(llm.sum.calls(), 0);
    assert_eq!(
        exactly_replies(&client, 10).await,
        (1..=10).map(echoed).collect::<Vec<_>>()
    );
    assert_checked(&storage, &name).await;
}
