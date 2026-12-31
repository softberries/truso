//! A node: the agent types it runs and the storage they use.

use std::collections::{BTreeSet, HashSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::panic::{self, AssertUnwindSafe};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinSet;
use truso_blob::BlobStore;
use truso_core::{Agent, ConversationPolicy, Summariser};
use truso_effects::{AllowList, LlmProvider, Tool, ToolRegistry};
use truso_state::{StateError, StateStore, StoreKind};
use truso_storage::Storage;

use crate::RuntimeError;
use crate::batch::BatchOptions;
use crate::blobs::BlobOptions;
use crate::clock::{Clock, SystemClock};
use crate::limit::EffectLimit;
use crate::resident::Passivation;
use crate::runner::{Runner, RunnerConfig};
use crate::snapshots::SnapshotPolicy;
use crate::targets::Targets;

/// Opens the local state store of (agent type name, partition).
pub(crate) type StoreFactory =
    Arc<dyn Fn(&str, i32) -> Result<Box<dyn StateStore>, StateError> + Send + Sync>;

/// The processing loop of one agent type, as started by [`Node::run`].
type RunnerFuture = Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>>;

/// Starts the processing loop of one agent type, with its type erased.
type StartFn = fn(RunnerConfig, watch::Receiver<bool>) -> RunnerFuture;

fn start_runner<A: Agent>(config: RunnerConfig, stop: watch::Receiver<bool>) -> RunnerFuture {
    Box::pin(async move { Runner::<A>::new(config)?.run(stop).await })
}

/// Default [`AgentOptions::slow_handle`] threshold.
const DEFAULT_SLOW_HANDLE: Duration = Duration::from_millis(50);

/// The default of [`NodeBuilder::max_concurrent_effects`].
pub const DEFAULT_MAX_CONCURRENT_EFFECTS: usize = 256;

/// How a registered agent type is deployed.
#[derive(Clone, Debug)]
pub struct AgentOptions {
    partitions: i32,
    name: Option<String>,
    batch: BatchOptions,
    slow_handle: Duration,
    tools: AllowList,
    encrypted: bool,
    snapshots: Option<SnapshotPolicy>,
    passivation: Passivation,
    conversation: Option<ConversationPolicy>,
    summarisers: Summarisers,
}

/// The extra summarisers of an agent type; `Debug` prints their names
/// (`<name panicked>` for one whose `name` panics).
#[derive(Clone, Default)]
struct Summarisers(Vec<Arc<dyn Summariser>>);

impl std::fmt::Debug for Summarisers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The summarisers' code: it may panic.
        let name = |s: &Arc<dyn Summariser>| {
            panic::catch_unwind(AssertUnwindSafe(|| s.name().to_owned()))
                .unwrap_or_else(|_| "<name panicked>".to_owned())
        };
        f.debug_list().entries(self.0.iter().map(name)).finish()
    }
}

impl AgentOptions {
    /// Options with `partitions` partitions for the agent type's storage,
    /// the default name `Agent::TYPE` and no tool allowed.
    pub fn new(partitions: i32) -> Self {
        AgentOptions {
            partitions,
            name: None,
            batch: BatchOptions::default(),
            slow_handle: DEFAULT_SLOW_HANDLE,
            tools: AllowList::Only(BTreeSet::new()),
            encrypted: false,
            snapshots: Some(SnapshotPolicy::default()),
            passivation: Passivation::default(),
            conversation: None,
            summarisers: Summarisers::default(),
        }
    }

    /// Overrides the agent type name, under which its storage is set up.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Sets how many commands of one partition are committed in one
    /// transaction; defaults to [`BatchOptions::default`], at most 64
    /// commands or 5 ms.
    pub fn batch(mut self, opts: BatchOptions) -> Self {
        self.batch = opts;
        self
    }

    /// Sets the duration above which a step (the agent's `handle`) is
    /// reported as slow, with a warning and the `truso_slow_handle_total`
    /// counter; defaults to 50 ms. Measured on the node's [`Clock`].
    pub fn slow_handle(mut self, threshold: Duration) -> Self {
        self.slow_handle = threshold;
        self
    }

    /// Sets the tools the agent type may call, by name, replacing any set
    /// before; by default it may call none (decision 010). Every name must
    /// be a tool registered with [`NodeBuilder::tool`], or
    /// [`NodeBuilder::build`] fails. A call to a tool not on the list is
    /// rejected and never runs.
    pub fn tools<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.tools = AllowList::Only(names.into_iter().map(Into::into).collect());
        self
    }

    /// Sets whether the agent type is encrypted; off by default. When on:
    ///
    /// - the payload and reason of every journal record are encrypted
    ///   (AES-256-GCM) with a key of the record's agent, created with the
    ///   agent's first record or dead letter and stored with the
    ///   partition's transactions; blobs then hold ciphertext too;
    /// - the outcomes of the agent's LLM and tool calls are sent back as
    ///   result commands sealed with its key;
    /// - its dead letters are sealed with the agent's key, or written
    ///   without payload and reason where no key may be used (a misplaced
    ///   command, whose partition's command rows are then blanked too);
    /// - its log lines show ids, kinds and sizes, never content;
    /// - an erase order is accepted for any of its agents (with the flag
    ///   off, only for an agent that has a key).
    ///
    /// Readers go by each record, not this flag: turning it on encrypts new
    /// records only, and turning it off writes plaintext again while the
    /// records already encrypted stay readable with their keys.
    pub fn encrypted(mut self, on: bool) -> Self {
        self.encrypted = on;
        self
    }

    /// Sets when the agent type's agents are snapshotted; defaults to
    /// `Some(SnapshotPolicy::default())`: every 100 records, with a
    /// `max_lag` of 10 000. An agent is snapshotted in the unit of work in
    /// which its count of records its latest snapshot does not cover
    /// reaches [`SnapshotPolicy::every`]; the unit then also writes the
    /// partition's watermark if it moved enough. The snapshot of an agent
    /// that holds a key is sealed with it, whether or not the type is
    /// encrypted.
    ///
    /// With `None` no snapshot or watermark is written, except that an
    /// erase always writes its agent's erased marker. [`NodeBuilder::build`]
    /// fails if `every` is 0.
    pub fn snapshots(mut self, policy: Option<SnapshotPolicy>) -> Self {
        self.snapshots = policy;
        self
    }

    /// Sets when the agent type's agents leave memory; defaults to
    /// [`Passivation::default`]: after 5 minutes without use. An evicted
    /// agent is read back from the node's local state store when something
    /// names it. The policy has no effect with a store that keeps its data
    /// in memory ([`StoreKind::Memory`]).
    ///
    /// [`NodeBuilder::build`] fails if `max_resident` or `max_bytes` is 0.
    pub fn passivation(mut self, policy: Passivation) -> Self {
        self.passivation = policy;
        self
    }

    /// Keeps the agent type's conversation compacted by `policy`. Without it `converse` works and nothing is compacted.
    ///
    /// [`NodeBuilder::build`] fails if the policy's `keep_recent` is 0, or
    /// its `max_turns` is set and not above `keep_recent`.
    pub fn conversation(mut self, policy: ConversationPolicy) -> Self {
        self.conversation = Some(policy);
        self
    }

    /// Registers `summariser` as one a regeneration of the agent type may
    /// name (header `truso-generator`), besides the conversation policy's
    /// own; live compaction always uses the policy's own. At
    /// [`NodeBuilder::build`] the summarisers registered here are added to
    /// the policy's [`ConversationPolicy::others`], in order; it fails if
    /// one is registered without a [conversation
    /// policy](AgentOptions::conversation), or if two summarisers of the
    /// type, the policy's own and its others included, share a name.
    pub fn summariser(mut self, summariser: Arc<dyn Summariser>) -> Self {
        self.summarisers.0.push(summariser);
        self
    }
}

/// One registered agent type.
struct Registration {
    name: String,
    partitions: i32,
    batch: BatchOptions,
    slow_handle: Duration,
    allowed: AllowList,
    encrypted: bool,
    snapshots: Option<SnapshotPolicy>,
    passivation: Passivation,
    conversation: Option<ConversationPolicy>,
    /// Summarisers to add to `conversation`'s others at build.
    summarisers: Vec<Arc<dyn Summariser>>,
    start: StartFn,
}

impl Registration {
    /// Adds the summarisers registered with [`AgentOptions::summariser`] to
    /// the conversation policy's others. Fails if one is registered without
    /// a policy, or if two of the policy's summarisers (its own, its others
    /// and the added ones) share a name.
    fn merge_summarisers(&mut self) -> Result<(), RuntimeError> {
        let added = std::mem::take(&mut self.summarisers);
        let Some(policy) = &mut self.conversation else {
            if added.is_empty() {
                return Ok(());
            }
            return Err(RuntimeError::Config(format!(
                "agent type {:?} registers a summariser without a conversation policy",
                self.name
            )));
        };
        policy.others.extend(added);
        let mut names = HashSet::new();
        for summariser in std::iter::once(&policy.summariser).chain(&policy.others) {
            // The summarisers' code: it may panic.
            let name = panic::catch_unwind(AssertUnwindSafe(|| summariser.name().to_owned()))
                .map_err(|_| {
                    RuntimeError::Config(format!(
                        "agent type {:?} has a summariser whose name panics",
                        self.name
                    ))
                })?;
            if let Some(name) = names.replace(name) {
                return Err(RuntimeError::Config(format!(
                    "agent type {:?} has two summarisers named {name:?}",
                    self.name
                )));
            }
        }
        Ok(())
    }
}

/// Builds a [`Node`].
pub struct NodeBuilder {
    storage: Option<Arc<dyn Storage>>,
    node_id: Option<String>,
    advertise: String,
    clock: Arc<dyn Clock>,
    llm: Option<Arc<dyn LlmProvider>>,
    tools: Vec<Arc<dyn Tool>>,
    agents: Vec<Registration>,
    state_dir: Option<PathBuf>,
    store_kind: Option<StoreKind>,
    store_factory: Option<StoreFactory>,
    blobs: Option<Arc<dyn BlobStore>>,
    blob_options: BlobOptions,
    /// [`NodeBuilder::max_concurrent_effects`].
    max_effects: Option<NonZeroUsize>,
}

impl NodeBuilder {
    /// Sets the storage every agent type of the node uses. Required.
    pub fn storage(mut self, storage: Arc<dyn Storage>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Sets the id that names this node in its logs (field `node_id`);
    /// defaults to `<hostname>-<pid>`. Give each node of an agent type its
    /// own, including several nodes in one process.
    pub fn node_id(mut self, id: impl Into<String>) -> Self {
        self.node_id = Some(id.into());
        self
    }

    /// Sets the address the node publishes with each partition it owns, in
    /// the storage's owner map, for readers that look an agent's owner up;
    /// defaults to empty. Truso does not interpret it.
    pub fn advertise(mut self, address: impl Into<String>) -> Self {
        self.advertise = address.into();
        self
    }

    /// Sets the clock for runtime-side timing; defaults to [`SystemClock`].
    /// Agents never read it: `Ctx::now` is the command's storage timestamp.
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Sets the provider that executes the LLM calls of every agent type.
    /// Without one, LLM calls are journaled but stay pending, and the first
    /// one is reported as an error.
    pub fn llm(mut self, provider: Arc<dyn LlmProvider>) -> Self {
        self.llm = Some(provider);
        self
    }

    /// Registers a tool for every agent type of the node; each agent type
    /// calls only the tools on its [allow-list](AgentOptions::tools).
    /// [`NodeBuilder::build`] fails if two tools share a name or a tool's
    /// argument schema does not compile.
    pub fn tool(mut self, tool: Arc<dyn Tool>) -> Self {
        self.tools.push(tool);
        self
    }

    /// Sets the directory of the local state stores: partition `p` of agent
    /// type `name` is stored in `<dir>/<name>/<p>/`. [`StoreKind::Memory`]
    /// ignores it.
    pub fn state_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(dir.into());
        self
    }

    /// Sets the kind of the local state stores. Defaults to
    /// [`StoreKind::Redb`] if a [state directory](NodeBuilder::state_dir) is
    /// set (in a build without the `redb` feature, to [`StoreKind::Memory`]),
    /// else to [`StoreKind::Memory`], which keeps nothing across a restart,
    /// so each takeover replays the whole journal partition.
    pub fn store(mut self, kind: StoreKind) -> Self {
        self.store_kind = Some(kind);
        self
    }

    /// Sets how the local state store of a partition is opened, overriding
    /// [`NodeBuilder::store`] and [`NodeBuilder::state_dir`]. `open` is
    /// called with the agent type name and the partition each time the node
    /// takes the partition over, after its writer fenced older owners; the
    /// store it returns is used until the partition is released. For tests
    /// and embedders that keep stores elsewhere.
    pub fn store_factory(
        mut self,
        open: impl Fn(&str, i32) -> Result<Box<dyn StateStore>, StateError> + Send + Sync + 'static,
    ) -> Self {
        self.store_factory = Some(Arc::new(open));
        self
    }

    /// Sets the blob store that holds journal payloads over the
    /// [threshold](NodeBuilder::blob_options) (decision 038); by default
    /// there is none, and every payload stays in its journal record. With
    /// one, a payload over the threshold is stored before its transaction
    /// begins and the record holds a reference; on recovery, the payloads
    /// replay reads are fetched back. The state of the agent types is then
    /// rebuilt from the journal and this store together, so it must be as
    /// durable as the journal and every node of the agent types must reach
    /// the same store (a local directory only if all nodes share it).
    ///
    /// A journal that holds references cannot be replayed without the
    /// store: a partition with one fails to open with
    /// [`RuntimeError::Blob`].
    pub fn blob_store(mut self, store: Arc<dyn BlobStore>) -> Self {
        self.blobs = Some(store);
        self
    }

    /// Sets how payloads are moved to the [blob
    /// store](NodeBuilder::blob_store); defaults to [`BlobOptions::default`],
    /// a threshold of [`BLOB_THRESHOLD`](crate::BLOB_THRESHOLD) bytes.
    /// Without a blob store it has no effect.
    pub fn blob_options(mut self, opts: BlobOptions) -> Self {
        self.blob_options = opts;
        self
    }

    /// The most LLM calls, regenerations, `Idempotent` tool calls and status
    /// questions the node runs at once, over all its agent types; `None`
    /// removes the limit. Default [`DEFAULT_MAX_CONCURRENT_EFFECTS`]. At the
    /// limit they wait for a place, first come, first served.
    ///
    /// An `AtMostOnce` or `Queryable` tool call ordered by a commit is bound
    /// to that moment, so it is not limited: it never waits, and keeps no
    /// other call waiting. The node can thus run as many effects as the limit
    /// plus those calls in progress; the gauge `truso_effects_running` counts
    /// both. The status question a `Queryable` call asks later is limited
    /// like the others.
    ///
    /// A place is held from the first attempt until the outcome is sent, the
    /// pauses between attempts included. For an LLM call that can be 5
    /// attempts (`MAX_LLM_ATTEMPTS`) of the provider's
    /// [`timeout`](truso_effects::LlmProvider::timeout), by default 10
    /// minutes ([`LLM_TIMEOUT`](truso_effects::LLM_TIMEOUT)), and 4 pauses of
    /// at most 60 s (`MAX_RETRY_AFTER`): about 54 minutes in all. A
    /// regeneration can make several such calls under one place, and holds it
    /// too while it waits to read the journal, which one regeneration of an
    /// agent type does at a time. So if a provider does not answer, as many
    /// calls to it as the limit allows hold every place for that long, and
    /// the other limited effects of every agent type of the node wait. While
    /// calls wait longer than 5 s the node logs a warning, at most one every
    /// 30 s.
    pub fn max_concurrent_effects(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.max_effects = limit;
        self
    }

    /// Registers agent type `A`.
    pub fn register<A: Agent>(mut self, opts: AgentOptions) -> Self {
        self.agents.push(Registration {
            name: opts.name.unwrap_or_else(|| A::TYPE.to_owned()),
            partitions: opts.partitions,
            batch: opts.batch,
            slow_handle: opts.slow_handle,
            allowed: opts.tools,
            encrypted: opts.encrypted,
            snapshots: opts.snapshots,
            passivation: opts.passivation,
            conversation: opts.conversation,
            summarisers: opts.summarisers.0,
            start: start_runner::<A>,
        });
        self
    }

    /// Builds the node. Fails if no storage is set, no agent type is
    /// registered, two registrations share a name, a tool cannot be
    /// registered (a duplicate name or a schema that does not compile), an
    /// allow-list names a tool that is not registered, a snapshot policy's
    /// `every` is 0, a passivation policy's `max_resident` or `max_bytes` is
    /// 0, a conversation policy's `keep_recent` is 0 or its
    /// `max_turns` is set and not above `keep_recent`, a summariser is
    /// registered ([`AgentOptions::summariser`]) without a conversation
    /// policy, or two summarisers of an agent type share a name.
    pub fn build(self) -> Result<Node, RuntimeError> {
        let storage = self
            .storage
            .ok_or_else(|| RuntimeError::Config("no storage set".into()))?;
        if self.agents.is_empty() {
            return Err(RuntimeError::Config("no agent type registered".into()));
        }
        let mut names = HashSet::new();
        for a in &self.agents {
            if !names.insert(a.name.as_str()) {
                return Err(RuntimeError::Config(format!(
                    "agent type {:?} registered twice",
                    a.name
                )));
            }
            if a.snapshots.is_some_and(|policy| policy.every == 0) {
                return Err(RuntimeError::Config(format!(
                    "agent type {:?} has a snapshot policy with every = 0; it must be at least 1",
                    a.name
                )));
            }
            let zero = [
                ("max_resident", a.passivation.max_resident == Some(0)),
                ("max_bytes", a.passivation.max_bytes == Some(0)),
            ];
            if let Some((limit, _)) = zero.into_iter().find(|(_, is_zero)| *is_zero) {
                return Err(RuntimeError::Config(format!(
                    "agent type {:?} has a passivation policy with {limit} = 0; it must be at \
                     least 1, or None for no limit",
                    a.name
                )));
            }
            if a.conversation
                .as_ref()
                .is_some_and(|policy| policy.keep_recent == 0)
            {
                return Err(RuntimeError::Config(format!(
                    "agent type {:?} has a conversation policy with keep_recent = 0; it must be at least 1",
                    a.name
                )));
            }
            if let Some(policy) = &a.conversation
                && let Some(max_turns) = policy.max_turns
                && max_turns <= policy.keep_recent
            {
                return Err(RuntimeError::Config(format!(
                    "agent type {:?} has a conversation policy with max_turns = {max_turns} and \
                     keep_recent = {}; max_turns must be above keep_recent, or every \
                     conversation call compacts",
                    a.name, policy.keep_recent
                )));
            }
        }
        let mut agents = self.agents;
        for a in &mut agents {
            a.merge_summarisers()?;
        }
        let mut tools = ToolRegistry::default();
        for tool in self.tools {
            tools
                .register(tool)
                .map_err(|e| RuntimeError::Config(e.to_string()))?;
        }
        for a in &agents {
            if let AllowList::Only(names) = &a.allowed
                && let Some(missing) = names.iter().find(|n| !tools.contains(n))
            {
                return Err(RuntimeError::Config(format!(
                    "agent type {:?} allows tool {missing:?}, which is not registered",
                    a.name
                )));
            }
        }
        let state_dir = self.state_dir;
        let kind = self
            .store_kind
            .unwrap_or_else(|| default_store(state_dir.is_some()));
        let store = self.store_factory.unwrap_or_else(|| {
            Arc::new(move |name: &str, partition: i32| {
                let dir = state_dir
                    .as_ref()
                    .map(|d| d.join(name).join(partition.to_string()));
                truso_state::open(kind, dir.as_deref())
            })
        });
        Ok(Node {
            storage,
            node_id: self.node_id.unwrap_or_else(default_node_id),
            advertise: self.advertise,
            clock: self.clock,
            llm: self.llm,
            tools,
            agents,
            store,
            blobs: self.blobs,
            blob_options: self.blob_options,
            limit: EffectLimit::new(self.max_effects),
        })
    }
}

/// The store kind used when none is named: redb with a state directory
/// (decision 027), the in-memory store without one.
fn default_store(has_state_dir: bool) -> StoreKind {
    #[cfg(feature = "redb")]
    if has_state_dir {
        return StoreKind::Redb;
    }
    let _ = has_state_dir;
    StoreKind::Memory
}

/// A Truso node: runs the processing loop of every registered agent type.
pub struct Node {
    storage: Arc<dyn Storage>,
    node_id: String,
    advertise: String,
    clock: Arc<dyn Clock>,
    llm: Option<Arc<dyn LlmProvider>>,
    tools: ToolRegistry,
    agents: Vec<Registration>,
    store: StoreFactory,
    blobs: Option<Arc<dyn BlobStore>>,
    blob_options: BlobOptions,
    /// The effects running at once; shared by the runners.
    limit: EffectLimit,
}

impl Node {
    /// A builder with no agent types, no LLM provider, no tools, the system
    /// clock and at most [`DEFAULT_MAX_CONCURRENT_EFFECTS`] concurrent
    /// effects.
    pub fn builder() -> NodeBuilder {
        NodeBuilder {
            storage: None,
            node_id: None,
            advertise: String::new(),
            clock: Arc::new(SystemClock::new()),
            llm: None,
            tools: Vec::new(),
            agents: Vec::new(),
            state_dir: None,
            store_kind: None,
            store_factory: None,
            blobs: None,
            blob_options: BlobOptions::default(),
            max_effects: NonZeroUsize::new(DEFAULT_MAX_CONCURRENT_EFFECTS),
        }
    }

    /// Runs until `shutdown` resolves, then stops polling, finishes or aborts the open transaction, and returns.
    ///
    /// Each agent type runs concurrently in its own task. If one fails, the
    /// others are stopped and its error is returned.
    pub async fn run(self, shutdown: impl Future<Output = ()> + Send) -> Result<(), RuntimeError> {
        let (stop, stopped) = watch::channel(false);
        let mut runners = JoinSet::new();
        let targets = Arc::new(Targets::new(Arc::clone(&self.storage)));
        for a in self.agents {
            let config = RunnerConfig {
                storage: Arc::clone(&self.storage),
                node_id: self.node_id.clone(),
                advertise: self.advertise.clone(),
                name: a.name,
                partitions: a.partitions,
                batch: a.batch,
                slow_handle: a.slow_handle,
                clock: Arc::clone(&self.clock),
                llm: self.llm.clone(),
                tools: self.tools.clone(),
                allowed: a.allowed,
                store: Arc::clone(&self.store),
                blobs: self.blobs.clone(),
                blob_options: self.blob_options,
                encrypted: a.encrypted,
                snapshots: a.snapshots,
                passivation: a.passivation,
                conversation: a.conversation,
                targets: Arc::clone(&targets),
                limit: self.limit.clone(),
            };
            runners.spawn((a.start)(config, stopped.clone()));
        }
        drop(stopped);

        tokio::pin!(shutdown);
        let mut stopping = false;
        let mut result = Ok(());
        loop {
            tokio::select! {
                () = &mut shutdown, if !stopping => {
                    stopping = true;
                    stop.send_replace(true);
                }
                joined = runners.join_next() => {
                    let Some(joined) = joined else { break };
                    let outcome = joined
                        .map_err(|e| RuntimeError::Runner(e.to_string()))
                        .and_then(|r| r);
                    if let Err(e) = outcome {
                        tracing::error!(
                            node_id = self.node_id,
                            error = %e,
                            "agent runner failed; stopping the node"
                        );
                        if result.is_ok() {
                            result = Err(e);
                        }
                        stopping = true;
                        stop.send_replace(true);
                    }
                }
            }
        }
        result
    }
}

/// `<hostname>-<pid>`. The standard library has no hostname call, so the
/// hostname is the `HOSTNAME` environment variable, else the first line of
/// `/proc/sys/kernel/hostname` or `/etc/hostname`, else `unknown-host`.
fn default_node_id() -> String {
    let from_file = |path: &str| {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|s| s.lines().next().map(str::to_owned))
    };
    let host = std::env::var("HOSTNAME")
        .ok()
        .or_else(|| from_file("/proc/sys/kernel/hostname"))
        .or_else(|| from_file("/etc/hostname"))
        .map(|h| h.trim().to_owned())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "unknown-host".to_owned());
    format!("{host}-{}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;
    use counter::Counter;
    use truso_core::ToolRequest;
    use truso_effects::{RejectedCall, Semantics, ToolCall, ToolError};
    use truso_kafka::{KafkaConfig, KafkaStorage};

    /// Storage on a cluster that is never reached: building connects nothing.
    fn storage() -> Arc<dyn Storage> {
        Arc::new(KafkaStorage::new(KafkaConfig {
            bootstrap_servers: "127.0.0.1:9".into(),
            overrides: Vec::new(),
        }))
    }

    #[test]
    fn build_without_storage_is_a_config_error() {
        let built = Node::builder()
            .register::<Counter>(AgentOptions::new(1))
            .build();
        assert!(
            matches!(&built, Err(RuntimeError::Config(m)) if m.contains("storage")),
            "{:?}",
            built.err()
        );
    }

    #[test]
    fn the_default_limit_is_256() {
        let limit = |b: NodeBuilder| {
            let node = b
                .storage(storage())
                .register::<Counter>(AgentOptions::new(1))
                .build()
                .unwrap();
            node.limit.max().map(NonZeroUsize::get)
        };
        assert_eq!(DEFAULT_MAX_CONCURRENT_EFFECTS, 256);
        assert_eq!(limit(Node::builder()), Some(256));
        let two = Node::builder().max_concurrent_effects(NonZeroUsize::new(2));
        assert_eq!(limit(two), Some(2));
        assert_eq!(limit(Node::builder().max_concurrent_effects(None)), None);
    }

    #[test]
    fn name_defaults_to_agent_type() {
        let node = Node::builder()
            .storage(storage())
            .register::<Counter>(AgentOptions::new(2))
            .build()
            .unwrap();
        assert_eq!(node.agents[0].name, "counter");
        assert_eq!(node.agents[0].partitions, 2);
    }

    #[test]
    fn node_id_defaults_to_host_and_pid() {
        let build = |b: NodeBuilder| {
            b.storage(storage())
                .register::<Counter>(AgentOptions::new(1))
                .build()
                .unwrap()
        };
        let default = build(Node::builder());
        let suffix = format!("-{}", std::process::id());
        let host = default.node_id.strip_suffix(&suffix);
        assert!(host.is_some_and(|h| !h.is_empty()), "{}", default.node_id);
        assert_eq!(build(Node::builder().node_id("n-1")).node_id, "n-1");
    }

    #[test]
    fn build_rejects_incomplete_or_duplicate_registrations() {
        let no_storage = Node::builder()
            .register::<Counter>(AgentOptions::new(1))
            .build();
        assert!(matches!(no_storage, Err(RuntimeError::Config(_))));
        let no_agents = Node::builder().storage(storage()).build();
        assert!(matches!(no_agents, Err(RuntimeError::Config(_))));
        let twice = Node::builder()
            .storage(storage())
            .register::<Counter>(AgentOptions::new(1))
            .register::<Counter>(AgentOptions::new(1).name("counter"))
            .build();
        assert!(matches!(twice, Err(RuntimeError::Config(_))));
    }

    /// A tool named `name` taking any object.
    struct NoopTool(&'static str);

    impl Tool for NoopTool {
        fn name(&self) -> &str {
            self.0
        }
        fn semantics(&self) -> Semantics {
            Semantics::Idempotent
        }
        fn schema(&self) -> serde_json::Value {
            serde_json::json!({"type": "object"})
        }
        fn call<'a>(
            &'a self,
            _call: &'a ToolCall,
        ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ToolError>> + Send + 'a>>
        {
            Box::pin(async { Ok(serde_json::Value::Null) })
        }
    }

    #[test]
    fn allow_list_naming_an_unregistered_tool_fails_build() {
        let unknown = Node::builder()
            .storage(storage())
            .tool(Arc::new(NoopTool("lookup")))
            .register::<Counter>(AgentOptions::new(1).tools(["lookup", "transfer"]))
            .build();
        assert!(
            matches!(&unknown, Err(RuntimeError::Config(m)) if m.contains("transfer")),
            "{:?}",
            unknown.err()
        );

        let registered = Node::builder()
            .storage(storage())
            .tool(Arc::new(NoopTool("lookup")))
            .tool(Arc::new(NoopTool("transfer")))
            .register::<Counter>(AgentOptions::new(1).tools(["lookup", "transfer"]))
            .build()
            .unwrap();
        assert_eq!(
            registered.agents[0].allowed,
            AllowList::Only(["lookup".to_owned(), "transfer".to_owned()].into())
        );
        assert!(registered.tools.contains("transfer"));
    }

    #[test]
    fn default_allow_list_is_empty() {
        let node = Node::builder()
            .storage(storage())
            .tool(Arc::new(NoopTool("lookup")))
            .register::<Counter>(AgentOptions::new(1))
            .build()
            .unwrap();
        assert_eq!(node.agents[0].allowed, AllowList::Only(BTreeSet::new()));
        let call = ToolRequest {
            tool: "lookup".into(),
            args: serde_json::json!({}),
        };
        let rejected = node.tools.check(&node.agents[0].allowed, &call).err();
        assert_eq!(rejected, Some(RejectedCall::NotAllowed("lookup".into())));
    }

    #[test]
    fn queryable_http_tool_without_status_url_fails_build() {
        let build = |tool: truso_effects::HttpTool| {
            Node::builder()
                .storage(storage())
                .tool(Arc::new(tool))
                .register::<Counter>(AgentOptions::new(1))
                .build()
        };
        let tool = || {
            truso_effects::HttpTool::new(
                "refund",
                "http://127.0.0.1:9/refund",
                Semantics::Queryable,
                serde_json::json!({}),
            )
            .unwrap()
        };
        let bare = build(tool());
        assert!(
            matches!(&bare, Err(RuntimeError::Config(m)) if m.contains("refund") && m.contains("status URL")),
            "{:?}",
            bare.err()
        );
        build(tool().status_url("http://127.0.0.1:9/refund/status")).unwrap();
    }

    #[test]
    fn duplicate_tool_or_bad_schema_fails_build() {
        let twice = Node::builder()
            .storage(storage())
            .tool(Arc::new(NoopTool("lookup")))
            .tool(Arc::new(NoopTool("lookup")))
            .register::<Counter>(AgentOptions::new(1))
            .build();
        assert!(matches!(twice, Err(RuntimeError::Config(_))));

        struct BadSchema;
        impl Tool for BadSchema {
            fn name(&self) -> &str {
                "bad"
            }
            fn semantics(&self) -> Semantics {
                Semantics::AtMostOnce
            }
            fn schema(&self) -> serde_json::Value {
                serde_json::json!({"type": 12})
            }
            fn call<'a>(
                &'a self,
                _call: &'a ToolCall,
            ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ToolError>> + Send + 'a>>
            {
                Box::pin(async { Ok(serde_json::Value::Null) })
            }
        }
        let bad = Node::builder()
            .storage(storage())
            .tool(Arc::new(BadSchema))
            .register::<Counter>(AgentOptions::new(1))
            .build();
        assert!(matches!(bad, Err(RuntimeError::Config(_))));
    }

    #[test]
    fn snapshots_default_to_on() {
        let build = |opts: AgentOptions| {
            Node::builder()
                .storage(storage())
                .register::<Counter>(opts)
                .build()
                .unwrap()
        };
        let node = build(AgentOptions::new(1));
        assert_eq!(node.agents[0].snapshots, Some(SnapshotPolicy::default()));
        let policy = SnapshotPolicy {
            every: 5,
            max_lag: 0,
        };
        let node = build(AgentOptions::new(1).snapshots(Some(policy)));
        assert_eq!(node.agents[0].snapshots, Some(policy));
        let node = build(AgentOptions::new(1).snapshots(None));
        assert_eq!(node.agents[0].snapshots, None);
    }

    #[test]
    fn every_zero_fails_build() {
        let built = Node::builder()
            .storage(storage())
            .register::<Counter>(AgentOptions::new(1).snapshots(Some(SnapshotPolicy {
                every: 0,
                max_lag: 10,
            })))
            .build();
        assert!(
            matches!(&built, Err(RuntimeError::Config(m)) if m.contains("every")),
            "{:?}",
            built.err()
        );
    }

    #[test]
    fn conversation_policy_with_keep_recent_0_is_refused() {
        let policy = |keep_recent| truso_core::ConversationPolicy {
            keep_recent,
            ..truso_core::ConversationPolicy::new(Arc::new(truso_core::RollingSummariser {
                model: "m".into(),
                max_tokens: 64,
            }))
        };
        let build = |keep_recent| {
            Node::builder()
                .storage(storage())
                .register::<Counter>(AgentOptions::new(1).conversation(policy(keep_recent)))
                .build()
        };
        let built = build(0);
        assert!(
            matches!(&built, Err(RuntimeError::Config(m)) if m == "agent type \"counter\" has a \
                conversation policy with keep_recent = 0; it must be at least 1"),
            "{:?}",
            built.err()
        );
        let node = build(1).unwrap();
        let kept = node.agents[0].conversation.as_ref().expect("a policy");
        assert_eq!(kept.keep_recent, 1);
    }

    #[test]
    fn conversation_policy_with_max_turns_not_above_keep_recent_is_refused() {
        let policy = |max_turns, keep_recent| truso_core::ConversationPolicy {
            max_turns: Some(max_turns),
            keep_recent,
            ..truso_core::ConversationPolicy::new(Arc::new(truso_core::RollingSummariser {
                model: "m".into(),
                max_tokens: 64,
            }))
        };
        let build = |max_turns, keep_recent| {
            Node::builder()
                .storage(storage())
                .register::<Counter>(
                    AgentOptions::new(1).conversation(policy(max_turns, keep_recent)),
                )
                .build()
        };
        for (max_turns, keep_recent) in [(6, 8), (3, 3)] {
            let built = build(max_turns, keep_recent);
            let expected = format!(
                "agent type \"counter\" has a conversation policy with max_turns = {max_turns} \
                 and keep_recent = {keep_recent}; max_turns must be above keep_recent, or every \
                 conversation call compacts"
            );
            assert!(
                matches!(&built, Err(RuntimeError::Config(m)) if *m == expected),
                "{:?}",
                built.err()
            );
        }
        let node = build(4, 3).unwrap();
        let kept = node.agents[0].conversation.as_ref().expect("a policy");
        assert_eq!((kept.max_turns, kept.keep_recent), (Some(4), 3));
    }

    /// A summariser named `name`, otherwise the rolling one.
    struct Named(&'static str);

    impl Summariser for Named {
        fn name(&self) -> &str {
            self.0
        }

        fn request(
            &self,
            previous: Option<&str>,
            turns: &[truso_core::Message],
        ) -> truso_core::LlmRequest {
            rolling().request(previous, turns)
        }

        fn summary(&self, output: &truso_core::LlmOutput) -> Option<String> {
            rolling().summary(output)
        }

        fn render(&self, summary: &str) -> String {
            rolling().render(summary)
        }
    }

    fn rolling() -> truso_core::RollingSummariser {
        truso_core::RollingSummariser {
            model: "m".into(),
            max_tokens: 64,
        }
    }

    fn build_with(opts: AgentOptions) -> Result<Node, RuntimeError> {
        Node::builder()
            .storage(storage())
            .register::<Counter>(opts)
            .build()
    }

    /// A summariser whose `name` panics.
    struct NamePanics;

    impl Summariser for NamePanics {
        fn name(&self) -> &str {
            panic!("{}", crate::test_support::BOOM)
        }

        fn request(
            &self,
            previous: Option<&str>,
            turns: &[truso_core::Message],
        ) -> truso_core::LlmRequest {
            rolling().request(previous, turns)
        }

        fn summary(&self, output: &truso_core::LlmOutput) -> Option<String> {
            rolling().summary(output)
        }

        fn render(&self, summary: &str) -> String {
            rolling().render(summary)
        }
    }

    #[test]
    fn options_debug_survives_a_panicking_summariser_name() {
        let _silenced = crate::test_support::silence_boom();
        let opts = AgentOptions::new(1)
            .summariser(Arc::new(Named("other")))
            .summariser(Arc::new(NamePanics));
        let printed = format!("{opts:?}");
        assert!(
            printed.contains(r#"summarisers: ["other", "<name panicked>"]"#),
            "{printed}"
        );
        // Build refuses it, without panicking.
        let built = build_with(opts.conversation(ConversationPolicy::new(Arc::new(rolling()))));
        assert!(
            matches!(&built, Err(RuntimeError::Config(m)) if m.contains("whose name panics")),
            "{:?}",
            built.err()
        );
    }

    #[test]
    fn summariser_without_a_policy_is_refused() {
        let built = build_with(AgentOptions::new(1).summariser(Arc::new(Named("other"))));
        assert!(
            matches!(&built, Err(RuntimeError::Config(m)) if m == "agent type \"counter\" \
                registers a summariser without a conversation policy"),
            "{:?}",
            built.err()
        );
    }

    #[test]
    fn duplicate_summariser_name_is_refused() {
        let policy = || ConversationPolicy::new(Arc::new(rolling()));
        let refused = |opts: AgentOptions, name: &str| {
            let built = build_with(opts);
            let expected = format!("agent type \"counter\" has two summarisers named {name:?}");
            assert!(
                matches!(&built, Err(RuntimeError::Config(m)) if *m == expected),
                "{:?}",
                built.err()
            );
        };
        // Two registered, one named as the policy's own, one as one of its
        // others.
        refused(
            AgentOptions::new(1)
                .conversation(policy())
                .summariser(Arc::new(Named("other")))
                .summariser(Arc::new(Named("other"))),
            "other",
        );
        refused(
            AgentOptions::new(1)
                .summariser(Arc::new(Named("rolling")))
                .conversation(policy()),
            "rolling",
        );
        refused(
            AgentOptions::new(1)
                .conversation(policy().with(Arc::new(Named("other"))))
                .summariser(Arc::new(Named("other"))),
            "other",
        );
        // Distinct names: merged into the policy's others, in order, after
        // its own others.
        let node = build_with(
            AgentOptions::new(1)
                .summariser(Arc::new(Named("second")))
                .conversation(policy().with(Arc::new(Named("first"))))
                .summariser(Arc::new(Named("third"))),
        )
        .unwrap();
        let kept = node.agents[0].conversation.as_ref().expect("a policy");
        let names: Vec<&str> = kept.others.iter().map(|s| s.name()).collect();
        assert_eq!(names, ["first", "second", "third"]);
        assert!(kept.named("third").is_some());
    }

    #[test]
    fn store_defaults_to_redb_with_a_state_dir_else_memory() {
        let build = |b: NodeBuilder| {
            b.storage(storage())
                .register::<Counter>(AgentOptions::new(1))
                .build()
                .unwrap()
        };
        // No directory: the in-memory store (a disk store would fail without one).
        let memory = build(Node::builder());
        assert!((memory.store)("counter", 0).is_ok());

        let dir = std::env::temp_dir().join(format!("truso-node-store-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let disk = build(Node::builder().state_dir(&dir));
        drop((disk.store)("counter", 0).unwrap());
        let files = std::fs::read_dir(dir.join("counter").join("0")).map(|d| d.count());
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(
            files.is_ok_and(|n| n > 0),
            "no redb store in the state directory"
        );

        // A named store wins over the default.
        let named = build(Node::builder().state_dir(&dir).store(StoreKind::Memory));
        assert!((named.store)("counter", 0).is_ok());
        assert!(
            !dir.exists(),
            "the in-memory store wrote to the state directory"
        );
    }

    #[test]
    fn passivation_defaults_to_five_minutes_idle() {
        let build = |opts: AgentOptions| {
            let node = Node::builder()
                .storage(storage())
                .register::<Counter>(opts)
                .build()
                .unwrap();
            node.agents[0].passivation
        };
        assert_eq!(
            build(AgentOptions::new(1)),
            Passivation {
                idle_after: Some(Duration::from_secs(300)),
                max_resident: None,
                max_bytes: None,
            }
        );
        let off = AgentOptions::new(1).passivation(Passivation::off());
        assert_eq!(build(off), Passivation::off());
    }

    #[test]
    fn zero_limits_are_refused() {
        let build = |policy: Passivation| {
            Node::builder()
                .storage(storage())
                .register::<Counter>(AgentOptions::new(1).name("orders").passivation(policy))
                .build()
        };
        let no_agents = Passivation {
            max_resident: Some(0),
            ..Passivation::default()
        };
        let no_bytes = Passivation {
            max_bytes: Some(0),
            ..Passivation::default()
        };
        for (policy, limit) in [(no_agents, "max_resident"), (no_bytes, "max_bytes")] {
            let built = build(policy);
            assert!(
                matches!(&built, Err(RuntimeError::Config(m))
                    if m.contains("orders") && m.contains(limit)),
                "{limit}: {:?}",
                built.err()
            );
        }
        let least = Passivation {
            max_resident: Some(1),
            max_bytes: Some(1),
            ..Passivation::default()
        };
        assert!(build(least).is_ok());
    }
}
