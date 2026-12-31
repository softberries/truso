//! Executing the effects of committed steps, outside the transaction.
//!
//! An LLM or tool call runs in its own task, so the processing loop never
//! waits for it. Its outcome goes back to the agent as a command on the agent
//! type's commands topic, in the partition the call's intent was journaled
//! in, where `step` journals it. Since misplaced commands are dead-lettered
//! (decision 023) that is the partition the agent id hashes to; only a
//! journal written before could hold an intent elsewhere, and an outcome sent
//! there is dead-lettered as misplaced.
//!
//! An LLM call's output goes back as an `llm_result` command, as JSON, with
//! the latency this node measured. Each attempt is bounded by its provider's
//! timeout; a transient failure is retried after the backoff or the delay
//! the provider asked for, whichever is longer, but at most
//! [`MAX_RETRY_AFTER`]. A call that fails for good (a permanent error, or
//! transient errors on every attempt) goes back as an `llm_failed` command
//! carrying the error as its `truso-reason`, cut to
//! [`tools::MAX_OUTCOME_REASON`] bytes. An LLM call
//! is executed at least once: a call still pending when a partition is
//! recovered is run again, and `step` ignores any result or failure after
//! the first.
//!
//! With a blob store, an output whose JSON is longer than the blob threshold
//! is stored there and the `llm_result` command carries an empty payload and
//! a `truso-blob` header naming it (decision 038); if storing it fails after
//! its retries, nothing is sent and the call stays pending, as after a
//! failed send. An output over the blob store's limit cannot be stored, so
//! it too leaves the call pending. Without a blob store every output goes in
//! its command, whatever its size; a send the storage refuses leaves the
//! call pending.
//!
//! Tool calls run by their tool's declared semantics; see [`crate::tools`].
//!
//! A regeneration runs as an LLM call does, with the same provider, and
//! is cancelled with its partition: it reads the agent's journal, rebuilds
//! the turns and summarises them in chunks ([`crate::regenerate`]), then
//! sends one `llm_result`, or an `llm_failed` whose reason is a fixed
//! string ([`RegenError::reason`]), never a provider's text.
//!
//! A call of an encrypted agent type is dispatched with its agent's key,
//! captured at dispatch, if it has one: its outcome's payload and reason
//! are sealed before offload and send, and a `truso-enc` header names the
//! key ([`crate::crypt::seal_outcome`]). Every call of an encrypted type,
//! with a key or not, logs the kind and length of an error, never its text
//! ([`Secrecy`]).
//!
//! A node limits how many effects run at once
//! ([`crate::NodeBuilder::max_concurrent_effects`], default 256). LLM calls,
//! regenerations, `Idempotent` tool calls and a `Queryable` tool's status
//! question wait for a place, first come, first served, and hold it from
//! before the first attempt until the outcome is sent, pauses between
//! attempts included; the wait before a status question holds none. A call
//! bound to a moment, an `AtMostOnce` or `Queryable` tool call ordered by a
//! commit, is not limited: it never waits and takes no place, so it keeps no
//! other call waiting; a `Queryable` call's later status question waits like
//! any other. A rejection, `owner_changed`, a stray retry order and a timer
//! or wait timeout firing call nothing and take no place. A waiting call is
//! cancelled with its partition.
//!
//! The LLM calls and the `Idempotent` and `Queryable` tool calls of a
//! partition this node loses are cancelled ([`Dispatcher::cancel_partition`]):
//! its new owner deals with them. `AtMostOnce` tool calls are not: they
//! finish and send their outcome (decision 034).

use std::collections::HashMap;
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tracing::Instrument;
use truso_core::{
    AgentId, CallId, Codec, ConversationPolicy, EffectRequest, JsonCodec, LlmOutput, LlmRequest,
    Regeneration, ToolRequest,
};
use truso_effects::{
    AllowList, LlmError, LlmProvider, Semantics, ToolCall, ToolRegistry, truncate_reason,
};
use truso_storage::{CommandSink, JournalRead, Storage, StorageError, headers};

use crate::RuntimeError;
use crate::blobs::{self, Offload};
use crate::clock::Clock;
use crate::crypt::{self, Secrecy, Shown};
use crate::limit::EffectLimit;
use crate::regenerate::{self, RegenError};
use crate::timers::{Firing, What};
use crate::tools::{self, Origin, ToolExecutor};

/// Attempts at one LLM call while it fails with a transient error.
const MAX_LLM_ATTEMPTS: u32 = 5;
/// Pause after the first transient failure; doubled after each further one.
pub(crate) const LLM_RETRY_BACKOFF: Duration = Duration::from_millis(100);
/// Longest wait before a retry that a provider's requested delay
/// (`retry_after`) can impose: 60 s.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);

/// Runs the effects of one agent type, sending their outcomes to `S`: the
/// agent type's [`CommandSink`], or a fake in unit tests.
pub(crate) struct Dispatcher<S: ?Sized = dyn CommandSink> {
    /// This node's id, for logs.
    node_id: String,
    /// Agent type name, for logs.
    agent_type: String,
    /// The provider and the sink its results go to; `None` if the node has
    /// no LLM provider.
    llm: Option<LlmExecutor<S>>,
    /// What tool calls run with.
    tool_exec: Arc<ToolExecutor<S>>,
    /// What regenerations run with.
    regen: Arc<RegenSetup>,
    /// One permit: the regeneration reading its journal partition, which
    /// holds a whole copy of it until the turns are rebuilt.
    regen_reads: Arc<Semaphore>,
    /// The node's tools.
    tools: ToolRegistry,
    /// The tools the agent type may call.
    allowed: AllowList,
    /// Calls running in this process.
    in_flight: InFlight,
    /// Running calls that a lost partition cancels, by the commands
    /// partition their intent is journaled in: LLM calls, `Idempotent` and
    /// `Queryable` tool calls, and rejections being sent. Dropping the
    /// dispatcher aborts them; their calls stay pending in the journal and
    /// are dealt with at the next recovery.
    tasks: HashMap<i32, JoinSet<()>>,
    /// Running `AtMostOnce` tool calls, of any partition: never cancelled
    /// with their partition (decision 034), aborted only when the dispatcher
    /// is dropped.
    kept: JoinSet<()>,
    /// Whether the missing provider has been reported.
    reported_no_provider: bool,
    /// Where firings go: the agent type's commands.
    sink: Arc<S>,
    /// The queue of each partition's firing sender task ([`Dispatcher::fire`]).
    firers: HashMap<i32, mpsc::UnboundedSender<QueuedFiring>>,
    /// Times the end of each firing's send.
    clock: Arc<dyn Clock>,
}

/// A firing in a sender task's queue or being sent. Dropping it ends its
/// send ([`crate::timers::Sending`]), however it goes: sent, failed, or
/// lost with its sender task.
struct QueuedFiring {
    firing: Firing,
    clock: Arc<dyn Clock>,
}

impl Drop for QueuedFiring {
    fn drop(&mut self) {
        self.firing.sending.end(self.clock.monotonic());
    }
}

/// What an LLM call task needs.
struct LlmExecutor<S: ?Sized> {
    provider: Arc<dyn LlmProvider>,
    sink: Arc<S>,
    /// Times each attempt, for the output's latency.
    clock: Arc<dyn Clock>,
    /// Where a response over the threshold goes; `None` sends every
    /// response in its command.
    blobs: Option<Offload>,
    /// The node's limit on concurrent effects.
    limit: EffectLimit,
}

impl<S: ?Sized> Clone for LlmExecutor<S> {
    fn clone(&self) -> Self {
        LlmExecutor {
            provider: Arc::clone(&self.provider),
            sink: Arc::clone(&self.sink),
            clock: Arc::clone(&self.clock),
            blobs: self.blobs.clone(),
            limit: self.limit.clone(),
        }
    }
}

impl Dispatcher {
    /// A dispatcher for agent type `agent_type` on node `node_id`, sending
    /// outcomes to its commands in `storage`; tool calls run with `tools`,
    /// and regenerations read the journal of `storage` and summarise with
    /// the summarisers of `policy`, the agent type's conversation policy.
    /// The command sink is always created: a node without tools still sends
    /// the rejection of a tool call.
    pub fn new(
        storage: &dyn Storage,
        node_id: &str,
        agent_type: &str,
        provider: Option<Arc<dyn LlmProvider>>,
        tools: ToolSetup,
        policy: Option<ConversationPolicy>,
    ) -> Result<Self, RuntimeError> {
        let sink = storage.command_sink(agent_type)?;
        let regen = RegenSetup {
            journal: storage.reader(),
            policy,
        };
        Ok(Dispatcher::with_sink(
            node_id, agent_type, provider, sink, tools, regen,
        ))
    }
}

/// What a dispatcher runs regenerations with; the blob store they read
/// payloads from is that of [`ToolSetup::blobs`].
pub(crate) struct RegenSetup {
    /// Reads the journal a regeneration rebuilds the turns from.
    pub journal: Arc<dyn JournalRead>,
    /// The agent type's conversation policy: the summarisers a regeneration
    /// may name, and `keep_recent`, the turns per summary call. `None`
    /// knows no summariser.
    pub policy: Option<ConversationPolicy>,
}

/// What a dispatcher runs LLM and tool calls with.
pub(crate) struct ToolSetup {
    /// The node's tools.
    pub registry: ToolRegistry,
    /// The tools the agent type may call.
    pub allowed: AllowList,
    /// Times the start window of `Queryable` tool calls and the latency of
    /// LLM calls.
    pub clock: Arc<dyn Clock>,
    /// The largest tool result, in bytes of JSON, delivered as a result
    /// without a blob store.
    pub max_result: usize,
    /// Where LLM and tool results over the threshold go; `None` sends every
    /// result in its command.
    pub blobs: Option<Offload>,
    /// The node's limit on concurrent effects.
    pub limit: EffectLimit,
}

impl<S: OutcomeSink + ?Sized + 'static> Dispatcher<S> {
    /// A dispatcher sending outcomes to `sink`.
    pub(crate) fn with_sink(
        node_id: &str,
        agent_type: &str,
        provider: Option<Arc<dyn LlmProvider>>,
        sink: Arc<S>,
        tools: ToolSetup,
        regen: RegenSetup,
    ) -> Self {
        let llm = provider.map(|provider| LlmExecutor {
            provider,
            sink: Arc::clone(&sink),
            clock: Arc::clone(&tools.clock),
            blobs: tools.blobs.clone(),
            limit: tools.limit.clone(),
        });
        let clock = Arc::clone(&tools.clock);
        let tool_exec = Arc::new(ToolExecutor::new(
            Arc::clone(&sink),
            tools.clock,
            tools.max_result,
            tools.blobs,
            tools.limit,
        ));
        Dispatcher {
            node_id: node_id.to_owned(),
            agent_type: agent_type.to_owned(),
            llm,
            tool_exec,
            regen: Arc::new(regen),
            regen_reads: Arc::new(Semaphore::new(1)),
            tools: tools.registry,
            allowed: tools.allowed,
            in_flight: InFlight::default(),
            tasks: HashMap::new(),
            kept: JoinSet::new(),
            reported_no_provider: false,
            sink,
            firers: HashMap::new(),
            clock,
        }
    }

    /// Queues `firing`, a timer or wait timeout of an agent of `partition`
    /// that came due, to be sent to that partition, keyed by the agent id,
    /// and returns without waiting for it: a command with an empty payload
    /// and the headers `truso-kind: timer_fired`, `truso-timer-id` and
    /// `truso-due`, or `truso-kind: wait_timed_out`, `truso-wait-id` and
    /// `truso-due`.
    ///
    /// A partition's firings are sent one at a time, in the order queued,
    /// by one sender task on the partition's task set ([`send_firings`]):
    /// storage gets them in the order the wheel returned them, across
    /// passes too. Losing the partition cancels the task and drops what is
    /// queued. A failed send is logged at debug level, by agent and due
    /// time, and left to the wheel's resend; the next firing is sent after
    /// it. The wheel is told when each send ended, and returns a firing
    /// again only after that, so the queue holds each firing at most once.
    pub fn fire(&mut self, partition: i32, firing: Firing) {
        self.reap();
        let firing = QueuedFiring {
            firing,
            clock: Arc::clone(&self.clock),
        };
        let firing = match self.firers.get(&partition) {
            Some(queue) => match queue.send(firing) {
                Ok(()) => return,
                // The sender task is gone (it panicked): start another.
                Err(mpsc::error::SendError(firing)) => firing,
            },
            None => firing,
        };
        let (queue, queued) = mpsc::unbounded_channel();
        // Cannot fail: the receiver is alive.
        let _ = queue.send(firing);
        let sink = Arc::clone(&self.sink);
        let (node_id, agent_type) = (self.node_id.clone(), self.agent_type.clone());
        self.tasks.entry(partition).or_default().spawn(async move {
            send_firings(sink.as_ref(), &node_id, &agent_type, partition, queued).await;
        });
        self.firers.insert(partition, queue);
    }

    /// Starts executing `effect` for `agent_id`, whose intent is journaled in
    /// `partition`, and returns without waiting for it. `origin` says how
    /// the call came to be dispatched. The outcome is sent to that
    /// partition, sealed with `secrecy.key` if one is given (the agent's
    /// key, captured now, for an encrypted type); with `secrecy.hidden` the
    /// call's log lines show no request content, error or reason text, only
    /// their kind and length. A call already running in this process is not
    /// started again.
    pub fn dispatch(
        &mut self,
        agent_id: &AgentId,
        partition: i32,
        effect: EffectRequest,
        origin: Origin,
        secrecy: Secrecy,
    ) {
        self.reap();
        let (call_id, job) = match effect {
            EffectRequest::Llm { call_id, request } => (call_id, Job::Llm(request)),
            EffectRequest::Tool {
                call_id,
                request,
                retries,
            } => {
                let call = ToolDispatch {
                    call_id,
                    request,
                    retries,
                    origin,
                    secrecy,
                };
                self.dispatch_tool(agent_id, partition, call);
                return;
            }
            EffectRequest::Regenerate {
                call_id,
                regeneration,
            } => (call_id, Job::Regenerate(regeneration)),
        };
        let Some(llm) = self.llm.clone() else {
            if !self.reported_no_provider {
                self.reported_no_provider = true;
                tracing::error!(
                    node_id = self.node_id,
                    agent_type = self.agent_type,
                    partition,
                    agent = %agent_id,
                    %call_id,
                    "no LLM provider configured; LLM calls and regenerations stay pending"
                );
            }
            return;
        };
        let Some(guard) = self.in_flight.claim(&call_id) else {
            tracing::debug!(
                node_id = self.node_id,
                agent_type = self.agent_type,
                partition,
                agent = %agent_id,
                %call_id,
                "LLM call already running; not starting it again"
            );
            return;
        };
        let agent_id = agent_id.clone();
        let tasks = self.tasks.entry(partition).or_default();
        match job {
            Job::Llm(request) => {
                let span = tracing::info_span!(
                    "llm_call",
                    node_id = self.node_id,
                    agent_type = self.agent_type,
                    partition,
                    agent = %agent_id,
                    %call_id
                );
                tasks.spawn(
                    async move {
                        let _guard = guard;
                        run_llm_call(&llm, &agent_id, partition, &call_id, &request, &secrecy)
                            .await;
                    }
                    .instrument(span),
                );
            }
            Job::Regenerate(regeneration) => {
                // The summariser's name, like a tool's, is not logged for an
                // encrypted type.
                let span = tracing::info_span!(
                    "regeneration",
                    node_id = self.node_id,
                    agent_type = self.agent_type,
                    partition,
                    agent = %agent_id,
                    %call_id,
                    generator = (!secrecy.hidden).then_some(regeneration.generator.as_str())
                );
                let job = RegenJob {
                    llm,
                    setup: Arc::clone(&self.regen),
                    reads: Arc::clone(&self.regen_reads),
                    agent_type: self.agent_type.clone(),
                };
                tasks.spawn(
                    async move {
                        let _guard = guard;
                        let call = (agent_id, partition, call_id);
                        run_regeneration(&job, &call, &regeneration, &secrecy).await;
                    }
                    .instrument(span),
                );
            }
        }
    }

    /// Starts tool call `call` of `agent_id`: checks it against the
    /// registry and the allow-list, then runs it, or sends its rejection
    /// ([`tools::reject`]), in a task. An `AtMostOnce` call's task is kept
    /// apart, so that [`Dispatcher::cancel_partition`] does not abort it.
    fn dispatch_tool(&mut self, agent_id: &AgentId, partition: i32, call: ToolDispatch) {
        let ToolDispatch {
            call_id,
            request,
            retries,
            origin,
            secrecy,
        } = call;
        let exec = Arc::clone(&self.tool_exec);
        let Some(claim) = self.in_flight.claim(&call_id) else {
            // A `ToolRetry` committed while the call runs (for one, while a
            // recovery waits): its order is spent, so the running task's own
            // `tool_retry`, if any, must order the retry after it.
            match origin {
                Origin::Committed { .. } => {
                    self.in_flight.overtaken(&call_id, retries);
                    tracing::debug!(
                        retries,
                        node_id = self.node_id,
                        agent_type = self.agent_type,
                        partition,
                        agent = %agent_id,
                        %call_id,
                        "tool call already running; not starting it again"
                    );
                }
                // For one, an `AtMostOnce` call still running from before
                // this node lost and regained the partition: its kept task
                // sends the outcome.
                Origin::Recovered { .. } => tracing::info!(
                    retries,
                    node_id = self.node_id,
                    agent_type = self.agent_type,
                    partition,
                    agent = %agent_id,
                    %call_id,
                    "tool call found pending at takeover is still running in this process; not starting it again"
                ),
            }
            return;
        };
        // The tool's name is part of the request, which an encrypted call
        // does not log.
        let span = tracing::info_span!(
            "tool_call",
            node_id = self.node_id,
            agent_type = self.agent_type,
            partition,
            agent = %agent_id,
            %call_id,
            tool = (!secrecy.hidden).then_some(request.tool.as_str())
        );
        let agent_id = agent_id.clone();
        let tool = match self.tools.check(&self.allowed, &request) {
            Ok(tool) => tool,
            Err(rejected) => {
                self.tasks.entry(partition).or_default().spawn(
                    async move {
                        let call = tools::Rejected {
                            agent_id: &agent_id,
                            partition,
                            call_id: &call_id,
                            rejected: &rejected,
                            origin,
                            secrecy: &secrecy,
                        };
                        tools::reject(&exec, &call, claim).await;
                    }
                    .instrument(span),
                );
                return;
            }
        };
        let tasks = match tool.semantics() {
            Semantics::AtMostOnce => &mut self.kept,
            Semantics::Idempotent | Semantics::Queryable => {
                self.tasks.entry(partition).or_default()
            }
        };
        let call = ToolCall {
            call_id,
            agent_id,
            args: request.args,
        };
        tasks.spawn(
            async move {
                let run = tools::Run {
                    partition,
                    retries,
                    origin,
                    secrecy: &secrecy,
                };
                tools::execute(&exec, tool.as_ref(), &call, &run, claim).await;
            }
            .instrument(span),
        );
    }

    /// Aborts the running calls whose intent is journaled in `partition`,
    /// except `AtMostOnce` tool calls, and the partition's firing sends
    /// ([`Dispatcher::fire`]), and waits until they have stopped, so
    /// none of them starts sending an outcome after this returns and each
    /// can be started again. An outcome already handed to the producer may
    /// still be delivered; `step` ignores it if the new owner's arrives
    /// first. For a partition this node no longer owns: its new owner deals
    /// with the calls at recovery. `AtMostOnce` calls run on and send their
    /// outcome (decision 034).
    pub async fn cancel_partition(&mut self, partition: i32) {
        // Finished tasks go first, so only running ones are counted. The
        // firing sender task, unless it panicked (its queue is closed then),
        // is in the set but is no call; queued firings go with it.
        self.reap();
        let firer = self
            .firers
            .remove(&partition)
            .is_some_and(|queue| !queue.is_closed());
        let Some(mut tasks) = self.tasks.remove(&partition) else {
            return;
        };
        let running = tasks.len().saturating_sub(usize::from(firer));
        tasks.shutdown().await;
        if running > 0 {
            tracing::info!(
                node_id = self.node_id,
                agent_type = self.agent_type,
                partition,
                cancelled = running,
                "calls of a partition this node lost cancelled"
            );
        }
    }

    /// Collects finished call tasks, so the sets do not grow without bound.
    fn reap(&mut self) {
        for (partition, tasks) in &mut self.tasks {
            while let Some(joined) = tasks.try_join_next() {
                if let Err(e) = joined {
                    tracing::error!(
                        node_id = self.node_id,
                        agent_type = self.agent_type,
                        partition,
                        error = %e,
                        "call task failed"
                    );
                }
            }
        }
        self.tasks.retain(|_, tasks| !tasks.is_empty());
        while let Some(joined) = self.kept.try_join_next() {
            if let Err(e) = joined {
                tracing::error!(
                    node_id = self.node_id,
                    agent_type = self.agent_type,
                    error = %e,
                    "at-most-once tool call task failed"
                );
            }
        }
    }
}

/// What an LLM-provider task of [`Dispatcher::dispatch`] runs.
enum Job {
    /// An LLM call with this request.
    Llm(LlmRequest),
    /// A regeneration ([`run_regeneration`]).
    Regenerate(Regeneration),
}

/// What a regeneration task needs.
struct RegenJob<S: ?Sized> {
    /// The provider, the sink, the clock and the blob store (read for the
    /// journal's payloads, written for a large outcome).
    llm: LlmExecutor<S>,
    /// The journal and the policy.
    setup: Arc<RegenSetup>,
    /// The dispatcher's permit to read a journal partition
    /// ([`Dispatcher::regen_reads`]).
    reads: Arc<Semaphore>,
    /// Agent type name: its journal is read.
    agent_type: String,
}

/// A tool call to dispatch: the effect's fields, how it came to be
/// dispatched and how its outcome and log lines are protected.
struct ToolDispatch {
    call_id: CallId,
    request: ToolRequest,
    /// How many times the call had been ordered to run again.
    retries: u32,
    origin: Origin,
    secrecy: Secrecy,
}

/// Where the outcome of a call goes: the agent type's commands.
pub(crate) trait OutcomeSink: Send + Sync {
    /// Sends one record keyed by `agent_id` to commands partition `partition`.
    fn send(
        &self,
        partition: i32,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> impl Future<Output = Result<(), StorageError>> + Send;
}

impl OutcomeSink for dyn CommandSink {
    async fn send(
        &self,
        partition: i32,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(), StorageError> {
        self.send_to_partition(partition, agent_id, payload, headers)
            .await
            .map(|_| ())
    }
}

/// Sends the firings `queued` for commands partition `partition` to
/// `sink`, one at a time in the order queued, until the queue's sender is
/// dropped. A send that fails is logged at debug level, without the timer
/// id, and the next one is sent: the wheel sends a firing not consumed
/// again later.
async fn send_firings<S: OutcomeSink + ?Sized>(
    sink: &S,
    node_id: &str,
    agent_type: &str,
    partition: i32,
    mut queued: mpsc::UnboundedReceiver<QueuedFiring>,
) {
    while let Some(queued) = queued.recv().await {
        let firing = &queued.firing;
        let span = tracing::debug_span!(
            "firing",
            node_id,
            agent_type,
            partition,
            agent = %firing.agent_id,
            due = firing.due.as_millis(),
        );
        send_firing(sink, partition, firing).instrument(span).await;
    }
}

/// Sends one firing; see [`send_firings`].
async fn send_firing<S: OutcomeSink + ?Sized>(sink: &S, partition: i32, firing: &Firing) {
    let due = firing.due.as_millis().to_string();
    let (kind, id_header, id) = match &firing.what {
        What::Timer(id) => (headers::KIND_TIMER_FIRED, headers::TIMER_ID, id.as_str()),
        What::Wait(wait) => (
            headers::KIND_WAIT_TIMED_OUT,
            headers::WAIT_ID,
            wait.as_str(),
        ),
    };
    let record_headers = [
        (headers::KIND, kind),
        (id_header, id),
        (headers::DUE, due.as_str()),
    ];
    let agent_id = firing.agent_id.as_str();
    if let Err(e) = sink.send(partition, agent_id, &[], &record_headers).await {
        tracing::debug!(
            kind,
            error = %e,
            "sending a firing failed; it is sent again later"
        );
    }
}

/// Runs one LLM call and sends its outcome to the agent, in commands
/// partition `partition`: an `llm_result` with the output as JSON, or an
/// `llm_failed` with the error once the call has failed for good, protected
/// as `secrecy` says. If the send fails, the call stays pending and is run
/// again at the next recovery. The call holds a permit of the node's limit
/// from before its first attempt until its outcome is sent.
async fn run_llm_call<S: OutcomeSink + ?Sized>(
    llm: &LlmExecutor<S>,
    agent_id: &AgentId,
    partition: i32,
    call_id: &CallId,
    req: &LlmRequest,
    secrecy: &Secrecy,
) {
    let _permit = llm.limit.acquire_logged(llm.clock.as_ref()).await;
    let outcome = complete_with_retry(
        llm.provider.as_ref(),
        req,
        LLM_RETRY_BACKOFF,
        llm.clock.as_ref(),
        secrecy.hidden,
    )
    .await;
    let blobs = llm.blobs.as_ref();
    send_outcome(
        llm.sink.as_ref(),
        blobs,
        agent_id,
        partition,
        call_id,
        outcome,
        secrecy,
    )
    .await;
}

/// Runs regeneration `regeneration`, call `call` (agent id, commands
/// partition, call id), and sends its outcome to the agent as an LLM call's
/// is ([`send_outcome`], protected as `secrecy` says): an `llm_result` with
/// the last summary call's output, or an `llm_failed` whose reason is the
/// fixed string of its [`RegenError`].
///
/// The summariser is the policy's of the regeneration's name; none is
/// [`RegenError::UnknownGenerator`], before anything is read. The turns are
/// read from the agent's journal partition ([`regenerate::read_turns`],
/// opened with `secrecy.key`), one regeneration of the dispatcher at a time
/// (`job.reads`, released once the turns are rebuilt), and summarised
/// `keep_recent` turns per call ([`regenerate::summarise`]); its log lines
/// never show a provider error's text, whatever the type. If the journal
/// (after its retries) or a blob cannot be read, the failure is logged and
/// nothing is sent: the call stays pending and is run again at the next
/// recovery, as after a failed send. The whole regeneration, its outcome's
/// send included, holds one permit of the node's limit.
async fn run_regeneration<S: OutcomeSink + ?Sized>(
    job: &RegenJob<S>,
    call: &(AgentId, i32, CallId),
    regeneration: &Regeneration,
    secrecy: &Secrecy,
) {
    let (agent_id, partition, call_id) = call;
    let llm = &job.llm;
    let _permit = llm.limit.acquire_logged(llm.clock.as_ref()).await;
    let policy = job.setup.policy.as_ref();
    // `name` is the summarisers' code: it may panic.
    let named = policy.and_then(|policy| {
        panic::catch_unwind(AssertUnwindSafe(|| {
            policy.named(&regeneration.generator).cloned()
        }))
        .ok()
        .flatten()
        .map(|summariser| (policy, summariser))
    });
    let outcome = match named {
        None => Err(RegenError::UnknownGenerator),
        Some((policy, summariser)) => {
            // Never closed: the permit is always granted in the end.
            let reading = job.reads.acquire().await;
            let read = regenerate::read_turns(
                job.setup.journal.as_ref(),
                llm.blobs.as_ref().map(|blobs| blobs.store.as_ref()),
                &job.agent_type,
                *partition,
                agent_id,
                regeneration.cut_seq,
                secrecy.key.as_ref(),
            )
            .await;
            // The partition's records are dropped: the next may read.
            drop(reading);
            match read {
                Ok(Ok(turns)) => {
                    regenerate::summarise(
                        llm.provider.as_ref(),
                        summariser.as_ref(),
                        &turns,
                        policy.keep_recent,
                        llm.clock.as_ref(),
                        true,
                    )
                    .await
                }
                Ok(Err(failed)) => Err(failed),
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "reading the journal of a regeneration failed; the regeneration stays pending"
                    );
                    return;
                }
            }
        }
    };
    send_outcome(
        llm.sink.as_ref(),
        llm.blobs.as_ref(),
        agent_id,
        *partition,
        call_id,
        outcome,
        secrecy,
    )
    .await;
}

/// Why a call failed, as its `llm_failed` outcome tells the agent.
enum Failure {
    /// The provider's error: its text, cut to size, is the reason.
    Llm(LlmError),
    /// A regeneration's failure: its fixed reason ([`RegenError::reason`]),
    /// never content.
    Regen(RegenError),
}

impl From<LlmError> for Failure {
    fn from(e: LlmError) -> Self {
        Failure::Llm(e)
    }
}

impl From<RegenError> for Failure {
    fn from(e: RegenError) -> Self {
        Failure::Regen(e)
    }
}

/// The kind of an LLM error, which a log line of an encrypted call shows
/// in place of its text.
pub(crate) fn llm_error_kind(e: &LlmError) -> &'static str {
    match e {
        LlmError::Transient { .. } => "transient",
        LlmError::Permanent(_) => "permanent",
    }
}

/// Sends the outcome of call `call_id` to `sink`. A failure's reason is the
/// provider error's text cut to [`tools::MAX_OUTCOME_REASON`] bytes, so the
/// outcome is never too large for its reason, or a regeneration's fixed
/// reason. With `secrecy.key`, the payload (even empty) and the
/// reason are then sealed ([`crypt::seal_outcome`]) and a `truso-enc`
/// header names the key; if sealing fails, nothing is sent and the call
/// stays pending. With `secrecy.hidden` the failure is logged by kind and
/// length. An output whose JSON (sealed, with a key) is longer than the
/// threshold of `blobs`,
/// if set, is stored there and sent as a reference (decision 038); if storing
/// it fails, nothing is sent, as when the send fails: the call stays pending.
async fn send_outcome(
    sink: &(impl OutcomeSink + ?Sized),
    blobs: Option<&Offload>,
    agent_id: &AgentId,
    partition: i32,
    call_id: &CallId,
    outcome: Result<LlmOutput, impl Into<Failure>>,
    secrecy: &Secrecy,
) {
    let outcome = outcome.map_err(Into::into).and_then(|output| {
        JsonCodec::encode(&output).map_err(|e| {
            Failure::Llm(LlmError::Permanent(format!(
                "LLM output encoding failed: {e}"
            )))
        })
    });
    let (kind, mut payload, mut reason) = match outcome {
        Ok(payload) => (headers::KIND_LLM_RESULT, payload, None),
        Err(Failure::Regen(failed)) => {
            let reason = failed.reason();
            tracing::warn!(
                reason,
                "regeneration failed; sending the failure to the agent"
            );
            (
                headers::KIND_LLM_FAILED,
                Vec::new(),
                Some(reason.to_owned()),
            )
        }
        Err(Failure::Llm(e)) => {
            let text = e.to_string();
            let error = Shown {
                hidden: secrecy.hidden,
                kind: llm_error_kind(&e),
                text: &text,
            };
            tracing::warn!(%error, "LLM call failed; sending the failure to the agent");
            let reason = truncate_reason(&text, tools::MAX_OUTCOME_REASON).into_owned();
            (headers::KIND_LLM_FAILED, Vec::new(), Some(reason))
        }
    };
    let enc = match &secrecy.key {
        None => None,
        Some(key) => match crypt::seal_outcome(key, agent_id, call_id, &mut payload, &mut reason) {
            Ok(enc) => Some(enc),
            Err(error) => {
                tracing::error!(
                    %error,
                    kind,
                    "encrypting the LLM call outcome failed; the call stays pending"
                );
                return;
            }
        },
    };
    let encrypted = enc.is_some();
    let blob = match blobs::offload_outcome(
        blobs,
        &mut payload,
        JsonCodec::NAME,
        encrypted,
        call_id,
    )
    .await
    {
        Ok(blob) => blob,
        Err(error) => {
            tracing::error!(
                %error,
                kind,
                "storing the LLM output in the blob store failed; the call stays pending"
            );
            return;
        }
    };
    let mut record_headers = vec![
        (headers::KIND, kind),
        (headers::CALL_ID, call_id.as_str()),
        (headers::CODEC, JsonCodec::NAME),
    ];
    if let Some(reason) = &reason {
        record_headers.push((headers::REASON, reason));
    }
    if let Some(blob) = &blob {
        record_headers.push((headers::BLOB, blob));
    }
    if let Some(enc) = &enc {
        record_headers.push((headers::ENC, enc));
    }
    let sent = sink
        .send(partition, agent_id.as_str(), &payload, &record_headers)
        .await;
    if let Err(e) = sent {
        tracing::warn!(error = %e, kind, "sending the LLM call outcome failed; the call stays pending");
    }
}

/// Calls `provider`, retrying transient errors with exponential backoff
/// starting at `backoff`, for at most [`MAX_LLM_ATTEMPTS`] attempts. Each
/// attempt is bounded by [`LlmProvider::timeout`]; one that runs over it is
/// a transient error. The wait before a retry is the backoff or the delay
/// the provider asked for, whichever is longer, but at most
/// [`MAX_RETRY_AFTER`]. The output's latency is the successful attempt's
/// time on `clock`. Returns the last error if a permanent error occurs or
/// every attempt fails. With `hidden` (an encrypted call) a retry's log line
/// shows the error's length, not its text.
pub(crate) async fn complete_with_retry(
    provider: &dyn LlmProvider,
    req: &LlmRequest,
    backoff: Duration,
    clock: &dyn Clock,
    hidden: bool,
) -> Result<LlmOutput, LlmError> {
    let mut attempt = 1;
    let mut pause = backoff;
    loop {
        let timeout = provider.timeout();
        let started = clock.monotonic();
        let result = match tokio::time::timeout(timeout, provider.complete(req)).await {
            Ok(result) => result,
            Err(_) => Err(LlmError::Transient {
                reason: format!("call timed out after {timeout:?}"),
                retry_after: None,
            }),
        };
        match result {
            Ok(mut output) => {
                let took = clock.monotonic().saturating_sub(started);
                output.latency_ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX);
                return Ok(output);
            }
            Err(LlmError::Transient {
                reason,
                retry_after,
            }) if attempt < MAX_LLM_ATTEMPTS => {
                let wait = pause
                    .max(retry_after.unwrap_or_default())
                    .min(MAX_RETRY_AFTER);
                let reason = Shown {
                    hidden,
                    kind: "transient",
                    text: &reason,
                };
                tracing::warn!(attempt, %reason, ?wait, "transient LLM error; retrying");
                tokio::time::sleep(wait).await;
                pause *= 2;
                attempt += 1;
            }
            Err(e) => return Err(e),
        }
    }
}

/// The ids of the calls running in this process, each with the highest
/// `retries` of a `Committed` dispatch of it refused while it ran.
#[derive(Clone, Default)]
struct InFlight(Arc<Mutex<HashMap<CallId, u32>>>);

impl InFlight {
    /// Marks `call_id` as running until the returned guard is dropped, or
    /// returns `None` if it is already running.
    fn claim(&self, call_id: &CallId) -> Option<InFlightGuard> {
        let mut ids = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if ids.contains_key(call_id) {
            return None;
        }
        ids.insert(call_id.clone(), 0);
        Some(InFlightGuard {
            set: self.clone(),
            call_id: call_id.clone(),
            released: false,
        })
    }

    /// Records that a `Committed` dispatch of running call `call_id`, with
    /// `retries`, was refused.
    fn overtaken(&self, call_id: &CallId, retries: u32) {
        let mut ids = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(highest) = ids.get_mut(call_id) {
            *highest = (*highest).max(retries);
        }
    }
}

/// Keeps a call marked as running; dropping it clears the mark and the
/// record of refused dispatches.
pub(crate) struct InFlightGuard {
    set: InFlight,
    call_id: CallId,
    /// Whether [`InFlightGuard::release`] already cleared the mark.
    released: bool,
}

impl InFlightGuard {
    /// Clears the mark and returns the highest `retries` of a `Committed`
    /// dispatch of this call refused while it was held (0 if none), under
    /// one lock: a dispatch refused before this is counted, and one after
    /// it finds the call free and runs.
    pub(crate) fn release(mut self) -> u32 {
        let mut ids = self.set.0.lock().unwrap_or_else(PoisonError::into_inner);
        let overtaken = ids.remove(&self.call_id).unwrap_or(0);
        drop(ids);
        self.released = true;
        overtaken
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        let mut ids = self.set.0.lock().unwrap_or_else(PoisonError::into_inner);
        ids.remove(&self.call_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU32, Ordering};

    use crate::clock::TestClock;
    use truso_crypt::{Aad, AgentKey, EncHeader, open, open_text};
    use truso_kafka::{KafkaConfig, KafkaStorage};

    /// What a [`Scripted`] call does.
    enum Reply {
        /// Advances the clock by this much, then returns the result.
        After(Duration, Result<LlmOutput, LlmError>),
        /// Takes this long in tokio's time, then returns the result.
        Slow(Duration, Result<LlmOutput, LlmError>),
        /// Never ends.
        Hang,
    }

    /// A provider returning scripted replies, then transient errors.
    #[derive(Default)]
    struct Scripted {
        replies: Mutex<VecDeque<Reply>>,
        calls: AtomicU32,
        /// Calls running now.
        running: Arc<AtomicU32>,
        /// The most calls running at once so far.
        most_running: AtomicU32,
        clock: TestClock,
        timeout: Option<Duration>,
    }

    impl Scripted {
        fn new(results: impl IntoIterator<Item = Result<LlmOutput, LlmError>>) -> Self {
            Scripted::replies(results.into_iter().map(|r| Reply::After(Duration::ZERO, r)))
        }

        fn replies(replies: impl IntoIterator<Item = Reply>) -> Self {
            Scripted {
                replies: Mutex::new(replies.into_iter().collect()),
                ..Scripted::default()
            }
        }

        /// Runs one call against this provider, with its clock.
        async fn call(&self) -> Result<LlmOutput, LlmError> {
            complete_with_retry(self, &req(), LLM_RETRY_BACKOFF, &self.clock, false).await
        }
    }

    impl LlmProvider for Scripted {
        fn complete<'a>(
            &'a self,
            _req: &'a LlmRequest,
        ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_running.fetch_max(now, Ordering::SeqCst);
            let running = Running(Arc::clone(&self.running));
            let next = self.replies.lock().unwrap().pop_front();
            Box::pin(async move {
                let _running = running;
                match next {
                    Some(Reply::After(took, result)) => {
                        self.clock.advance(took);
                        result
                    }
                    Some(Reply::Slow(took, result)) => {
                        tokio::time::sleep(took).await;
                        result
                    }
                    Some(Reply::Hang) => std::future::pending().await,
                    None => Err(transient_err("down", None)),
                }
            })
        }

        fn timeout(&self) -> Duration {
            self.timeout.unwrap_or(truso_effects::LLM_TIMEOUT)
        }
    }

    fn req() -> LlmRequest {
        LlmRequest::prompt("m", "p", 16)
    }

    /// An output of one text block `text`, as a provider returns it.
    fn output(text: &str) -> LlmOutput {
        LlmOutput {
            message: truso_core::Message {
                role: truso_core::Role::Assistant,
                content: vec![truso_core::Block::Text { text: text.into() }],
            },
            stop: truso_core::StopReason::EndTurn,
            usage: truso_core::Usage {
                input_tokens: 2,
                output_tokens: 1,
            },
            model: "m-1".into(),
            latency_ms: 0,
        }
    }

    fn ok(text: &str) -> Result<LlmOutput, LlmError> {
        Ok(output(text))
    }

    fn transient_err(reason: &str, retry_after: Option<Duration>) -> LlmError {
        LlmError::Transient {
            reason: reason.into(),
            retry_after,
        }
    }

    fn transient() -> Result<LlmOutput, LlmError> {
        Err(transient_err("busy", None))
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_are_retried_until_success() {
        let p = Scripted::new([transient(), transient(), ok("yes")]);
        let started = tokio::time::Instant::now();
        let r = p.call().await;
        assert_eq!(r, ok("yes"));
        assert_eq!(p.calls.load(Ordering::SeqCst), 3);
        // 100 ms, then 200 ms.
        assert_eq!(started.elapsed(), Duration::from_millis(300));
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_error_is_not_retried() {
        let p = Scripted::new([Err(LlmError::Permanent("bad".into())), ok("never")]);
        let r = p.call().await;
        assert_eq!(r, Err(LlmError::Permanent("bad".into())));
        assert_eq!(p.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_give_up_after_five_attempts() {
        let p = Scripted::default();
        let r = p.call().await;
        assert!(matches!(r, Err(LlmError::Transient { .. })), "{r:?}");
        assert_eq!(p.calls.load(Ordering::SeqCst), MAX_LLM_ATTEMPTS);
    }

    #[tokio::test(start_paused = true)]
    async fn call_over_its_timeout_is_transient_and_retried() {
        let p = Scripted {
            timeout: Some(Duration::from_secs(30)),
            ..Scripted::replies([Reply::Hang, Reply::After(Duration::ZERO, ok("late"))])
        };
        let started = tokio::time::Instant::now();
        assert_eq!(p.call().await, ok("late"));
        assert_eq!(p.calls.load(Ordering::SeqCst), 2);
        // The timeout, then the first backoff.
        assert_eq!(started.elapsed(), Duration::from_millis(30_100));

        // A call that times out on every attempt fails as transient.
        let p = Scripted {
            timeout: Some(Duration::from_secs(30)),
            ..Scripted::replies((0..MAX_LLM_ATTEMPTS).map(|_| Reply::Hang))
        };
        let r = p.call().await;
        let Err(LlmError::Transient {
            reason,
            retry_after,
        }) = r
        else {
            panic!("{r:?}");
        };
        assert!(reason.contains("timed out"), "{reason}");
        assert_eq!(retry_after, None);
        assert_eq!(p.calls.load(Ordering::SeqCst), MAX_LLM_ATTEMPTS);
    }

    #[tokio::test]
    async fn default_timeout_is_ten_minutes() {
        assert_eq!(truso_effects::LLM_TIMEOUT, Duration::from_secs(600));
        assert_eq!(
            truso_effects::FakeLlm::new().timeout(),
            truso_effects::LLM_TIMEOUT
        );
    }

    #[tokio::test(start_paused = true)]
    async fn retry_waits_at_least_retry_after() {
        let busy = |after| Err(transient_err("rate limited", Some(after)));
        let p = Scripted::new([busy(Duration::from_secs(5)), ok("yes")]);
        let started = tokio::time::Instant::now();
        assert_eq!(p.call().await, ok("yes"));
        assert_eq!(started.elapsed(), Duration::from_secs(5));

        // A shorter delay than the backoff: the backoff wins.
        let p = Scripted::new([busy(Duration::from_millis(10)), ok("yes")]);
        let started = tokio::time::Instant::now();
        assert_eq!(p.call().await, ok("yes"));
        assert_eq!(started.elapsed(), LLM_RETRY_BACKOFF);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_after_is_capped_at_60_s() {
        assert_eq!(MAX_RETRY_AFTER, Duration::from_secs(60));
        let p = Scripted::new([
            Err(transient_err(
                "overloaded",
                Some(Duration::from_secs(3_600)),
            )),
            ok("yes"),
        ]);
        let started = tokio::time::Instant::now();
        assert_eq!(p.call().await, ok("yes"));
        assert_eq!(started.elapsed(), MAX_RETRY_AFTER);
    }

    #[tokio::test(start_paused = true)]
    async fn latency_is_recorded_from_the_clock() {
        // A failed attempt's time is not the answer's latency.
        let p = Scripted::replies([
            Reply::After(Duration::from_secs(2), transient()),
            Reply::After(Duration::from_millis(250), ok("yes")),
        ]);
        let output = p.call().await.unwrap();
        assert_eq!(output.latency_ms, 250);
        assert_eq!(
            LlmOutput {
                latency_ms: 0,
                ..output
            },
            self::output("yes")
        );
    }

    /// A record sent to a [`Recorded`] sink: partition, key, payload, headers.
    type SentRecord = (i32, String, Vec<u8>, Vec<(String, String)>);

    /// A sink that keeps what it is sent.
    #[derive(Default)]
    struct Recorded(Mutex<Vec<SentRecord>>);

    impl OutcomeSink for Recorded {
        async fn send(
            &self,
            partition: i32,
            agent_id: &str,
            payload: &[u8],
            headers: &[(&str, &str)],
        ) -> Result<(), StorageError> {
            let headers = headers
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            self.0.lock().unwrap().push((
                partition,
                agent_id.to_owned(),
                payload.to_vec(),
                headers,
            ));
            Ok(())
        }
    }

    /// Runs one call against `provider` and returns what was sent.
    async fn outcome_of(provider: &Scripted) -> Vec<SentRecord> {
        let sink = Recorded::default();
        let outcome = provider.call().await;
        send_outcome(
            &sink,
            None,
            &AgentId::from("a"),
            4,
            &CallId::from("a:2"),
            outcome,
            &Secrecy::default(),
        )
        .await;
        sink.0.into_inner().unwrap()
    }

    fn header<'a>(record: &'a SentRecord, name: &str) -> Option<&'a str> {
        record
            .3
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_call_sends_llm_failed() {
        let p = Scripted::default();
        let sent = outcome_of(&p).await;
        assert_eq!(p.calls.load(Ordering::SeqCst), MAX_LLM_ATTEMPTS);
        assert_eq!(sent.len(), 1);
        let record = &sent[0];
        assert_eq!((record.0, record.1.as_str()), (4, "a"));
        assert!(record.2.is_empty());
        assert_eq!(
            header(record, headers::KIND),
            Some(headers::KIND_LLM_FAILED)
        );
        assert_eq!(header(record, headers::CALL_ID), Some("a:2"));
        assert_eq!(
            header(record, headers::REASON),
            Some("transient LLM error: down")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_error_sends_llm_failed_at_once() {
        let p = Scripted::new([Err(LlmError::Permanent("bad".into())), ok("never")]);
        let sent = outcome_of(&p).await;
        assert_eq!(p.calls.load(Ordering::SeqCst), 1);
        assert_eq!(sent.len(), 1);
        assert_eq!(
            header(&sent[0], headers::KIND),
            Some(headers::KIND_LLM_FAILED)
        );
        assert_eq!(
            header(&sent[0], headers::REASON),
            Some("permanent LLM error: bad")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn oversized_llm_failure_reason_is_truncated() {
        let error = "é".repeat(512 * 1024);
        let p = Scripted::new([Err(LlmError::Permanent(error))]);
        let sent = outcome_of(&p).await;
        assert_eq!(sent.len(), 1);
        assert_eq!(
            header(&sent[0], headers::KIND),
            Some(headers::KIND_LLM_FAILED)
        );
        let reason = header(&sent[0], headers::REASON).unwrap();
        assert!(
            reason.len() <= tools::MAX_OUTCOME_REASON,
            "{}",
            reason.len()
        );
        assert!(reason.starts_with("permanent LLM error: éé"), "{reason}");
        assert!(reason.ends_with('…'));
    }

    #[tokio::test(start_paused = true)]
    async fn successful_call_sends_llm_result() {
        let p = Scripted::new([transient(), ok("yes")]);
        let sent = outcome_of(&p).await;
        assert_eq!(sent.len(), 1);
        let sent_output: LlmOutput = serde_json::from_slice(&sent[0].2).unwrap();
        assert_eq!(sent_output, output("yes"));
        assert_eq!(
            header(&sent[0], headers::KIND),
            Some(headers::KIND_LLM_RESULT)
        );
        assert_eq!(header(&sent[0], headers::CODEC), Some(JsonCodec::NAME));
        assert_eq!(header(&sent[0], headers::REASON), None);
    }

    #[tokio::test]
    async fn llm_result_over_the_threshold_is_sent_as_a_blob_ref() {
        let json = |text| serde_json::to_vec(&output(text)).unwrap();
        let store = Arc::new(truso_blob::ObjectBlobStore::memory());
        let blobs = Offload {
            store: Arc::clone(&store) as Arc<dyn truso_blob::BlobStore>,
            threshold: json("hello").len(),
        };
        let sink = Recorded::default();
        for text in ["hello", "hello world"] {
            send_outcome(
                &sink,
                Some(&blobs),
                &AgentId::from("a"),
                4,
                &CallId::from("a:2"),
                ok(text),
                &Secrecy::default(),
            )
            .await;
        }
        let sent = sink.0.into_inner().unwrap();
        assert_eq!(sent.len(), 2);
        // At the threshold: inline.
        assert_eq!(sent[0].2, json("hello"));
        assert_eq!(header(&sent[0], headers::BLOB), None);
        // Over it: an empty payload and a reference to the output's JSON.
        let record = &sent[1];
        assert_eq!((record.0, record.1.as_str()), (4, "a"));
        assert!(record.2.is_empty(), "payload sent inline");
        assert_eq!(
            header(record, headers::KIND),
            Some(headers::KIND_LLM_RESULT)
        );
        assert_eq!(header(record, headers::CODEC), Some(JsonCodec::NAME));
        let blob =
            truso_blob::BlobRef::from_header(header(record, headers::BLOB).unwrap()).unwrap();
        assert_eq!(
            blob,
            truso_blob::BlobRef::of(&json("hello world"), "application/json")
        );
        let stored = truso_blob::BlobStore::get(store.as_ref(), &blob)
            .await
            .unwrap();
        let stored: LlmOutput = serde_json::from_slice(&stored).unwrap();
        assert_eq!(stored, output("hello world"));
    }

    #[tokio::test(start_paused = true)]
    async fn llm_result_whose_put_fails_is_not_sent() {
        let store = Arc::new(crate::blobs::FailingStore::new(|| {
            truso_blob::BlobError::Unavailable("down".into())
        }));
        let blobs = Offload {
            store: Arc::clone(&store) as Arc<dyn truso_blob::BlobStore>,
            threshold: 5,
        };
        let sink = Recorded::default();
        let (agent, call) = (AgentId::from("a"), CallId::from("a:2"));
        send_outcome(
            &sink,
            Some(&blobs),
            &agent,
            4,
            &call,
            ok("hello world"),
            &Secrecy::default(),
        )
        .await;
        assert!(sink.0.into_inner().unwrap().is_empty());
        assert_eq!(
            store.calls.load(Ordering::SeqCst),
            crate::blobs::MAX_BLOB_ATTEMPTS
        );
    }

    /// Text a provider's output or error holds: it must not leave an
    /// encrypted call in plaintext.
    const MARKER: &str = "MARKER-7f3a";

    fn holds_marker(bytes: &[u8]) -> bool {
        bytes.windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
    }

    /// Sends the outcome `outcome` of call `a:2` of agent `a`, sealed with
    /// `key`, through `blobs`, and returns what was sent.
    async fn sent_with(
        key: Option<&AgentKey>,
        blobs: Option<&Offload>,
        outcome: Result<LlmOutput, LlmError>,
    ) -> Vec<SentRecord> {
        let sink = Recorded::default();
        let (agent, call) = (AgentId::from("a"), CallId::from("a:2"));
        let secrecy = Secrecy {
            key: key.cloned(),
            hidden: key.is_some(),
        };
        send_outcome(&sink, blobs, &agent, 4, &call, outcome, &secrecy).await;
        sink.0.into_inner().unwrap()
    }

    fn outcome_aad() -> Aad<'static> {
        Aad::Outcome {
            agent_id: "a",
            call_id: "a:2",
        }
    }

    #[tokio::test]
    async fn llm_result_with_a_key_is_sent_encrypted() {
        let key = AgentKey::generate().unwrap();
        let sent = sent_with(Some(&key), None, ok(MARKER)).await;
        assert_eq!(sent.len(), 1);
        let record = &sent[0];
        assert!(!holds_marker(&record.2), "plaintext output sent");
        assert_eq!(
            header(record, headers::KIND),
            Some(headers::KIND_LLM_RESULT)
        );
        assert_eq!(header(record, headers::CODEC), Some(JsonCodec::NAME));
        let enc = EncHeader::parse(header(record, headers::ENC).expect("truso-enc")).unwrap();
        assert_eq!(enc.key_id, key.id());
        let plain = open(&key, &outcome_aad(), &enc.nonce, &record.2).unwrap();
        let output: LlmOutput = serde_json::from_slice(&plain).unwrap();
        assert_eq!(output, self::output(MARKER));
        // Bound to the call: another call id does not open it.
        let other = Aad::Outcome {
            agent_id: "a",
            call_id: "a:4",
        };
        assert!(open(&key, &other, &enc.nonce, &record.2).is_err());
    }

    #[tokio::test]
    async fn llm_failure_reason_with_a_key_is_sealed() {
        let key = AgentKey::generate().unwrap();
        let failure = Err(LlmError::Permanent(format!("refused {MARKER}")));
        let sent = sent_with(Some(&key), None, failure).await;
        assert_eq!(sent.len(), 1);
        let record = &sent[0];
        assert_eq!(
            header(record, headers::KIND),
            Some(headers::KIND_LLM_FAILED)
        );
        let reason = header(record, headers::REASON).unwrap();
        assert!(reason.starts_with("enc:"), "{reason}");
        assert!(!reason.contains(MARKER));
        let aad = Aad::OutcomeReason {
            agent_id: "a",
            call_id: "a:2",
        };
        assert_eq!(
            open_text(&key, &aad, reason).unwrap(),
            format!("permanent LLM error: refused {MARKER}")
        );
        // The empty payload is sealed too: truso-enc marks the command as
        // sealed, never the reason's prefix.
        assert!(!record.2.is_empty());
        let enc = EncHeader::parse(header(record, headers::ENC).expect("truso-enc")).unwrap();
        assert_eq!(enc.key_id, key.id());
        let plain = open(&key, &outcome_aad(), &enc.nonce, &record.2).unwrap();
        assert!(plain.is_empty());
    }

    #[tokio::test]
    async fn large_encrypted_llm_result_is_offloaded_as_ciphertext() {
        let key = AgentKey::generate().unwrap();
        let store = Arc::new(truso_blob::ObjectBlobStore::memory());
        let blobs = Offload {
            store: Arc::clone(&store) as Arc<dyn truso_blob::BlobStore>,
            threshold: 16,
        };
        let sent = sent_with(Some(&key), Some(&blobs), ok(MARKER)).await;
        assert_eq!(sent.len(), 1);
        let record = &sent[0];
        assert!(record.2.is_empty(), "payload sent inline");
        let enc = EncHeader::parse(header(record, headers::ENC).expect("truso-enc")).unwrap();
        let blob =
            truso_blob::BlobRef::from_header(header(record, headers::BLOB).expect("truso-blob"))
                .unwrap();
        assert_eq!(blob.media_type, "application/octet-stream");
        let stored = truso_blob::BlobStore::get(store.as_ref(), &blob)
            .await
            .unwrap();
        assert!(!holds_marker(&stored), "plaintext blob");
        let plain = open(&key, &outcome_aad(), &enc.nonce, &stored).unwrap();
        let output: LlmOutput = serde_json::from_slice(&plain).unwrap();
        assert_eq!(output, self::output(MARKER));
    }

    #[tokio::test]
    async fn call_without_a_key_is_sent_exactly_as_before() {
        let sent = sent_with(None, None, ok(MARKER)).await;
        let expected_payload = serde_json::to_vec(&output(MARKER)).unwrap();
        let headers_of = |r: &SentRecord| r.3.clone();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].2, expected_payload);
        assert_eq!(
            headers_of(&sent[0]),
            [
                (headers::KIND.into(), headers::KIND_LLM_RESULT.into()),
                (headers::CALL_ID.into(), "a:2".into()),
                (headers::CODEC.into(), JsonCodec::NAME.into()),
            ]
        );
        let sent = sent_with(None, None, Err(LlmError::Permanent("bad".into()))).await;
        assert!(sent[0].2.is_empty());
        assert_eq!(
            headers_of(&sent[0]),
            [
                (headers::KIND.into(), headers::KIND_LLM_FAILED.into()),
                (headers::CALL_ID.into(), "a:2".into()),
                (headers::CODEC.into(), JsonCodec::NAME.into()),
                (headers::REASON.into(), "permanent LLM error: bad".into()),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn encrypted_call_logs_no_request_or_error_text() {
        let key = AgentKey::generate().unwrap();
        let request = LlmRequest::prompt("m", format!("prompt {MARKER}"), 16);
        let failing = || {
            Scripted::new([
                Err(transient_err(&format!("busy {MARKER}"), None)),
                Err(LlmError::Permanent(format!("refused {MARKER}"))),
            ])
        };
        let run = |provider: Scripted, key: Option<AgentKey>| {
            let request = request.clone();
            async move {
                let (lines, _guard) = crate::crypt::captured::Lines::capture();
                let llm = LlmExecutor {
                    provider: Arc::new(provider),
                    sink: Arc::new(Recorded::default()),
                    clock: Arc::new(TestClock::default()),
                    blobs: None,
                    limit: EffectLimit::new(None),
                };
                let span = tracing::info_span!("llm_call", call_id = "a:2");
                run_llm_call(
                    &llm,
                    &AgentId::from("a"),
                    4,
                    &CallId::from("a:2"),
                    &request,
                    &Secrecy {
                        hidden: key.is_some(),
                        key,
                    },
                )
                .instrument(span)
                .await;
                let sent = llm.sink.0.lock().unwrap().clone();
                (lines.all(), sent)
            }
        };
        // Without a key, the capture holds the provider's error text: it works.
        let (lines, _) = run(failing(), None).await;
        assert!(
            lines.iter().any(|l| l.contains(MARKER)),
            "capture saw no error text: {lines:?}"
        );
        // With a key: kinds and lengths only.
        let (lines, sent) = run(failing(), Some(key)).await;
        assert!(lines.len() >= 2, "{lines:?}");
        assert!(
            lines.iter().any(|l| l.contains("transient")),
            "no kind logged: {lines:?}"
        );
        for line in &lines {
            assert!(!line.contains(MARKER), "content logged: {line}");
        }
        assert_eq!(sent.len(), 1);
        assert!(
            header(&sent[0], headers::REASON)
                .unwrap()
                .starts_with("enc:")
        );
    }

    /// A provider whose calls never end; counts the calls running.
    #[derive(Default)]
    struct Hanging(Arc<AtomicU32>);

    /// Counts one running call of [`Hanging`] or [`Scripted`] until dropped.
    struct Running(Arc<AtomicU32>);

    impl Drop for Running {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl LlmProvider for Hanging {
        fn complete<'a>(
            &'a self,
            _req: &'a LlmRequest,
        ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            let running = Running(Arc::clone(&self.0));
            Box::pin(async move {
                let _running = running;
                std::future::pending().await
            })
        }
    }

    #[tokio::test]
    async fn cancel_partition_stops_only_that_partitions_calls() {
        let hanging = Arc::new(Hanging::default());
        let storage = KafkaStorage::new(KafkaConfig {
            bootstrap_servers: "127.0.0.1:9".into(),
            overrides: Vec::new(),
        });
        let provider: Arc<dyn LlmProvider> = hanging.clone();
        let setup = ToolSetup {
            registry: ToolRegistry::default(),
            allowed: AllowList::All,
            clock: Arc::new(TestClock::default()),
            max_result: tools::max_result(&storage),
            blobs: None,
            limit: EffectLimit::new(None),
        };
        let mut d = Dispatcher::new(&storage, "node-1", "t", Some(provider), setup, None).unwrap();
        let call = |id: &str| EffectRequest::Llm {
            call_id: CallId::from(id),
            request: req(),
        };
        let committed = || Origin::Committed { at: Duration::ZERO };
        d.dispatch(
            &AgentId::from("a"),
            1,
            call("a:2"),
            committed(),
            Secrecy::default(),
        );
        d.dispatch(
            &AgentId::from("a"),
            1,
            call("a:4"),
            committed(),
            Secrecy::default(),
        );
        d.dispatch(
            &AgentId::from("b"),
            2,
            call("b:2"),
            committed(),
            Secrecy::default(),
        );
        let running = || hanging.0.load(Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(10), async {
            while running() < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("calls did not start");

        d.cancel_partition(1).await;
        // Stopped by the time it returns, and free to be started again.
        assert_eq!(running(), 1);
        assert!(d.in_flight.claim(&CallId::from("a:2")).is_some());
        assert!(d.in_flight.claim(&CallId::from("a:4")).is_some());
        assert!(d.in_flight.claim(&CallId::from("b:2")).is_none());
        // A partition with no calls: nothing to do.
        d.cancel_partition(3).await;
        assert_eq!(running(), 1);
    }

    /// The count of cancelled calls leaves out the firing sender task, and
    /// is not one too low when that task panicked before.
    #[tokio::test]
    async fn cancelled_calls_are_counted_without_the_firing_sender() {
        /// A sink whose sends panic, or never end.
        struct Broken {
            panics: bool,
        }
        impl OutcomeSink for Broken {
            async fn send(
                &self,
                _partition: i32,
                _agent_id: &str,
                _payload: &[u8],
                _headers: &[(&str, &str)],
            ) -> Result<(), StorageError> {
                assert!(!self.panics, "the sink is broken");
                std::future::pending().await
            }
        }
        for panics in [false, true] {
            let (lines, _guard) = crate::crypt::captured::Lines::capture();
            let storage = KafkaStorage::new(KafkaConfig {
                bootstrap_servers: "127.0.0.1:9".into(),
                overrides: Vec::new(),
            });
            let setup = ToolSetup {
                registry: ToolRegistry::default(),
                allowed: AllowList::All,
                clock: Arc::new(TestClock::default()),
                max_result: tools::max_result(&storage),
                blobs: None,
                limit: EffectLimit::new(None),
            };
            let regen = RegenSetup {
                journal: storage.reader(),
                policy: None,
            };
            let provider: Arc<dyn LlmProvider> = Arc::new(Hanging::default());
            let sink = Arc::new(Broken { panics });
            let mut d = Dispatcher::with_sink("node-1", "t", Some(provider), sink, setup, regen);
            let sending = crate::timers::Sending::default();
            d.fire(
                1,
                Firing {
                    agent_id: AgentId::from("a"),
                    due: truso_core::Timestamp::from_millis(5),
                    what: What::Timer("t".into()),
                    sending: sending.clone(),
                },
            );
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            // A sender task that panicked ended its firing's send.
            let ended = crate::timers::Sending::default();
            ended.end(Duration::ZERO);
            assert_eq!(sending == ended, panics);
            // Also collects the task that panicked.
            d.dispatch(
                &AgentId::from("a"),
                1,
                EffectRequest::Llm {
                    call_id: CallId::from("a:2"),
                    request: req(),
                },
                Origin::Committed { at: Duration::ZERO },
                Secrecy::default(),
            );
            d.cancel_partition(1).await;
            let all = lines.all();
            assert!(
                all.iter()
                    .any(|l| l.contains("lost cancelled") && l.contains("cancelled=1")),
                "panics: {panics}: {all:#?}"
            );
        }
    }

    #[test]
    fn a_running_call_cannot_be_claimed_again_until_it_ends() {
        let in_flight = InFlight::default();
        let (a, b) = (CallId::from("a:2"), CallId::from("b:2"));
        let guard = in_flight.claim(&a).expect("first claim");
        assert!(in_flight.claim(&a).is_none());
        assert!(in_flight.claim(&b).is_some());
        drop(guard);
        assert!(in_flight.claim(&a).is_some());
    }

    #[test]
    fn release_returns_the_refused_retries_and_frees_the_call() {
        let in_flight = InFlight::default();
        let a = CallId::from("a:2");
        let guard = in_flight.claim(&a).unwrap();
        in_flight.overtaken(&a, 2);
        in_flight.overtaken(&a, 1);
        assert_eq!(guard.release(), 2);
        // Free, and the record starts from 0.
        let guard = in_flight.claim(&a).expect("claim after release");
        assert_eq!(guard.release(), 0);
        // A refusal recorded after the release records nothing.
        in_flight.overtaken(&a, 5);
        let guard = in_flight.claim(&a).unwrap();
        assert_eq!(guard.release(), 0);
        // Dropping still frees the call and forgets its record.
        let guard = in_flight.claim(&a).unwrap();
        in_flight.overtaken(&a, 3);
        drop(guard);
        assert_eq!(in_flight.claim(&a).unwrap().release(), 0);
    }

    // ---- Regenerations -----------------------------------------------------

    /// A journal partition in memory: `records` from offset `start` on.
    /// Counts the reads, and the most running at once; a read waits for a
    /// permit of `gate` if set; the first `fails` reads fail.
    #[derive(Default)]
    struct Journal {
        records: Vec<truso_core::Envelope>,
        start: i64,
        fails: AtomicU32,
        gate: Option<tokio::sync::Semaphore>,
        reads: AtomicU32,
        reading: AtomicU32,
        most_reading: AtomicU32,
    }

    impl JournalRead for Journal {
        fn read_partition<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
            from_offset: i64,
        ) -> truso_storage::BoxFuture<'a, Result<Vec<(i64, truso_core::Envelope)>, StorageError>>
        {
            Box::pin(async move {
                self.reads.fetch_add(1, Ordering::SeqCst);
                let reading = self.reading.fetch_add(1, Ordering::SeqCst) + 1;
                self.most_reading.fetch_max(reading, Ordering::SeqCst);
                // Lets another task's read start meanwhile, if it may.
                for _ in 0..10 {
                    tokio::task::yield_now().await;
                }
                self.reading.fetch_sub(1, Ordering::SeqCst);
                if let Some(gate) = &self.gate {
                    gate.acquire().await.unwrap().forget();
                }
                let failing = self
                    .fails
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
                if failing.is_ok() {
                    return Err(StorageError::Fatal("journal down".into()));
                }
                if from_offset < self.start {
                    return Err(StorageError::Config("below the start".into()));
                }
                Ok((self.start..)
                    .zip(self.records.iter().cloned())
                    .filter(|(offset, _)| *offset >= from_offset)
                    .collect())
            })
        }

        fn read_chunk<'a>(
            &'a self,
            agent_type: &'a str,
            partition: i32,
            from_offset: i64,
            max: usize,
        ) -> truso_storage::BoxFuture<'a, Result<truso_storage::JournalChunk, StorageError>>
        {
            Box::pin(async move {
                let records = self
                    .read_partition(agent_type, partition, from_offset)
                    .await?;
                crate::test_support::chunk_of(records, max)
            })
        }

        fn offsets<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> truso_storage::BoxFuture<'a, Result<(i64, i64), StorageError>> {
            let end = self.start + i64::try_from(self.records.len()).unwrap();
            Box::pin(async move { Ok((self.start, end)) })
        }

        fn read_commands<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> truso_storage::BoxFuture<
            'a,
            Result<
                Vec<Result<truso_storage::CommandRecord, truso_storage::DeadRecord>>,
                StorageError,
            >,
        > {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn read_dead<'a>(
            &'a self,
            _agent_type: &'a str,
        ) -> truso_storage::BoxFuture<'a, Result<Vec<truso_storage::DeadRecord>, StorageError>>
        {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn read_agent_outputs<'a>(
            &'a self,
            _agent_type: &'a str,
            _agent_id: &'a str,
            _cursor: Option<&'a str>,
            _limit: usize,
            _max_scan: usize,
        ) -> truso_storage::BoxFuture<
            'a,
            Result<truso_storage::Page<truso_storage::OutputMessage>, StorageError>,
        > {
            unimplemented!("no paged read in this test")
        }

        fn read_dead_page<'a>(
            &'a self,
            _agent_type: &'a str,
            _cursor: Option<&'a str>,
            _limit: usize,
        ) -> truso_storage::BoxFuture<
            'a,
            Result<truso_storage::Page<truso_storage::DeadRecord>, StorageError>,
        > {
            unimplemented!("no paged read in this test")
        }

        fn read_outputs<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> truso_storage::BoxFuture<'a, Result<Vec<truso_storage::OutputMessage>, StorageError>>
        {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn committed_offsets<'a>(
            &'a self,
            _agent_type: &'a str,
            _partitions: i32,
        ) -> truso_storage::BoxFuture<'a, Result<Vec<Option<i64>>, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    /// A record of `agent` at `seq` of `kind` holding `payload`.
    fn journal_record(
        agent: &str,
        seq: u64,
        kind: truso_core::Kind,
        payload: Vec<u8>,
    ) -> truso_core::Envelope {
        truso_core::Envelope {
            agent_id: agent.into(),
            seq,
            kind: kind as i32,
            payload,
            payload_codec: "json".into(),
            ..Default::default()
        }
    }

    /// The turn `text` appended by agent `agent` at `seq`.
    fn turn(agent: &str, seq: u64, text: &str) -> truso_core::Envelope {
        let change = truso_core::ConversationChange::Append(truso_core::Message::user(text));
        let payload = serde_json::to_vec(&change).unwrap();
        journal_record(agent, seq, truso_core::Kind::ConversationChanged, payload)
    }

    /// Agent a's journal: an input, then turns `t1` to `t5` at seqs 2 to 6
    /// and `late` at 7, interleaved with agent b's records.
    fn talk_journal() -> Vec<truso_core::Envelope> {
        let input = |agent: &str, seq| {
            journal_record(agent, seq, truso_core::Kind::InputReceived, b"{}".to_vec())
        };
        vec![
            input("a", 1),
            turn("a", 2, "t1"),
            input("b", 1),
            turn("a", 3, "t2"),
            turn("b", 2, "b1"),
            turn("a", 4, "t3"),
            turn("a", 5, "t4"),
            turn("a", 6, "t5"),
            turn("a", 7, "late"),
        ]
    }

    /// The regeneration `a:9` of agent a, covering up to seq 6, by
    /// `generator`.
    fn regeneration(generator: &str) -> EffectRequest {
        EffectRequest::Regenerate {
            call_id: CallId::from("a:9"),
            regeneration: truso_core::Regeneration {
                cut_seq: 6,
                generator: generator.into(),
            },
        }
    }

    /// A dispatcher of `provider` reading `journal`, with a policy keeping 2
    /// turns (so summarising 2 turns per call) by summariser `scripted`.
    fn regen_dispatcher(
        provider: Arc<dyn LlmProvider>,
        journal: Arc<Journal>,
    ) -> (Dispatcher<Recorded>, Arc<Recorded>) {
        regen_dispatcher_with(provider, journal, None, EffectLimit::new(None))
    }

    /// [`regen_dispatcher`] reading payloads from `blobs`'s store, its
    /// effects limited by `limit`.
    fn regen_dispatcher_with(
        provider: Arc<dyn LlmProvider>,
        journal: Arc<Journal>,
        blobs: Option<Arc<dyn truso_blob::BlobStore>>,
        limit: EffectLimit,
    ) -> (Dispatcher<Recorded>, Arc<Recorded>) {
        let sink = Arc::new(Recorded::default());
        let setup = ToolSetup {
            registry: ToolRegistry::default(),
            allowed: AllowList::All,
            clock: Arc::new(TestClock::default()),
            max_result: 1024,
            blobs: blobs.map(|store| Offload {
                store,
                threshold: 1 << 20,
            }),
            limit,
        };
        let regen = RegenSetup {
            journal,
            policy: Some(crate::test_support::policy(4, 2)),
        };
        let d = Dispatcher::with_sink(
            "node-1",
            "t",
            Some(provider),
            Arc::clone(&sink),
            setup,
            regen,
        );
        (d, sink)
    }

    /// Dispatches `effect` for agent a in partition 1 with `secrecy`.
    fn dispatch_for_a(d: &mut Dispatcher<Recorded>, effect: EffectRequest, secrecy: Secrecy) {
        let origin = Origin::Committed { at: Duration::ZERO };
        d.dispatch(&AgentId::from("a"), 1, effect, origin, secrecy);
    }

    /// Waits until every call task of `d` has ended.
    async fn settle(d: &mut Dispatcher<Recorded>) {
        for tasks in d.tasks.values_mut() {
            while let Some(joined) = tasks.join_next().await {
                joined.unwrap();
            }
        }
    }

    fn sent(sink: &Recorded) -> Vec<SentRecord> {
        sink.0.lock().unwrap().clone()
    }

    /// The one outcome sent: an `llm_failed` of call `a:9`; its reason.
    fn failed_reason(sink: &Recorded) -> String {
        let sent = sent(sink);
        assert_eq!(sent.len(), 1, "{sent:?}");
        let record = &sent[0];
        assert_eq!((record.0, record.1.as_str()), (1, "a"));
        assert_eq!(
            header(record, headers::KIND),
            Some(headers::KIND_LLM_FAILED)
        );
        assert_eq!(header(record, headers::CALL_ID), Some("a:9"));
        header(record, headers::REASON).unwrap().to_owned()
    }

    #[tokio::test]
    async fn regeneration_sends_one_result() {
        let provider = Arc::new(Scripted::new([ok("S1"), ok("S2"), ok("S3")]));
        let journal = Arc::new(Journal {
            records: talk_journal(),
            ..Journal::default()
        });
        let (mut d, sink) = regen_dispatcher(provider.clone(), Arc::clone(&journal));
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        settle(&mut d).await;
        // t1 to t5, two per call: three calls.
        assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
        assert_eq!(journal.reads.load(Ordering::SeqCst), 1);
        let sent = sent(&sink);
        assert_eq!(sent.len(), 1, "{sent:?}");
        let record = &sent[0];
        assert_eq!((record.0, record.1.as_str()), (1, "a"));
        assert_eq!(
            header(record, headers::KIND),
            Some(headers::KIND_LLM_RESULT)
        );
        assert_eq!(header(record, headers::CALL_ID), Some("a:9"));
        assert_eq!(header(record, headers::REASON), None);
        let output: LlmOutput = serde_json::from_slice(&record.2).unwrap();
        assert_eq!(output, self::output("S3"));
        // The call is free again.
        assert!(d.in_flight.claim(&CallId::from("a:9")).is_some());
    }

    #[tokio::test]
    async fn effect_fails_for_unregistered_generator() {
        let provider = Arc::new(Scripted::new([ok("S1")]));
        let journal = Arc::new(Journal {
            records: talk_journal(),
            ..Journal::default()
        });
        let (mut d, sink) = regen_dispatcher(provider.clone(), Arc::clone(&journal));
        dispatch_for_a(&mut d, regeneration("other"), Secrecy::default());
        settle(&mut d).await;
        assert_eq!(failed_reason(&sink), "unknown_generator");
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert_eq!(journal.reads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn truncated_journal_fails_the_regeneration() {
        let provider = Arc::new(Scripted::new([ok("S1")]));
        // The first stored offset is above 0: reading from 0 is refused.
        let journal = Arc::new(Journal {
            records: talk_journal(),
            start: 2,
            ..Journal::default()
        });
        let (mut d, sink) = regen_dispatcher(provider.clone(), journal);
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        settle(&mut d).await;
        assert_eq!(failed_reason(&sink), "journal_truncated");
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);

        // A journal from offset 0 with a gap in the agent's seqs too.
        let mut records = talk_journal();
        records.remove(3);
        let journal = Arc::new(Journal {
            records,
            ..Journal::default()
        });
        let (mut d, sink) = regen_dispatcher(provider.clone(), journal);
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        settle(&mut d).await;
        assert_eq!(failed_reason(&sink), "journal_truncated");
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_second_dispatch_of_the_same_call_is_not_run() {
        let provider = Arc::new(Scripted::new([ok("S1"), ok("S2"), ok("S3")]));
        let journal = Arc::new(Journal {
            records: talk_journal(),
            gate: Some(tokio::sync::Semaphore::new(0)),
            ..Journal::default()
        });
        let (mut d, sink) = regen_dispatcher(provider.clone(), Arc::clone(&journal));
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        tokio::time::timeout(Duration::from_secs(10), async {
            while journal.reads.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the regeneration did not start");
        // Dispatched again while it runs (a recovery, say): not started.
        let recovered = Origin::Recovered {
            opened_at: Duration::ZERO,
        };
        d.dispatch(
            &AgentId::from("a"),
            1,
            regeneration("scripted"),
            recovered,
            Secrecy::default(),
        );
        journal.gate.as_ref().unwrap().add_permits(2);
        settle(&mut d).await;
        assert_eq!(journal.reads.load(Ordering::SeqCst), 1);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
        assert_eq!(sent(&sink).len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn storage_error_leaves_the_call_pending() {
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let provider = Arc::new(Scripted::new([ok("S1")]));
        let journal = Arc::new(Journal {
            records: talk_journal(),
            fails: AtomicU32::new(u32::MAX),
            ..Journal::default()
        });
        let (mut d, sink) = regen_dispatcher(provider.clone(), Arc::clone(&journal));
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        settle(&mut d).await;
        // Tried a bounded number of times, then given up on.
        assert_eq!(
            journal.reads.load(Ordering::SeqCst),
            crate::blobs::MAX_BLOB_ATTEMPTS
        );
        assert!(sent(&sink).is_empty());
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        let warned: Vec<_> = lines
            .all()
            .into_iter()
            .filter(|line| line.starts_with("WARN"))
            .collect();
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert!(warned[0].contains("stays pending"), "{warned:?}");
        // Free to be dispatched again, at the next recovery.
        assert!(d.in_flight.claim(&CallId::from("a:9")).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn journal_read_error_is_retried() {
        let provider = Arc::new(Scripted::new([ok("S1"), ok("S2"), ok("S3")]));
        let journal = Arc::new(Journal {
            records: talk_journal(),
            fails: AtomicU32::new(2),
            ..Journal::default()
        });
        let (mut d, sink) = regen_dispatcher(provider.clone(), Arc::clone(&journal));
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        settle(&mut d).await;
        assert_eq!(journal.reads.load(Ordering::SeqCst), 3);
        let sent = sent(&sink);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(
            header(&sent[0], headers::KIND),
            Some(headers::KIND_LLM_RESULT)
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn read_phases_do_not_overlap() {
        let provider = Arc::new(Scripted::new(["S1", "S2", "S3", "S4", "S5", "S6"].map(ok)));
        let journal = Arc::new(Journal {
            records: talk_journal(),
            ..Journal::default()
        });
        let (mut d, sink) = regen_dispatcher(provider.clone(), Arc::clone(&journal));
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        let second = EffectRequest::Regenerate {
            call_id: CallId::from("a:10"),
            regeneration: truso_core::Regeneration {
                cut_seq: 6,
                generator: "scripted".into(),
            },
        };
        dispatch_for_a(&mut d, second, Secrecy::default());
        settle(&mut d).await;
        assert_eq!(journal.reads.load(Ordering::SeqCst), 2);
        assert_eq!(journal.most_reading.load(Ordering::SeqCst), 1);
        let sent = sent(&sink);
        assert_eq!(sent.len(), 2, "{sent:?}");
        for record in &sent {
            assert_eq!(
                header(record, headers::KIND),
                Some(headers::KIND_LLM_RESULT)
            );
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 6);
    }

    #[tokio::test]
    async fn encrypted_turns_need_the_agent_key_and_are_never_logged() {
        let key = AgentKey::generate().unwrap();
        let mut records = talk_journal();
        for env in &mut records {
            if env.agent_id == "a" && env.seq == 4 {
                *env = turn("a", 4, &format!("secret {MARKER}"));
            }
        }
        // Each agent's records sealed with its own key.
        let other = AgentKey::generate().unwrap();
        for env in &mut records {
            let k = if env.agent_id == "a" { &key } else { &other };
            crate::crypt::encrypt_records(k, std::slice::from_mut(env)).unwrap();
        }
        let run = |secrecy: Secrecy| {
            let records = records.clone();
            async move {
                let (lines, _guard) = crate::crypt::captured::Lines::capture();
                let provider = Arc::new(Scripted::new([
                    Err(transient_err(&format!("echo {MARKER}"), None)),
                    ok("S1"),
                    ok("S2"),
                    ok("S3"),
                ]));
                let journal = Arc::new(Journal {
                    records,
                    ..Journal::default()
                });
                let (mut d, sink) = regen_dispatcher(provider, journal);
                dispatch_for_a(&mut d, regeneration("scripted"), secrecy);
                settle(&mut d).await;
                (lines.all(), sent(&sink))
            }
        };
        // Without the key: nothing is opened, the failure is sealed by
        // nobody (there is no key to seal it with).
        let (lines, sent) = run(Secrecy {
            key: None,
            hidden: true,
        })
        .await;
        let sink = Recorded(Mutex::new(sent));
        assert_eq!(failed_reason(&sink), "key_missing");
        for line in &lines {
            assert!(!line.contains(MARKER), "content logged: {line}");
        }
        // With it: the turns are opened, the result sealed with it.
        let (lines, sent) = run(Secrecy {
            key: Some(key.clone()),
            hidden: true,
        })
        .await;
        assert_eq!(sent.len(), 1, "{sent:?}");
        let record = &sent[0];
        assert_eq!(
            header(record, headers::KIND),
            Some(headers::KIND_LLM_RESULT)
        );
        let enc = EncHeader::parse(header(record, headers::ENC).expect("truso-enc")).unwrap();
        let aad = Aad::Outcome {
            agent_id: "a",
            call_id: "a:9",
        };
        let plain = open(&key, &aad, &enc.nonce, &record.2).unwrap();
        let output: LlmOutput = serde_json::from_slice(&plain).unwrap();
        assert_eq!(output, self::output("S3"));
        assert!(
            lines.iter().any(|l| l.contains("transient")),
            "no retry logged: {lines:?}"
        );
        for line in &lines {
            assert!(!line.contains(MARKER), "content logged: {line}");
        }
    }

    /// [`talk_journal`] with agent a's turn `t3` (seq 4) offloaded to a
    /// store of its own, which the dispatcher is not given.
    async fn journal_with_a_blob() -> Arc<Journal> {
        let mut records = talk_journal();
        let store = truso_blob::ObjectBlobStore::memory();
        let at = records
            .iter()
            .position(|env| env.agent_id == "a" && env.seq == 4)
            .unwrap();
        let opts = crate::blobs::BlobOptions { threshold: 0 };
        crate::blobs::offload(&store, &opts, &mut records[at..=at])
            .await
            .unwrap();
        assert!(records[at].blob.is_some());
        Arc::new(Journal {
            records,
            ..Journal::default()
        })
    }

    /// Runs regeneration `a:9` over [`journal_with_a_blob`] with `store` as
    /// the dispatcher's blob store; what was sent and the provider's calls.
    async fn regenerate_with_store(
        store: Option<Arc<dyn truso_blob::BlobStore>>,
    ) -> (Arc<Recorded>, u32) {
        let provider = Arc::new(Scripted::new([ok("S1"), ok("S2"), ok("S3")]));
        let journal = journal_with_a_blob().await;
        let (mut d, sink) =
            regen_dispatcher_with(provider.clone(), journal, store, EffectLimit::new(None));
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        settle(&mut d).await;
        // Whatever happened, the call is free again.
        assert!(d.in_flight.claim(&CallId::from("a:9")).is_some());
        (sink, provider.calls.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn missing_blob_fails_the_regeneration() {
        // A store that never held the blob.
        let empty: Arc<dyn truso_blob::BlobStore> = Arc::new(truso_blob::ObjectBlobStore::memory());
        let (sink, calls) = regenerate_with_store(Some(empty)).await;
        assert_eq!(failed_reason(&sink), "journal_unreadable");
        assert_eq!(calls, 0);
    }

    #[tokio::test]
    async fn corrupt_blob_fails_the_regeneration() {
        for error in [
            || truso_blob::BlobError::Corrupt {
                hash: "00".into(),
                reason: "size differs".into(),
            },
            || truso_blob::BlobError::TooLarge { size: 1 },
            || truso_blob::BlobError::InvalidRef("bad".into()),
        ] {
            let store = Arc::new(crate::blobs::FailingStore::new(error));
            let (sink, calls) = regenerate_with_store(Some(store.clone())).await;
            assert_eq!(failed_reason(&sink), "journal_unreadable");
            assert_eq!(calls, 0);
            // Not retried: no retry fixes it.
            assert_eq!(store.calls.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn blob_reference_without_a_store_fails_the_regeneration() {
        let (sink, calls) = regenerate_with_store(None).await;
        assert_eq!(failed_reason(&sink), "journal_unreadable");
        assert_eq!(calls, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn unavailable_blob_store_leaves_the_call_pending() {
        for error in [
            || truso_blob::BlobError::Unavailable("down".into()),
            || truso_blob::BlobError::Config("no bucket".into()),
        ] {
            let store = Arc::new(crate::blobs::FailingStore::new(error));
            let (sink, calls) = regenerate_with_store(Some(store.clone())).await;
            assert!(sent(&sink).is_empty(), "{:?}", sent(&sink));
            assert_eq!(calls, 0);
        }
    }

    // ---- The limit on concurrent effects -----------------------------------

    /// A limit of `max` effects at once.
    fn limit_of(max: usize) -> EffectLimit {
        EffectLimit::new(Some(std::num::NonZeroUsize::new(max).unwrap()))
    }

    /// A dispatcher whose effects are limited by `limit`, and a provider
    /// answering each of `calls` calls after 100 ms.
    fn limited_dispatcher(
        limit: &EffectLimit,
        calls: usize,
    ) -> (Dispatcher<Recorded>, Arc<Recorded>, Arc<Scripted>) {
        let slow = |_| Reply::Slow(Duration::from_millis(100), ok("yes"));
        let provider = Arc::new(Scripted::replies((0..calls).map(slow)));
        let journal = Arc::new(Journal {
            records: talk_journal(),
            ..Journal::default()
        });
        let (d, sink) = regen_dispatcher_with(provider.clone(), journal, None, limit.clone());
        (d, sink, provider)
    }

    /// Dispatches LLM call `call_id` of agent a, found pending in `partition`.
    fn recover_llm_call(d: &mut Dispatcher<Recorded>, partition: i32, call_id: &str) {
        let effect = EffectRequest::Llm {
            call_id: CallId::from(call_id),
            request: req(),
        };
        let origin = Origin::Recovered {
            opened_at: Duration::ZERO,
        };
        d.dispatch(
            &AgentId::from("a"),
            partition,
            effect,
            origin,
            Secrecy::default(),
        );
    }

    /// Lets the spawned tasks run until each of them waits.
    async fn run_tasks() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    /// The call ids of the outcomes sent, each an `llm_result`, sorted.
    fn result_ids(sink: &Recorded) -> Vec<String> {
        let mut ids: Vec<_> = sent(sink)
            .iter()
            .map(|record| {
                let kind = header(record, headers::KIND);
                assert_eq!(kind, Some(headers::KIND_LLM_RESULT));
                header(record, headers::CALL_ID).unwrap().to_owned()
            })
            .collect();
        ids.sort();
        ids
    }

    #[tokio::test(start_paused = true)]
    async fn pending_llm_calls_never_exceed_the_limit() {
        let limit = limit_of(4);
        let (mut d, sink, provider) = limited_dispatcher(&limit, 50);
        let mut ids: Vec<_> = (0..50).map(|i| format!("a:{i}")).collect();
        ids.sort();
        for id in &ids {
            recover_llm_call(&mut d, 1, id);
        }
        settle(&mut d).await;
        assert_eq!(provider.most_running.load(Ordering::SeqCst), 4);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 50);
        assert_eq!(result_ids(&sink), ids);
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    /// A sink whose sends report that they started, then wait.
    #[derive(Default)]
    struct Blocking {
        started: tokio::sync::Notify,
        proceed: tokio::sync::Notify,
    }

    impl OutcomeSink for Blocking {
        async fn send(
            &self,
            _partition: i32,
            _agent_id: &str,
            _payload: &[u8],
            _headers: &[(&str, &str)],
        ) -> Result<(), StorageError> {
            self.started.notify_one();
            self.proceed.notified().await;
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_llm_call_holds_its_permit_until_its_outcome_is_sent() {
        let limit = limit_of(1);
        let sink = Arc::new(Blocking::default());
        let llm = LlmExecutor {
            provider: Arc::new(Scripted::new([ok("yes")])),
            sink: Arc::clone(&sink),
            clock: Arc::new(TestClock::default()),
            blobs: None,
            limit: limit.clone(),
        };
        let call = tokio::spawn(async move {
            let (agent, call) = (AgentId::from("a"), CallId::from("a:2"));
            run_llm_call(&llm, &agent, 1, &call, &req(), &Secrecy::default()).await;
        });
        tokio::time::timeout(Duration::from_secs(10), sink.started.notified())
            .await
            .expect("no outcome was sent");
        assert_eq!(limit.running(), 1, "freed before the outcome was sent");
        sink.proceed.notify_one();
        call.await.unwrap();
        assert_eq!(limit.running(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_regeneration_holds_its_permit_until_its_outcome_is_sent() {
        let limit = limit_of(1);
        let sink = Arc::new(Blocking::default());
        let job = RegenJob {
            llm: LlmExecutor {
                provider: Arc::new(Scripted::new([ok("S1"), ok("S2"), ok("S3")])),
                sink: Arc::clone(&sink),
                clock: Arc::new(TestClock::default()),
                blobs: None,
                limit: limit.clone(),
            },
            setup: Arc::new(RegenSetup {
                journal: Arc::new(Journal {
                    records: talk_journal(),
                    ..Journal::default()
                }),
                policy: Some(crate::test_support::policy(4, 2)),
            }),
            reads: Arc::new(Semaphore::new(1)),
            agent_type: "t".to_owned(),
        };
        let task = tokio::spawn(async move {
            let call = (AgentId::from("a"), 1, CallId::from("a:9"));
            let regeneration = Regeneration {
                cut_seq: 6,
                generator: "scripted".into(),
            };
            run_regeneration(&job, &call, &regeneration, &Secrecy::default()).await;
        });
        tokio::time::timeout(Duration::from_secs(10), sink.started.notified())
            .await
            .expect("no outcome was sent");
        assert_eq!(limit.running(), 1, "freed before the outcome was sent");
        sink.proceed.notify_one();
        task.await.unwrap();
        assert_eq!(limit.running(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_dispatcher_ends_running_and_queued_llm_calls() {
        let limit = limit_of(2);
        let provider = Arc::new(Scripted::replies((0..10).map(|_| Reply::Hang)));
        let (mut d, sink) =
            regen_dispatcher_with(provider.clone(), Arc::default(), None, limit.clone());
        for i in 0..10 {
            recover_llm_call(&mut d, i % 3, &format!("a:{i}"));
        }
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (2, 8));
        drop(d);
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
        assert_eq!(provider.running.load(Ordering::SeqCst), 0);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
        assert!(sent(&sink).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_waiting_call_is_not_queued_twice() {
        let limit = limit_of(1);
        let (mut d, sink, provider) = limited_dispatcher(&limit, 4);
        recover_llm_call(&mut d, 1, "a:2");
        for _ in 0..3 {
            recover_llm_call(&mut d, 1, "a:4");
            run_tasks().await;
        }
        assert_eq!((limit.running(), limit.queued()), (1, 1));
        settle(&mut d).await;
        // Once for each of the two calls.
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
        assert_eq!(result_ids(&sink), ["a:2", "a:4"]);
    }

    #[tokio::test(start_paused = true)]
    async fn losing_the_partition_drops_its_queued_calls() {
        let limit = limit_of(1);
        let (mut d, sink, provider) = limited_dispatcher(&limit, 6);
        // Partition 0 holds the only permit; the queue mixes both.
        for i in 0..3 {
            recover_llm_call(&mut d, 0, &format!("lost:{i}"));
            recover_llm_call(&mut d, 1, &format!("kept:{i}"));
        }
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (1, 5));
        // Waits until the aborted tasks have stopped.
        d.cancel_partition(0).await;
        assert_eq!((limit.running(), limit.queued()), (1, 2));
        settle(&mut d).await;
        assert_eq!(result_ids(&sink), ["kept:0", "kept:1", "kept:2"]);
        // The lost partition's running call, and the three of the other.
        assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejection_takes_no_permit() {
        let limit = limit_of(1);
        let (mut d, sink, _) = limited_dispatcher(&limit, 0);
        let _held = limit.acquire().await;
        let call = EffectRequest::Tool {
            call_id: CallId::from("a:2"),
            request: ToolRequest {
                tool: "unregistered".into(),
                args: serde_json::json!({}),
            },
            retries: 0,
        };
        dispatch_for_a(&mut d, call, Secrecy::default());
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (1, 0));
        let sent = sent(&sink);
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(
            header(&sent[0], headers::KIND),
            Some(headers::KIND_TOOL_REJECTED)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_regeneration_takes_a_permit_before_it_reads() {
        let limit = limit_of(1);
        let provider = Arc::new(Scripted::new([ok("S1"), ok("S2"), ok("S3")]));
        let journal = Arc::new(Journal {
            records: talk_journal(),
            ..Journal::default()
        });
        let (mut d, sink) =
            regen_dispatcher_with(provider, Arc::clone(&journal), None, limit.clone());
        let held = limit.acquire().await;
        dispatch_for_a(&mut d, regeneration("scripted"), Secrecy::default());
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (1, 1));
        assert_eq!(journal.reads.load(Ordering::SeqCst), 0);
        drop(held);
        settle(&mut d).await;
        assert_eq!(result_ids(&sink), ["a:9"]);
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }
}
