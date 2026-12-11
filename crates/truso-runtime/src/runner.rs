//! The processing loop of one agent type.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use truso_core::{
    Agent, AgentCell, AgentId, CallId, Cause, EffectRequest, Envelope, Incoming, IncomingKind,
    OutputRecord, StepOutput, TEXT_CODEC, Timestamp, apply_journal, step,
};
use truso_effects::LlmProvider;
use truso_journal::{
    CommandConsumer, CommandRecord, ConsumerEvent, DeadReason, DeadRecord, JournalError,
    KafkaConfig, TxnWriter, ensure_topics, headers, partition_for,
};

use crate::RuntimeError;
use crate::clock::Clock;
use crate::dispatch::Dispatcher;
use crate::failpoint;
use crate::partition::PartitionState;

/// Attempts at one command's transaction before an abortable error stops the node.
const MAX_TXN_ATTEMPTS: u32 = 5;
/// Pause before retrying an aborted transaction, multiplied by the attempt number.
const RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// Settings of one registered agent type.
pub(crate) struct RunnerConfig {
    /// Kafka connection.
    pub kafka: KafkaConfig,
    /// Id of the node, for logs.
    pub node_id: String,
    /// Agent type name: the `<name>` in topic names.
    pub name: String,
    /// Partition count of the agent type's topics.
    pub partitions: i32,
    /// Clock for runtime-side timing.
    pub clock: Arc<dyn Clock>,
    /// Executes the agent type's LLM calls; `None` leaves them pending.
    pub llm: Option<Arc<dyn LlmProvider>>,
}

/// The operations of a partition's transactional writer that the runner
/// uses: [`TxnWriter`] in a node, a fake in unit tests.
pub(crate) trait TxnWrite: Send + Sync {
    /// What [`TxnWrite::commit`] reads the consumer group's metadata from.
    type Consumer: Sync;

    /// Begins a transaction.
    fn begin(&self) -> Result<(), JournalError>;

    /// Adds a journal record to the open transaction.
    fn append_journal(&self, env: &Envelope) -> Result<(), JournalError>;

    /// Adds an output record of `agent_id` to the open transaction.
    fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), JournalError>;

    /// Adds a dead-lettered commands record to the open transaction.
    fn append_dead(&self, rec: &DeadRecord) -> Result<(), JournalError>;

    /// Adds the command offset `next_offset` to the open transaction, with
    /// the consumer group's metadata read from `consumer`, and commits it.
    fn commit(
        &self,
        next_offset: i64,
        consumer: &Self::Consumer,
    ) -> impl Future<Output = Result<(), JournalError>> + Send;

    /// Aborts the open transaction.
    fn abort(&self) -> impl Future<Output = Result<(), JournalError>> + Send;
}

impl TxnWrite for TxnWriter {
    type Consumer = CommandConsumer;

    fn begin(&self) -> Result<(), JournalError> {
        TxnWriter::begin(self)
    }

    fn append_journal(&self, env: &Envelope) -> Result<(), JournalError> {
        TxnWriter::append_journal(self, env)
    }

    fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), JournalError> {
        TxnWriter::append_output(self, agent_id, out)
    }

    fn append_dead(&self, rec: &DeadRecord) -> Result<(), JournalError> {
        TxnWriter::append_dead(self, rec)
    }

    async fn commit(
        &self,
        next_offset: i64,
        consumer: &CommandConsumer,
    ) -> Result<(), JournalError> {
        TxnWriter::commit(self, next_offset, &consumer.group_metadata()?).await
    }

    async fn abort(&self) -> Result<(), JournalError> {
        TxnWriter::abort(self).await
    }
}

/// Processes the commands of one agent type, strictly one at a time.
pub(crate) struct Runner<A: Agent, W = TxnWriter> {
    config: RunnerConfig,
    /// Owned partitions with their writer and state.
    parts: HashMap<i32, PartitionState<A, W>>,
    /// Partitions whose writer was fenced: another node owns them now. Their
    /// commands are skipped until the partition is revoked or assigned again.
    fenced: HashSet<i32>,
    /// Executes the effects of committed steps.
    dispatcher: Dispatcher,
}

impl<A: Agent> Runner<A> {
    /// Runs until `stop` turns true (or its sender is dropped). Stops only
    /// between commands, so no transaction is left open.
    pub async fn run(mut self, mut stop: watch::Receiver<bool>) -> Result<(), RuntimeError> {
        let (cfg, node_id, name) = (
            &self.config.kafka,
            self.config.node_id.as_str(),
            self.config.name.as_str(),
        );
        let topics = ensure_topics(cfg, name, self.config.partitions).await?;
        tracing::info!(node_id, agent_type = name, ?topics, "topics ensured");
        let consumer = CommandConsumer::new(cfg, name)?;
        tracing::info!(
            node_id,
            agent_type = name,
            "runner started; polling commands"
        );
        loop {
            let stopped = async {
                // An error means the node is gone: stop as well.
                let _ = stop.wait_for(|s| *s).await;
            };
            let event = tokio::select! {
                biased;
                () = stopped => break,
                event = consumer.next() => event?,
            };
            match event {
                ConsumerEvent::Assigned(partitions) => {
                    tracing::info!(
                        node_id = self.config.node_id,
                        agent_type = self.config.name,
                        ?partitions,
                        "partitions assigned"
                    );
                    for p in partitions {
                        self.fenced.remove(&p);
                        if !self.parts.contains_key(&p) {
                            self.open(p).await?;
                        }
                    }
                }
                ConsumerEvent::Revoked(partitions) => {
                    tracing::info!(
                        node_id = self.config.node_id,
                        agent_type = self.config.name,
                        ?partitions,
                        "partitions revoked"
                    );
                    for p in partitions {
                        self.release(p).await;
                    }
                }
                ConsumerEvent::Command(rec) => {
                    self.process(&consumer, &topics.commands, rec).await?;
                }
                ConsumerEvent::Dead(rec) => {
                    if self.owns(rec.partition, rec.offset) {
                        self.dead_letter(&consumer, &topics.commands, rec).await?;
                    }
                }
            }
        }
        tracing::info!(
            node_id = self.config.node_id,
            agent_type = self.config.name,
            "runner stopped"
        );
        Ok(())
    }

    /// Takes over partition `p` and hands on the effects its journal left pending.
    async fn open(&mut self, p: i32) -> Result<(), RuntimeError> {
        let c = &self.config;
        match PartitionState::<A>::open(&c.kafka, &c.node_id, &c.name, p, c.clock.as_ref()).await {
            Ok((state, pending)) => {
                self.parts.insert(p, state);
                for (agent_id, effect) in pending {
                    self.hand_off(&agent_id, p, effect);
                }
                Ok(())
            }
            Err(RuntimeError::Journal(JournalError::Fenced)) => {
                self.mark_fenced(p).await;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }
}

impl<A: Agent, W: TxnWrite> Runner<A, W> {
    /// A runner that owns no partitions yet.
    pub fn new(config: RunnerConfig) -> Result<Self, RuntimeError> {
        let dispatcher = Dispatcher::new(
            &config.kafka,
            &config.node_id,
            &config.name,
            config.llm.clone(),
        )?;
        Ok(Runner {
            config,
            parts: HashMap::new(),
            fenced: HashSet::new(),
            dispatcher,
        })
    }

    /// Whether this node processes the record at `offset` of commands
    /// partition `p`: it holds the partition and its writer is not fenced.
    fn owns(&self, p: i32, offset: i64) -> bool {
        match route(self.parts.contains_key(&p), self.fenced.contains(&p)) {
            Route::Process => true,
            Route::SkipFenced => false,
            Route::SkipNotOwned => {
                tracing::warn!(
                    node_id = self.config.node_id,
                    agent_type = self.config.name,
                    partition = p,
                    offset,
                    "command for a partition this node does not hold; skipping it"
                );
                false
            }
        }
    }

    /// Processes one command in one transaction, then replaces the agent's
    /// state with the step folded into it and hands on its effects.
    ///
    /// A command in another partition than its key's, one whose step panics
    /// while folded into a copy of the agent's state, and one whose step has a
    /// record over the size limit are dead-lettered instead; the agent's state
    /// is unchanged.
    async fn process(
        &mut self,
        consumer: &W::Consumer,
        commands_topic: &str,
        rec: CommandRecord,
    ) -> Result<(), RuntimeError> {
        let p = rec.partition;
        if !self.owns(p, rec.offset) {
            return Ok(());
        }
        if partition_for(&rec.agent_id, self.config.partitions) != p {
            let dead = rec.into_dead(DeadReason::Misplaced);
            return self.dead_letter(consumer, commands_topic, dead).await;
        }
        let Some(part) = self.parts.get_mut(&p) else {
            return Ok(());
        };
        let next_offset = rec.offset + 1;
        let agent_id = AgentId::from(rec.agent_id.as_str());
        let input = incoming(commands_topic, &rec);
        // Agent code runs here: `apply` and the state's `Clone` and
        // `Deserialize` while folding (`step` catches panics in `handle`
        // itself). The live cell is only read; on a panic the copy is dropped.
        let folded = panic::catch_unwind(AssertUnwindSafe(|| {
            let mut working: AgentCell<A> = part.cells.get(&agent_id).cloned().unwrap_or_default();
            let out = step(&agent_id, &working, input);
            for env in &out.journal {
                apply_journal(&mut working, env)?;
            }
            Ok((out, working))
        }));
        let (out, working) = match folded {
            Ok(Ok(stepped)) => stepped,
            Ok(Err(source)) => {
                return Err(RuntimeError::Replay {
                    agent_type: self.config.name.clone(),
                    partition: p,
                    source,
                });
            }
            Err(_) => {
                let dead = rec.into_dead(DeadReason::AgentPanic);
                return self.dead_letter(consumer, commands_topic, dead).await;
            }
        };

        failpoint::hit("before_txn_begin");
        let batch = Batch::Step {
            agent_id: &agent_id,
            out: &out,
        };
        match commit(&self.config, &part.writer, consumer, p, batch, next_offset).await {
            Ok(()) => {}
            Err(JournalError::Fenced) => {
                self.mark_fenced(p).await;
                return Ok(());
            }
            Err(JournalError::RecordTooLarge) => {
                let dead = rec.into_dead(DeadReason::TooLarge);
                return self.dead_letter(consumer, commands_topic, dead).await;
            }
            Err(e) => return Err(e.into()),
        }
        failpoint::hit("after_commit_before_apply");

        part.cells.insert(agent_id.clone(), working);
        for effect in out.effects {
            self.hand_off(&agent_id, p, effect);
        }
        Ok(())
    }

    /// Writes `rec` to the dead-letter topic and commits its offset, in one
    /// transaction; without its payload ([`DeadRecord::without_payload`]) if
    /// it is too large with it. The partition must be open.
    async fn dead_letter(
        &mut self,
        consumer: &W::Consumer,
        commands_topic: &str,
        rec: DeadRecord,
    ) -> Result<(), RuntimeError> {
        let p = rec.partition;
        let Some(writer) = self.parts.get(&p).map(|part| &part.writer) else {
            return Ok(());
        };
        let cfg = &self.config;
        let mut result = commit(cfg, writer, consumer, p, Batch::Dead(&rec), rec.offset + 1).await;
        let rec = if matches!(result, Err(JournalError::RecordTooLarge)) {
            // Too large even as a dead record (`commit` aborted it): write it
            // without its payload. If that is still too large, the node stops.
            let cut = rec.without_payload();
            result = commit(cfg, writer, consumer, p, Batch::Dead(&cut), cut.offset + 1).await;
            cut
        } else {
            rec
        };
        match result {
            Ok(()) => {
                tracing::error!(
                    node_id = self.config.node_id,
                    agent_type = self.config.name,
                    partition = p,
                    reason = rec.reason.as_str(),
                    source = format!("{commands_topic}:{p}:{}", rec.offset),
                    truncated = rec.truncated,
                    "command cannot be processed; dead-lettered"
                );
                Ok(())
            }
            Err(JournalError::Fenced) => {
                self.mark_fenced(p).await;
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Drops partition `p`: its writer was fenced, so another node owns it
    /// now. Its writer is not re-created, which would fence the new owner,
    /// and its running LLM calls are cancelled: the new owner runs them.
    async fn mark_fenced(&mut self, p: i32) {
        tracing::warn!(
            node_id = self.config.node_id,
            agent_type = self.config.name,
            partition = p,
            "writer fenced: another node owns the partition; dropping it"
        );
        self.parts.remove(&p);
        self.fenced.insert(p);
        self.dispatcher.cancel_partition(p).await;
    }

    /// Drops revoked partition `p`: its writer, its agents' state and its
    /// running LLM calls. Called between commands, so no transaction is open.
    async fn release(&mut self, p: i32) {
        self.parts.remove(&p);
        self.fenced.remove(&p);
        self.dispatcher.cancel_partition(p).await;
    }

    /// Hands on a durable effect of `agent_id`, journaled in partition
    /// `partition`, for execution, without waiting for it. Called for the
    /// effects of every committed step and for the effects found pending at
    /// recovery; a result goes back to `partition`.
    fn hand_off(&mut self, agent_id: &AgentId, partition: i32, effect: EffectRequest) {
        tracing::debug!(
            node_id = self.config.node_id,
            agent_type = self.config.name,
            partition,
            agent = %agent_id,
            ?effect,
            "dispatching effect"
        );
        self.dispatcher.dispatch(agent_id, partition, effect);
    }
}

/// What to do with a command, given the state of its partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// The partition is open: process the command.
    Process,
    /// The partition's writer was fenced: another node owns it now.
    SkipFenced,
    /// The partition is not open, for example a command fetched before a
    /// revocation. A writer is created only on an `Assigned` event, never here:
    /// creating one would fence the partition's actual owner. The owner
    /// processes the command from its committed offset.
    SkipNotOwned,
}

/// Routes a command for a partition that is `open` and/or `fenced`.
fn route(open: bool, fenced: bool) -> Route {
    match (open, fenced) {
        (_, true) => Route::SkipFenced,
        (true, false) => Route::Process,
        (false, false) => Route::SkipNotOwned,
    }
}

/// What one transaction writes besides the command offset.
#[derive(Clone, Copy)]
enum Batch<'a> {
    /// A step's journal records and outputs.
    Step {
        /// The agent the step belongs to.
        agent_id: &'a AgentId,
        /// The step.
        out: &'a StepOutput,
    },
    /// A dead-lettered record.
    Dead(&'a DeadRecord),
}

impl Batch<'_> {
    /// What the batch is for, for logs.
    fn label(&self) -> String {
        match self {
            Batch::Step { agent_id, .. } => format!("agent {agent_id}"),
            Batch::Dead(rec) => format!("dead record {}/{}", rec.partition, rec.offset),
        }
    }
}

/// Commits `batch` of commands partition `partition` together with the
/// command offset in one transaction. On an abortable error the transaction is
/// aborted and retried, up to [`MAX_TXN_ATTEMPTS`] attempts; on
/// [`JournalError::RecordTooLarge`] it is aborted and the error returned.
async fn commit<W: TxnWrite>(
    cfg: &RunnerConfig,
    writer: &W,
    consumer: &W::Consumer,
    partition: i32,
    batch: Batch<'_>,
    next_offset: i64,
) -> Result<(), JournalError> {
    let mut attempt = 1;
    loop {
        match transaction(writer, consumer, batch, next_offset).await {
            Err(JournalError::Abortable(reason)) => {
                writer.abort().await?;
                if attempt == MAX_TXN_ATTEMPTS {
                    return Err(JournalError::Fatal(format!(
                        "transaction aborted {attempt} times, last: {reason}"
                    )));
                }
                tracing::warn!(
                    node_id = cfg.node_id,
                    agent_type = cfg.name,
                    partition,
                    batch = batch.label(),
                    attempt,
                    %reason,
                    "transaction aborted; retrying"
                );
                tokio::time::sleep(RETRY_BACKOFF * attempt).await;
                attempt += 1;
            }
            Err(JournalError::RecordTooLarge) => {
                writer.abort().await?;
                return Err(JournalError::RecordTooLarge);
            }
            Ok(()) => {
                tracing::debug!(
                    node_id = cfg.node_id,
                    agent_type = cfg.name,
                    partition,
                    offset = next_offset - 1,
                    batch = batch.label(),
                    "transaction committed"
                );
                return Ok(());
            }
            other => return other,
        }
    }
}

/// One attempt at a batch's transaction.
async fn transaction<W: TxnWrite>(
    writer: &W,
    consumer: &W::Consumer,
    batch: Batch<'_>,
    next_offset: i64,
) -> Result<(), JournalError> {
    writer.begin()?;
    match batch {
        Batch::Step { agent_id, out } => {
            for env in &out.journal {
                writer.append_journal(env)?;
            }
            for output in &out.outputs {
                writer.append_output(agent_id.as_str(), output)?;
            }
        }
        Batch::Dead(rec) => writer.append_dead(rec)?,
    }
    failpoint::hit("after_send_before_commit");
    writer.commit(next_offset, consumer).await
}

/// Decodes a command record into the input of `step`.
///
/// `truso-kind = llm_result` and `llm_failed` become an LLM result or failure
/// with codec `text`, whatever the codec header says. Any other kind than
/// these and `command` becomes [`IncomingKind::Unknown`], which `step`
/// journals as rejected.
fn incoming(commands_topic: &str, rec: &CommandRecord) -> Incoming {
    let (kind, codec) = match rec.kind.as_str() {
        headers::KIND_COMMAND => (IncomingKind::Command, rec.codec.clone()),
        headers::KIND_LLM_RESULT => (IncomingKind::LlmResult, TEXT_CODEC.to_owned()),
        headers::KIND_LLM_FAILED => (IncomingKind::LlmFailed, TEXT_CODEC.to_owned()),
        other => (IncomingKind::Unknown(other.to_owned()), rec.codec.clone()),
    };
    Incoming {
        kind,
        payload: rec.payload.clone(),
        codec,
        call_id: rec.call_id.as_deref().map(CallId::from),
        command_id: rec.command_id.clone(),
        reason: rec.reason.clone(),
        cause: Cause {
            topic: commands_topic.to_owned(),
            partition: rec.partition,
            offset: rec.offset,
        },
        timestamp: Timestamp::from_millis(rec.timestamp_ms),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use counter::Counter;

    use crate::clock::SystemClock;

    /// Partition count of the runner under test.
    const PARTS: i32 = 4;

    /// What a [`FakeWriter`] was asked to do.
    #[derive(Debug, Default)]
    struct WriterLog {
        begun: u32,
        appended: u32,
        aborted: u32,
        /// Command offsets of the committed transactions.
        committed: Vec<i64>,
    }

    /// A writer whose commits return scripted results (then `Ok`), and which
    /// records its calls in a log that outlives it.
    #[derive(Default)]
    struct FakeWriter {
        log: Arc<Mutex<WriterLog>>,
        commits: Mutex<VecDeque<Result<(), JournalError>>>,
    }

    impl FakeWriter {
        fn new(commits: impl IntoIterator<Item = Result<(), JournalError>>) -> Self {
            FakeWriter {
                log: Arc::default(),
                commits: Mutex::new(commits.into_iter().collect()),
            }
        }
    }

    impl TxnWrite for FakeWriter {
        type Consumer = ();

        fn begin(&self) -> Result<(), JournalError> {
            self.log.lock().unwrap().begun += 1;
            Ok(())
        }

        fn append_journal(&self, _env: &Envelope) -> Result<(), JournalError> {
            self.log.lock().unwrap().appended += 1;
            Ok(())
        }

        fn append_output(&self, _agent_id: &str, _out: &OutputRecord) -> Result<(), JournalError> {
            self.log.lock().unwrap().appended += 1;
            Ok(())
        }

        fn append_dead(&self, _rec: &DeadRecord) -> Result<(), JournalError> {
            self.log.lock().unwrap().appended += 1;
            Ok(())
        }

        async fn commit(&self, next_offset: i64, _consumer: &()) -> Result<(), JournalError> {
            let result = self.commits.lock().unwrap().pop_front().unwrap_or(Ok(()));
            if result.is_ok() {
                self.log.lock().unwrap().committed.push(next_offset);
            }
            result
        }

        async fn abort(&self) -> Result<(), JournalError> {
            self.log.lock().unwrap().aborted += 1;
            Ok(())
        }
    }

    /// A counter runner owning the partition of agent `a` with `writer`, no
    /// LLM provider and no Kafka connection. Returns it with that partition.
    fn fake_runner(writer: FakeWriter) -> (Runner<Counter, FakeWriter>, i32) {
        let config = RunnerConfig {
            kafka: KafkaConfig {
                bootstrap_servers: "127.0.0.1:9".into(),
                overrides: Vec::new(),
            },
            node_id: "node-1".into(),
            name: "t".into(),
            partitions: PARTS,
            clock: Arc::new(SystemClock),
            llm: None,
        };
        let mut runner = Runner::new(config).unwrap();
        let p = partition_for("a", PARTS);
        runner.parts.insert(
            p,
            PartitionState {
                writer,
                cells: HashMap::new(),
            },
        );
        (runner, p)
    }

    /// `Add 1` for agent `a` at `offset` of commands partition `p`.
    fn add_one(p: i32, offset: i64) -> CommandRecord {
        let mut rec = record("command", "json");
        rec.payload = br#"{"Add":{"amount":1}}"#.to_vec();
        rec.partition = p;
        rec.offset = offset;
        rec
    }

    /// Counter value of agent `a` in partition `p`, if the runner holds it.
    fn value(runner: &Runner<Counter, FakeWriter>, p: i32) -> Option<i64> {
        let cell = runner.parts.get(&p)?.cells.get(&AgentId::from("a"))?;
        Some(cell.state.value)
    }

    #[tokio::test]
    async fn fenced_commit_marks_partition_and_skips_its_commands() {
        let writer = FakeWriter::new([Err(JournalError::Fenced)]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer);

        // The node keeps running: a fenced commit is not an error.
        runner
            .process(&(), "t.commands", add_one(p, 0))
            .await
            .unwrap();
        assert!(runner.fenced.contains(&p));
        assert!(!runner.parts.contains_key(&p), "fenced writer kept");
        assert!(!runner.owns(p, 1));

        // Later commands of the partition are skipped: no transaction is begun.
        runner
            .process(&(), "t.commands", add_one(p, 1))
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.begun, 1);
        assert!(log.committed.is_empty());
        assert_eq!(log.aborted, 0, "a fenced writer cannot abort");
    }

    #[tokio::test(start_paused = true)]
    async fn abortable_error_is_retried_then_stops_after_five() {
        let abortable = || Err(JournalError::Abortable("busy".into()));
        let writer = FakeWriter::new(
            [abortable(), abortable(), Ok(())]
                .into_iter()
                .chain(std::iter::repeat_with(abortable).take(5)),
        );
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer);

        // Aborted twice, committed at the third attempt.
        runner
            .process(&(), "t.commands", add_one(p, 0))
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!((log.begun, log.aborted), (3, 2));
            assert_eq!(log.committed, [1]);
        }
        assert_eq!(value(&runner, p), Some(1));

        // Aborted five times: the runner stops with an error, and the state
        // does not take the step that never committed.
        let err = runner
            .process(&(), "t.commands", add_one(p, 1))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, RuntimeError::Journal(JournalError::Fatal(m))
                if m.contains("aborted 5 times") && m.contains("busy")),
            "{err:?}"
        );
        let log = log.lock().unwrap();
        assert_eq!((log.begun, log.aborted), (3 + 5, 2 + 5));
        assert_eq!(log.committed, [1]);
        assert_eq!(value(&runner, p), Some(1));
    }

    fn record(kind: &str, codec: &str) -> CommandRecord {
        CommandRecord {
            agent_id: "a".into(),
            payload: b"p".to_vec(),
            kind: kind.into(),
            codec: codec.into(),
            call_id: Some("a:2".into()),
            command_id: Some("cmd-1".into()),
            reason: None,
            partition: 3,
            offset: 41,
            timestamp_ms: 1_700_000_000_123,
            headers: Vec::new(),
        }
    }

    #[test]
    fn only_open_unfenced_partitions_are_processed() {
        assert_eq!(route(true, false), Route::Process);
        assert_eq!(route(false, true), Route::SkipFenced);
        assert_eq!(route(true, true), Route::SkipFenced);
        // Never opened (or already revoked): skipped, not opened.
        assert_eq!(route(false, false), Route::SkipNotOwned);
    }

    #[test]
    fn command_record_maps_to_incoming() {
        let i = incoming("truso.t.commands", &record("command", "json"));
        assert_eq!(i.kind, IncomingKind::Command);
        assert_eq!(i.codec, "json");
        assert_eq!(i.payload, b"p");
        assert_eq!(i.call_id, Some(CallId::from("a:2")));
        assert_eq!(i.command_id.as_deref(), Some("cmd-1"));
        assert_eq!(
            i.cause,
            Cause {
                topic: "truso.t.commands".into(),
                partition: 3,
                offset: 41
            }
        );
        assert_eq!(i.timestamp, Timestamp::from_millis(1_700_000_000_123));
    }

    #[test]
    fn llm_result_is_text_whatever_the_codec_header() {
        let i = incoming("t", &record("llm_result", "json"));
        assert_eq!(i.kind, IncomingKind::LlmResult);
        assert_eq!(i.codec, "text");
    }

    #[test]
    fn llm_failed_carries_its_reason() {
        let mut rec = record("llm_failed", "json");
        rec.reason = Some("down".into());
        let i = incoming("t", &rec);
        assert_eq!(i.kind, IncomingKind::LlmFailed);
        assert_eq!(i.codec, "text");
        assert_eq!(i.reason.as_deref(), Some("down"));
    }

    #[test]
    fn unknown_kind_is_journaled_as_rejected() {
        let mut rec = record("timer", "json");
        rec.payload = br#"{"Add":{"amount":1}}"#.to_vec();
        let cell = truso_core::AgentCell::<counter::Counter>::default();
        let out = step(&AgentId::from("a"), &cell, incoming("t", &rec));
        let kinds: Vec<_> = out.journal.iter().map(|e| e.kind()).collect();
        assert_eq!(kinds, [truso_core::Kind::InputRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_kind"));
        assert_eq!(out.journal[0].payload, br#"<unsupported kind "timer">"#);
        assert_eq!(out.journal[0].call_id, None);
        assert!(out.outputs.is_empty());
    }
}
