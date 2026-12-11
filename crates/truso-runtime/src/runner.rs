//! The processing loop of one agent type.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use truso_core::{
    Agent, AgentId, CallId, Cause, EffectRequest, Incoming, IncomingKind, StepOutput, TEXT_CODEC,
    Timestamp, apply_journal, step,
};
use truso_effects::LlmProvider;
use truso_journal::{
    CommandConsumer, CommandRecord, ConsumerEvent, JournalError, KafkaConfig, TxnWriter,
    ensure_topics, headers,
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
    /// Agent type name: the `<name>` in topic names.
    pub name: String,
    /// Partition count of the agent type's topics.
    pub partitions: i32,
    /// Clock for runtime-side timing.
    pub clock: Arc<dyn Clock>,
    /// Executes the agent type's LLM calls; `None` leaves them pending.
    pub llm: Option<Arc<dyn LlmProvider>>,
}

/// Processes the commands of one agent type, strictly one at a time.
pub(crate) struct Runner<A: Agent> {
    config: RunnerConfig,
    /// Owned partitions with their writer and state.
    parts: HashMap<i32, PartitionState<A>>,
    /// Partitions whose writer was fenced: another node owns them now. Their
    /// commands are skipped until the partition is revoked or assigned again.
    fenced: HashSet<i32>,
    /// Executes the effects of committed steps.
    dispatcher: Dispatcher,
}

impl<A: Agent> Runner<A> {
    /// A runner that owns no partitions yet.
    pub fn new(config: RunnerConfig) -> Result<Self, RuntimeError> {
        let dispatcher = Dispatcher::new(&config.kafka, &config.name, config.llm.clone())?;
        Ok(Runner {
            config,
            parts: HashMap::new(),
            fenced: HashSet::new(),
            dispatcher,
        })
    }

    /// Runs until `stop` turns true (or its sender is dropped). Stops only
    /// between commands, so no transaction is left open.
    pub async fn run(mut self, mut stop: watch::Receiver<bool>) -> Result<(), RuntimeError> {
        let (cfg, name) = (&self.config.kafka, self.config.name.as_str());
        let topics = ensure_topics(cfg, name, self.config.partitions).await?;
        tracing::info!(agent_type = name, ?topics, "topics ensured");
        let consumer = CommandConsumer::new(cfg, name)?;
        tracing::info!(agent_type = name, "runner started; polling commands");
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
                    for p in partitions {
                        self.fenced.remove(&p);
                        if !self.parts.contains_key(&p) {
                            self.open(p).await?;
                        }
                    }
                }
                ConsumerEvent::Revoked(partitions) => {
                    for p in partitions {
                        self.parts.remove(&p);
                        self.fenced.remove(&p);
                    }
                }
                ConsumerEvent::Command(rec) => {
                    self.process(&consumer, &topics.commands, rec).await?;
                }
            }
        }
        tracing::info!(agent_type = self.config.name, "runner stopped");
        Ok(())
    }

    /// Takes over partition `p` and hands on the effects its journal left pending.
    async fn open(&mut self, p: i32) -> Result<(), RuntimeError> {
        let c = &self.config;
        match PartitionState::<A>::open(&c.kafka, &c.name, p, c.clock.as_ref()).await {
            Ok((state, pending)) => {
                self.parts.insert(p, state);
                for (agent_id, effect) in pending {
                    self.hand_off(&agent_id, p, effect);
                }
                Ok(())
            }
            Err(RuntimeError::Journal(JournalError::Fenced)) => {
                self.mark_fenced(p);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Processes one command in one transaction, then folds the committed
    /// records into the agent's state and hands on its effects.
    async fn process(
        &mut self,
        consumer: &CommandConsumer,
        commands_topic: &str,
        rec: CommandRecord,
    ) -> Result<(), RuntimeError> {
        let p = rec.partition;
        match route(self.parts.contains_key(&p), self.fenced.contains(&p)) {
            Route::Process => {}
            Route::SkipFenced => return Ok(()),
            Route::SkipNotOwned => {
                tracing::warn!(
                    agent_type = self.config.name,
                    partition = p,
                    offset = rec.offset,
                    "command for a partition this node does not hold; skipping it"
                );
                return Ok(());
            }
        }
        let Some(part) = self.parts.get_mut(&p) else {
            return Ok(());
        };
        let next_offset = rec.offset + 1;
        let agent_id = AgentId::from(rec.agent_id.as_str());
        let out = step(
            &agent_id,
            part.cells.entry(agent_id.clone()).or_default(),
            incoming(commands_topic, rec),
        );

        failpoint::hit("before_txn_begin");
        match commit_step(&part.writer, consumer, &agent_id, &out, next_offset).await {
            Ok(()) => {}
            Err(JournalError::Fenced) => {
                self.mark_fenced(p);
                return Ok(());
            }
            Err(e) => return Err(e.into()),
        }
        failpoint::hit("after_commit_before_apply");

        let cell = part.cells.entry(agent_id.clone()).or_default();
        for env in &out.journal {
            apply_journal(cell, env).map_err(|source| RuntimeError::Replay {
                agent_type: self.config.name.clone(),
                partition: p,
                source,
            })?;
        }
        for effect in out.effects {
            self.hand_off(&agent_id, p, effect);
        }
        Ok(())
    }

    /// Drops partition `p`: another node owns it now. Its writer is not
    /// re-created, which would fence the new owner.
    fn mark_fenced(&mut self, p: i32) {
        tracing::warn!(
            agent_type = self.config.name,
            partition = p,
            "writer fenced: another node owns the partition; dropping it"
        );
        self.parts.remove(&p);
        self.fenced.insert(p);
    }

    /// Hands on a durable effect of `agent_id`, journaled in partition
    /// `partition`, for execution, without waiting for it. Called for the
    /// effects of every committed step and for the effects found pending at
    /// recovery; a result goes back to `partition`.
    fn hand_off(&mut self, agent_id: &AgentId, partition: i32, effect: EffectRequest) {
        tracing::debug!(
            agent_type = self.config.name,
            agent = %agent_id,
            partition,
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

/// Commits one step's journal records and outputs together with the command
/// offset in one transaction. On an abortable error the transaction is aborted
/// and retried, up to [`MAX_TXN_ATTEMPTS`] attempts.
async fn commit_step(
    writer: &TxnWriter,
    consumer: &CommandConsumer,
    agent_id: &AgentId,
    out: &StepOutput,
    next_offset: i64,
) -> Result<(), JournalError> {
    let mut attempt = 1;
    loop {
        match transaction(writer, consumer, agent_id, out, next_offset).await {
            Err(JournalError::Abortable(reason)) => {
                writer.abort().await?;
                if attempt == MAX_TXN_ATTEMPTS {
                    return Err(JournalError::Fatal(format!(
                        "transaction aborted {attempt} times, last: {reason}"
                    )));
                }
                tracing::warn!(agent = %agent_id, attempt, %reason, "transaction aborted; retrying");
                tokio::time::sleep(RETRY_BACKOFF * attempt).await;
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// One attempt at a step's transaction.
async fn transaction(
    writer: &TxnWriter,
    consumer: &CommandConsumer,
    agent_id: &AgentId,
    out: &StepOutput,
    next_offset: i64,
) -> Result<(), JournalError> {
    writer.begin()?;
    for env in &out.journal {
        writer.append_journal(env)?;
    }
    for output in &out.outputs {
        writer.append_output(agent_id.as_str(), output)?;
    }
    failpoint::hit("after_send_before_commit");
    writer
        .commit(next_offset, &consumer.group_metadata()?)
        .await
}

/// Decodes a command record into the input of `step`.
///
/// `truso-kind = llm_result` and `llm_failed` become an LLM result or failure
/// with codec `text`, whatever the codec header says. Any other kind than
/// these and `command` becomes [`IncomingKind::Unknown`], which `step`
/// journals as rejected.
fn incoming(commands_topic: &str, rec: CommandRecord) -> Incoming {
    let (kind, codec) = match rec.kind.as_str() {
        headers::KIND_COMMAND => (IncomingKind::Command, rec.codec),
        headers::KIND_LLM_RESULT => (IncomingKind::LlmResult, TEXT_CODEC.to_owned()),
        headers::KIND_LLM_FAILED => (IncomingKind::LlmFailed, TEXT_CODEC.to_owned()),
        other => (IncomingKind::Unknown(other.to_owned()), rec.codec),
    };
    Incoming {
        kind,
        payload: rec.payload,
        codec,
        call_id: rec.call_id.map(CallId::from),
        command_id: rec.command_id,
        reason: rec.reason,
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
        let i = incoming("truso.t.commands", record("command", "json"));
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
        let i = incoming("t", record("llm_result", "json"));
        assert_eq!(i.kind, IncomingKind::LlmResult);
        assert_eq!(i.codec, "text");
    }

    #[test]
    fn llm_failed_carries_its_reason() {
        let mut rec = record("llm_failed", "json");
        rec.reason = Some("down".into());
        let i = incoming("t", rec);
        assert_eq!(i.kind, IncomingKind::LlmFailed);
        assert_eq!(i.codec, "text");
        assert_eq!(i.reason.as_deref(), Some("down"));
    }

    #[test]
    fn unknown_kind_is_journaled_as_rejected() {
        let mut rec = record("timer", "json");
        rec.payload = br#"{"Add":{"amount":1}}"#.to_vec();
        let cell = truso_core::AgentCell::<counter::Counter>::default();
        let out = step(&AgentId::from("a"), &cell, incoming("t", rec));
        let kinds: Vec<_> = out.journal.iter().map(|e| e.kind()).collect();
        assert_eq!(kinds, [truso_core::Kind::InputRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_kind"));
        assert_eq!(out.journal[0].payload, br#"<unsupported kind "timer">"#);
        assert_eq!(out.journal[0].call_id, None);
        assert!(out.outputs.is_empty());
    }
}
