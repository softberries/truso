//! Checks the committed history of an agent type for lost, duplicated or
//! out-of-order records.
//!
//! The invariants checked (numbered as in the M0 plan):
//!
//! - **C1** Every agent's journal seqs are contiguous from 1.
//! - **C2** Every command below the consumer group's committed offset is
//!   journaled exactly once as an input: one `InputReceived`, `InputRejected`,
//!   `DuplicateResultIgnored` or `ResultRejected` record caused by it; or it
//!   is in the dead-letter topic and has no input record at all. An answer
//!   the agent rejects or panics on is journaled as `InputReceived`, the
//!   answer record, then `InputRejected`, all with the same cause (decisions
//!   026 and 030): that `InputRejected` belongs to the step's `InputReceived`
//!   and is not counted again. So is the `InputRejected` of a rejected reply
//!   to an ask, after `InputReceived` and `WaitClosed`.
//! - **C3** Every `LlmResult` or `LlmFailed` answers an `LlmIntent` of the
//!   same agent, or the `CompactionStarted` without a deferred call that
//!   starts a regeneration (its envelope's call id), and no intent has more
//!   than one of them (a result and a failure count together). An intent
//!   with neither is allowed: the call may still be pending. The
//!   `InputReceived` record of a result or failure (one with a call id) has
//!   an empty payload: the output is in `LlmResult` only.
//!   C3 covers LLM calls only.
//! - **C4** Every `ToolResult`, `ToolFailed`, `ToolUnknown`, `ToolRejected`,
//!   `ToolRetry` and `LateResult` record has a `ToolIntent` of the same agent
//!   with its call id, before it. No tool call has more than one of
//!   `ToolResult`, `ToolFailed`, `ToolRejected` and `ToolUnknown` (counted
//!   together), and no `ToolRetry` follows that record. A `LateResult` comes
//!   after a `ToolUnknown` of its call, and a call has at most one. A call
//!   has at most [`MAX_TOOL_RETRIES`] `ToolRetry` records.
//! - **C5** Tool calls against what the tool server executed
//!   ([`JournalChecker::check_tools`], given the server's log): every
//!   invocation has a `ToolIntent` of that tool with its call id; a call of a
//!   tool that is not idempotent is invoked at most once; every invocation of
//!   an idempotent tool carries the call id as its idempotency key; a call
//!   with a `ToolResult` was invoked at least once, and a call with a
//!   `ToolRejected` never.
//! - **C6** Every `OutputEmitted` record has exactly one output record with the
//!   same agent, seq and payload, and every output record has its `OutputEmitted`.
//!
//! - **C7** Timers and waits, per agent in seq order. A `TimerFired` record
//!   names a timer the agent holds with that due time (scheduled, and not
//!   cancelled, replaced or fired since), once. A `WaitClosed` record closes
//!   a wait that is open, once. A `WaitOpened` record has an `OutputEmitted`
//!   record of its step whose payload names its wait, unless it names an
//!   agent asked (`ask`): such a wait is checked by C8. A firing or timeout
//!   the agent rejects is journaled as `InputReceived`, `TimerFired` or
//!   `WaitClosed` (timed out), `InputRejected`: one input (C2). An agent
//!   whose records the checker cannot read is skipped, as below. Violations
//!   name the agent, the seq and the kind of record, never a timer id (its
//!   length only) or a payload.
//! - **C8** Messages and asks, per agent. A `MessageSent` record of an `ask`
//!   has a `WaitOpened` record of its step for its wait, and a `WaitOpened`
//!   record of an ask has that `MessageSent`. A step whose input was rejected
//!   (`InputRejected` or `ResultRejected`) has no `MessageSent`, except the
//!   one `rejected` reply to the sender of a message that asked. A reply
//!   that is accepted (`InputReceived` with an outcome in `peer`) answers an
//!   ask open at that point. A reply's sender is not compared with the agent
//!   asked.
//! - **C9** No agent has two `InputReceived` records with one command id
//!   while it still remembers the first: as the runtime does, an id is
//!   forgotten once its window has passed, counted by the records'
//!   timestamps, or once the cap pushes it out ([`DedupeRule`]). Violations
//!   never name the command id.
//!
//!   As for C7, C8 and C9 skip an erased agent and one with a record they
//!   read that is sealed or offloaded and unreadable.
//!
//! A journal record that holds a blob reference in place of its payload
//! (decision 038) is reported as [`Violation::UnresolvedBlob`] unless the
//! history is checked with the blob store
//! ([`JournalChecker::check_with_blobs`], [`JournalChecker::resolve`]).
//!
//! Encryption and erase (M2c): the checker reads every partition's keys and
//! opens each record that carries `encryption` (after resolving its blob)
//! before the checks that read payloads; one that does not open, of an
//! agent that is not erased, is [`Violation::Undecryptable`] and its
//! payload is not checked. Only that marker says a record is sealed. For
//! an agent with an `Erased` record only the structure is checked (C1, C2,
//! C3 and C4 without payloads, and no record after `Erased`:
//! [`Violation::RecordAfterErased`]); its payloads and unresolved blobs are
//! not, and its outputs only have to exist once each.
//!
//! That the state equals the fold of the journal is checked by tests against
//! a model.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use truso_blob::{BlobError, BlobRef, BlobStore};
use truso_core::{Compaction, Envelope, Kind, MAX_TOOL_RETRIES, ToolRequest, reason_is_code};
use truso_storage::{AgentKeys, CommandRecord, DeadRecord, OutputMessage, Storage, StorageError};

use crate::tool_server::Invocation;

/// What [`JournalChecker`] is told about the checked agent type's command
/// dedupe, for C9. The default is that of an agent type which sets neither
/// `Agent::DEDUPE_WINDOW` nor `Agent::DEDUPE_MAX_IDS`: 24 hours and 1024.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DedupeRule {
    /// The type's `Agent::DEDUPE_WINDOW`.
    pub window: Duration,
    /// The type's `Agent::DEDUPE_MAX_IDS`; 0 turns the check off.
    pub max_ids: usize,
}

impl Default for DedupeRule {
    fn default() -> Self {
        DedupeRule {
            window: Duration::from_secs(24 * 60 * 60),
            max_ids: 1024,
        }
    }
}

/// One broken invariant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Violation {
    /// C1: the agent's journal skips or repeats a seq.
    SeqGap {
        /// The agent.
        agent: String,
        /// Seq that should have come next.
        expected: u64,
        /// Seq found instead.
        found: u64,
    },
    /// C2: a committed command has no input record (it was lost).
    CommandWithoutInput {
        /// Commands partition.
        partition: i32,
        /// Command offset.
        offset: i64,
    },
    /// C2: a committed command has more than one input record (it was processed again).
    CommandWithMultipleInputs {
        /// Commands partition.
        partition: i32,
        /// Command offset.
        offset: i64,
        /// Number of input records found.
        count: usize,
    },
    /// C2: a command is in the dead-letter topic and also has input records
    /// (it was both dead-lettered and processed).
    DeadAndProcessed {
        /// Commands partition.
        partition: i32,
        /// Command offset.
        offset: i64,
        /// Number of input records found.
        count: usize,
    },
    /// C2: a commands record is in the dead-letter topic more than once.
    DeadLetteredTwice {
        /// Commands partition.
        partition: i32,
        /// Command offset.
        offset: i64,
        /// Number of dead-letter records found.
        count: usize,
    },
    /// C3: an `LlmResult` or `LlmFailed` record has no `LlmIntent`, nor a
    /// `CompactionStarted` starting a regeneration, with its call id.
    ResultWithoutIntent {
        /// The agent.
        agent: String,
        /// The call id of the result (empty if the record has none).
        call_id: String,
    },
    /// C3: an LLM call has more than one `LlmResult` or `LlmFailed` record.
    IntentWithMultipleResults {
        /// The agent.
        agent: String,
        /// The call id.
        call_id: String,
        /// Number of `LlmResult` and `LlmFailed` records found.
        count: usize,
    },
    /// C3: the `InputReceived` record of a result or failure carries a payload.
    ResultInputWithPayload {
        /// The agent.
        agent: String,
        /// The seq of the record.
        seq: u64,
    },
    /// C4: a `ToolResult`, `ToolFailed`, `ToolUnknown`, `ToolRejected`,
    /// `ToolRetry` or `LateResult` record has no `ToolIntent` with its call id.
    ToolRecordWithoutIntent {
        /// The agent.
        agent: String,
        /// The call id of the record (empty if the record has none).
        call_id: String,
        /// The kind of the record.
        kind: Kind,
    },
    /// C4: a `ToolResult`, `ToolFailed`, `ToolUnknown`, `ToolRejected`,
    /// `ToolRetry` or `LateResult` record comes before the `ToolIntent` with
    /// its call id.
    ToolRecordBeforeIntent {
        /// The agent.
        agent: String,
        /// The call id of the record.
        call_id: String,
        /// The kind of the record.
        kind: Kind,
    },
    /// C4: a `ToolRetry` record follows the `ToolResult`, `ToolFailed`,
    /// `ToolRejected` or `ToolUnknown` record of its call: a resolved call
    /// was ordered to run again.
    ToolRetryAfterOutcome {
        /// The agent.
        agent: String,
        /// The call id.
        call_id: String,
    },
    /// C4: a tool call has more than one `ToolResult`, `ToolFailed`,
    /// `ToolRejected` or `ToolUnknown` record.
    ToolIntentWithMultipleOutcomes {
        /// The agent.
        agent: String,
        /// The call id.
        call_id: String,
        /// Number of those records found.
        count: usize,
    },
    /// C4: a tool call has a `LateResult` with no `ToolUnknown` before it.
    LateResultWithoutUnknown {
        /// The agent.
        agent: String,
        /// The call id.
        call_id: String,
    },
    /// C4: a tool call has more than one `LateResult`.
    MultipleLateResults {
        /// The agent.
        agent: String,
        /// The call id.
        call_id: String,
        /// Number of `LateResult` records found.
        count: usize,
    },
    /// C4: a tool call has more than [`MAX_TOOL_RETRIES`] `ToolRetry` records.
    TooManyToolRetries {
        /// The agent.
        agent: String,
        /// The call id.
        call_id: String,
        /// Number of `ToolRetry` records found.
        count: usize,
    },
    /// C5: the tool server executed a call that no `ToolIntent` of that tool
    /// orders.
    InvocationWithoutIntent {
        /// The tool invoked.
        tool: String,
        /// The call id of the invocation.
        call_id: String,
    },
    /// C5: a call of a tool that is not idempotent was invoked more than once.
    InvokedMoreThanOnce {
        /// The tool.
        tool: String,
        /// The call id.
        call_id: String,
        /// Number of invocations logged.
        count: usize,
    },
    /// C5: an invocation of an idempotent tool carried an idempotency key
    /// other than its call id.
    WrongIdempotencyKey {
        /// The tool.
        tool: String,
        /// The call id of the invocation.
        call_id: String,
        /// The idempotency key it carried.
        key: String,
    },
    /// C5: a tool call has a `ToolResult` but was never invoked.
    ResultWithoutInvocation {
        /// The agent.
        agent: String,
        /// The call id.
        call_id: String,
    },
    /// C5: a tool call has a `ToolRejected` but was invoked.
    RejectedCallInvoked {
        /// The agent.
        agent: String,
        /// The call id.
        call_id: String,
        /// Number of invocations logged.
        count: usize,
    },
    /// A journal record holds a blob reference in place of its payload
    /// (decision 038) that was not resolved: checked without the blob store,
    /// or its blob could not be fetched. The checks that read its payload
    /// see an empty one.
    UnresolvedBlob {
        /// The agent.
        agent: String,
        /// The seq of the record.
        seq: u64,
    },
    /// C6: the `OutputEmitted` record and the outputs topic disagree for this
    /// agent and seq: the output is missing, duplicated, has another payload,
    /// or has no `OutputEmitted` record.
    OutputMismatch {
        /// The agent.
        agent: String,
        /// The seq of the output.
        seq: u64,
    },
    /// The agent's journal has a record after its `Erased` record (another
    /// `Erased` record included): nothing may follow an erase.
    RecordAfterErased {
        /// The agent.
        agent_id: String,
        /// The seq of the record.
        seq: u64,
    },
    /// C7: a `TimerFired` record names a timer (id and due time) the agent
    /// does not hold: it was never scheduled, was cancelled, or was
    /// scheduled with another due time. The id is not printed.
    TimerFiredWithoutSchedule {
        /// The agent.
        agent: String,
        /// The seq of the record.
        seq: u64,
        /// The length of the timer's id in bytes.
        id_len: usize,
        /// The due time the record names.
        due: i64,
    },
    /// C7: a `TimerFired` record names a timer the agent already fired and
    /// did not schedule again: a firing was journaled twice. The id is not
    /// printed.
    TimerFiredTwice {
        /// The agent.
        agent: String,
        /// The seq of the second record.
        seq: u64,
        /// The length of the timer's id in bytes.
        id_len: usize,
        /// The due time the record names.
        due: i64,
    },
    /// C7: a `WaitClosed` record closes a wait that was never opened by a
    /// `WaitOpened` record of the agent.
    WaitClosedWithoutOpen {
        /// The agent.
        agent: String,
        /// The seq of the record.
        seq: u64,
        /// The wait's id.
        wait: String,
    },
    /// C7: a `WaitClosed` record closes a wait that an earlier `WaitClosed`
    /// record closed.
    WaitClosedTwice {
        /// The agent.
        agent: String,
        /// The seq of the second record.
        seq: u64,
        /// The wait's id.
        wait: String,
    },
    /// C7: a `WaitOpened` record has no `OutputEmitted` record of the same
    /// step whose payload carries its wait id: the human was never asked.
    WaitOpenedWithoutRequest {
        /// The agent.
        agent: String,
        /// The seq of the record.
        seq: u64,
        /// The wait's id.
        wait: String,
    },
    /// C8: a `MessageSent` record of an `ask` has no `WaitOpened` record of
    /// its step for its wait: the reply could never be accepted.
    AskWithoutWait {
        /// The agent.
        agent: String,
        /// The seq of the `MessageSent` record.
        seq: u64,
        /// The ask's wait id.
        wait: String,
    },
    /// C8: a `WaitOpened` record of an ask has no `MessageSent` record of its
    /// step: the agent asked was never told.
    AskWaitWithoutMessage {
        /// The agent.
        agent: String,
        /// The seq of the `WaitOpened` record.
        seq: u64,
        /// The wait's id.
        wait: String,
    },
    /// C8: a step whose input was rejected sends a message other than the
    /// one `rejected` reply to the sender of a message that asked.
    MessageFromRejectedStep {
        /// The agent.
        agent: String,
        /// The seq of the `MessageSent` record.
        seq: u64,
    },
    /// C8: a reply was accepted for a wait that was not an open ask.
    ReplyWithoutOpenAsk {
        /// The agent.
        agent: String,
        /// The seq of the `InputReceived` record.
        seq: u64,
        /// The wait id the reply names (empty if it names none).
        wait: String,
    },
    /// C9: an input was handled although the agent still remembered its
    /// command id from an earlier one. The id is not printed.
    CommandIdHandledTwice {
        /// The agent.
        agent: String,
        /// The seq of the second `InputReceived` record.
        seq: u64,
        /// The seq of the first.
        first_seq: u64,
    },
    /// A record that carries `encryption`, of an agent that is not erased,
    /// does not open: the agent has no key, a key with another id, or the
    /// payload or reason does not authenticate. The checks that read its
    /// payload skip it.
    Undecryptable {
        /// The agent.
        agent_id: String,
        /// The seq of the record.
        seq: u64,
    },
}

/// What [`JournalChecker::check`] found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CheckReport {
    /// Every violation found; empty if the history is clean.
    pub violations: Vec<Violation>,
}

impl CheckReport {
    /// Panics, listing the violations, unless there are none.
    ///
    /// # Panics
    ///
    /// If any violation was found.
    pub fn assert_clean(&self) {
        assert!(
            self.violations.is_empty(),
            "{} journal invariant violations: {:#?}",
            self.violations.len(),
            self.violations
        );
    }
}

/// Reads an agent type's committed history from storage and checks C1, C2,
/// C3, C4 and C6 to C9; checks C5 against a tool server's log.
pub struct JournalChecker;

impl JournalChecker {
    /// Reads commands, journal, outputs, dead-letter records and keys for
    /// `name` and checks C1, C2, C3, C4 and C6 to C9, sealed records opened first
    /// (see the module documentation for encryption and erase).
    ///
    /// Reads committed records only. Run it once the history is quiet:
    /// commands that arrive while it reads are checked only if their offset
    /// was committed before the committed offsets were read.
    ///
    /// A journal record holding a blob reference (decision 038) is reported
    /// as [`Violation::UnresolvedBlob`]; check a history written with a blob
    /// store with [`JournalChecker::check_with_blobs`].
    pub async fn check(
        storage: &dyn Storage,
        name: &str,
        partitions: i32,
    ) -> Result<CheckReport, StorageError> {
        Self::check_with_dedupe(storage, name, partitions, DedupeRule::default()).await
    }

    /// As [`JournalChecker::check`], for an agent type whose dedupe window or
    /// cap is not the default: C9 checks by `dedupe`.
    pub async fn check_with_dedupe(
        storage: &dyn Storage,
        name: &str,
        partitions: i32,
        dedupe: DedupeRule,
    ) -> Result<CheckReport, StorageError> {
        let mut history = read_history(storage, name, partitions).await?;
        history.dedupe = dedupe;
        Ok(check_history(&history))
    }

    /// As [`JournalChecker::check`], with the payload of every journal
    /// record that holds a blob reference fetched from `blobs` first, so
    /// that C6 compares the full payloads. A record whose blob cannot be
    /// fetched keeps its reference and is reported as
    /// [`Violation::UnresolvedBlob`].
    pub async fn check_with_blobs(
        storage: &dyn Storage,
        name: &str,
        partitions: i32,
        blobs: &dyn BlobStore,
    ) -> Result<CheckReport, StorageError> {
        let mut history = read_history(storage, name, partitions).await?;
        for env in &mut history.journal {
            // A failure leaves the reference, which the check reports.
            let _ = resolve_one(blobs, env).await;
        }
        Ok(check_history(&history))
    }

    /// Fetches from `blobs` the payload of every record of `journal` that
    /// holds a blob reference, as the runtime does on replay, and clears the
    /// reference; for callers of [`JournalChecker::check_tools`]. Stops at
    /// the first blob that cannot be fetched; the records before it are
    /// resolved.
    pub async fn resolve(blobs: &dyn BlobStore, journal: &mut [Envelope]) -> Result<(), BlobError> {
        for env in journal {
            resolve_one(blobs, env).await?;
        }
        Ok(())
    }

    /// Opens every record of `journal` that carries `encryption` and holds
    /// its payload (resolve blobs first, [`JournalChecker::resolve`]) with
    /// its agent's key in `keys`, for callers of
    /// [`JournalChecker::check_tools`]. Records of an agent with an `Erased`
    /// record in `journal` are left sealed. Returns a
    /// [`Violation::Undecryptable`] for each record of another agent that
    /// does not open; it is left as it was.
    pub fn decrypt(keys: &AgentKeys, journal: &mut [Envelope]) -> Vec<Violation> {
        let erased: BTreeSet<String> = erased_agents(journal)
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut violations = Vec::new();
        for env in journal
            .iter_mut()
            .filter(|e| !erased.contains(e.agent_id.as_str()))
        {
            if !open_record(keys, env) {
                violations.push(Violation::Undecryptable {
                    agent_id: env.agent_id.clone(),
                    seq: env.seq,
                });
            }
        }
        violations
    }

    /// Checks C5: the tool calls of `journal` (journal records of one or
    /// more agent types, in any order) against `invocations`, every call a
    /// tool server executed. `idempotent_tools` names the tools whose calls
    /// may be invoked more than once. A record holding a blob reference is
    /// reported as [`Violation::UnresolvedBlob`]: resolve the journal first
    /// ([`JournalChecker::resolve`]).
    ///
    /// A call is identified by its call id, which is unique across agents
    /// (it starts with the agent id). A `ToolIntent` whose payload does not
    /// decode as a tool request names no tool, so an invocation of its call
    /// id is reported as having no intent.
    pub fn check_tools(
        journal: &[Envelope],
        invocations: &[Invocation],
        idempotent_tools: &BTreeSet<String>,
    ) -> Vec<Violation> {
        let mut violations = Vec::new();
        check_blobs(journal, &mut violations);
        // The tool each intent names, by call id.
        let intents: BTreeMap<&str, String> = journal
            .iter()
            .filter(|e| e.kind() == Kind::ToolIntent)
            .filter_map(|e| {
                let call_id = e.call_id.as_deref()?;
                let request = serde_json::from_slice::<ToolRequest>(&e.payload).ok()?;
                Some((call_id, request.tool))
            })
            .collect();
        let mut invoked: BTreeMap<(&str, &str), usize> = BTreeMap::new();
        for inv in invocations {
            *invoked
                .entry((inv.tool.as_str(), inv.call_id.as_str()))
                .or_default() += 1;
            if idempotent_tools.contains(&inv.tool) && inv.idempotency_key != inv.call_id {
                violations.push(Violation::WrongIdempotencyKey {
                    tool: inv.tool.clone(),
                    call_id: inv.call_id.clone(),
                    key: inv.idempotency_key.clone(),
                });
            }
        }
        for (&(tool, call_id), &count) in &invoked {
            if intents.get(call_id).map(String::as_str) != Some(tool) {
                violations.push(Violation::InvocationWithoutIntent {
                    tool: tool.to_owned(),
                    call_id: call_id.to_owned(),
                });
            }
            if count > 1 && !idempotent_tools.contains(tool) {
                violations.push(Violation::InvokedMoreThanOnce {
                    tool: tool.to_owned(),
                    call_id: call_id.to_owned(),
                    count,
                });
            }
        }
        // Invocations of a call: of the tool its intent names.
        let invocations_of = |call_id: &str| {
            intents
                .get(call_id)
                .and_then(|tool| invoked.get(&(tool.as_str(), call_id)))
                .copied()
                .unwrap_or(0)
        };
        for env in journal {
            let Some(call_id) = env.call_id.as_deref() else {
                continue;
            };
            match env.kind() {
                Kind::ToolResult if invocations_of(call_id) == 0 => {
                    violations.push(Violation::ResultWithoutInvocation {
                        agent: env.agent_id.clone(),
                        call_id: call_id.to_owned(),
                    });
                }
                Kind::ToolRejected if invocations_of(call_id) > 0 => {
                    violations.push(Violation::RejectedCallInvoked {
                        agent: env.agent_id.clone(),
                        call_id: call_id.to_owned(),
                        count: invocations_of(call_id),
                    });
                }
                _ => {}
            }
        }
        violations
    }
}

/// The committed history of one agent type, as read from storage.
#[derive(Clone, Debug, Default)]
struct History {
    /// Every commands record, in (partition, offset) order; `Err` for one
    /// that does not decode as a command.
    commands: Vec<Result<CommandRecord, DeadRecord>>,
    /// The consumer group's committed offset (the next offset to consume),
    /// per commands partition; absent if nothing was committed.
    committed: BTreeMap<i32, i64>,
    /// Every committed journal record, in (partition, offset) order.
    journal: Vec<Envelope>,
    /// Every committed output record.
    outputs: Vec<OutputMessage>,
    /// Every committed dead-letter record, with its commands position.
    dead: Vec<DeadRecord>,
    /// The committed key of each agent, of every partition.
    keys: AgentKeys,
    /// The agent type's dedupe window and cap.
    dedupe: DedupeRule,
}

/// Reads the committed history of agent type `name`, of `partitions`
/// partitions, from `storage`.
async fn read_history(
    storage: &dyn Storage,
    name: &str,
    partitions: i32,
) -> Result<History, StorageError> {
    let reader = storage.reader();
    let mut history = History::default();
    // Offsets first: every command below them is already in the journal,
    // because the journal records and the command position commit together.
    for (p, offset) in (0..partitions).zip(reader.committed_offsets(name, partitions).await?) {
        if let Some(o) = offset {
            history.committed.insert(p, o);
        }
    }
    for p in 0..partitions {
        history
            .commands
            .extend(reader.read_commands(name, p).await?);
        history.journal.extend(
            reader
                .read_partition(name, p, 0)
                .await?
                .into_iter()
                .map(|(_, env)| env),
        );
        history.outputs.extend(reader.read_outputs(name, p).await?);
        history.keys.extend(storage.keys().load(name, p).await?);
    }
    history.dead = reader.read_dead(name).await?;
    Ok(history)
}

/// Fetches the payload `env.blob` names from `blobs` and clears the
/// reference; does nothing to a record without one. On failure `env` is
/// unchanged.
async fn resolve_one(blobs: &dyn BlobStore, env: &mut Envelope) -> Result<(), BlobError> {
    let Some(wire) = &env.blob else {
        return Ok(());
    };
    let hash: [u8; 32] = wire.hash.as_slice().try_into().map_err(|_| {
        BlobError::InvalidRef(format!("hash of {} bytes, expected 32", wire.hash.len()))
    })?;
    let blob = BlobRef {
        hash,
        size: wire.size,
        media_type: wire.media_type.clone(),
    };
    env.payload = blobs.get(&blob).await?;
    env.blob = None;
    Ok(())
}

/// Journal records that still hold a blob reference.
fn check_blobs<'a>(
    journal: impl IntoIterator<Item = &'a Envelope>,
    violations: &mut Vec<Violation>,
) {
    violations.extend(journal.into_iter().filter(|e| e.blob.is_some()).map(|e| {
        Violation::UnresolvedBlob {
            agent: e.agent_id.clone(),
            seq: e.seq,
        }
    }));
}

/// The agents with an `Erased` record in `journal`.
fn erased_agents(journal: &[Envelope]) -> BTreeSet<&str> {
    journal
        .iter()
        .filter(|e| e.kind() == Kind::Erased)
        .map(|e| e.agent_id.as_str())
        .collect()
}

/// Opens `env` with its agent's key in `keys` if it carries `encryption`
/// and holds its payload (not a blob reference): its payload, and its
/// reason if it has one, are replaced by their plaintext and `encryption`
/// cleared. Only the marker says a record is sealed: a reason of a record
/// without it is plain text, whatever its prefix. The reason of a marked
/// rejection record ([`reason_is_code`]) that is not sealed text is plain
/// too, and is kept. Returns `false`, and
/// leaves `env` as it was, if the agent has no key, or payload or reason
/// does not open with it (another key sealed it, or it was altered).
fn open_record(keys: &AgentKeys, env: &mut Envelope) -> bool {
    let Some(enc) = &env.encryption else {
        return true;
    };
    if env.blob.is_some() {
        return true;
    }
    let Some(key) = keys.get(&env.agent_id) else {
        return false;
    };
    let (agent_id, seq, kind) = (env.agent_id.as_str(), env.seq, env.kind);
    let aad = truso_crypt::Aad::Journal {
        agent_id,
        seq,
        kind,
    };
    let Ok(payload) = truso_crypt::open(key, &aad, &enc.nonce, &env.payload) else {
        return false;
    };
    let reason = match env.reason.as_deref() {
        None => None,
        Some(code) if reason_is_code(env.kind()) && !truso_crypt::is_sealed_text(code) => {
            Some(code.to_owned())
        }
        Some(sealed) => {
            let aad = truso_crypt::Aad::Reason {
                agent_id,
                seq,
                kind,
            };
            match truso_crypt::open_text(key, &aad, sealed) {
                Ok(text) => Some(text),
                Err(_) => return false,
            }
        }
    };
    env.payload = payload;
    env.reason = reason;
    env.encryption = None;
    true
}

/// The records whose payload the checks cannot read, by (agent, seq):
/// every record of an erased agent, and every record that did not open.
type Opaque<'a> = BTreeSet<(&'a str, u64)>;

/// Checks `history`; pure, so it is tested on hand-built histories.
///
/// Sealed records are opened first ([`JournalChecker::decrypt`]). For an
/// erased agent only the structure is checked (C1, C2, C3 and C4 without
/// payloads, and nothing after its `Erased` record): its payloads and
/// unresolved blobs are not.
fn check_history(history: &History) -> CheckReport {
    let mut violations = Vec::new();
    let mut journal = history.journal.clone();
    violations.extend(JournalChecker::decrypt(&history.keys, &mut journal));
    let erased = erased_agents(&journal);
    // A record still marked and holding its payload did not open.
    let opaque: Opaque<'_> = journal
        .iter()
        .filter(|e| {
            erased.contains(e.agent_id.as_str()) || (e.encryption.is_some() && e.blob.is_none())
        })
        .map(|e| (e.agent_id.as_str(), e.seq))
        .collect();
    let live = journal
        .iter()
        .filter(|e| !erased.contains(e.agent_id.as_str()));
    check_blobs(live, &mut violations);
    check_seqs(&journal, &mut violations);
    check_after_erased(&journal, &mut violations);
    check_inputs(history, &journal, &mut violations);
    check_llm_results(&journal, &opaque, &mut violations);
    check_tool_calls(&journal, &mut violations);
    check_timers_and_waits(&journal, &opaque, &mut violations);
    check_messages(&journal, &opaque, &mut violations);
    check_command_ids(&journal, &opaque, history.dedupe, &mut violations);
    check_outputs(history, &journal, &opaque, &mut violations);
    CheckReport { violations }
}

/// Nothing follows an agent's first `Erased` record.
fn check_after_erased(journal: &[Envelope], violations: &mut Vec<Violation>) {
    let mut erased_at: BTreeMap<&str, u64> = BTreeMap::new();
    for env in journal.iter().filter(|e| e.kind() == Kind::Erased) {
        let at = erased_at.entry(env.agent_id.as_str()).or_insert(env.seq);
        *at = (*at).min(env.seq);
    }
    violations.extend(
        journal
            .iter()
            .filter(|e| {
                erased_at
                    .get(e.agent_id.as_str())
                    .is_some_and(|&at| e.seq > at)
            })
            .map(|e| Violation::RecordAfterErased {
                agent_id: e.agent_id.clone(),
                seq: e.seq,
            }),
    );
}

/// C1: per agent, seqs in journal order are 1, 2, 3, ...
fn check_seqs(journal: &[Envelope], violations: &mut Vec<Violation>) {
    let mut expected: BTreeMap<&str, u64> = BTreeMap::new();
    for env in journal {
        let next = expected.entry(env.agent_id.as_str()).or_insert(1);
        if env.seq != *next {
            violations.push(Violation::SeqGap {
                agent: env.agent_id.clone(),
                expected: *next,
                found: env.seq,
            });
        }
        // Continue from the record found, so one gap is reported once.
        *next = env.seq + 1;
    }
}

/// C2: each committed command has exactly one input record of its agent, or
/// is dead-lettered and has no input record of any agent.
fn check_inputs(history: &History, journal: &[Envelope], violations: &mut Vec<Violation>) {
    let by_seq: BTreeMap<(&str, u64), &Envelope> = journal
        .iter()
        .map(|env| ((env.agent_id.as_str(), env.seq), env))
        .collect();
    let mut inputs: BTreeMap<(i32, i64, &str), usize> = BTreeMap::new();
    let mut any_inputs: BTreeMap<(i32, i64), usize> = BTreeMap::new();
    for env in journal {
        let is_input = match env.kind() {
            Kind::InputReceived
            | Kind::DuplicateResultIgnored
            | Kind::ResultRejected
            | Kind::Erased => true,
            Kind::InputRejected => !rejects_an_answer(env, &by_seq),
            _ => false,
        };
        if let (true, Some(cause)) = (is_input, &env.cause) {
            *inputs
                .entry((cause.partition, cause.offset, env.agent_id.as_str()))
                .or_default() += 1;
            *any_inputs
                .entry((cause.partition, cause.offset))
                .or_default() += 1;
        }
    }
    let mut dead: BTreeMap<(i32, i64), usize> = BTreeMap::new();
    for d in &history.dead {
        *dead.entry((d.partition, d.offset)).or_default() += 1;
    }
    violations.extend(dead.iter().filter(|(_, n)| **n > 1).map(
        |(&(partition, offset), &count)| Violation::DeadLetteredTwice {
            partition,
            offset,
            count,
        },
    ));
    for cmd in &history.commands {
        let (partition, offset) = match cmd {
            Ok(c) => (c.partition, c.offset),
            Err(d) => (d.partition, d.offset),
        };
        let committed = history.committed.get(&partition).copied();
        if !committed.is_some_and(|next| offset < next) {
            continue;
        }
        if dead.contains_key(&(partition, offset)) {
            let count = any_inputs.get(&(partition, offset)).copied().unwrap_or(0);
            if count > 0 {
                violations.push(Violation::DeadAndProcessed {
                    partition,
                    offset,
                    count,
                });
            }
            continue;
        }
        let count = match cmd {
            Ok(c) => inputs
                .get(&(partition, offset, c.agent_id.as_str()))
                .copied()
                .unwrap_or(0),
            // Cannot be processed, so it must have been dead-lettered.
            Err(_) => 0,
        };
        match count {
            1 => {}
            0 => violations.push(Violation::CommandWithoutInput { partition, offset }),
            count => violations.push(Violation::CommandWithMultipleInputs {
                partition,
                offset,
                count,
            }),
        }
    }
}

/// Whether `rejected`, an `InputRejected` record, ends the step of an
/// answer the agent rejected or panicked on: the agent's two records before
/// it are `InputReceived` and an answer record, both with its cause. A
/// `TimerFired` record, a `WaitClosed` record that timed a wait out and the
/// `WaitClosed` record of an agent's reply are answers.
fn rejects_an_answer(rejected: &Envelope, by_seq: &BTreeMap<(&str, u64), &Envelope>) -> bool {
    let earlier = |back: u64| {
        let seq = rejected.seq.checked_sub(back)?;
        by_seq
            .get(&(rejected.agent_id.as_str(), seq))
            .filter(|env| env.cause == rejected.cause)
    };
    let is_answer = |env: &Envelope| match env.kind() {
        Kind::LlmResult
        | Kind::LlmFailed
        | Kind::ToolResult
        | Kind::ToolFailed
        | Kind::ToolUnknown
        | Kind::ToolRejected
        | Kind::LateResult
        | Kind::TimerFired => true,
        // A rejected step closes a wait only when it is a timeout or an
        // agent's reply (below). The payload may be sealed or erased: then
        // the record before an `InputRejected` of its own cause can only be
        // one of those.
        Kind::WaitClosed => {
            payload_field(&env.payload, "how").is_none_or(|how| how == "timed_out")
                || earlier(2).is_some_and(|input| replied(input))
        }
        _ => false,
    };
    earlier(1).is_some_and(|env| is_answer(env))
        && earlier(2).is_some_and(|env| env.kind() == Kind::InputReceived)
}

/// Whether `input`, the record standing for an input, is an agent's reply.
fn replied(input: &Envelope) -> bool {
    input.peer.as_ref().is_some_and(|p| p.outcome.is_some())
}

/// The agent of `env` and the command its step was caused by.
fn step_of(env: &Envelope) -> (&str, Option<(i32, i64)>) {
    let cause = env.cause.as_ref();
    (
        env.agent_id.as_str(),
        cause.map(|c| (c.partition, c.offset)),
    )
}

/// The agents to skip by a check that reads the payloads of records of the
/// kinds `reads` picks: those with such a record that is sealed or offloaded
/// and unreadable, and the erased.
fn unreadable_agents<'a>(
    journal: &'a [Envelope],
    opaque: &Opaque<'_>,
    reads: impl Fn(Kind) -> bool,
) -> BTreeSet<&'a str> {
    let mut skipped = erased_agents(journal);
    skipped.extend(
        journal
            .iter()
            .filter(|e| {
                reads(e.kind())
                    && (e.blob.is_some() || opaque.contains(&(e.agent_id.as_str(), e.seq)))
            })
            .map(|e| e.agent_id.as_str()),
    );
    skipped
}

/// The wait id of the ask a `MessageSent` record of an `ask`, or a
/// `WaitOpened` record of one, names.
fn ask_of(env: &Envelope) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(&env.payload).ok()?;
    let wait = match env.kind() {
        Kind::MessageSent if value["what"] == "ask" => &value["ask"],
        Kind::WaitOpened if value["ask"].is_object() => &value["wait"],
        _ => return None,
    };
    wait.as_str().map(str::to_owned)
}

/// Whether `sent`, a `MessageSent` record, is the `rejected` reply that
/// tells the sender of `input`, a rejected message that asked.
fn is_rejected_reply(sent: &Envelope, input: &Envelope) -> bool {
    let Some(peer) = input.peer.as_ref().filter(|p| p.outcome.is_none()) else {
        return false;
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&sent.payload) else {
        return false;
    };
    value["what"] == "rejected"
        && peer.ask.is_some()
        && value["ask"].as_str() == peer.ask.as_deref()
        && value["to"]["type"] == peer.agent_type.as_str()
        && value["to"]["id"] == peer.agent_id.as_str()
}

/// C8: every ask has its message and its wait in one step, a rejected step
/// sends nothing but the `rejected` reply to an asked message, and an
/// accepted reply answers an open ask.
fn check_messages(journal: &[Envelope], opaque: &Opaque<'_>, violations: &mut Vec<Violation>) {
    let skipped = unreadable_agents(journal, opaque, |kind| {
        matches!(
            kind,
            Kind::MessageSent | Kind::WaitOpened | Kind::WaitClosed
        )
    });
    let records = || {
        journal
            .iter()
            .filter(|e| !skipped.contains(e.agent_id.as_str()))
    };
    // The asks each step's messages make and its waits are for, and the
    // record of each step's rejected input.
    let mut sent = BTreeSet::new();
    let mut opened = BTreeSet::new();
    let mut rejected: BTreeMap<_, &Envelope> = BTreeMap::new();
    for env in records() {
        match env.kind() {
            Kind::MessageSent => sent.extend(ask_of(env).map(|ask| (step_of(env), ask))),
            Kind::WaitOpened => opened.extend(ask_of(env).map(|ask| (step_of(env), ask))),
            Kind::InputRejected | Kind::ResultRejected => {
                rejected.insert(step_of(env), env);
            }
            _ => {}
        }
    }
    let mut told = BTreeSet::new();
    let mut open: BTreeSet<(&str, String)> = BTreeSet::new();
    for env in records() {
        let agent = env.agent_id.as_str();
        match env.kind() {
            Kind::MessageSent => {
                if let Some(input) = rejected.get(&step_of(env))
                    && !(is_rejected_reply(env, input) && told.insert(step_of(env)))
                {
                    violations.push(Violation::MessageFromRejectedStep {
                        agent: agent.to_owned(),
                        seq: env.seq,
                    });
                } else if let Some(wait) = ask_of(env)
                    && !opened.contains(&(step_of(env), wait.clone()))
                {
                    violations.push(Violation::AskWithoutWait {
                        agent: agent.to_owned(),
                        seq: env.seq,
                        wait,
                    });
                }
            }
            Kind::WaitOpened => {
                let Some(wait) = ask_of(env) else { continue };
                if !sent.contains(&(step_of(env), wait.clone())) {
                    violations.push(Violation::AskWaitWithoutMessage {
                        agent: agent.to_owned(),
                        seq: env.seq,
                        wait: wait.clone(),
                    });
                }
                open.insert((agent, wait));
            }
            Kind::WaitClosed => {
                if let Some(wait) = payload_field(&env.payload, "wait") {
                    open.remove(&(agent, wait));
                }
            }
            Kind::InputReceived if replied(env) => {
                let ask = env.peer.as_ref().and_then(|p| p.ask.clone());
                let wait = ask.unwrap_or_default();
                if !open.contains(&(agent, wait.clone())) {
                    violations.push(Violation::ReplyWithoutOpenAsk {
                        agent: agent.to_owned(),
                        seq: env.seq,
                        wait,
                    });
                }
            }
            _ => {}
        }
    }
}

/// C9: no agent handles an input whose command id it still remembers, by the
/// rule `truso_core` folds `InputReceived` records with.
fn check_command_ids(
    journal: &[Envelope],
    opaque: &Opaque<'_>,
    rule: DedupeRule,
    violations: &mut Vec<Violation>,
) {
    if rule.max_ids == 0 {
        return;
    }
    let skipped = unreadable_agents(journal, opaque, |kind| kind == Kind::InputReceived);
    let window = i64::try_from(rule.window.as_millis()).unwrap_or(i64::MAX);
    // Per agent, the ids remembered: arrival time and seq.
    let mut seen: BTreeMap<&str, BTreeMap<&str, (i64, u64)>> = BTreeMap::new();
    for env in journal {
        let agent = env.agent_id.as_str();
        let Some(id) = env.command_id.as_deref() else {
            continue;
        };
        if env.kind() != Kind::InputReceived || skipped.contains(agent) {
            continue;
        }
        let at = env.timestamp_ms;
        let ids = seen.entry(agent).or_default();
        ids.retain(|_, (arrival, _)| arrival.saturating_add(window) > at);
        if let Some(&(_, first_seq)) = ids.get(id) {
            violations.push(Violation::CommandIdHandledTwice {
                agent: agent.to_owned(),
                seq: env.seq,
                first_seq,
            });
        }
        ids.insert(id, (at, env.seq));
        while ids.len() > rule.max_ids {
            // The first of equal arrivals: the smallest id.
            let oldest = ids.iter().min_by_key(|(_, (arrival, _))| *arrival);
            let Some((&oldest, _)) = oldest else { break };
            ids.remove(oldest);
        }
    }
}

/// C3: every `LlmResult` or `LlmFailed` has an intent (an `LlmIntent`, or
/// the `CompactionStarted` that starts a regeneration), no intent has two of
/// them, and result inputs carry no payload.
fn check_llm_results(journal: &[Envelope], opaque: &Opaque<'_>, violations: &mut Vec<Violation>) {
    let call = |env: &Envelope| {
        (
            env.agent_id.clone(),
            env.call_id.clone().unwrap_or_default(),
        )
    };
    let intents: BTreeSet<(String, String)> = journal
        .iter()
        .filter(|e| e.kind() == Kind::LlmIntent || starts_regeneration(e, opaque))
        .map(call)
        .collect();
    let mut results: BTreeMap<(String, String), usize> = BTreeMap::new();
    for env in journal
        .iter()
        .filter(|e| matches!(e.kind(), Kind::LlmResult | Kind::LlmFailed))
    {
        *results.entry(call(env)).or_default() += 1;
    }
    for ((agent, call_id), count) in results {
        if !intents.contains(&(agent.clone(), call_id.clone())) {
            violations.push(Violation::ResultWithoutIntent { agent, call_id });
        } else if count > 1 {
            violations.push(Violation::IntentWithMultipleResults {
                agent,
                call_id,
                count,
            });
        }
    }
    violations.extend(
        journal
            .iter()
            .filter(|e| {
                e.kind() == Kind::InputReceived
                    && e.call_id.is_some()
                    && !e.payload.is_empty()
                    && !opaque.contains(&(e.agent_id.as_str(), e.seq))
            })
            .map(|e| Violation::ResultInputWithPayload {
                agent: e.agent_id.clone(),
                seq: e.seq,
            }),
    );
}

/// Whether `env` is a `CompactionStarted` record that starts a regeneration,
/// whose call (its envelope's call id) an `LlmResult` or `LlmFailed`
/// answers: it has a call id and its payload is a compaction without a
/// deferred call. A live compaction's summary call has its own
/// `LlmIntent`. One whose payload the checks cannot read (opaque, or still
/// a blob reference) counts, as only the structure of such records is
/// checked.
fn starts_regeneration(env: &Envelope, opaque: &Opaque<'_>) -> bool {
    if env.kind() != Kind::CompactionStarted || env.call_id.is_none() {
        return false;
    }
    if env.blob.is_some() || opaque.contains(&(env.agent_id.as_str(), env.seq)) {
        return true;
    }
    serde_json::from_slice::<Compaction>(&env.payload)
        .is_ok_and(|compaction| compaction.deferred.is_none())
}

/// C7: timers and waits, per agent in seq order. A `TimerFired` record names
/// a timer the agent holds (scheduled and neither cancelled, fired nor
/// replaced since) and a `WaitClosed` record a wait that is open, once; a
/// `WaitOpened` record has its request, an `OutputEmitted` record of the
/// same step (same cause) whose payload names the wait. An agent with a
/// record the checks cannot read among these and its outputs (erased,
/// undecryptable, or an unresolved blob) is skipped: its state cannot be
/// followed.
fn check_timers_and_waits(
    journal: &[Envelope],
    opaque: &Opaque<'_>,
    violations: &mut Vec<Violation>,
) {
    let relevant = |kind: Kind| {
        matches!(
            kind,
            Kind::TimerScheduled
                | Kind::TimerCancelled
                | Kind::TimerFired
                | Kind::WaitOpened
                | Kind::WaitClosed
                | Kind::OutputEmitted
        )
    };
    let unreadable =
        |env: &Envelope| env.blob.is_some() || opaque.contains(&(env.agent_id.as_str(), env.seq));
    let skipped: BTreeSet<&str> = journal
        .iter()
        .filter(|e| relevant(e.kind()) && unreadable(e))
        .map(|e| e.agent_id.as_str())
        .collect();
    // The waits each step's outputs carry, by (agent, cause).
    let mut requests: BTreeMap<_, BTreeSet<String>> = BTreeMap::new();
    for env in journal.iter().filter(|e| e.kind() == Kind::OutputEmitted) {
        if let Some(wait) = payload_field(&env.payload, "wait") {
            requests.entry(step_of(env)).or_default().insert(wait);
        }
    }
    /// What the checks know of one agent.
    #[derive(Default)]
    struct Held {
        /// Timers held, by id.
        timers: BTreeMap<String, i64>,
        /// Timers fired and not scheduled since, with their due times.
        fired: BTreeSet<(String, i64)>,
        /// Waits open.
        open: BTreeSet<String>,
        /// Waits closed.
        closed: BTreeSet<String>,
    }
    let mut agents: BTreeMap<&str, Held> = BTreeMap::new();
    for env in journal {
        let agent = env.agent_id.as_str();
        if skipped.contains(agent) {
            continue;
        }
        let held = agents.entry(agent).or_default();
        let field = |name: &str| payload_field(&env.payload, name);
        let due =
            || serde_json::from_slice::<serde_json::Value>(&env.payload).ok()?["due"].as_i64();
        match env.kind() {
            Kind::TimerScheduled => {
                if let (Some(id), Some(due)) = (field("id"), due()) {
                    held.fired.retain(|(fired, _)| *fired != id);
                    held.timers.insert(id, due);
                }
            }
            Kind::TimerCancelled => {
                if let Some(id) = field("id") {
                    held.timers.remove(&id);
                }
            }
            Kind::TimerFired => {
                let (Some(id), Some(due)) = (field("id"), due()) else {
                    continue;
                };
                if held.timers.get(&id) == Some(&due) {
                    held.timers.remove(&id);
                    held.fired.insert((id, due));
                } else if held.fired.contains(&(id.clone(), due)) {
                    violations.push(Violation::TimerFiredTwice {
                        agent: agent.to_owned(),
                        seq: env.seq,
                        id_len: id.len(),
                        due,
                    });
                } else {
                    violations.push(Violation::TimerFiredWithoutSchedule {
                        agent: agent.to_owned(),
                        seq: env.seq,
                        id_len: id.len(),
                        due,
                    });
                }
            }
            Kind::WaitOpened => {
                let Some(wait) = field("wait") else { continue };
                // An ask's request is its message (C8).
                let asked = ask_of(env).is_some()
                    || requests
                        .get(&step_of(env))
                        .is_some_and(|waits| waits.contains(&wait));
                if !asked {
                    violations.push(Violation::WaitOpenedWithoutRequest {
                        agent: agent.to_owned(),
                        seq: env.seq,
                        wait: wait.clone(),
                    });
                }
                held.closed.remove(&wait);
                held.open.insert(wait);
            }
            Kind::WaitClosed => {
                let Some(wait) = field("wait") else { continue };
                if held.open.remove(&wait) {
                    held.closed.insert(wait);
                } else if held.closed.contains(&wait) {
                    violations.push(Violation::WaitClosedTwice {
                        agent: agent.to_owned(),
                        seq: env.seq,
                        wait,
                    });
                } else {
                    violations.push(Violation::WaitClosedWithoutOpen {
                        agent: agent.to_owned(),
                        seq: env.seq,
                        wait,
                    });
                }
            }
            Kind::Erased => *held = Held::default(),
            _ => {}
        }
    }
}

/// The string field `name` of a JSON object payload, if it has one.
fn payload_field(payload: &[u8], name: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(payload).ok()?;
    value.get(name)?.as_str().map(str::to_owned)
}

/// C4: the records of every tool call, in journal order (seq order per agent).
fn check_tool_calls(journal: &[Envelope], violations: &mut Vec<Violation>) {
    /// What the journal holds for one tool call.
    #[derive(Default)]
    struct Call {
        intent: bool,
        /// Kinds of the call's records other than its intent, in order.
        records: Vec<Kind>,
        /// Kinds of the records before its intent, in order.
        before_intent: Vec<Kind>,
        /// Whether a `ToolRetry` follows an outcome.
        retry_after_outcome: bool,
        outcomes: usize,
        unknown_seen: bool,
        late_results: usize,
        late_before_unknown: bool,
        retries: usize,
    }
    let mut calls: BTreeMap<(String, String), Call> = BTreeMap::new();
    for env in journal {
        let kind = env.kind();
        if !matches!(
            kind,
            Kind::ToolIntent
                | Kind::ToolResult
                | Kind::ToolFailed
                | Kind::ToolUnknown
                | Kind::ToolRejected
                | Kind::ToolRetry
                | Kind::LateResult
        ) {
            continue;
        }
        let call = calls
            .entry((
                env.agent_id.clone(),
                env.call_id.clone().unwrap_or_default(),
            ))
            .or_default();
        if kind == Kind::ToolIntent {
            call.intent = true;
            continue;
        }
        call.records.push(kind);
        if !call.intent {
            call.before_intent.push(kind);
        }
        match kind {
            Kind::ToolResult | Kind::ToolFailed | Kind::ToolRejected => call.outcomes += 1,
            Kind::ToolUnknown => {
                call.outcomes += 1;
                call.unknown_seen = true;
            }
            Kind::LateResult => {
                call.late_results += 1;
                call.late_before_unknown |= !call.unknown_seen;
            }
            Kind::ToolRetry => {
                call.retries += 1;
                call.retry_after_outcome |= call.outcomes > 0;
            }
            _ => {}
        }
    }
    for ((agent, call_id), call) in calls {
        if call.intent {
            violations.extend(call.before_intent.iter().map(|&kind| {
                Violation::ToolRecordBeforeIntent {
                    agent: agent.clone(),
                    call_id: call_id.clone(),
                    kind,
                }
            }));
        } else {
            violations.extend(call.records.iter().map(|&kind| {
                Violation::ToolRecordWithoutIntent {
                    agent: agent.clone(),
                    call_id: call_id.clone(),
                    kind,
                }
            }));
        }
        if call.retry_after_outcome {
            violations.push(Violation::ToolRetryAfterOutcome {
                agent: agent.clone(),
                call_id: call_id.clone(),
            });
        }
        if call.outcomes > 1 {
            violations.push(Violation::ToolIntentWithMultipleOutcomes {
                agent: agent.clone(),
                call_id: call_id.clone(),
                count: call.outcomes,
            });
        }
        if call.late_before_unknown {
            violations.push(Violation::LateResultWithoutUnknown {
                agent: agent.clone(),
                call_id: call_id.clone(),
            });
        }
        if call.late_results > 1 {
            violations.push(Violation::MultipleLateResults {
                agent: agent.clone(),
                call_id: call_id.clone(),
                count: call.late_results,
            });
        }
        if call.retries > MAX_TOOL_RETRIES as usize {
            violations.push(Violation::TooManyToolRetries {
                agent,
                call_id,
                count: call.retries,
            });
        }
    }
}

/// C6: `OutputEmitted` records and output records match one to one.
///
/// The payload of an opaque record is not compared: its output only has to
/// exist, once.
fn check_outputs(
    history: &History,
    journal: &[Envelope],
    opaque: &Opaque<'_>,
    violations: &mut Vec<Violation>,
) {
    let emitted: BTreeMap<(&str, u64), &[u8]> = journal
        .iter()
        .filter(|e| e.kind() == Kind::OutputEmitted)
        .map(|e| ((e.agent_id.as_str(), e.seq), e.payload.as_slice()))
        .collect();
    let mut published: BTreeMap<(&str, u64), Vec<&[u8]>> = BTreeMap::new();
    for out in &history.outputs {
        published
            .entry((out.agent_id.as_str(), out.seq))
            .or_default()
            .push(&out.payload);
    }
    let mut mismatched = BTreeSet::new();
    for (key, payload) in &emitted {
        let found = published.get(key).map(Vec::as_slice);
        let matches = if opaque.contains(key) {
            found.is_some_and(|f| f.len() == 1)
        } else {
            found == Some(&[*payload][..])
        };
        if !matches {
            mismatched.insert(*key);
        }
    }
    mismatched.extend(published.keys().filter(|k| !emitted.contains_key(*k)));
    violations.extend(
        mismatched
            .into_iter()
            .map(|(agent, seq)| Violation::OutputMismatch {
                agent: agent.to_owned(),
                seq,
            }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use truso_blob::ObjectBlobStore;
    use truso_core::envelope::BlobRef as WireRef;
    use truso_core::{
        Agent, AgentRef, Cause, Ctx, Decision, Encryption, Input, MAX_TOOL_RETRIES, Peer,
        ReplyOutcome, ToolRequest, WaitId,
    };
    use truso_crypt::{ALGORITHM, Aad, AgentKey, seal, seal_text};
    use truso_storage::DeadReason;

    use crate::harness::AgentHarness;

    const COMMANDS: &str = "truso.t.commands";

    /// Builds histories the way the runtime writes them.
    #[derive(Default)]
    struct Builder {
        h: History,
        next_seq: BTreeMap<String, u64>,
    }

    impl Builder {
        /// Appends a command for `agent` to `partition` and returns its offset.
        fn command(
            &mut self,
            partition: i32,
            agent: &str,
            kind: &str,
            call_id: Option<&str>,
        ) -> i64 {
            let offset = self.next_offset(partition);
            self.h.commands.push(Ok(CommandRecord {
                agent_id: agent.into(),
                payload: b"{}".to_vec(),
                kind: kind.into(),
                codec: "json".into(),
                call_id: call_id.map(Into::into),
                command_id: None,
                reason: None,
                partition,
                offset,
                timestamp_ms: 1,
                headers: Vec::new(),
            }));
            offset
        }

        /// The offset the next command of `partition` takes.
        fn next_offset(&self, partition: i32) -> i64 {
            self.h
                .commands
                .iter()
                .filter(|c| match c {
                    Ok(c) => c.partition == partition,
                    Err(d) => d.partition == partition,
                })
                .count() as i64
        }

        /// Appends a commands record with no key to `partition`; returns its offset.
        fn keyless(&mut self, partition: i32) -> i64 {
            let offset = self.next_offset(partition);
            self.h.commands.push(Err(dead(partition, offset)));
            offset
        }

        /// Records the commands record at `partition`/`offset` in the dead-letter topic.
        fn dead_letter(&mut self, partition: i32, offset: i64) {
            self.h.dead.push(dead(partition, offset));
        }

        /// Appends a journal record of `agent` caused by command `offset`; returns its seq.
        fn record(
            &mut self,
            partition: i32,
            offset: i64,
            agent: &str,
            kind: Kind,
            call_id: Option<&str>,
            payload: &[u8],
        ) -> u64 {
            let seq = self.next_seq.entry(agent.into()).or_insert(1);
            let this = *seq;
            *seq += 1;
            self.h.journal.push(Envelope {
                schema_version: 1,
                agent_id: agent.into(),
                seq: this,
                kind: kind as i32,
                cause: Some(Cause {
                    topic: COMMANDS.into(),
                    partition,
                    offset,
                }),
                payload: payload.to_vec(),
                payload_codec: "json".into(),
                call_id: call_id.map(Into::into),
                ..Default::default()
            });
            this
        }

        /// A record and its output, as one accepted counter command writes them.
        fn output(&mut self, partition: i32, offset: i64, agent: &str, payload: &[u8]) {
            let seq = self.record(partition, offset, agent, Kind::OutputEmitted, None, payload);
            self.h.outputs.push(OutputMessage {
                agent_id: agent.into(),
                seq,
                payload: payload.to_vec(),
                codec: "json".into(),
                partition,
                offset: self.h.outputs.len() as i64,
            });
        }

        /// One accepted counter command: InputReceived, Event, OutputEmitted + output.
        fn add(&mut self, partition: i32, agent: &str, value: i64) -> i64 {
            let o = self.command(partition, agent, "command", None);
            self.record(partition, o, agent, Kind::InputReceived, None, b"{}");
            self.record(partition, o, agent, Kind::Event, None, b"{}");
            self.output(
                partition,
                o,
                agent,
                format!("{{\"value\":{value}}}").as_bytes(),
            );
            o
        }

        /// Marks every command so far as committed.
        fn commit_all(&mut self) {
            for c in &self.h.commands {
                let (partition, offset) = match c {
                    Ok(c) => (c.partition, c.offset),
                    Err(d) => (d.partition, d.offset),
                };
                let next = self.h.committed.entry(partition).or_insert(0);
                *next = (*next).max(offset + 1);
            }
        }

        /// Every command committed, then checked.
        fn check(mut self) -> CheckReport {
            self.commit_all();
            check_history(&self.h)
        }
    }

    /// A dead record of the commands record at `partition`/`offset`.
    fn dead(partition: i32, offset: i64) -> DeadRecord {
        DeadRecord {
            partition,
            offset,
            key: None,
            payload: b"{}".to_vec(),
            headers: Vec::new(),
            reason: DeadReason::NoKey,
            truncated: None,
        }
    }

    /// Two agents on two partitions, three commands each.
    fn clean() -> Builder {
        let mut b = Builder::default();
        for v in 1..=3 {
            b.add(0, "a", v);
            b.add(1, "b", v);
        }
        b
    }

    #[test]
    fn clean_history_has_no_violations() {
        clean().check().assert_clean();
    }

    /// `env` with its payload moved to `store`: an empty payload and a
    /// reference, as the runtime journals a payload over the threshold.
    async fn offloaded(store: &dyn BlobStore, env: &mut Envelope) {
        let blob = store.put(&env.payload, "application/json").await.unwrap();
        env.payload.clear();
        env.blob = Some(WireRef {
            hash: blob.hash.to_vec(),
            size: blob.size,
            media_type: blob.media_type,
        });
    }

    #[tokio::test]
    async fn detects_unresolved_blob() {
        let store = ObjectBlobStore::memory();
        let mut b = clean();
        // The event of a's first command, and its `OutputEmitted`.
        offloaded(&store, &mut b.h.journal[1]).await;
        offloaded(&store, &mut b.h.journal[2]).await;
        let (event, output) = (b.h.journal[1].seq, b.h.journal[2].seq);
        let report = b.check();
        assert_eq!(
            report.violations,
            [
                Violation::UnresolvedBlob {
                    agent: "a".into(),
                    seq: event
                },
                Violation::UnresolvedBlob {
                    agent: "a".into(),
                    seq: output
                },
                // C6 compares the payloads, and this one is not resolved.
                Violation::OutputMismatch {
                    agent: "a".into(),
                    seq: output
                },
            ]
        );
    }

    #[tokio::test]
    async fn resolve_restores_every_payload() {
        let store = ObjectBlobStore::memory();
        let mut b = clean();
        let original = b.h.journal.clone();
        offloaded(&store, &mut b.h.journal[1]).await;
        offloaded(&store, &mut b.h.journal[5]).await;
        JournalChecker::resolve(&store, &mut b.h.journal)
            .await
            .unwrap();
        assert_eq!(b.h.journal, original);
        b.check().assert_clean();
    }

    #[tokio::test]
    async fn resolve_of_a_missing_blob_is_an_error() {
        let mut b = clean();
        offloaded(&ObjectBlobStore::memory(), &mut b.h.journal[1]).await;
        let err = JournalChecker::resolve(&ObjectBlobStore::memory(), &mut b.h.journal)
            .await
            .unwrap_err();
        assert!(matches!(err, BlobError::NotFound { .. }), "{err:?}");
    }

    #[test]
    fn detects_seq_gap() {
        let mut b = Builder::default();
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        b.record(0, o, "a", Kind::Event, None, b"{}");
        // Seq 3 is lost: the next record carries seq 4.
        b.next_seq.insert("a".into(), 4);
        b.record(0, o, "a", Kind::Event, None, b"{}");
        assert_eq!(
            b.check().violations,
            [Violation::SeqGap {
                agent: "a".into(),
                expected: 3,
                found: 4
            }]
        );
    }

    #[test]
    fn detects_repeated_seq() {
        let mut b = clean();
        // A record written again with a seq already used.
        let dup = b.h.journal[0].clone();
        b.h.journal.push(dup);
        assert_eq!(
            b.check().violations,
            [
                Violation::SeqGap {
                    agent: "a".into(),
                    expected: 10,
                    found: 1
                },
                Violation::CommandWithMultipleInputs {
                    partition: 0,
                    offset: 0,
                    count: 2
                }
            ]
        );
    }

    #[test]
    fn detects_duplicated_command() {
        let mut b = clean();
        // Command a@0/1 processed a second time, with fresh seqs.
        b.record(0, 1, "a", Kind::InputReceived, None, b"{}");
        assert_eq!(
            b.check().violations,
            [Violation::CommandWithMultipleInputs {
                partition: 0,
                offset: 1,
                count: 2
            }]
        );
    }

    #[test]
    fn detects_lost_command() {
        let mut b = Builder::default();
        b.add(0, "a", 1);
        // Offset 1 is committed but never journaled.
        b.command(0, "a", "command", None);
        b.add(0, "a", 2);
        // Committed offset 3: offsets 0, 1 and 2 were consumed.
        assert_eq!(
            b.check().violations,
            [Violation::CommandWithoutInput {
                partition: 0,
                offset: 1
            }]
        );
    }

    #[test]
    fn commands_at_or_above_the_committed_offset_are_not_checked() {
        let mut b = clean();
        b.commit_all();
        // Arrived after the last commit; not processed yet.
        b.command(0, "a", "command", None);
        let h = b.h;
        check_history(&h).assert_clean();
    }

    #[test]
    fn rejected_and_ignored_inputs_count_as_journaled() {
        let mut b = clean();
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputRejected, None, b"bad");
        let o = b.command(0, "a", "llm_result", Some("a:2"));
        b.record(0, o, "a", Kind::DuplicateResultIgnored, Some("a:2"), b"x");
        let o = b.command(0, "a", "llm_result", Some("z:99"));
        b.record(0, o, "a", Kind::ResultRejected, Some("z:99"), b"x");
        b.check().assert_clean();
    }

    /// A pending call whose answer (`kind`, sent as `command_kind`) the
    /// agent rejects: `InputReceived`, the answer, `InputRejected`. The
    /// intent is a `ToolIntent` for a tool answer, else an `LlmIntent`.
    fn answer_rejected_by_agent(b: &mut Builder, kind: Kind, command_kind: &str) -> i64 {
        let o = b.command(0, "e", "command", None);
        b.record(0, o, "e", Kind::InputReceived, None, b"{}");
        let call_id = format!("e:{}", b.next_seq["e"]);
        let intent = match kind {
            Kind::LlmResult | Kind::LlmFailed => Kind::LlmIntent,
            _ => Kind::ToolIntent,
        };
        b.record(0, o, "e", intent, Some(&call_id), b"{}");
        let r = b.command(0, "e", command_kind, Some(&call_id));
        b.record(0, r, "e", Kind::InputReceived, Some(&call_id), b"");
        b.record(0, r, "e", kind, Some(&call_id), b"x");
        b.record(0, r, "e", Kind::InputRejected, Some(&call_id), b"agent");
        r
    }

    #[test]
    fn answer_rejected_by_the_agent_is_one_input() {
        let mut b = Builder::default();
        answer_rejected_by_agent(&mut b, Kind::LlmResult, "llm_result");
        answer_rejected_by_agent(&mut b, Kind::LlmFailed, "llm_failed");
        b.check().assert_clean();
    }

    #[test]
    fn tool_answer_rejected_by_the_agent_is_one_input() {
        let mut b = Builder::default();
        answer_rejected_by_agent(&mut b, Kind::ToolResult, "tool_result");
        answer_rejected_by_agent(&mut b, Kind::ToolFailed, "tool_failed");
        answer_rejected_by_agent(&mut b, Kind::ToolRejected, "tool_rejected");
        answer_rejected_by_agent(&mut b, Kind::ToolUnknown, "tool_unknown");
        // A late result for the last call, rejected by the agent.
        let call_id = format!("e:{}", b.next_seq["e"] - 4);
        let r = b.command(0, "e", "tool_result", Some(&call_id));
        b.record(0, r, "e", Kind::InputReceived, Some(&call_id), b"");
        b.record(0, r, "e", Kind::LateResult, Some(&call_id), b"1");
        b.record(0, r, "e", Kind::InputRejected, Some(&call_id), b"agent");
        b.check().assert_clean();
    }

    #[test]
    fn duplicated_step_of_a_rejected_tool_result_is_detected() {
        let mut b = Builder::default();
        let r = answer_rejected_by_agent(&mut b, Kind::ToolResult, "tool_result");
        let call_id = "e:2";
        b.record(0, r, "e", Kind::InputReceived, Some(call_id), b"");
        b.record(0, r, "e", Kind::ToolResult, Some(call_id), b"x");
        b.record(0, r, "e", Kind::InputRejected, Some(call_id), b"agent");
        let violations = b.check().violations;
        assert!(
            violations.contains(&Violation::CommandWithMultipleInputs {
                partition: 0,
                offset: r,
                count: 2
            }),
            "{violations:?}"
        );
    }

    #[test]
    fn duplicated_step_of_a_rejected_answer_is_detected() {
        let mut b = Builder::default();
        let r = answer_rejected_by_agent(&mut b, Kind::LlmResult, "llm_result");
        let call_id = "e:2";
        // The same answer command processed a second time, with fresh seqs.
        b.record(0, r, "e", Kind::InputReceived, Some(call_id), b"");
        b.record(0, r, "e", Kind::LlmResult, Some(call_id), b"x");
        b.record(0, r, "e", Kind::InputRejected, Some(call_id), b"agent");
        let violations = b.check().violations;
        assert!(
            violations.contains(&Violation::CommandWithMultipleInputs {
                partition: 0,
                offset: r,
                count: 2
            }),
            "{violations:?}"
        );
    }

    #[test]
    fn rejection_after_an_answer_of_another_cause_still_counts() {
        let mut b = Builder::default();
        let r = answer_rejected_by_agent(&mut b, Kind::LlmResult, "llm_result");
        // A second InputRejected for the answer command, after an
        // InputReceived of another step (cause offset 99): counted.
        b.record(0, 99, "e", Kind::InputReceived, None, b"{}");
        b.record(0, r, "e", Kind::LlmResult, Some("e:2"), b"x");
        b.record(0, r, "e", Kind::InputRejected, None, b"bad");
        let violations = b.check().violations;
        assert!(
            violations.contains(&Violation::CommandWithMultipleInputs {
                partition: 0,
                offset: r,
                count: 2
            }),
            "{violations:?}"
        );
    }

    #[test]
    fn two_rejections_of_one_command_are_detected() {
        let mut b = clean();
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputRejected, None, b"bad");
        b.record(0, o, "a", Kind::InputRejected, None, b"bad");
        assert_eq!(
            b.check().violations,
            [Violation::CommandWithMultipleInputs {
                partition: 0,
                offset: o,
                count: 2
            }]
        );
    }

    #[test]
    fn erased_record_is_the_input_of_its_command() {
        let erased = |b: &mut Builder| {
            let o = b.command(0, "a", "command", None);
            b.record(0, o, "a", Kind::Erased, None, b"");
            o
        };
        let mut b = clean();
        erased(&mut b);
        assert_eq!(b.check().violations, []);
        let mut b = clean();
        let o = erased(&mut b);
        let seq = b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        assert_eq!(
            b.check().violations,
            [
                // Nothing may follow `Erased`, either.
                Violation::RecordAfterErased {
                    agent_id: "a".into(),
                    seq
                },
                Violation::CommandWithMultipleInputs {
                    partition: 0,
                    offset: o,
                    count: 2
                }
            ]
        );
    }

    #[test]
    fn input_of_another_agent_does_not_count() {
        let mut b = Builder::default();
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "b", Kind::InputReceived, None, b"{}");
        assert_eq!(
            b.check().violations,
            [Violation::CommandWithoutInput {
                partition: 0,
                offset: 0
            }]
        );
    }

    /// An Ask that records an intent, then its result arriving as a command.
    fn ask_and_answer(b: &mut Builder, agent: &str) -> (String, i64) {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{}");
        let call_id = format!("{agent}:{}", b.next_seq[agent]);
        b.record(0, o, agent, Kind::LlmIntent, Some(&call_id), b"{}");
        let r = b.command(0, agent, "llm_result", Some(&call_id));
        b.record(0, r, agent, Kind::InputReceived, Some(&call_id), b"");
        b.record(0, r, agent, Kind::LlmResult, Some(&call_id), b"x");
        b.record(0, r, agent, Kind::Event, None, b"{}");
        b.output(0, r, agent, b"{\"answer\":\"x\"}");
        (call_id, r)
    }

    #[test]
    fn llm_call_with_one_result_and_a_pending_call_are_clean() {
        let mut b = Builder::default();
        let (call_id, _) = ask_and_answer(&mut b, "e");
        // The result delivered again (at-least-once execution) is ignored.
        let r = b.command(0, "e", "llm_result", Some(&call_id));
        b.record(
            0,
            r,
            "e",
            Kind::DuplicateResultIgnored,
            Some(&call_id),
            b"x",
        );
        // A call still pending.
        let o = b.command(0, "e", "command", None);
        b.record(0, o, "e", Kind::InputReceived, None, b"{}");
        let pending = format!("e:{}", b.next_seq["e"]);
        b.record(0, o, "e", Kind::LlmIntent, Some(&pending), b"{}");
        b.check().assert_clean();
    }

    #[test]
    fn detects_double_result() {
        let mut b = Builder::default();
        let (call_id, _) = ask_and_answer(&mut b, "e");
        // The second result handled instead of ignored.
        let r = b.command(0, "e", "llm_result", Some(&call_id));
        b.record(0, r, "e", Kind::InputReceived, Some(&call_id), b"");
        b.record(0, r, "e", Kind::LlmResult, Some(&call_id), b"x");
        assert_eq!(
            b.check().violations,
            [Violation::IntentWithMultipleResults {
                agent: "e".into(),
                call_id,
                count: 2
            }]
        );
    }

    #[test]
    fn detects_result_without_intent() {
        let mut b = Builder::default();
        let r = b.command(0, "e", "llm_result", Some("e:7"));
        b.record(0, r, "e", Kind::InputReceived, Some("e:7"), b"");
        b.record(0, r, "e", Kind::LlmResult, Some("e:7"), b"x");
        assert_eq!(
            b.check().violations,
            [Violation::ResultWithoutIntent {
                agent: "e".into(),
                call_id: "e:7".into()
            }]
        );
    }

    /// An Ask whose call then fails: the failure is its terminal record.
    fn ask_and_fail(b: &mut Builder, agent: &str) -> String {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{}");
        let call_id = format!("{agent}:{}", b.next_seq[agent]);
        b.record(0, o, agent, Kind::LlmIntent, Some(&call_id), b"{}");
        let f = b.command(0, agent, "llm_failed", Some(&call_id));
        b.record(0, f, agent, Kind::InputReceived, Some(&call_id), b"");
        b.record(0, f, agent, Kind::LlmFailed, Some(&call_id), b"");
        call_id
    }

    #[test]
    fn llm_failed_is_a_terminal_record_of_its_intent() {
        let mut b = Builder::default();
        let call_id = ask_and_fail(&mut b, "e");
        // A late result for the failed call is ignored.
        let r = b.command(0, "e", "llm_result", Some(&call_id));
        b.record(
            0,
            r,
            "e",
            Kind::DuplicateResultIgnored,
            Some(&call_id),
            b"x",
        );
        b.check().assert_clean();
    }

    #[test]
    fn detects_result_after_failure() {
        let mut b = Builder::default();
        let call_id = ask_and_fail(&mut b, "e");
        let r = b.command(0, "e", "llm_result", Some(&call_id));
        b.record(0, r, "e", Kind::InputReceived, Some(&call_id), b"");
        b.record(0, r, "e", Kind::LlmResult, Some(&call_id), b"x");
        assert_eq!(
            b.check().violations,
            [Violation::IntentWithMultipleResults {
                agent: "e".into(),
                call_id,
                count: 2
            }]
        );
    }

    #[test]
    fn detects_failure_without_intent() {
        let mut b = Builder::default();
        let f = b.command(0, "e", "llm_failed", Some("e:7"));
        b.record(0, f, "e", Kind::InputReceived, Some("e:7"), b"");
        b.record(0, f, "e", Kind::LlmFailed, Some("e:7"), b"");
        assert_eq!(
            b.check().violations,
            [Violation::ResultWithoutIntent {
                agent: "e".into(),
                call_id: "e:7".into()
            }]
        );
    }

    /// The payload of a `CompactionStarted` record for call `call_id`:
    /// without a deferred call (a regeneration) unless `deferred`.
    fn compaction(call_id: &str, deferred: bool) -> Vec<u8> {
        let compaction = truso_core::Compaction {
            summary_call: call_id.into(),
            cut_seq: 1,
            generator: "sum".into(),
            deferred: deferred.then(|| truso_core::DeferredCall {
                call_id: format!("{call_id}-deferred").as_str().into(),
                upto_seq: 1,
                request: truso_core::ConverseRequest {
                    model: "m".into(),
                    system: None,
                    tools: Vec::new(),
                    max_tokens: 1,
                    params: serde_json::Map::new(),
                },
            }),
        };
        serde_json::to_vec(&compaction).unwrap()
    }

    /// A regeneration order as the runtime journals it: `InputReceived`,
    /// then `CompactionStarted` without a deferred call, whose call id it
    /// returns.
    fn start_regeneration(b: &mut Builder, agent: &str) -> String {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"");
        let call_id = format!("{agent}:{}", b.next_seq[agent] - 1);
        let payload = compaction(&call_id, false);
        b.record(
            0,
            o,
            agent,
            Kind::CompactionStarted,
            Some(&call_id),
            &payload,
        );
        call_id
    }

    /// The regeneration's outcome: `InputReceived`, `LlmResult` and
    /// `ContextViewUpdated` if `ok`, else `InputReceived` and `LlmFailed`.
    fn answer_regeneration(b: &mut Builder, agent: &str, call_id: &str, ok: bool) {
        let (command_kind, kind) = if ok {
            ("llm_result", Kind::LlmResult)
        } else {
            ("llm_failed", Kind::LlmFailed)
        };
        let r = b.command(0, agent, command_kind, Some(call_id));
        b.record(0, r, agent, Kind::InputReceived, Some(call_id), b"");
        b.record(0, r, agent, kind, Some(call_id), b"x");
        if ok {
            b.record(0, r, agent, Kind::ContextViewUpdated, None, b"{}");
        }
    }

    #[test]
    fn regenerations_answered_once_are_clean() {
        let mut b = Builder::default();
        let ok = start_regeneration(&mut b, "e");
        answer_regeneration(&mut b, "e", &ok, true);
        let failed = start_regeneration(&mut b, "e");
        answer_regeneration(&mut b, "e", &failed, false);
        // A late result for the failed regeneration is ignored.
        let r = b.command(0, "e", "llm_result", Some(&failed));
        b.record(0, r, "e", Kind::DuplicateResultIgnored, Some(&failed), b"x");
        // A regeneration still running.
        start_regeneration(&mut b, "e");
        b.check().assert_clean();
    }

    #[test]
    fn detects_regeneration_answered_twice() {
        let mut b = Builder::default();
        let call_id = start_regeneration(&mut b, "e");
        answer_regeneration(&mut b, "e", &call_id, true);
        answer_regeneration(&mut b, "e", &call_id, false);
        assert_eq!(
            b.check().violations,
            [Violation::IntentWithMultipleResults {
                agent: "e".into(),
                call_id,
                count: 2
            }]
        );
    }

    #[test]
    fn compaction_with_a_deferred_call_opens_no_call() {
        // A live compaction's summary call is opened by its `LlmIntent`:
        // the `CompactionStarted` alone does not open it.
        let mut b = Builder::default();
        let o = b.command(0, "e", "command", None);
        b.record(0, o, "e", Kind::InputReceived, None, b"{}");
        let payload = compaction("e:2", true);
        b.record(0, o, "e", Kind::CompactionStarted, Some("e:2"), &payload);
        answer_regeneration(&mut b, "e", "e:2", true);
        // Another agent's regeneration does not open this agent's call.
        let other = start_regeneration(&mut b, "f");
        let r = b.command(0, "e", "llm_result", Some(&other));
        b.record(0, r, "e", Kind::InputReceived, Some(&other), b"");
        b.record(0, r, "e", Kind::LlmResult, Some(&other), b"x");
        assert_eq!(
            b.check().violations,
            [
                Violation::ResultWithoutIntent {
                    agent: "e".into(),
                    call_id: "e:2".into()
                },
                Violation::ResultWithoutIntent {
                    agent: "e".into(),
                    call_id: other
                },
            ]
        );
    }

    #[test]
    fn regeneration_of_an_erased_agent_is_checked_without_its_payload() {
        let mut b = Builder::default();
        let call_id = start_regeneration(&mut b, "e");
        answer_regeneration(&mut b, "e", &call_id, true);
        // Sealed, then erased: the start's payload cannot be read.
        seal_agent(&mut b, "e", &AgentKey::generate().unwrap());
        erase(&mut b, 0, "e");
        let start =
            b.h.journal
                .iter()
                .find(|e| e.kind() == Kind::CompactionStarted);
        assert!(start.unwrap().encryption.is_some());
        b.check().assert_clean();
    }

    #[test]
    fn detects_result_input_with_payload() {
        let mut b = Builder::default();
        let (_, r) = ask_and_answer(&mut b, "e");
        let input =
            b.h.journal
                .iter_mut()
                .find(|e| e.kind() == Kind::InputReceived && e.cause.as_ref().unwrap().offset == r)
                .unwrap();
        input.payload = b"x".to_vec();
        let seq = input.seq;
        assert_eq!(
            b.check().violations,
            [Violation::ResultInputWithPayload {
                agent: "e".into(),
                seq
            }]
        );
    }

    #[test]
    fn detects_missing_output() {
        let mut b = clean();
        // a's third command: OutputEmitted seq 9 with no output record.
        let lost =
            b.h.outputs
                .iter()
                .position(|o| o.agent_id == "a" && o.seq == 9)
                .unwrap();
        b.h.outputs.remove(lost);
        assert_eq!(
            b.check().violations,
            [Violation::OutputMismatch {
                agent: "a".into(),
                seq: 9
            }]
        );
    }

    #[test]
    fn detects_duplicated_output_and_output_without_record() {
        let mut b = clean();
        let mut dup = b.h.outputs[0].clone();
        dup.offset = 100;
        b.h.outputs.push(dup.clone());
        let mut stray = dup;
        stray.seq = 50;
        b.h.outputs.push(stray);
        assert_eq!(
            b.check().violations,
            [
                Violation::OutputMismatch {
                    agent: "a".into(),
                    seq: 3
                },
                Violation::OutputMismatch {
                    agent: "a".into(),
                    seq: 50
                }
            ]
        );
    }

    #[test]
    fn detects_output_with_another_payload() {
        let mut b = clean();
        b.h.outputs[1].payload = b"{\"value\":42}".to_vec();
        let o = &b.h.outputs[1];
        let expected = Violation::OutputMismatch {
            agent: o.agent_id.clone(),
            seq: o.seq,
        };
        assert_eq!(b.check().violations, [expected]);
    }

    #[test]
    fn dead_lettered_commands_need_no_input() {
        let mut b = clean();
        let o = b.keyless(0);
        b.dead_letter(0, o);
        // A misplaced command: decodable, dead-lettered, not processed.
        let o = b.command(1, "a", "command", None);
        b.dead_letter(1, o);
        b.add(0, "a", 4);
        b.check().assert_clean();
    }

    #[test]
    fn detects_dead_lettered_command_that_was_also_processed() {
        let mut b = clean();
        let o = b.add(0, "a", 4);
        b.dead_letter(0, o);
        assert_eq!(
            b.check().violations,
            [Violation::DeadAndProcessed {
                partition: 0,
                offset: o,
                count: 1
            }]
        );
    }

    #[test]
    fn detects_command_dead_lettered_twice() {
        let mut b = clean();
        let o = b.keyless(1);
        b.dead_letter(1, o);
        b.dead_letter(1, o);
        assert_eq!(
            b.check().violations,
            [Violation::DeadLetteredTwice {
                partition: 1,
                offset: o,
                count: 2
            }]
        );
    }

    #[test]
    fn detects_undecodable_command_that_was_not_dead_lettered() {
        let mut b = clean();
        let o = b.keyless(1);
        assert_eq!(
            b.check().violations,
            [Violation::CommandWithoutInput {
                partition: 1,
                offset: o
            }]
        );
    }

    #[test]
    #[should_panic(expected = "1 journal invariant violations")]
    fn assert_clean_panics_on_a_violation() {
        CheckReport {
            violations: vec![Violation::CommandWithoutInput {
                partition: 0,
                offset: 0,
            }],
        }
        .assert_clean();
    }

    /// A command whose step makes one tool call; returns the call id.
    fn tool_call(b: &mut Builder, agent: &str) -> String {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{}");
        let call_id = format!("{agent}:{}", b.next_seq[agent]);
        b.record(0, o, agent, Kind::ToolIntent, Some(&call_id), b"{}");
        call_id
    }

    /// A tool outcome command for `call_id`, journaled as `InputReceived`
    /// and `kind`.
    fn tool_answer(b: &mut Builder, agent: &str, call_id: &str, command_kind: &str, kind: Kind) {
        let r = b.command(0, agent, command_kind, Some(call_id));
        b.record(0, r, agent, Kind::InputReceived, Some(call_id), b"");
        b.record(0, r, agent, kind, Some(call_id), b"");
    }

    #[test]
    fn tool_calls_with_their_outcomes_are_clean() {
        let mut b = Builder::default();
        let ok = tool_call(&mut b, "t");
        tool_answer(&mut b, "t", &ok, "tool_result", Kind::ToolResult);
        // Delivered again: ignored.
        let r = b.command(0, "t", "tool_result", Some(&ok));
        b.record(0, r, "t", Kind::DuplicateResultIgnored, Some(&ok), b"1");
        let retried = tool_call(&mut b, "t");
        for _ in 0..MAX_TOOL_RETRIES {
            tool_answer(&mut b, "t", &retried, "tool_retry", Kind::ToolRetry);
        }
        tool_answer(&mut b, "t", &retried, "tool_retry", Kind::ToolFailed);
        let unknown = tool_call(&mut b, "t");
        tool_answer(&mut b, "t", &unknown, "tool_unknown", Kind::ToolUnknown);
        tool_answer(&mut b, "t", &unknown, "tool_result", Kind::LateResult);
        let rejected = tool_call(&mut b, "t");
        tool_answer(&mut b, "t", &rejected, "tool_rejected", Kind::ToolRejected);
        // Still pending.
        tool_call(&mut b, "t");
        b.check().assert_clean();
    }

    #[test]
    fn detects_tool_records_without_intent() {
        let mut b = Builder::default();
        let kinds = [
            Kind::ToolResult,
            Kind::ToolFailed,
            Kind::ToolUnknown,
            Kind::ToolRejected,
            Kind::ToolRetry,
            Kind::LateResult,
        ];
        for (n, kind) in kinds.iter().enumerate() {
            tool_answer(&mut b, "t", &format!("t:{}", 100 + n), "tool_result", *kind);
        }
        // An LLM intent does not count as a tool intent.
        let o = b.command(0, "t", "command", None);
        b.record(0, o, "t", Kind::InputReceived, None, b"{}");
        b.record(0, o, "t", Kind::LlmIntent, Some("t:200"), b"{}");
        tool_answer(&mut b, "t", "t:200", "tool_result", Kind::ToolResult);
        let violations = b.check().violations;
        let mut expected: Vec<Violation> = kinds
            .iter()
            .enumerate()
            .map(|(n, kind)| Violation::ToolRecordWithoutIntent {
                agent: "t".into(),
                call_id: format!("t:{}", 100 + n),
                kind: *kind,
            })
            .collect();
        expected.push(Violation::ToolRecordWithoutIntent {
            agent: "t".into(),
            call_id: "t:200".into(),
            kind: Kind::ToolResult,
        });
        // The LateResult without intent also has no ToolUnknown before it.
        expected.push(Violation::LateResultWithoutUnknown {
            agent: "t".into(),
            call_id: "t:105".into(),
        });
        for v in &expected {
            assert!(violations.contains(v), "{v:?} not in {violations:?}");
        }
        assert_eq!(violations.len(), expected.len(), "{violations:?}");
    }

    #[test]
    fn detects_tool_call_with_two_outcomes() {
        for second in [
            Kind::ToolResult,
            Kind::ToolFailed,
            Kind::ToolRejected,
            Kind::ToolUnknown,
        ] {
            let mut b = Builder::default();
            let call_id = tool_call(&mut b, "t");
            tool_answer(&mut b, "t", &call_id, "tool_unknown", Kind::ToolUnknown);
            tool_answer(&mut b, "t", &call_id, "tool_result", second);
            assert_eq!(
                b.check().violations,
                [Violation::ToolIntentWithMultipleOutcomes {
                    agent: "t".into(),
                    call_id,
                    count: 2
                }],
                "{second:?}"
            );
        }
    }

    #[test]
    fn detects_tool_retry_after_the_calls_outcome() {
        for outcome in [
            Kind::ToolResult,
            Kind::ToolFailed,
            Kind::ToolRejected,
            Kind::ToolUnknown,
        ] {
            let mut b = Builder::default();
            let call_id = tool_call(&mut b, "t");
            tool_answer(&mut b, "t", &call_id, "tool_retry", Kind::ToolRetry);
            tool_answer(&mut b, "t", &call_id, "tool_result", outcome);
            tool_answer(&mut b, "t", &call_id, "tool_retry", Kind::ToolRetry);
            assert_eq!(
                b.check().violations,
                [Violation::ToolRetryAfterOutcome {
                    agent: "t".into(),
                    call_id,
                }],
                "{outcome:?}"
            );
        }
    }

    #[test]
    fn detects_tool_record_before_its_intent() {
        let kinds = [
            Kind::ToolResult,
            Kind::ToolFailed,
            Kind::ToolUnknown,
            Kind::ToolRejected,
            Kind::ToolRetry,
            Kind::LateResult,
        ];
        for kind in kinds {
            let mut b = Builder::default();
            // The call id the intent below takes.
            let call_id = "t:4".to_owned();
            tool_answer(&mut b, "t", &call_id, "tool_result", kind);
            assert_eq!(tool_call(&mut b, "t"), call_id);
            let mut expected = vec![Violation::ToolRecordBeforeIntent {
                agent: "t".into(),
                call_id: call_id.clone(),
                kind,
            }];
            if kind == Kind::LateResult {
                expected.push(Violation::LateResultWithoutUnknown {
                    agent: "t".into(),
                    call_id,
                });
            }
            assert_eq!(b.check().violations, expected, "{kind:?}");
        }
    }

    #[test]
    fn detects_late_result_without_unknown_before_it() {
        // After a result, not an unknown outcome.
        let mut b = Builder::default();
        let call_id = tool_call(&mut b, "t");
        tool_answer(&mut b, "t", &call_id, "tool_result", Kind::ToolResult);
        tool_answer(&mut b, "t", &call_id, "tool_result", Kind::LateResult);
        let expected = [Violation::LateResultWithoutUnknown {
            agent: "t".into(),
            call_id: call_id.clone(),
        }];
        assert_eq!(b.check().violations, expected);
        // Before the unknown outcome.
        let mut b = Builder::default();
        let call_id = tool_call(&mut b, "t");
        tool_answer(&mut b, "t", &call_id, "tool_result", Kind::LateResult);
        tool_answer(&mut b, "t", &call_id, "tool_unknown", Kind::ToolUnknown);
        assert_eq!(b.check().violations, expected);
    }

    #[test]
    fn detects_second_late_result() {
        let mut b = Builder::default();
        let call_id = tool_call(&mut b, "t");
        tool_answer(&mut b, "t", &call_id, "tool_unknown", Kind::ToolUnknown);
        tool_answer(&mut b, "t", &call_id, "tool_result", Kind::LateResult);
        tool_answer(&mut b, "t", &call_id, "tool_failed", Kind::LateResult);
        assert_eq!(
            b.check().violations,
            [Violation::MultipleLateResults {
                agent: "t".into(),
                call_id,
                count: 2
            }]
        );
    }

    /// A command whose step calls `tool`; returns the call id. The intent's
    /// payload names the tool, as the runtime writes it.
    fn call_of(b: &mut Builder, agent: &str, tool: &str) -> String {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{}");
        let call_id = format!("{agent}:{}", b.next_seq[agent]);
        let request = serde_json::to_vec(&ToolRequest {
            tool: tool.into(),
            args: serde_json::json!({"n": 1}),
        })
        .unwrap();
        b.record(0, o, agent, Kind::ToolIntent, Some(&call_id), &request);
        call_id
    }

    /// An invocation of `tool` for `call_id`, with the call id as its key.
    fn invocation(tool: &str, call_id: &str) -> Invocation {
        Invocation {
            tool: tool.into(),
            call_id: call_id.into(),
            idempotency_key: call_id.into(),
        }
    }

    /// The tools C5 treats as idempotent in these tests.
    fn idempotent() -> BTreeSet<String> {
        BTreeSet::from(["idem".to_owned()])
    }

    #[test]
    fn tool_calls_matching_the_invocations_are_clean() {
        let mut b = Builder::default();
        // An idempotent call run three times, the last run's result recorded.
        let idem = call_of(&mut b, "t", "idem");
        tool_answer(&mut b, "t", &idem, "tool_result", Kind::ToolResult);
        // An at-most-once call run once whose outcome was unknown, and one
        // never run (unknown at takeover).
        let amo = call_of(&mut b, "t", "amo");
        tool_answer(&mut b, "t", &amo, "tool_unknown", Kind::ToolUnknown);
        tool_answer(&mut b, "t", &amo, "tool_result", Kind::LateResult);
        let never = call_of(&mut b, "t", "amo");
        tool_answer(&mut b, "t", &never, "tool_unknown", Kind::ToolUnknown);
        let rejected = call_of(&mut b, "t", "nope");
        tool_answer(&mut b, "t", &rejected, "tool_rejected", Kind::ToolRejected);
        let invocations = [
            invocation("idem", &idem),
            invocation("idem", &idem),
            invocation("idem", &idem),
            invocation("amo", &amo),
        ];
        let journal = &b.h.journal;
        assert_eq!(
            JournalChecker::check_tools(journal, &invocations, &idempotent()),
            []
        );
    }

    #[tokio::test]
    async fn check_tools_reports_an_unresolved_intent() {
        let store = ObjectBlobStore::memory();
        let mut b = Builder::default();
        let call = call_of(&mut b, "t", "amo");
        let intent = b.h.journal.len() - 1;
        offloaded(&store, &mut b.h.journal[intent]).await;
        let seq = b.h.journal[intent].seq;
        let invocations = [invocation("amo", &call)];
        let found = JournalChecker::check_tools(&b.h.journal, &invocations, &idempotent());
        assert_eq!(
            found,
            [
                Violation::UnresolvedBlob {
                    agent: "t".into(),
                    seq
                },
                // The intent's payload, which names the tool, is not there.
                Violation::InvocationWithoutIntent {
                    tool: "amo".into(),
                    call_id: call.clone()
                },
            ]
        );
        // Resolved first, it is clean.
        JournalChecker::resolve(&store, &mut b.h.journal)
            .await
            .unwrap();
        assert_eq!(
            JournalChecker::check_tools(&b.h.journal, &invocations, &idempotent()),
            []
        );
    }

    #[test]
    fn detects_invocation_without_intent() {
        let mut b = Builder::default();
        let call = call_of(&mut b, "t", "amo");
        // Another tool under an existing call id, and an unknown call id.
        let invocations = [invocation("query", &call), invocation("amo", "t:99")];
        assert_eq!(
            JournalChecker::check_tools(&b.h.journal, &invocations, &idempotent()),
            [
                Violation::InvocationWithoutIntent {
                    tool: "amo".into(),
                    call_id: "t:99".into()
                },
                Violation::InvocationWithoutIntent {
                    tool: "query".into(),
                    call_id: call
                },
            ]
        );
    }

    #[test]
    fn detects_non_idempotent_call_invoked_twice() {
        let mut b = Builder::default();
        let amo = call_of(&mut b, "t", "amo");
        let query = call_of(&mut b, "t", "query");
        let idem = call_of(&mut b, "t", "idem");
        let invocations = [
            invocation("amo", &amo),
            invocation("amo", &amo),
            invocation("query", &query),
            invocation("query", &query),
            invocation("query", &query),
            // Allowed: idempotent.
            invocation("idem", &idem),
            invocation("idem", &idem),
        ];
        assert_eq!(
            JournalChecker::check_tools(&b.h.journal, &invocations, &idempotent()),
            [
                Violation::InvokedMoreThanOnce {
                    tool: "amo".into(),
                    call_id: amo,
                    count: 2
                },
                Violation::InvokedMoreThanOnce {
                    tool: "query".into(),
                    call_id: query,
                    count: 3
                },
            ]
        );
    }

    #[test]
    fn detects_idempotent_invocation_with_another_key() {
        let mut b = Builder::default();
        let idem = call_of(&mut b, "t", "idem");
        let mut wrong = invocation("idem", &idem);
        wrong.idempotency_key = "t:other".into();
        let invocations = [invocation("idem", &idem), wrong];
        assert_eq!(
            JournalChecker::check_tools(&b.h.journal, &invocations, &idempotent()),
            [Violation::WrongIdempotencyKey {
                tool: "idem".into(),
                call_id: idem,
                key: "t:other".into()
            }]
        );
    }

    #[test]
    fn detects_result_without_invocation() {
        let mut b = Builder::default();
        let call = call_of(&mut b, "t", "query");
        tool_answer(&mut b, "t", &call, "tool_result", Kind::ToolResult);
        // An invocation of another tool under its call id does not count.
        let invocations = [invocation("amo", &call)];
        let violations = JournalChecker::check_tools(&b.h.journal, &invocations, &idempotent());
        assert!(
            violations.contains(&Violation::ResultWithoutInvocation {
                agent: "t".into(),
                call_id: call.clone()
            }),
            "{violations:?}"
        );
        assert_eq!(
            JournalChecker::check_tools(&b.h.journal, &[], &idempotent()),
            [Violation::ResultWithoutInvocation {
                agent: "t".into(),
                call_id: call
            }]
        );
    }

    #[test]
    fn detects_rejected_call_that_was_invoked() {
        let mut b = Builder::default();
        let call = call_of(&mut b, "t", "amo");
        tool_answer(&mut b, "t", &call, "tool_rejected", Kind::ToolRejected);
        let invocations = [invocation("amo", &call)];
        assert_eq!(
            JournalChecker::check_tools(&b.h.journal, &invocations, &idempotent()),
            [Violation::RejectedCallInvoked {
                agent: "t".into(),
                call_id: call,
                count: 1
            }]
        );
    }

    #[test]
    fn intent_that_names_no_tool_has_no_invocations() {
        let mut b = Builder::default();
        // `tool_call` writes an intent whose payload is not a tool request.
        let call = tool_call(&mut b, "t");
        let invocations = [invocation("amo", &call)];
        assert_eq!(
            JournalChecker::check_tools(&b.h.journal, &invocations, &idempotent()),
            [Violation::InvocationWithoutIntent {
                tool: "amo".into(),
                call_id: call
            }]
        );
    }

    #[test]
    fn detects_too_many_tool_retries() {
        let mut b = Builder::default();
        let call_id = tool_call(&mut b, "t");
        for _ in 0..=MAX_TOOL_RETRIES {
            tool_answer(&mut b, "t", &call_id, "tool_retry", Kind::ToolRetry);
        }
        assert_eq!(
            b.check().violations,
            [Violation::TooManyToolRetries {
                agent: "t".into(),
                call_id,
                count: MAX_TOOL_RETRIES as usize + 1
            }]
        );
    }

    // ---- Encryption and erase ----------------------------------------------

    /// Seals `env` with `key` as a record of an encrypted agent: a reason as
    /// sealed text, and then, or for a non-empty payload, the payload with
    /// the marker. The runtime leaves the fixed code of a rejection record in
    /// plaintext; sealed here too, it is as in journals written before that.
    fn seal_record(key: &AgentKey, env: &mut Envelope) {
        if env.payload.is_empty() && env.reason.is_none() {
            return;
        }
        let (agent_id, seq, kind) = (env.agent_id.as_str(), env.seq, env.kind);
        if let Some(reason) = &env.reason {
            let aad = Aad::Reason {
                agent_id,
                seq,
                kind,
            };
            env.reason = Some(seal_text(key, &aad, reason).unwrap());
        }
        let aad = Aad::Journal {
            agent_id,
            seq,
            kind,
        };
        let sealed = seal(key, &aad, &env.payload).unwrap();
        env.payload = sealed.ciphertext;
        env.encryption = Some(Encryption {
            key_id: key.id().to_owned(),
            algorithm: ALGORITHM.to_owned(),
            nonce: sealed.nonce.to_vec(),
        });
    }

    /// Seals every record of `agent` in `b` with `key`.
    fn seal_agent(b: &mut Builder, agent: &str, key: &AgentKey) {
        for env in b.h.journal.iter_mut().filter(|e| e.agent_id == agent) {
            seal_record(key, env);
        }
    }

    /// An erase command of `agent` to `partition`, journaled as `Erased`;
    /// returns the command's offset.
    fn erase(b: &mut Builder, partition: i32, agent: &str) -> i64 {
        let o = b.command(partition, agent, "command", None);
        b.record(partition, o, agent, Kind::Erased, None, b"");
        o
    }

    /// The seqs of `agent`'s records in `b` that carry the marker.
    fn marked(b: &Builder, agent: &str) -> Vec<u64> {
        b.h.journal
            .iter()
            .filter(|e| e.agent_id == agent && e.encryption.is_some())
            .map(|e| e.seq)
            .collect()
    }

    /// `clean()` plus, for agent `a`, a tool call with its result and an
    /// LLM call that failed with a reason, its result input holding the
    /// reason too (an empty payload sealed with it).
    fn with_calls() -> (Builder, String) {
        let mut b = clean();
        let call = call_of(&mut b, "a", "idem");
        tool_answer(&mut b, "a", &call, "tool_result", Kind::ToolResult);
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        let llm = format!("a:{}", b.next_seq["a"]);
        b.record(0, o, "a", Kind::LlmIntent, Some(&llm), b"{}");
        let r = b.command(0, "a", "llm_failed", Some(&llm));
        b.record(0, r, "a", Kind::InputReceived, Some(&llm), b"");
        b.record(0, r, "a", Kind::LlmFailed, Some(&llm), b"");
        let n = b.h.journal.len();
        b.h.journal[n - 2].reason = Some("down".into());
        b.h.journal[n - 1].reason = Some("down".into());
        (b, call)
    }

    /// The runtime leaves the fixed code of a rejection plaintext beside a
    /// sealed payload; journals written before that seal it too.
    #[test]
    fn rejection_reason_opens_plaintext_or_sealed() {
        let key = AgentKey::generate().unwrap();
        let keys = AgentKeys::from([("a".to_owned(), key.clone())]);
        for kind in [Kind::InputRejected, Kind::ResultRejected] {
            let plain = Envelope {
                agent_id: "a".into(),
                seq: 1,
                kind: kind as i32,
                payload: b"detail".to_vec(),
                reason: Some("duplicate_command".into()),
                ..Default::default()
            };
            let mut old = plain.clone();
            seal_record(&key, &mut old);
            let mut new = old.clone();
            new.reason = plain.reason.clone();
            for mut env in [old, new] {
                assert!(open_record(&keys, &mut env));
                assert_eq!(env, plain);
            }
        }
    }

    #[test]
    fn checker_passes_an_encrypted_journal() {
        let key = AgentKey::generate().unwrap();
        let (mut b, call) = with_calls();
        // A plain record of `b` whose reason only looks sealed.
        let plain = b.h.journal.iter().position(|e| e.agent_id == "b").unwrap();
        b.h.journal[plain].reason = Some("enc: not sealed".into());
        seal_agent(&mut b, "a", &key);
        assert!(marked(&b, "a").len() > 5);
        b.h.keys.insert("a".into(), key.clone());
        let keys = b.h.keys.clone();
        let mut journal = b.h.journal.clone();
        let output = b.h.outputs.iter().position(|o| o.agent_id == "a").unwrap();
        let seq = b.h.outputs[output].seq;
        let mut changed = Builder {
            h: b.h.clone(),
            next_seq: b.next_seq.clone(),
        };
        // C3 (result inputs) and C6 (outputs) compare decrypted payloads.
        b.check().assert_clean();
        // So an output that differs from its sealed record is found.
        changed.h.outputs[output].payload = b"{\"value\":99}".to_vec();
        assert_eq!(
            changed.check().violations,
            [Violation::OutputMismatch {
                agent: "a".into(),
                seq
            }]
        );
        // C5 reads the tool intents once decrypted.
        assert_eq!(JournalChecker::decrypt(&keys, &mut journal), []);
        assert!(journal.iter().all(|e| e.encryption.is_none()));
        let invocations = [invocation("idem", &call)];
        assert_eq!(
            JournalChecker::check_tools(&journal, &invocations, &idempotent()),
            []
        );
    }

    #[test]
    fn checker_passes_an_erased_agent_structurally() {
        let key = AgentKey::generate().unwrap();
        let (mut b, _) = with_calls();
        seal_agent(&mut b, "a", &key);
        erase(&mut b, 0, "a");
        // The key is deleted: `a`'s payloads cannot be read, and its
        // outputs (never erased) differ from its sealed `OutputEmitted`.
        b.check().assert_clean();
    }

    #[test]
    fn checker_reports_a_record_after_erased() {
        let mut b = clean();
        let o = erase(&mut b, 0, "a");
        let seq = b.record(0, o, "a", Kind::Event, None, b"{}");
        assert_eq!(
            b.check().violations,
            [Violation::RecordAfterErased {
                agent_id: "a".into(),
                seq
            }]
        );
        // A second `Erased` record is one too.
        let mut b = clean();
        erase(&mut b, 0, "a");
        erase(&mut b, 0, "a");
        let seq = b.next_seq["a"] - 1;
        assert_eq!(
            b.check().violations,
            [Violation::RecordAfterErased {
                agent_id: "a".into(),
                seq
            }]
        );
    }

    #[test]
    fn checker_reports_an_undecryptable_record_of_a_live_agent() {
        let key = AgentKey::generate().unwrap();
        let (mut b, _) = with_calls();
        seal_agent(&mut b, "a", &key);
        let sealed = marked(&b, "a");
        let undecryptable = |seqs: &[u64]| -> Vec<Violation> {
            seqs.iter()
                .map(|&seq| Violation::Undecryptable {
                    agent_id: "a".into(),
                    seq,
                })
                .collect()
        };
        // No key; then another key of `a`: every sealed record, and no
        // payload check of them.
        let other = AgentKey::generate().unwrap();
        for keys in [AgentKeys::new(), AgentKeys::from([("a".to_owned(), other)])] {
            let mut missing = Builder {
                h: b.h.clone(),
                next_seq: b.next_seq.clone(),
            };
            missing.h.keys = keys;
            assert_eq!(missing.check().violations, undecryptable(&sealed));
        }
        // The key, and one payload and one reason altered.
        let mut tampered = Builder {
            h: b.h.clone(),
            next_seq: b.next_seq.clone(),
        };
        tampered.h.keys.insert("a".into(), key);
        let first = tampered
            .h
            .journal
            .iter()
            .position(|e| e.agent_id == "a" && e.encryption.is_some())
            .unwrap();
        tampered.h.journal[first].payload[0] ^= 1;
        let with_reason = tampered
            .h
            .journal
            .iter()
            .position(|e| e.agent_id == "a" && e.reason.is_some())
            .unwrap();
        let reason = tampered.h.journal[with_reason].reason.take().unwrap();
        tampered.h.journal[with_reason].reason = Some(format!("{reason}AAAA"));
        let seqs = [
            tampered.h.journal[first].seq,
            tampered.h.journal[with_reason].seq,
        ];
        assert_eq!(tampered.check().violations, undecryptable(&seqs));
    }

    #[tokio::test]
    async fn checker_ignores_unresolved_blobs_of_an_erased_agent() {
        let store = ObjectBlobStore::memory();
        let key = AgentKey::generate().unwrap();
        let mut b = clean();
        seal_agent(&mut b, "a", &key);
        let of_a: Vec<usize> = (0..b.h.journal.len())
            .filter(|&i| b.h.journal[i].agent_id == "a" && !b.h.journal[i].payload.is_empty())
            .collect();
        for &i in &of_a[..2] {
            offloaded(&store, &mut b.h.journal[i]).await;
        }
        // A blob of the live agent `b` is still reported.
        let of_b = b.h.journal.iter().position(|e| e.agent_id == "b").unwrap();
        offloaded(&store, &mut b.h.journal[of_b]).await;
        let b_seq = b.h.journal[of_b].seq;
        erase(&mut b, 0, "a");
        assert_eq!(
            b.check().violations,
            [Violation::UnresolvedBlob {
                agent: "b".into(),
                seq: b_seq
            }]
        );
    }

    /// A command that schedules the timer `id`, due `due`: `InputReceived`
    /// and `TimerScheduled`.
    fn schedule(b: &mut Builder, agent: &str, id: &str, due: i64) {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{}");
        let payload = format!("{{\"id\":\"{id}\",\"due\":{due}}}");
        b.record(0, o, agent, Kind::TimerScheduled, None, payload.as_bytes());
    }

    /// The firing of the timer `id`: `InputReceived`, `TimerFired`, then
    /// the handler's `Event`, or `InputRejected` if `rejected`.
    fn fire(b: &mut Builder, agent: &str, id: &str, due: i64, rejected: bool) {
        let o = b.command(0, agent, "timer_fired", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"");
        let payload = format!("{{\"id\":\"{id}\",\"due\":{due}}}");
        b.record(0, o, agent, Kind::TimerFired, None, payload.as_bytes());
        let (kind, payload) = if rejected {
            (Kind::InputRejected, &b"agent"[..])
        } else {
            (Kind::Event, &b"{}"[..])
        };
        b.record(0, o, agent, kind, None, payload);
    }

    /// A command that opens `wait`: `InputReceived`, its request as an
    /// output, `WaitOpened`.
    fn open_wait(b: &mut Builder, agent: &str, wait: &str, due: Option<i64>) {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{}");
        let request = format!("{{\"wait\":\"{wait}\",\"request\":\"q\"}}");
        b.output(0, o, agent, request.as_bytes());
        let opened = match due {
            Some(due) => format!("{{\"wait\":\"{wait}\",\"due\":{due}}}"),
            None => format!("{{\"wait\":\"{wait}\"}}"),
        };
        b.record(0, o, agent, Kind::WaitOpened, None, opened.as_bytes());
    }

    fn closed(wait: &str, how: &str) -> Vec<u8> {
        format!("{{\"wait\":\"{wait}\",\"how\":\"{how}\"}}").into_bytes()
    }

    /// An accepted reply: `InputReceived`, an event, `WaitClosed` answered.
    fn answer(b: &mut Builder, agent: &str, wait: &str) {
        let o = b.command(0, agent, "human_input", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{\"ok\":true}");
        b.record(0, o, agent, Kind::Event, None, b"{}");
        let payload = closed(wait, "answered");
        b.record(0, o, agent, Kind::WaitClosed, None, &payload);
    }

    /// A timeout: `InputReceived`, `WaitClosed` timed out, then an event,
    /// or `InputRejected` if `rejected`.
    fn time_out(b: &mut Builder, agent: &str, wait: &str, rejected: bool) {
        let o = b.command(0, agent, "wait_timed_out", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"");
        let payload = closed(wait, "timed_out");
        b.record(0, o, agent, Kind::WaitClosed, None, &payload);
        let kind = if rejected {
            Kind::InputRejected
        } else {
            Kind::Event
        };
        b.record(0, o, agent, kind, None, b"x");
    }

    #[test]
    fn timers_fired_once_are_clean() {
        let mut b = clean();
        schedule(&mut b, "a", "t1", 100);
        schedule(&mut b, "a", "t2", 200);
        fire(&mut b, "a", "t1", 100, false);
        // A scheduled timer replaced by another due time fires once, at
        // the new one; a cancelled one never fires.
        schedule(&mut b, "a", "t2", 300);
        fire(&mut b, "a", "t2", 300, false);
        // A timer fired and scheduled again fires again.
        schedule(&mut b, "a", "t1", 400);
        fire(&mut b, "a", "t1", 400, false);
        // A timer still pending is allowed.
        schedule(&mut b, "a", "t3", 500);
        b.check().assert_clean();
    }

    #[test]
    fn cancelled_timer_is_not_held() {
        let mut b = clean();
        schedule(&mut b, "a", "t1", 100);
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        b.record(0, o, "a", Kind::TimerCancelled, None, b"{\"id\":\"t1\"}");
        fire(&mut b, "a", "t1", 100, false);
        assert_eq!(
            b.check().violations,
            [Violation::TimerFiredWithoutSchedule {
                agent: "a".into(),
                seq: 15,
                id_len: 2,
                due: 100
            }]
        );
    }

    #[test]
    fn timer_fired_twice_is_flagged() {
        let mut b = clean();
        schedule(&mut b, "a", "t1", 100);
        fire(&mut b, "a", "t1", 100, false);
        fire(&mut b, "a", "t1", 100, false);
        let violations = b.check().violations;
        assert_eq!(
            violations,
            [Violation::TimerFiredTwice {
                agent: "a".into(),
                seq: 16,
                id_len: 2,
                due: 100
            }]
        );
    }

    #[test]
    fn firing_without_a_schedule_is_flagged() {
        let mut b = clean();
        fire(&mut b, "a", "t1", 100, false);
        // Held with another due time is not held.
        schedule(&mut b, "b", "t1", 100);
        fire(&mut b, "b", "t1", 999, false);
        let violations = b.check().violations;
        assert_eq!(violations.len(), 2, "{violations:?}");
        assert!(matches!(
            &violations[0],
            Violation::TimerFiredWithoutSchedule { agent, due: 100, .. } if agent == "a"
        ));
        assert!(matches!(
            &violations[1],
            Violation::TimerFiredWithoutSchedule { agent, due: 999, .. } if agent == "b"
        ));
    }

    #[test]
    fn rejected_firing_is_clean() {
        let mut b = clean();
        schedule(&mut b, "a", "t1", 100);
        // The handler rejects: InputReceived, TimerFired, InputRejected is
        // one input, and the timer is consumed.
        fire(&mut b, "a", "t1", 100, true);
        // A stale firing is a lone InputRejected.
        let o = b.command(0, "a", "timer_fired", None);
        b.record(0, o, "a", Kind::InputRejected, None, b"timer_not_pending");
        // Rejected timeouts and replies likewise.
        open_wait(&mut b, "a", "a:w1", Some(50));
        time_out(&mut b, "a", "a:w1", true);
        let o = b.command(0, "a", "wait_timed_out", None);
        b.record(0, o, "a", Kind::InputRejected, None, b"wait_not_open");
        b.check().assert_clean();
    }

    #[test]
    fn waits_closed_once_are_clean() {
        let mut b = clean();
        open_wait(&mut b, "a", "a:w1", None);
        open_wait(&mut b, "a", "a:w2", Some(50));
        open_wait(&mut b, "a", "a:w3", None);
        answer(&mut b, "a", "a:w1");
        time_out(&mut b, "a", "a:w2", false);
        // Closed by the agent in a step that also writes other records.
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        let payload = closed("a:w3", "closed");
        b.record(0, o, "a", Kind::WaitClosed, None, &payload);
        // A wait opened and closed in one step.
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        b.output(0, o, "a", b"{\"wait\":\"a:w4\",\"request\":1}");
        b.record(0, o, "a", Kind::WaitOpened, None, b"{\"wait\":\"a:w4\"}");
        let payload = closed("a:w4", "closed");
        b.record(0, o, "a", Kind::WaitClosed, None, &payload);
        b.check().assert_clean();
    }

    #[test]
    fn rejected_reply_is_clean() {
        let mut b = clean();
        open_wait(&mut b, "a", "a:w1", None);
        // A rejected reply journals what a rejected command does (a lone
        // InputRejected) and leaves the wait open; a later reply answers it.
        let o = b.command(0, "a", "human_input", None);
        b.record(0, o, "a", Kind::InputRejected, None, b"agent");
        // A reply to a wait that is not open is a lone InputRejected.
        let o = b.command(0, "a", "human_input", None);
        b.record(0, o, "a", Kind::InputRejected, None, b"wait_not_open");
        answer(&mut b, "a", "a:w1");
        b.check().assert_clean();
    }

    #[test]
    fn wait_closed_twice_is_flagged() {
        let mut b = clean();
        open_wait(&mut b, "a", "a:w1", None);
        answer(&mut b, "a", "a:w1");
        answer(&mut b, "a", "a:w1");
        assert_eq!(
            b.check().violations,
            [Violation::WaitClosedTwice {
                agent: "a".into(),
                seq: 18,
                wait: "a:w1".into()
            }]
        );
    }

    #[test]
    fn wait_closed_without_open_is_flagged() {
        let mut b = clean();
        answer(&mut b, "a", "a:w9");
        assert_eq!(
            b.check().violations,
            [Violation::WaitClosedWithoutOpen {
                agent: "a".into(),
                seq: 12,
                wait: "a:w9".into()
            }]
        );
    }

    #[test]
    fn wait_opened_without_its_request_is_flagged() {
        let mut b = clean();
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        // An output of the step that names another wait is not its request.
        b.output(0, o, "a", b"{\"wait\":\"a:w2\",\"request\":1}");
        b.record(0, o, "a", Kind::WaitOpened, None, b"{\"wait\":\"a:w1\"}");
        assert_eq!(
            b.check().violations,
            [Violation::WaitOpenedWithoutRequest {
                agent: "a".into(),
                seq: 12,
                wait: "a:w1".into()
            }]
        );
    }

    #[test]
    fn timers_and_waits_of_unreadable_agents_are_skipped() {
        let key = AgentKey::generate().unwrap();
        // Sealed with no key: undecryptable, but no timer or wait finding.
        let mut b = clean();
        fire(&mut b, "a", "t1", 100, false);
        answer(&mut b, "a", "a:w9");
        seal_agent(&mut b, "a", &key);
        let violations = b.check().violations;
        assert!(
            violations
                .iter()
                .all(|v| matches!(v, Violation::Undecryptable { .. })),
            "{violations:?}"
        );
        // Erased: structure only.
        let mut b = clean();
        fire(&mut b, "a", "t1", 100, false);
        answer(&mut b, "a", "a:w9");
        seal_agent(&mut b, "a", &key);
        erase(&mut b, 0, "a");
        b.check().assert_clean();
        // Sealed and keyed: the rules run on the plaintext.
        let mut b = clean();
        fire(&mut b, "a", "t1", 100, false);
        seal_agent(&mut b, "a", &key);
        b.h.keys.insert("a".into(), key);
        assert!(matches!(
            b.check().violations[..],
            [Violation::TimerFiredWithoutSchedule { .. }]
        ));
    }

    #[test]
    fn erase_drops_timers_and_waits() {
        let mut b = clean();
        schedule(&mut b, "a", "t1", 100);
        open_wait(&mut b, "a", "a:w1", None);
        erase(&mut b, 0, "a");
        b.check().assert_clean();
    }

    #[test]
    fn violations_name_no_timer_id_or_request() {
        let mut b = clean();
        fire(&mut b, "a", "SECRET-TIMER-ID", 100, false);
        let text = format!("{:?}", b.check().violations);
        assert!(!text.contains("SECRET"), "{text}");
    }

    // ---- Messages, asks and command ids ----------------------------------

    /// The `peer` naming the agent `id` of type `t`.
    fn peer(id: &str, ask: Option<&str>, outcome: Option<&str>) -> Peer {
        Peer {
            agent_type: "t".into(),
            agent_id: id.into(),
            ask: ask.map(Into::into),
            outcome: outcome.map(Into::into),
        }
    }

    /// The payload of a `MessageSent` record to agent `to` of type `t`.
    fn message(to: &str, what: &str, ask: Option<&str>) -> Vec<u8> {
        let mut value = serde_json::json!({ "to": { "type": "t", "id": to }, "what": what });
        if what != "rejected" {
            value["body"] = serde_json::json!("SECRET-BODY");
        }
        if let Some(ask) = ask {
            value["ask"] = ask.into();
        }
        serde_json::to_vec(&value).unwrap()
    }

    /// The payload of the `WaitOpened` record of an ask of agent `to`.
    fn asked(wait: &str, to: &str) -> Vec<u8> {
        format!("{{\"wait\":\"{wait}\",\"due\":50,\"ask\":{{\"type\":\"t\",\"id\":\"{to}\"}}}}")
            .into_bytes()
    }

    /// A command whose step asks agent `to`: `InputReceived`, `MessageSent`,
    /// `WaitOpened`.
    fn open_ask(b: &mut Builder, agent: &str, wait: &str, to: &str) {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{}");
        let payload = message(to, "ask", Some(wait));
        b.record(0, o, agent, Kind::MessageSent, None, &payload);
        b.record(0, o, agent, Kind::WaitOpened, None, &asked(wait, to));
    }

    /// Sets the `peer` of the last record.
    fn with_peer(b: &mut Builder, peer: Peer) {
        b.h.journal.last_mut().unwrap().peer = Some(peer);
    }

    /// The reply of agent `from` to `wait`: `InputReceived`, `WaitClosed`
    /// answered, then an event, or `InputRejected` if `rejected`.
    fn agent_reply(b: &mut Builder, agent: &str, wait: &str, from: &str, rejected: bool) {
        let o = b.command(0, agent, "agent_reply", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"1");
        with_peer(b, peer(from, Some(wait), Some("answered")));
        let payload = closed(wait, "answered");
        b.record(0, o, agent, Kind::WaitClosed, None, &payload);
        if rejected {
            b.record(0, o, agent, Kind::InputRejected, None, b"agent");
            with_peer(b, peer(from, Some(wait), Some("answered")));
        } else {
            b.record(0, o, agent, Kind::Event, None, b"{}");
        }
    }

    /// An ask of `from` that `agent` rejects: `InputRejected` and the
    /// `rejected` reply.
    fn rejected_ask(b: &mut Builder, agent: &str, wait: &str, from: &str) -> i64 {
        let o = b.command(0, agent, "agent_message", None);
        b.record(0, o, agent, Kind::InputRejected, None, b"agent");
        with_peer(b, peer(from, Some(wait), None));
        let payload = message(from, "rejected", Some(wait));
        b.record(0, o, agent, Kind::MessageSent, None, &payload);
        o
    }

    /// An accepted command of `agent` carrying the command id `id`, at `at` ms.
    fn identified(b: &mut Builder, agent: &str, id: &str, at: i64) {
        let o = b.command(0, agent, "command", None);
        b.record(0, o, agent, Kind::InputReceived, None, b"{}");
        let env = b.h.journal.last_mut().unwrap();
        env.command_id = Some(id.into());
        env.timestamp_ms = at;
    }

    const DAY_MS: i64 = 24 * 60 * 60 * 1000;

    #[test]
    fn messages_and_asks_are_clean() {
        let mut b = clean();
        // A plain message and a reply.
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        let payload = message("b", "message", None);
        b.record(0, o, "a", Kind::MessageSent, None, &payload);
        let payload = message("b", "reply", Some("b:w1"));
        b.record(0, o, "a", Kind::MessageSent, None, &payload);
        // Asks, answered, answered and refused by the handler, timed out and
        // closed by the agent. Any agent may answer.
        for wait in ["a:w1", "a:w2", "a:w3", "a:w4"] {
            open_ask(&mut b, "a", wait, "b");
        }
        agent_reply(&mut b, "a", "a:w1", "b", false);
        agent_reply(&mut b, "a", "a:w2", "other", false);
        time_out(&mut b, "a", "a:w3", true);
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        let payload = closed("a:w4", "closed");
        b.record(0, o, "a", Kind::WaitClosed, None, &payload);
        // A stale reply is a lone InputRejected.
        let o = b.command(0, "a", "agent_reply", None);
        b.record(0, o, "a", Kind::InputRejected, None, b"wait_not_open");
        with_peer(&mut b, peer("b", Some("a:w1"), Some("answered")));
        b.check().assert_clean();
    }

    #[test]
    fn rejected_agent_reply_is_one_input() {
        let mut b = clean();
        open_ask(&mut b, "a", "a:w1", "b");
        agent_reply(&mut b, "a", "a:w1", "b", true);
        b.check().assert_clean();
    }

    #[test]
    fn ask_without_its_wait_is_flagged() {
        let mut b = clean();
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        let payload = message("b", "ask", Some("a:w1"));
        b.record(0, o, "a", Kind::MessageSent, None, &payload);
        // A wait of another step does not count.
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"{}");
        b.record(0, o, "a", Kind::WaitOpened, None, &asked("a:w1", "b"));
        assert_eq!(
            b.check().violations,
            [
                Violation::AskWithoutWait {
                    agent: "a".into(),
                    seq: 11,
                    wait: "a:w1".into()
                },
                Violation::AskWaitWithoutMessage {
                    agent: "a".into(),
                    seq: 13,
                    wait: "a:w1".into()
                },
            ]
        );
    }

    #[test]
    fn message_from_a_rejected_step_is_flagged() {
        // A command has no one to tell.
        let mut b = clean();
        let o = b.command(0, "a", "command", None);
        b.record(0, o, "a", Kind::InputRejected, None, b"agent");
        let payload = message("b", "message", None);
        b.record(0, o, "a", Kind::MessageSent, None, &payload);
        assert_eq!(
            b.check().violations,
            [Violation::MessageFromRejectedStep {
                agent: "a".into(),
                seq: 11
            }]
        );
        // Beside the reply, a second one, a reply to another ask or agent,
        // and anything but `rejected`.
        for extra in [
            message("b", "message", None),
            message("b", "rejected", Some("b:w1")),
        ] {
            let mut b = clean();
            let o = rejected_ask(&mut b, "a", "b:w1", "b");
            b.record(0, o, "a", Kind::MessageSent, None, &extra);
            assert_eq!(
                b.check().violations,
                [Violation::MessageFromRejectedStep {
                    agent: "a".into(),
                    seq: 12
                }]
            );
        }
        for wrong in [
            message("b", "rejected", Some("b:w2")),
            message("c", "rejected", Some("b:w1")),
            message("b", "reply", Some("b:w1")),
        ] {
            let mut b = clean();
            let o = b.command(0, "a", "agent_message", None);
            b.record(0, o, "a", Kind::InputRejected, None, b"agent");
            with_peer(&mut b, peer("b", Some("b:w1"), None));
            b.record(0, o, "a", Kind::MessageSent, None, &wrong);
            assert_eq!(b.check().violations.len(), 1);
        }
    }

    #[test]
    fn automatic_rejected_reply_is_clean() {
        let mut b = clean();
        rejected_ask(&mut b, "a", "b:w1", "b");
        b.check().assert_clean();
    }

    #[test]
    fn command_id_handled_twice_is_flagged() {
        let mut b = clean();
        identified(&mut b, "a", "SECRET-ID", 1_000);
        // The same id of another agent is another command.
        identified(&mut b, "b", "SECRET-ID", 1_000);
        identified(&mut b, "a", "SECRET-ID", 1_000 + DAY_MS - 1);
        let violations = b.check().violations;
        assert_eq!(
            violations,
            [Violation::CommandIdHandledTwice {
                agent: "a".into(),
                seq: 11,
                first_seq: 10
            }]
        );
        assert!(!format!("{violations:?}").contains("SECRET"));
    }

    #[test]
    fn command_id_handled_again_after_the_window_is_clean() {
        let mut b = clean();
        identified(&mut b, "a", "id", 1_000);
        identified(&mut b, "a", "id", 1_000 + DAY_MS);
        b.check().assert_clean();
        // A told window and cap.
        let mut b = clean();
        b.h.dedupe = DedupeRule {
            window: Duration::from_millis(10),
            max_ids: 1024,
        };
        identified(&mut b, "a", "id", 1_000);
        identified(&mut b, "a", "id", 1_010);
        b.check().assert_clean();
        // The oldest is pushed out by the cap; of equal arrivals the
        // smallest id.
        let mut b = clean();
        b.h.dedupe.max_ids = 2;
        for (id, at) in [("y", 5), ("x", 5), ("z", 6), ("x", 7)] {
            identified(&mut b, "a", id, at);
        }
        b.check().assert_clean();
        let mut b = clean();
        b.h.dedupe.max_ids = 2;
        for (id, at) in [("y", 5), ("x", 5), ("z", 6), ("y", 7)] {
            identified(&mut b, "a", id, at);
        }
        assert_eq!(b.check().violations.len(), 1);
        // Dedupe off.
        let mut b = clean();
        b.h.dedupe.max_ids = 0;
        identified(&mut b, "a", "id", 1);
        identified(&mut b, "a", "id", 2);
        b.check().assert_clean();
    }

    #[test]
    fn reply_without_an_open_ask_is_flagged() {
        // Never asked.
        let mut b = clean();
        let o = b.command(0, "a", "agent_reply", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"1");
        with_peer(&mut b, peer("b", Some("a:w1"), Some("answered")));
        let expected = |seq| Violation::ReplyWithoutOpenAsk {
            agent: "a".into(),
            seq,
            wait: "a:w1".into(),
        };
        assert_eq!(b.check().violations, [expected(10)]);
        // A human wait is no ask.
        let mut b = clean();
        open_wait(&mut b, "a", "a:w1", None);
        agent_reply(&mut b, "a", "a:w1", "b", false);
        assert_eq!(b.check().violations, [expected(13)]);
        // Answered already.
        let mut b = clean();
        open_ask(&mut b, "a", "a:w1", "b");
        agent_reply(&mut b, "a", "a:w1", "b", false);
        let o = b.command(0, "a", "agent_reply", None);
        b.record(0, o, "a", Kind::InputReceived, None, b"1");
        with_peer(&mut b, peer("b", Some("a:w1"), Some("answered")));
        assert_eq!(b.check().violations, [expected(16)]);
    }

    #[test]
    fn messages_of_unreadable_agents_are_skipped() {
        let key = AgentKey::generate().unwrap();
        let history = || {
            let mut b = clean();
            let o = b.command(0, "a", "command", None);
            b.record(0, o, "a", Kind::InputRejected, None, b"agent");
            let payload = message("b", "ask", Some("a:w1"));
            b.record(0, o, "a", Kind::MessageSent, None, &payload);
            identified(&mut b, "a", "id", 1);
            identified(&mut b, "a", "id", 2);
            seal_agent(&mut b, "a", &key);
            b
        };
        let violations = history().check().violations;
        assert!(
            violations
                .iter()
                .all(|v| matches!(v, Violation::Undecryptable { .. })),
            "{violations:?}"
        );
        let mut b = history();
        erase(&mut b, 0, "a");
        b.check().assert_clean();
        let mut b = history();
        b.h.keys.insert("a".into(), key.clone());
        let violations = b.check().violations;
        assert!(
            matches!(
                violations[..],
                [
                    Violation::MessageFromRejectedStep { seq: 11, .. },
                    Violation::CommandIdHandledTwice { seq: 13, .. },
                ]
            ),
            "{violations:?}"
        );
        assert!(!format!("{violations:?}").contains("SECRET"));
    }

    /// Asks, tells and replies; rejects the message `"no"`.
    struct Talk;

    impl Agent for Talk {
        const TYPE: &'static str = "t";
        type State = ();
        type Command = String;
        type Event = ();

        fn handle(_: &(), input: Input<String>, ctx: &mut Ctx) -> Decision<()> {
            match input {
                Input::Command(to) => {
                    ctx.send("t", &to, &"hi");
                    ctx.ask("t", &to, &"well?", Duration::from_secs(1));
                }
                Input::Message(m) if m.body == "no" => return Decision::Reject("no".into()),
                Input::Message(m) => {
                    if let Some(to) = &m.reply_to {
                        ctx.reply(to, &"yes");
                    }
                }
                Input::Reply(r) if r.outcome == ReplyOutcome::Rejected => {
                    return Decision::Reject("no".into());
                }
                _ => {}
            }
            Decision::Accept(vec![])
        }

        fn apply(_: &mut (), _: &()) {}
    }

    /// The records the core writes, not hand-built ones, pass the rules.
    #[test]
    fn journals_of_the_harness_are_clean() {
        let from = AgentRef {
            agent_type: "t".into(),
            id: "b".into(),
        };
        let w = |n: u32| WaitId(format!("a:w{n}"));
        let mut h = AgentHarness::<Talk>::new("a");
        for _ in 0..3 {
            h.send("b".into());
        }
        h.answer(&w(1), &"ok")
            .answer_rejected(&w(2))
            .time_out(&w(3));
        h.deliver(&from, &"x").deliver_ask(&from, &w(1), &"x");
        h.deliver_ask(&from, &w(2), &"no");
        h.send_with_id(&"b".to_owned(), "id")
            .send_with_id(&"b".to_owned(), "id");
        // A refused reply, a refused ask and a duplicate are among them.
        let rejected = h
            .journal()
            .iter()
            .filter(|e| e.kind() == Kind::InputRejected)
            .count();
        assert_eq!(rejected, 3);

        let mut b = Builder::default();
        for env in h.journal() {
            let offset = env.cause.as_ref().unwrap().offset;
            if offset == b.next_offset(0) {
                b.command(0, "a", "command", None);
            }
            b.h.journal.push(env.clone());
        }
        b.check().assert_clean();
    }
}
