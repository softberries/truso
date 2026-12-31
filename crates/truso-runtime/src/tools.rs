//! Executing tool calls by their tool's declared semantics (decisions 020,
//! 032, 034).
//!
//! A tool call runs after the commit of the record that orders it, in a task
//! of its own, and its outcome goes back to the agent as a command in the
//! partition the call's intent is journaled in: `tool_result` with the value
//! as JSON, or `tool_failed`, `tool_unknown` or `tool_rejected` with a
//! `truso-reason`, or `tool_retry`, which orders the call to run again. A
//! call the registry refuses (an unregistered tool, one not on the agent
//! type's allow-list, arguments that fail its schema) is not run: its
//! rejection is sent, as `tool_rejected` for a call ordered by a commit of
//! this process, and as `tool_unknown` with the rejection as its reason for
//! one found pending at takeover (the previous owner may have checked it
//! against another registry and run it). Every call of a tool runs under the tool's timeout; a
//! call that does not end within it, or that panics, is treated as
//! [`ToolError::Ambiguous`].
//!
//! A call ordered by a commit of this process ([`Origin::Committed`]):
//!
//! | Semantics | `Ok(v)` | `Failed(r)` | `NotExecuted(r)` | `Ambiguous(r)` or timeout |
//! |---|---|---|---|---|
//! | `Idempotent` | `tool_result` | `tool_failed` | retry, up to [`MAX_TOOL_ATTEMPTS`], then `tool_failed` | as `NotExecuted` |
//! | `AtMostOnce` | `tool_result` | `tool_failed` | retry, up to [`MAX_TOOL_ATTEMPTS`], then `tool_failed` | `tool_unknown`, no further call |
//! | `Queryable` | `tool_result` | `tool_failed` | retry inside the start window, then the status procedure | the status procedure |
//!
//! Each call of a `Queryable` tool starts only if less than [`START_WINDOW`]
//! has passed since the commit was issued (the clock is read before the
//! commit, so a slow commit eats into the window), checked immediately
//! before the call. The
//! status procedure waits the tool's timeout, so a call that may still be
//! running has ended, then asks [`Tool::status`] up to [`MAX_TOOL_ATTEMPTS`]
//! times while it answers `Unknown`: `Done` gives `tool_result` or
//! `tool_failed`, `NotDone` gives `tool_retry`, and `Unknown` to the end
//! gives `tool_unknown` (a status question that times out or panics counts
//! as `Unknown`). A task releases its claim on the call before it sends
//! `tool_retry`, so the call can start again as soon as the `ToolRetry`
//! record commits. The `tool_retry` names the retry it orders (header
//! `truso-retry`, one more than the retries of the run that sends it, or of
//! a later retry whose run was refused while this one held the call), so a
//! resent copy is journaled as a duplicate rather than run again.
//!
//! A call ordered to run again (`retries > 0`) whose tool is not
//! `Queryable` is a stray order: the tool is not called, and reason
//! `retry_not_supported` is sent, as `tool_failed` for an `Idempotent` tool
//! and as `tool_unknown` for an `AtMostOnce` one (its semantics may have
//! changed since an earlier run started, so it may have run).
//!
//! A call found pending when the partition was opened ([`Origin::Recovered`])
//! and not running in this process is never run again unless its tool is
//! `Idempotent`:
//!
//! | Semantics | Action |
//! |---|---|
//! | `Idempotent` | run as a call ordered by a commit |
//! | `AtMostOnce` | `tool_unknown` with reason `owner_changed`; the tool is not called |
//! | `Queryable` | wait until the open + [`START_WINDOW`] + the tool's timeout + [`RECOVERY_MARGIN`], then ask its status as above (`tool_retry` if not done); the tool is not called |
//!
//! A `tool_retry` orders a run as a call ordered by the commit of its
//! `ToolRetry` record, inside a fresh start window.
//!
//! With a blob store (decision 038), a result whose JSON encoding is longer
//! than the blob threshold is stored there and sent with an empty payload
//! and a `truso-blob` header naming it; a result over [`MAX_BLOB_BYTES`] is
//! sent as `tool_failed` (`result_too_large`). If storing it fails after its
//! retries, nothing is sent and the call stays pending, as after a failed
//! send. Without a blob store, a result whose JSON encoding is larger than
//! the client's record limit minus room for the envelope is sent as
//! `tool_failed`. Every reason sent is cut to [`MAX_OUTCOME_REASON`] bytes.
//! An outcome send is attempted up to [`MAX_TOOL_ATTEMPTS`] times; if every
//! attempt fails the call stays pending.
//!
//! A call dispatched with its agent's key (an encrypted type) has its
//! result (even empty) and reason sealed after the reason is cut and before
//! the result is offloaded ([`crate::crypt::seal_outcome`]). Every call of
//! an encrypted type, with a key or not, logs the kind and length of an
//! error or reason, never its text ([`Secrecy`]).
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

use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use truso_blob::MAX_BLOB_BYTES;
use truso_core::{AgentId, CallId, Codec, JsonCodec, TEXT_CODEC};
use truso_crypt::AgentKey;
use truso_effects::{
    RejectedCall, Semantics, Tool, ToolCall, ToolError, ToolStatus, truncate_reason,
};
use truso_storage::{Storage, headers};

use crate::blobs::{self, Offload};
use crate::clock::Clock;
use crate::crypt::{self, Secrecy, Shown};
use crate::dispatch::{InFlightGuard, OutcomeSink};
use crate::failpoint;
use crate::limit::{EffectLimit, Permit};

/// Attempts at one tool call, at one outcome send and at asking a
/// `Queryable` tool's status function.
pub(crate) const MAX_TOOL_ATTEMPTS: u32 = 5;
/// Pause after the first failed attempt; doubled after each further one.
pub(crate) const TOOL_RETRY_BACKOFF: Duration = Duration::from_millis(100);
/// How long after the commit that orders it a `Queryable` call may start,
/// on this process's monotonic clock (decision 034).
pub(crate) const START_WINDOW: Duration = Duration::from_secs(2);
/// Waited, after the start window and the tool's timeout, before a new owner
/// asks the status of a `Queryable` call found pending when it opened the
/// partition (decision 034).
pub(crate) const RECOVERY_MARGIN: Duration = Duration::from_secs(1);
/// The most bytes of a reason sent with an outcome; a longer one is cut
/// ([`truncate_reason`]), so an outcome is never too large for its reason.
pub(crate) const MAX_OUTCOME_REASON: usize = 2048;
/// Reason of the `tool_failed` (`Idempotent`) or `tool_unknown`
/// (`AtMostOnce`) sent for a `ToolRetry` of a tool that is not `Queryable`:
/// only `Queryable` calls are ever ordered to run again, so the order is a
/// stray, and running the call again could repeat its effect.
const RETRY_NOT_SUPPORTED: &str = "retry_not_supported";
/// Reason of the `tool_unknown` sent for an `AtMostOnce` call found pending
/// at takeover: it may have run under the previous owner.
const OWNER_CHANGED: &str = "owner_changed";
/// Room left in a record for the envelope around a tool result.
const ENVELOPE_ROOM: usize = 4 * 1024;

/// How a call came to be dispatched, with a [`Clock::monotonic`] reading.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    /// This process committed the record that orders the call (its
    /// `ToolIntent` or a `ToolRetry`); `at` is read just before the commit
    /// is issued, so it is no later than the broker's commit, which a new
    /// owner's open always follows.
    Committed {
        /// When the commit was issued.
        at: Duration,
    },
    /// The call was found pending when this process opened the partition;
    /// `opened_at` is read when the open finished.
    Recovered {
        /// When the partition's open finished.
        opened_at: Duration,
    },
}

/// What the tool call tasks of an agent type share.
pub(crate) struct ToolExecutor<S: ?Sized> {
    /// Where outcomes go.
    sink: Arc<S>,
    /// Times the start window of `Queryable` calls.
    clock: Arc<dyn Clock>,
    /// The largest result, in bytes of JSON, delivered as a result
    /// without a blob store.
    max_result: usize,
    /// Where results over the threshold go; `None` sends every result in
    /// its command.
    blobs: Option<Offload>,
    /// The node's limit on concurrent effects.
    limit: EffectLimit,
}

impl<S: ?Sized> ToolExecutor<S> {
    /// An executor sending outcomes to `sink`, and results over the
    /// threshold of `blobs`, if set, as blob references; its calls take
    /// their permits from `limit`.
    pub(crate) fn new(
        sink: Arc<S>,
        clock: Arc<dyn Clock>,
        max_result: usize,
        blobs: Option<Offload>,
        limit: EffectLimit,
    ) -> Self {
        ToolExecutor {
            sink,
            clock,
            max_result,
            blobs,
            limit,
        }
    }

    /// Takes a permit of the node's limit, waiting for it if need be.
    async fn permit(&self) -> Permit {
        self.limit.acquire_logged(self.clock.as_ref()).await
    }
}

/// The largest tool result, in bytes of its JSON encoding, delivered as a
/// result without a blob store: the storage's [`Storage::max_record_bytes`],
/// which bounds the `tool_result` command and the journal record, minus
/// [`ENVELOPE_ROOM`]. With a blob store the limit is [`MAX_BLOB_BYTES`].
pub(crate) fn max_result(storage: &dyn Storage) -> usize {
    storage.max_record_bytes().saturating_sub(ENVELOPE_ROOM)
}

/// How a call ends, before it is sent.
#[derive(Debug)]
enum Outcome {
    /// The tool's value.
    Result(serde_json::Value),
    /// Failed for good, for this reason.
    Failed(String),
    /// Whether the call took effect is unknown, for this reason.
    Unknown(String),
    /// The call did not take effect: run it again.
    Retry,
}

/// How a tool call is run: the commands partition its intent is journaled
/// in, how many times it was ordered to run again so far, how it was
/// dispatched, and how its outcome and log lines are protected.
pub(crate) struct Run<'a> {
    pub partition: i32,
    pub retries: u32,
    pub origin: Origin,
    pub secrecy: &'a Secrecy,
}

/// The kind of a tool error, which a log line of an encrypted call shows
/// in place of its text.
fn error_kind(e: &ToolError) -> &'static str {
    match e {
        ToolError::Failed(_) => "failed",
        ToolError::NotExecuted(_) => "not_executed",
        ToolError::Ambiguous(_) => "ambiguous",
    }
}

/// Runs `call` of `tool` as `run` says, then sends its outcome to commands
/// partition `run.partition`. `claim` marks the call as running in this
/// process until the outcome is sent, or until just before a `tool_retry`
/// is sent. A run that calls the tool or asks its status holds a permit of
/// the node's limit until the outcome is sent, except while it waits to ask
/// the status; one that does neither takes none. The permit for the calls of
/// an `AtMostOnce` or `Queryable` call ordered by a commit is given without
/// waiting and takes no place.
pub(crate) async fn execute<S: OutcomeSink + ?Sized>(
    exec: &ToolExecutor<S>,
    tool: &dyn Tool,
    call: &ToolCall,
    run: &Run<'_>,
    claim: InFlightGuard,
) {
    let (retries, hidden) = (run.retries, run.secrecy.hidden);
    // `_permit` is held until the outcome is sent, at the end.
    let (outcome, _permit) = match (run.origin, tool.semantics()) {
        // Found pending: it may have run under the old owner, so it is not
        // run again (decision 034).
        (Origin::Recovered { .. }, Semantics::AtMostOnce) => {
            tracing::warn!(
                "at-most-once tool call found pending at takeover; its outcome is unknown, not called"
            );
            (Outcome::Unknown(OWNER_CHANGED.to_owned()), None)
        }
        (Origin::Recovered { opened_at }, Semantics::Queryable) => {
            let (outcome, permit) = recover_queryable(exec, tool, call, opened_at, hidden).await;
            (outcome, Some(permit))
        }
        // Only a `Queryable` call is ever ordered to run again (by the
        // status procedure); a `ToolRetry` of any other is a stray order.
        // The tool's semantics may have changed since an earlier run
        // started, so an `AtMostOnce` call may have run: its outcome is
        // unknown. An `Idempotent` one can fail.
        (_, semantics) if retries > 0 && semantics != Semantics::Queryable => {
            tracing::warn!(
                retries,
                ?semantics,
                "tool call ordered to run again, which its semantics do not allow; not called"
            );
            let reason = RETRY_NOT_SUPPORTED.to_owned();
            let outcome = if semantics == Semantics::AtMostOnce {
                Outcome::Unknown(reason)
            } else {
                Outcome::Failed(reason)
            };
            (outcome, None)
        }
        (Origin::Committed { at }, Semantics::Queryable) => {
            let (outcome, permit) = run_queryable(exec, tool, call, at, hidden).await;
            (outcome, Some(permit))
        }
        (Origin::Committed { .. }, semantics @ (Semantics::Idempotent | Semantics::AtMostOnce))
        | (Origin::Recovered { .. }, semantics @ Semantics::Idempotent) => {
            // An `AtMostOnce` call is not cancelled with its partition, so one
            // that waited could start long after the new owner reported its
            // outcome unknown: it never waits, even at the full limit.
            let permit = if semantics == Semantics::AtMostOnce {
                exec.limit.take_now()
            } else {
                exec.permit().await
            };
            let outcome = run_with_retries(tool, call, semantics, hidden).await;
            (outcome, Some(permit))
        }
    };
    let mut retry = None;
    // With a blob store a result travels as a reference (decision 038), so
    // only the blob store's own limit applies.
    let limit = match exec.blobs {
        Some(_) => MAX_BLOB_BYTES,
        None => exec.max_result,
    };
    let (kind, mut payload, codec, reason) = match outcome {
        Outcome::Result(value) => match serde_json::to_vec(&value) {
            Ok(json) if json.len() <= limit => {
                (headers::KIND_TOOL_RESULT, json, JsonCodec::NAME, None)
            }
            Ok(json) => (
                headers::KIND_TOOL_FAILED,
                Vec::new(),
                TEXT_CODEC,
                Some(format!(
                    "result_too_large: {} bytes; the tool ran",
                    json.len()
                )),
            ),
            Err(e) => (
                headers::KIND_TOOL_FAILED,
                Vec::new(),
                TEXT_CODEC,
                Some(format!("result_not_encoded: {e}; the tool ran")),
            ),
        },
        Outcome::Failed(reason) => (
            headers::KIND_TOOL_FAILED,
            Vec::new(),
            TEXT_CODEC,
            Some(reason),
        ),
        Outcome::Unknown(reason) => (
            headers::KIND_TOOL_UNKNOWN,
            Vec::new(),
            TEXT_CODEC,
            Some(reason),
        ),
        Outcome::Retry => {
            // A `Committed` dispatch of a later retry refused while this
            // task held the claim (an order from the previous owner,
            // journaled while a recovery waited) spent that retry: `step`
            // takes only the one after it. Safe: the tool still runs only
            // in a `Committed` run of a journaled `ToolRetry`, inside its own
            // fresh start window, after the `NotDone` seen here past the
            // recovery deadline; the spent order was never executed by
            // anyone (its dispatch was refused). It costs one retry of the
            // budget; at the limit the order sent is the one `step` fails
            // with `retries_exhausted`.
            // Read and released under one lock: a refusal just before the
            // release is counted, a dispatch just after it runs by itself.
            // Released first: the `ToolRetry` record this send leads to
            // orders the call to start again, possibly before the send
            // returns.
            let overtaken = claim.release();
            if overtaken > retries {
                tracing::info!(
                    retries,
                    overtaken,
                    "a later retry of this call was ordered while it ran; ordering the one after it"
                );
            }
            retry = Some(retries.max(overtaken) + 1);
            (headers::KIND_TOOL_RETRY, Vec::new(), TEXT_CODEC, None)
        }
    };
    let mut reason = reason.map(|r| truncate_reason(&r, MAX_OUTCOME_REASON).into_owned());
    let Some(enc) = seal(
        run.secrecy.key.as_ref(),
        &call.agent_id,
        &call.call_id,
        &mut payload,
        &mut reason,
    ) else {
        return;
    };
    let encrypted = enc.is_some();
    let blob = match blobs::offload_outcome(
        exec.blobs.as_ref(),
        &mut payload,
        codec,
        encrypted,
        &call.call_id,
    )
    .await
    {
        Ok(blob) => blob,
        Err(error) => {
            // As a failed outcome send: the call stays pending.
            tracing::error!(
                %error,
                kind,
                "storing the tool call result in the blob store failed; the call stays pending"
            );
            return;
        }
    };
    failpoint::hit("after_tool_call_before_outcome_send");
    let record = OutcomeRecord {
        kind,
        payload: &payload,
        codec,
        reason: reason.as_deref(),
        retry,
        blob: blob.as_deref(),
        enc: enc.as_deref(),
    };
    send(
        exec.sink.as_ref(),
        &call.agent_id,
        run.partition,
        &call.call_id,
        &record,
    )
    .await;
}

/// Seals `payload` and `reason`, the outcome of call `call_id` of
/// `agent_id`, with `key` if given ([`crypt::seal_outcome`]). Returns the
/// `truso-enc` value to send (`None` without a key), or `None` after
/// logging the error if sealing failed: the outcome is not sent, and the
/// call stays pending.
fn seal(
    key: Option<&AgentKey>,
    agent_id: &AgentId,
    call_id: &CallId,
    payload: &mut Vec<u8>,
    reason: &mut Option<String>,
) -> Option<Option<String>> {
    let Some(key) = key else {
        return Some(None);
    };
    match crypt::seal_outcome(key, agent_id, call_id, payload, reason) {
        Ok(enc) => Some(Some(enc)),
        Err(error) => {
            tracing::error!(
                %error,
                "encrypting the tool call outcome failed; the call stays pending"
            );
            None
        }
    }
}

/// A tool call the registry refused: call `call_id` of `agent_id`,
/// journaled in commands partition `partition`, dispatched as `origin`,
/// and how its outcome and log lines are protected.
pub(crate) struct Rejected<'a> {
    pub agent_id: &'a AgentId,
    pub partition: i32,
    pub call_id: &'a CallId,
    pub rejected: &'a RejectedCall,
    pub origin: Origin,
    pub secrecy: &'a Secrecy,
}

/// Sends the rejection of `call`: `tool_rejected` if this process committed
/// its order, so it certainly did not run; else (found pending at takeover)
/// `tool_unknown` with the rejection as its reason, since the previous
/// owner may have checked it against another registry, allow-list or schema
/// and run it. `claim` marks the call as running in this process until
/// then.
pub(crate) async fn reject<S: OutcomeSink + ?Sized>(
    exec: &ToolExecutor<S>,
    call: &Rejected<'_>,
    claim: InFlightGuard,
) {
    let _claim = claim;
    let text = call.rejected.to_string();
    let reason = Shown {
        hidden: call.secrecy.hidden,
        kind: match call.rejected {
            RejectedCall::Unregistered(_) => "unregistered_tool",
            RejectedCall::NotAllowed(_) => "tool_not_allowed",
            RejectedCall::InvalidArguments(_) => "invalid_arguments",
        },
        text: &text,
    };
    let kind = match call.origin {
        Origin::Committed { .. } => {
            tracing::warn!(%reason, "tool call rejected; the tool is not called");
            headers::KIND_TOOL_REJECTED
        }
        Origin::Recovered { .. } => {
            tracing::warn!(
                %reason,
                "tool call found pending at takeover fails the check; it may have run under the previous owner, so its outcome is unknown; not called"
            );
            headers::KIND_TOOL_UNKNOWN
        }
    };
    let mut payload = Vec::new();
    let mut reason = Some(truncate_reason(&text, MAX_OUTCOME_REASON).into_owned());
    let Some(enc) = seal(
        call.secrecy.key.as_ref(),
        call.agent_id,
        call.call_id,
        &mut payload,
        &mut reason,
    ) else {
        return;
    };
    let record = OutcomeRecord {
        kind,
        payload: &payload,
        codec: TEXT_CODEC,
        reason: reason.as_deref(),
        retry: None,
        blob: None,
        enc: enc.as_deref(),
    };
    let sink = exec.sink.as_ref();
    send(sink, call.agent_id, call.partition, call.call_id, &record).await;
}

/// Runs a call of an `Idempotent` or `AtMostOnce` tool: a failure that
/// certainly did not take effect is retried with backoff, up to
/// [`MAX_TOOL_ATTEMPTS`] calls in all, then fails. An ambiguous failure or a
/// timeout is retried the same way for an `Idempotent` tool and is final
/// for any other. With `hidden` (an encrypted call) a retry's log line shows
/// the error's kind and length, not its text.
async fn run_with_retries(
    tool: &dyn Tool,
    call: &ToolCall,
    semantics: Semantics,
    hidden: bool,
) -> Outcome {
    let mut pause = TOOL_RETRY_BACKOFF;
    let mut attempt = 1;
    loop {
        failpoint::hit("before_tool_call");
        let error = match call_once(tool, call).await {
            Ok(value) => return Outcome::Result(value),
            Err(e @ ToolError::Failed(_)) => return Outcome::Failed(e.to_string()),
            Err(e @ ToolError::Ambiguous(_)) if semantics != Semantics::Idempotent => {
                return Outcome::Unknown(e.to_string());
            }
            Err(e) => e,
        };
        let text = error.to_string();
        if attempt >= MAX_TOOL_ATTEMPTS {
            return Outcome::Failed(text);
        }
        let error = Shown {
            hidden,
            kind: error_kind(&error),
            text: &text,
        };
        tracing::warn!(attempt, %error, "tool call did not take effect; retrying");
        tokio::time::sleep(pause).await;
        pause *= 2;
        attempt += 1;
    }
}

/// Runs a call of a `Queryable` tool ordered by a commit at `at`: a failure
/// that certainly did not take effect is retried with backoff while inside
/// the start window, up to [`MAX_TOOL_ATTEMPTS`] calls in all. An ambiguous
/// failure, a timeout, a closed window or the last attempt leads to the
/// status procedure. With `hidden` (an encrypted call) log lines show the
/// kind and length of an error or reason, not its text.
///
/// The permit for the calls is taken once, before the first, without
/// waiting and without a place, even at the full limit: a wait could outlast
/// the start window, and each window missed spends one of the call's retries.
/// Only the status question waits for a place. Returns the permit held at the end, to be kept
/// until the outcome is sent.
async fn run_queryable<S: ?Sized>(
    exec: &ToolExecutor<S>,
    tool: &dyn Tool,
    call: &ToolCall,
    at: Duration,
    hidden: bool,
) -> (Outcome, Permit) {
    let permit = exec.limit.take_now();
    let mut pause = TOOL_RETRY_BACKOFF;
    for attempt in 1..=MAX_TOOL_ATTEMPTS {
        failpoint::hit("before_tool_call");
        // The last thing before the call: nothing may wait in between.
        let since_commit = exec.clock.monotonic().saturating_sub(at);
        if since_commit >= START_WINDOW {
            tracing::info!(
                since_commit_ms = since_commit.as_millis(),
                "start window closed; the call is not started"
            );
            break;
        }
        match call_once(tool, call).await {
            Ok(value) => return (Outcome::Result(value), permit),
            Err(e @ ToolError::Failed(_)) => return (Outcome::Failed(e.to_string()), permit),
            Err(error @ ToolError::Ambiguous(_)) => {
                let text = error.to_string();
                let error = Shown {
                    hidden,
                    kind: error_kind(&error),
                    text: &text,
                };
                tracing::warn!(%error, "tool call outcome unknown; asking its status");
                break;
            }
            Err(error @ ToolError::NotExecuted(_)) => {
                let text = error.to_string();
                let error = Shown {
                    hidden,
                    kind: error_kind(&error),
                    text: &text,
                };
                tracing::warn!(attempt, %error, "tool call did not take effect");
                if attempt < MAX_TOOL_ATTEMPTS {
                    tokio::time::sleep(pause).await;
                    pause *= 2;
                }
            }
        }
    }
    // Not held while the status procedure only waits.
    drop(permit);
    status_procedure(exec, tool, call, hidden).await
}

/// Resolves a call of a `Queryable` tool found pending by the open that
/// finished at `opened_at`, without calling the tool: waits until
/// `opened_at` + [`START_WINDOW`] + the tool's timeout + [`RECOVERY_MARGIN`]
/// on the monotonic clock, when any call the previous owner may have started
/// has ended, then asks its status, with a permit taken after the wait and
/// returned with the outcome.
async fn recover_queryable<S: ?Sized>(
    exec: &ToolExecutor<S>,
    tool: &dyn Tool,
    call: &ToolCall,
    opened_at: Duration,
    hidden: bool,
) -> (Outcome, Permit) {
    let deadline = opened_at
        .saturating_add(START_WINDOW)
        .saturating_add(tool.timeout())
        .saturating_add(RECOVERY_MARGIN);
    let wait = deadline.saturating_sub(exec.clock.monotonic());
    tracing::info!(
        wait_ms = wait.as_millis(),
        "queryable tool call found pending at takeover; asking its status after the wait"
    );
    tokio::time::sleep(wait).await;
    let permit = exec.permit().await;
    (ask_status(tool, call, hidden).await, permit)
}

/// Calls the tool once, under its timeout. A timeout (the call's future is
/// dropped) or a panic is an ambiguous failure.
async fn call_once(tool: &dyn Tool, call: &ToolCall) -> Result<serde_json::Value, ToolError> {
    let limit = tool.timeout();
    match tokio::time::timeout(limit, unless_panicked(|| tool.call(call))).await {
        Ok(Some(result)) => result,
        Ok(None) => Err(ToolError::Ambiguous("tool panicked".to_owned())),
        Err(_) => Err(ToolError::Ambiguous(format!("timed out after {limit:?}"))),
    }
}

/// Makes a future with `make` and runs it; `None` if making or polling it
/// panicked.
async fn unless_panicked<F: Future>(make: impl FnOnce() -> F) -> Option<F::Output> {
    let future = panic::catch_unwind(AssertUnwindSafe(make)).ok()?;
    AssertUnwindSafe(future).catch_unwind().await.ok()
}

/// Waits the tool's timeout, so that any call of it that may still be
/// running has ended, then asks whether the call took effect, with a permit
/// taken after the wait and returned with the outcome.
async fn status_procedure<S: ?Sized>(
    exec: &ToolExecutor<S>,
    tool: &dyn Tool,
    call: &ToolCall,
    hidden: bool,
) -> (Outcome, Permit) {
    tokio::time::sleep(tool.timeout()).await;
    let permit = exec.permit().await;
    (ask_status(tool, call, hidden).await, permit)
}

/// Asks [`Tool::status`], under the tool's timeout, up to
/// [`MAX_TOOL_ATTEMPTS`] times with backoff while it answers `Unknown` (a
/// timeout or a panic counts as `Unknown`). With `hidden` (an encrypted
/// call) a log line shows the reason's length, not its text.
async fn ask_status(tool: &dyn Tool, call: &ToolCall, hidden: bool) -> Outcome {
    let limit = tool.timeout();
    let mut pause = TOOL_RETRY_BACKOFF;
    let mut attempt = 1;
    loop {
        let status = match tokio::time::timeout(limit, unless_panicked(|| tool.status(call))).await
        {
            Ok(Some(status)) => status,
            Ok(None) => ToolStatus::Unknown("status panicked".to_owned()),
            Err(_) => ToolStatus::Unknown(format!("status timed out after {limit:?}")),
        };
        match status {
            ToolStatus::Done(Ok(value)) => return Outcome::Result(value),
            ToolStatus::Done(Err(reason)) => return Outcome::Failed(reason),
            ToolStatus::NotDone => return Outcome::Retry,
            ToolStatus::Unknown(reason) if attempt >= MAX_TOOL_ATTEMPTS => {
                return Outcome::Unknown(reason);
            }
            ToolStatus::Unknown(reason) => {
                let shown = Shown {
                    hidden,
                    kind: "unknown",
                    text: &reason,
                };
                tracing::warn!(attempt, reason = %shown, "tool call status unknown; asking again");
                tokio::time::sleep(pause).await;
                pause *= 2;
                attempt += 1;
            }
        }
    }
}

/// An outcome as sent: its kind, payload, payload codec, reason (already
/// cut to [`MAX_OUTCOME_REASON`] bytes, then sealed with a key), for a
/// `tool_retry` the retry it orders, for a result in the blob store the
/// [`headers::BLOB`] value naming it, and for a sealed payload the
/// [`headers::ENC`] value.
struct OutcomeRecord<'a> {
    kind: &'static str,
    payload: &'a [u8],
    codec: &'static str,
    reason: Option<&'a str>,
    retry: Option<u32>,
    blob: Option<&'a str>,
    enc: Option<&'a str>,
}

/// Sends `record`, the outcome of call `call_id` of `agent_id`, to commands
/// partition `partition` of `sink`, attempting up to [`MAX_TOOL_ATTEMPTS`]
/// times with backoff. If every attempt fails, the call stays pending.
async fn send(
    sink: &(impl OutcomeSink + ?Sized),
    agent_id: &AgentId,
    partition: i32,
    call_id: &CallId,
    record: &OutcomeRecord<'_>,
) {
    let mut record_headers = vec![
        (headers::KIND, record.kind),
        (headers::CALL_ID, call_id.as_str()),
        (headers::CODEC, record.codec),
    ];
    if let Some(reason) = record.reason {
        record_headers.push((headers::REASON, reason));
    }
    let retry = record.retry.map(|n| n.to_string());
    if let Some(retry) = &retry {
        record_headers.push((headers::RETRY, retry));
    }
    if let Some(blob) = record.blob {
        record_headers.push((headers::BLOB, blob));
    }
    if let Some(enc) = record.enc {
        record_headers.push((headers::ENC, enc));
    }
    let kind = record.kind;
    let mut pause = TOOL_RETRY_BACKOFF;
    for attempt in 1..=MAX_TOOL_ATTEMPTS {
        let sent = sink
            .send(
                partition,
                agent_id.as_str(),
                record.payload,
                &record_headers,
            )
            .await;
        match sent {
            Ok(()) => return,
            Err(error) if attempt < MAX_TOOL_ATTEMPTS => {
                tracing::warn!(attempt, %error, kind, "sending the tool call outcome failed; retrying");
                tokio::time::sleep(pause).await;
                pause *= 2;
            }
            Err(error) => tracing::error!(
                %call_id,
                kind,
                %error,
                "sending the tool call outcome failed {MAX_TOOL_ATTEMPTS} times; the call stays pending"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU32, Ordering};

    use serde_json::{Value, json};
    use tokio::sync::{Notify, Semaphore, mpsc};
    use truso_core::{EffectRequest, ToolRequest};
    use truso_effects::{AllowList, Semantics, ToolError, ToolRegistry, ToolStatus};
    use truso_kafka::{KafkaConfig, KafkaStorage};
    use truso_storage::{StorageError, headers};

    use super::*;
    use crate::clock::TokioClock;
    use crate::dispatch::{Dispatcher, ToolSetup};
    use crate::test_support::{BOOM, no_regen, silence_boom};
    use truso_crypt::{Aad, EncHeader, open, open_text};

    /// The partition every test call is journaled in.
    const P: i32 = 3;
    /// The agent making every test call.
    const AGENT: &str = "a";
    /// The id of the first test call.
    const CALL: &str = "a:2";
    /// Upper bound on any wait in these tests, in paused time.
    const WAIT: Duration = Duration::from_secs(3_600);

    /// What one scripted call does.
    enum Act {
        /// Returns at once.
        Return(Result<Value, ToolError>),
        /// Takes this long, then returns.
        Slow(Duration, Result<Value, ToolError>),
        /// Waits for a permit of the semaphore, then returns.
        Wait(Arc<Semaphore>, Result<Value, ToolError>),
        /// Never returns.
        Hang,
        /// Panics with [`BOOM`] when polled.
        Panic,
        /// Panics with [`BOOM`] when the call is made, before any future.
        PanicNow,
    }

    /// Counts one running call until dropped.
    struct Running(Arc<AtomicU32>);

    impl Drop for Running {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// A tool doing what its script says; each call takes the next act
    /// (returning `"default"` once the script is empty) and each status
    /// question the next status (`Unknown` once empty).
    struct Scripted {
        name: &'static str,
        semantics: Semantics,
        schema: Value,
        timeout: Duration,
        acts: Mutex<VecDeque<Act>>,
        statuses: Mutex<VecDeque<ToolStatus>>,
        /// Every call made, in order.
        calls: Mutex<Vec<ToolCall>>,
        /// Every status question, with the tokio time it was asked at.
        asked: Mutex<Vec<(ToolCall, tokio::time::Instant)>>,
        /// Calls running now.
        running: Arc<AtomicU32>,
        /// Notified at each call.
        called: Notify,
        /// How many of the next status questions panic.
        status_panics: Mutex<u32>,
    }

    impl Scripted {
        fn new(name: &'static str, semantics: Semantics) -> Self {
            Scripted {
                name,
                semantics,
                schema: json!({}),
                timeout: Duration::from_secs(30),
                acts: Mutex::default(),
                statuses: Mutex::default(),
                calls: Mutex::default(),
                asked: Mutex::default(),
                running: Arc::default(),
                called: Notify::new(),
                status_panics: Mutex::new(0),
            }
        }

        fn status_panics(self, n: u32) -> Self {
            *self.status_panics.lock().unwrap() = n;
            self
        }

        fn acts(self, acts: impl IntoIterator<Item = Act>) -> Self {
            self.acts.lock().unwrap().extend(acts);
            self
        }

        fn statuses(self, statuses: impl IntoIterator<Item = ToolStatus>) -> Self {
            self.statuses.lock().unwrap().extend(statuses);
            self
        }

        fn schema(mut self, schema: Value) -> Self {
            self.schema = schema;
            self
        }

        fn timeout(mut self, timeout: Duration) -> Self {
            self.timeout = timeout;
            self
        }

        fn calls(&self) -> Vec<ToolCall> {
            self.calls.lock().unwrap().clone()
        }

        fn call_count(&self) -> usize {
            self.calls.lock().unwrap().len()
        }

        fn asked(&self) -> Vec<(ToolCall, tokio::time::Instant)> {
            self.asked.lock().unwrap().clone()
        }

        fn running(&self) -> u32 {
            self.running.load(Ordering::SeqCst)
        }
    }

    impl Tool for Scripted {
        fn name(&self) -> &str {
            self.name
        }

        fn semantics(&self) -> Semantics {
            self.semantics
        }

        fn schema(&self) -> Value {
            self.schema.clone()
        }

        fn timeout(&self) -> Duration {
            self.timeout
        }

        fn call<'a>(
            &'a self,
            call: &'a ToolCall,
        ) -> Pin<Box<dyn Future<Output = Result<Value, ToolError>> + Send + 'a>> {
            self.calls.lock().unwrap().push(call.clone());
            self.called.notify_one();
            let act = self.acts.lock().unwrap().pop_front();
            if matches!(act, Some(Act::PanicNow)) {
                panic!("{BOOM}");
            }
            self.running.fetch_add(1, Ordering::SeqCst);
            let running = Running(Arc::clone(&self.running));
            Box::pin(async move {
                let _running = running;
                match act {
                    None => Ok(json!("default")),
                    Some(Act::Return(r)) => r,
                    Some(Act::Slow(d, r)) => {
                        tokio::time::sleep(d).await;
                        r
                    }
                    Some(Act::Wait(gate, r)) => {
                        let _permit = gate.acquire().await.unwrap();
                        r
                    }
                    Some(Act::Hang) => std::future::pending().await,
                    Some(Act::Panic | Act::PanicNow) => panic!("{BOOM}"),
                }
            })
        }

        fn status<'a>(
            &'a self,
            call: &'a ToolCall,
        ) -> Pin<Box<dyn Future<Output = ToolStatus> + Send + 'a>> {
            self.asked
                .lock()
                .unwrap()
                .push((call.clone(), tokio::time::Instant::now()));
            let panics = {
                let mut left = self.status_panics.lock().unwrap();
                let panics = *left > 0;
                *left = left.saturating_sub(1);
                panics
            };
            let status = if panics {
                None
            } else {
                self.statuses.lock().unwrap().pop_front()
            };
            Box::pin(async move {
                if panics {
                    panic!("{BOOM}");
                }
                status.unwrap_or(ToolStatus::Unknown("no answer".into()))
            })
        }
    }

    /// One record handed to a [`Sink`]: its kind header, whether the send
    /// succeeded, and the record.
    #[derive(Clone, Debug)]
    struct Attempt {
        ok: bool,
        partition: i32,
        key: String,
        payload: Vec<u8>,
        headers: BTreeMap<String, String>,
    }

    impl Attempt {
        fn kind(&self) -> &str {
            self.header(headers::KIND).unwrap()
        }

        fn header(&self, name: &str) -> Option<&str> {
            self.headers.get(name).map(String::as_str)
        }

        fn reason(&self) -> &str {
            self.header(headers::REASON).unwrap()
        }

        fn value(&self) -> Value {
            serde_json::from_slice(&self.payload).unwrap()
        }
    }

    /// A sink reporting every send attempt on a channel. It fails the first
    /// `fail_first` sends; if `hold` is set, a send of its kind notifies its
    /// first `Notify`, then waits for its second before returning.
    struct Sink {
        attempts: mpsc::UnboundedSender<Attempt>,
        fail_first: Mutex<u32>,
        hold: Option<(&'static str, Arc<Notify>, Arc<Notify>)>,
    }

    impl OutcomeSink for Sink {
        async fn send(
            &self,
            partition: i32,
            agent_id: &str,
            payload: &[u8],
            headers: &[(&str, &str)],
        ) -> Result<(), StorageError> {
            let headers: BTreeMap<String, String> = headers
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            if let Some((kind, reached, proceed)) = &self.hold
                && headers.get(headers::KIND).map(String::as_str) == Some(*kind)
            {
                reached.notify_one();
                proceed.notified().await;
            }
            let ok = {
                let mut fail = self.fail_first.lock().unwrap();
                let ok = *fail == 0;
                *fail = fail.saturating_sub(1);
                ok
            };
            let _ = self.attempts.send(Attempt {
                ok,
                partition,
                key: agent_id.to_owned(),
                payload: payload.to_vec(),
                headers,
            });
            if ok {
                Ok(())
            } else {
                Err(StorageError::Fatal("broker down".into()))
            }
        }
    }

    /// A dispatcher over `tools`, on a clock following tokio's paused time,
    /// and the receiving end of its sink.
    struct Fixture {
        d: Dispatcher<Sink>,
        attempts: mpsc::UnboundedReceiver<Attempt>,
        clock: Arc<TokioClock>,
        /// The key every call is dispatched with; `None` unless a test sets it.
        key: Option<AgentKey>,
    }

    /// Settings of a [`Fixture`].
    struct Options {
        allowed: AllowList,
        fail_first: u32,
        hold: Option<(&'static str, Arc<Notify>, Arc<Notify>)>,
        max_result: usize,
        blobs: Option<Offload>,
        limit: EffectLimit,
    }

    impl Default for Options {
        fn default() -> Self {
            Options {
                allowed: AllowList::All,
                fail_first: 0,
                hold: None,
                max_result: 1_000_000,
                blobs: None,
                limit: EffectLimit::new(None),
            }
        }
    }

    fn fixture(tools: &[&Arc<Scripted>]) -> Fixture {
        fixture_with(tools, Options::default())
    }

    fn fixture_with(tools: &[&Arc<Scripted>], opts: Options) -> Fixture {
        let mut registry = ToolRegistry::default();
        for tool in tools {
            registry
                .register(Arc::clone(tool) as Arc<dyn Tool>)
                .unwrap();
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let sink = Sink {
            attempts: tx,
            fail_first: Mutex::new(opts.fail_first),
            hold: opts.hold,
        };
        let clock = Arc::new(TokioClock::new());
        let setup = ToolSetup {
            registry,
            allowed: opts.allowed,
            clock: Arc::clone(&clock) as Arc<dyn Clock>,
            max_result: opts.max_result,
            blobs: opts.blobs,
            limit: opts.limit,
        };
        Fixture {
            d: Dispatcher::with_sink("node-1", "t", None, Arc::new(sink), setup, no_regen()),
            attempts: rx,
            clock,
            key: None,
        }
    }

    impl Fixture {
        /// The origin of a call whose intent commits now.
        fn now(&self) -> Origin {
            Origin::Committed {
                at: self.clock.monotonic(),
            }
        }

        /// The origin of a call found pending by an open that finishes now.
        fn recovered(&self) -> Origin {
            Origin::Recovered {
                opened_at: self.clock.monotonic(),
            }
        }

        /// Dispatches call `call_id` of `tool` with `args`, from its intent.
        fn call(&mut self, call_id: &str, tool: &str, args: Value, origin: Origin) {
            self.call_retried(call_id, tool, args, 0, origin);
        }

        /// Dispatches call `call_id` of `tool` with `args`, ordered to run
        /// again `retries` times so far.
        fn call_retried(
            &mut self,
            call_id: &str,
            tool: &str,
            args: Value,
            retries: u32,
            origin: Origin,
        ) {
            let effect = EffectRequest::Tool {
                call_id: CallId::from(call_id),
                request: ToolRequest {
                    tool: tool.to_owned(),
                    args,
                },
                retries,
            };
            let secrecy = Secrecy {
                key: self.key.clone(),
                hidden: self.key.is_some(),
            };
            self.d
                .dispatch(&AgentId::from(AGENT), P, effect, origin, secrecy);
        }

        /// Dispatches call [`CALL`] of `tool`, committed now.
        fn call_now(&mut self, tool: &str) {
            let origin = self.now();
            self.call(CALL, tool, json!({"n": 1}), origin);
        }

        /// The next send attempt.
        async fn next(&mut self) -> Attempt {
            tokio::time::timeout(WAIT, self.attempts.recv())
                .await
                .expect("no outcome was sent")
                .unwrap()
        }

        /// Asserts that nothing is sent within [`WAIT`].
        async fn assert_silent(&mut self) {
            self.assert_silent_for(WAIT).await;
        }

        /// Asserts that nothing is sent within `d`.
        async fn assert_silent_for(&mut self, d: Duration) {
            let next = tokio::time::timeout(d, self.attempts.recv()).await;
            assert!(next.is_err(), "unexpected send: {next:?}");
        }
    }

    /// Waits until `tool` has been called `n` times.
    async fn called(tool: &Scripted, n: usize) {
        tokio::time::timeout(WAIT, async {
            while tool.call_count() < n {
                tool.called.notified().await;
            }
        })
        .await
        .expect("the tool was not called");
    }

    fn not_executed() -> Act {
        Act::Return(Err(ToolError::NotExecuted("refused".into())))
    }

    fn ambiguous() -> Act {
        Act::Return(Err(ToolError::Ambiguous("reset".into())))
    }

    fn ok(v: Value) -> Act {
        Act::Return(Ok(v))
    }

    fn failed() -> Act {
        Act::Return(Err(ToolError::Failed("no funds".into())))
    }

    const ALL: [Semantics; 3] = [
        Semantics::Idempotent,
        Semantics::AtMostOnce,
        Semantics::Queryable,
    ];

    /// Asserts `a` is a successful send of `kind` for [`CALL`] to [`P`].
    fn assert_sent(a: &Attempt, kind: &str) {
        assert!(a.ok);
        assert_eq!((a.partition, a.key.as_str()), (P, AGENT));
        assert_eq!(a.kind(), kind, "{a:?}");
        assert_eq!(a.header(headers::CALL_ID), Some(CALL));
    }

    // ---- Every semantics -------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn ok_sends_tool_result_with_the_value() {
        for semantics in ALL {
            // Arguments need not be an object.
            let tool = Arc::new(Scripted::new("t", semantics).acts([ok(json!({"id": 7}))]));
            let mut f = fixture(&[&tool]);
            let origin = f.now();
            f.call(CALL, "t", json!([1, 2]), origin);
            let a = f.next().await;
            assert_sent(&a, headers::KIND_TOOL_RESULT);
            assert_eq!(a.header(headers::CODEC), Some("json"));
            assert_eq!(a.header(headers::REASON), None);
            assert_eq!(a.value(), json!({"id": 7}));
            let calls = tool.calls();
            assert_eq!(calls.len(), 1, "{semantics:?}");
            assert_eq!(calls[0].args, json!([1, 2]));
            assert_eq!(calls[0].agent_id, AgentId::from(AGENT));
            f.assert_silent().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn failed_sends_tool_failed_without_a_retry() {
        for semantics in ALL {
            let tool = Arc::new(Scripted::new("t", semantics).acts([failed()]));
            let mut f = fixture(&[&tool]);
            f.call_now("t");
            let a = f.next().await;
            assert_sent(&a, headers::KIND_TOOL_FAILED);
            assert_eq!(a.reason(), "tool failed: no funds");
            assert!(a.payload.is_empty());
            assert_eq!(tool.call_count(), 1, "{semantics:?}");
            assert!(tool.asked().is_empty());
            f.assert_silent().await;
        }
    }

    // ---- Idempotent ------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn idempotent_not_executed_is_retried_then_failed() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Idempotent)
                .acts((0..MAX_TOOL_ATTEMPTS).map(|_| not_executed())),
        );
        let mut f = fixture(&[&tool]);
        let started = tokio::time::Instant::now();
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_eq!(a.reason(), "tool call not executed: refused");
        assert_eq!(tool.call_count(), MAX_TOOL_ATTEMPTS as usize);
        // 100 + 200 + 400 + 800 ms between the five attempts.
        assert_eq!(started.elapsed(), Duration::from_millis(1_500));
        f.assert_silent().await;
    }

    #[tokio::test(start_paused = true)]
    async fn idempotent_ambiguous_and_timeout_are_retried() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Idempotent)
                .timeout(Duration::from_secs(1))
                .acts([ambiguous(), Act::Hang, ok(json!(1))]),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!(1));
        assert_eq!(tool.call_count(), 3);
        assert_eq!(tool.running(), 0, "the timed-out call was not dropped");
    }

    #[tokio::test(start_paused = true)]
    async fn idempotent_ambiguous_on_every_attempt_is_failed() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Idempotent)
                .acts((0..MAX_TOOL_ATTEMPTS).map(|_| ambiguous())),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_eq!(a.reason(), "tool call outcome unknown: reset");
        assert_eq!(tool.call_count(), MAX_TOOL_ATTEMPTS as usize);
    }

    #[tokio::test(start_paused = true)]
    async fn idempotent_retries_carry_the_same_key() {
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent).acts([
            not_executed(),
            ambiguous(),
            ok(json!("done")),
        ]));
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        let calls = tool.calls();
        assert_eq!(calls.len(), 3);
        for call in &calls {
            assert_eq!(call.idempotency_key(), CALL);
            assert_eq!(call, &calls[0]);
        }
    }

    // ---- AtMostOnce ------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn at_most_once_not_executed_is_retried() {
        let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce).acts([
            not_executed(),
            not_executed(),
            ok(json!(3)),
        ]));
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        assert_eq!(tool.call_count(), 3);

        let tool = Arc::new(
            Scripted::new("t", Semantics::AtMostOnce)
                .acts((0..MAX_TOOL_ATTEMPTS).map(|_| not_executed())),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_eq!(a.reason(), "tool call not executed: refused");
        assert_eq!(tool.call_count(), MAX_TOOL_ATTEMPTS as usize);
    }

    #[tokio::test(start_paused = true)]
    async fn at_most_once_ambiguous_gives_unknown_and_one_call() {
        let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce).acts([ambiguous()]));
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_UNKNOWN);
        assert_eq!(a.reason(), "tool call outcome unknown: reset");
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn at_most_once_timeout_gives_unknown_and_one_call() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::AtMostOnce)
                .timeout(Duration::from_secs(5))
                .acts([Act::Hang]),
        );
        let mut f = fixture(&[&tool]);
        let started = tokio::time::Instant::now();
        f.call_now("t");
        let a = f.next().await;
        assert_eq!(started.elapsed(), Duration::from_secs(5));
        assert_sent(&a, headers::KIND_TOOL_UNKNOWN);
        assert_eq!(a.reason(), "tool call outcome unknown: timed out after 5s");
        assert_eq!(tool.running(), 0, "the timed-out call was not dropped");
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn at_most_once_is_not_called_again_when_the_outcome_send_fails() {
        let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce).acts([ok(json!(4))]));
        let opts = Options {
            fail_first: u32::MAX,
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        for _ in 0..MAX_TOOL_ATTEMPTS {
            let a = f.next().await;
            assert!(!a.ok);
            assert_eq!(a.kind(), headers::KIND_TOOL_RESULT);
        }
        // Given up: no further send, no further call; the call stays pending.
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
    }

    // ---- Queryable -------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn queryable_not_executed_is_retried_inside_the_window_then_asked() {
        // Each call takes 500 ms: calls start at 0, 0.6 and 1.3 s; the fourth
        // would start at 2.2 s, outside the window.
        let slow = || {
            Act::Slow(
                Duration::from_millis(500),
                Err(ToolError::NotExecuted("busy".into())),
            )
        };
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .timeout(Duration::from_secs(1))
                .acts([slow(), slow(), slow(), slow()])
                .statuses([ToolStatus::Done(Ok(json!("found")))]),
        );
        let mut f = fixture(&[&tool]);
        let started = tokio::time::Instant::now();
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("found"));
        assert_eq!(tool.call_count(), 3);
        let asked = tool.asked();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].0.idempotency_key(), CALL);
        // Window closed at 2.2 s, then the tool's timeout.
        assert_eq!(
            asked[0].1 - started,
            Duration::from_millis(2_200) + Duration::from_secs(1)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn queryable_ambiguous_or_timeout_goes_to_the_status_procedure() {
        let timeout = Duration::from_secs(3);
        // The act, and how long the call takes.
        for (act, took) in [(ambiguous(), Duration::ZERO), (Act::Hang, timeout)] {
            let tool = Arc::new(
                Scripted::new("t", Semantics::Queryable)
                    .timeout(timeout)
                    .acts([act])
                    .statuses([ToolStatus::Done(Ok(json!("found")))]),
            );
            let mut f = fixture(&[&tool]);
            let started = tokio::time::Instant::now();
            f.call_now("t");
            let a = f.next().await;
            assert_sent(&a, headers::KIND_TOOL_RESULT);
            assert_eq!(a.value(), json!("found"));
            assert_eq!(tool.call_count(), 1);
            assert_eq!(tool.running(), 0);
            let asked = tool.asked();
            assert_eq!(asked.len(), 1);
            // Asked one timeout after the call ended.
            assert_eq!(asked[0].1 - started, took + timeout);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queryable_status_outcomes() {
        let unknowns = || (0..MAX_TOOL_ATTEMPTS).map(|i| ToolStatus::Unknown(format!("u{i}")));
        let cases: Vec<(Vec<ToolStatus>, &str, Option<&str>, usize)> = vec![
            (
                vec![ToolStatus::Done(Err("declined".into()))],
                headers::KIND_TOOL_FAILED,
                Some("declined"),
                1,
            ),
            (
                vec![
                    ToolStatus::Unknown("u".into()),
                    ToolStatus::Done(Ok(json!(5))),
                ],
                headers::KIND_TOOL_RESULT,
                None,
                2,
            ),
            (
                unknowns().collect(),
                headers::KIND_TOOL_UNKNOWN,
                Some("u4"),
                MAX_TOOL_ATTEMPTS as usize,
            ),
        ];
        for (statuses, kind, reason, asked) in cases {
            let tool = Arc::new(
                Scripted::new("t", Semantics::Queryable)
                    .acts([ambiguous()])
                    .statuses(statuses),
            );
            let mut f = fixture(&[&tool]);
            f.call_now("t");
            let a = f.next().await;
            assert_sent(&a, kind);
            assert_eq!(a.header(headers::REASON), reason);
            assert_eq!(tool.asked().len(), asked, "{kind}");
            assert_eq!(tool.call_count(), 1);
            f.assert_silent().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queryable_call_past_the_start_window_is_not_started() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .timeout(Duration::from_secs(2))
                .statuses([ToolStatus::Done(Ok(json!("earlier")))]),
        );
        let mut f = fixture(&[&tool]);
        let origin = f.now();
        tokio::time::advance(START_WINDOW).await;
        let started = tokio::time::Instant::now();
        f.call(CALL, "t", json!({}), origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("earlier"));
        assert_eq!(tool.call_count(), 0, "a call started outside its window");
        let asked = tool.asked();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].1 - started, Duration::from_secs(2));

        // Just inside the window: started.
        let tool = Arc::new(Scripted::new("t", Semantics::Queryable));
        let mut f = fixture(&[&tool]);
        let origin = f.now();
        tokio::time::advance(START_WINDOW - Duration::from_millis(1)).await;
        f.call(CALL, "t", json!({}), origin);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn queryable_not_done_sends_tool_retry() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .acts([ambiguous()])
                .statuses([ToolStatus::NotDone]),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RETRY);
        assert!(a.payload.is_empty());
        assert_eq!(a.header(headers::REASON), None);
        assert_eq!(a.header(headers::RETRY), Some("1"));
        assert_eq!(tool.call_count(), 1);
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1, "the tool was called again by itself");

        // A run ordered by retry 2 asks for retry 3.
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .acts([ambiguous()])
                .statuses([ToolStatus::NotDone]),
        );
        let mut f = fixture(&[&tool]);
        let origin = f.now();
        f.call_retried(CALL, "t", json!({}), 2, origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RETRY);
        assert_eq!(a.header(headers::RETRY), Some("3"));
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_resent_tool_retry_carries_the_same_ordinal() {
        // The first send fails as far as the executor knows, although the
        // record may have been written: the resend must be recognisable as
        // the same order.
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .acts([ambiguous()])
                .statuses([ToolStatus::NotDone]),
        );
        let opts = Options {
            fail_first: 1,
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        let (first, second) = (f.next().await, f.next().await);
        assert!(!first.ok);
        assert_sent(&second, headers::KIND_TOOL_RETRY);
        assert_eq!(first.kind(), headers::KIND_TOOL_RETRY);
        assert_eq!(first.header(headers::RETRY), Some("1"));
        assert_eq!(first.headers, second.headers);
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_of_a_non_queryable_tool_is_refused_and_never_called() {
        // An `AtMostOnce` call ordered to run again may have run already
        // (its tool was `Queryable` when an earlier run started), so its
        // outcome is unknown; an `Idempotent` one can safely fail.
        for (semantics, kind) in [
            (Semantics::Idempotent, headers::KIND_TOOL_FAILED),
            (Semantics::AtMostOnce, headers::KIND_TOOL_UNKNOWN),
        ] {
            let tool = Arc::new(Scripted::new("t", semantics));
            let mut f = fixture(&[&tool]);
            let origin = f.now();
            f.call_retried(CALL, "t", json!({}), 1, origin);
            let a = f.next().await;
            assert_sent(&a, kind);
            assert_eq!(a.reason(), "retry_not_supported");
            f.assert_silent().await;
            assert_eq!(tool.call_count(), 0, "{semantics:?}");
        }
        // Found pending at takeover, an `Idempotent` call is run as one
        // ordered by a commit: refused too.
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent));
        let mut f = fixture(&[&tool]);
        let origin = f.recovered();
        f.call_retried(CALL, "t", json!({}), 1, origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_eq!(a.reason(), "retry_not_supported");
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 0);
        // A `Queryable` call ordered to run again is run.
        let tool = Arc::new(Scripted::new("t", Semantics::Queryable));
        let mut f = fixture(&[&tool]);
        let origin = f.now();
        f.call_retried(CALL, "t", json!({}), 1, origin);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn oversized_tool_reason_is_truncated_and_the_outcome_is_sent() {
        let reason = "é".repeat(512 * 1024);
        let tool = Arc::new(
            Scripted::new("t", Semantics::AtMostOnce)
                .acts([Act::Return(Err(ToolError::Failed(reason)))]),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert!(
            a.reason().len() <= MAX_OUTCOME_REASON,
            "{}",
            a.reason().len()
        );
        assert!(a.reason().starts_with("tool failed: éé"));
        assert!(a.reason().ends_with('…'));
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn panicking_at_most_once_tool_gives_unknown_and_one_call() {
        let _quiet = silence_boom();
        for act in [Act::Panic, Act::PanicNow] {
            let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce).acts([act]));
            let mut f = fixture(&[&tool]);
            f.call_now("t");
            let a = f.next().await;
            assert_sent(&a, headers::KIND_TOOL_UNKNOWN);
            assert_eq!(a.reason(), "tool call outcome unknown: tool panicked");
            f.assert_silent().await;
            assert_eq!(tool.call_count(), 1);
            assert_eq!(tool.running(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn panicking_idempotent_tool_is_retried() {
        let _quiet = silence_boom();
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent).acts([
            Act::Panic,
            Act::PanicNow,
            ok(json!("fine")),
        ]));
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("fine"));
        assert_eq!(tool.call_count(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn panicking_queryable_tool_and_status_count_as_unknown() {
        let _quiet = silence_boom();
        // The call panics: the status procedure; the first status question
        // panics too: asked again.
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .acts([Act::Panic])
                .status_panics(1)
                .statuses([ToolStatus::Done(Ok(json!("found")))]),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("found"));
        assert_eq!(tool.call_count(), 1);
        assert_eq!(tool.asked().len(), 2);
        // Every status question panics: unknown.
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .acts([ambiguous()])
                .status_panics(MAX_TOOL_ATTEMPTS),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_UNKNOWN);
        assert_eq!(a.reason(), "status panicked");
    }

    #[tokio::test(start_paused = true)]
    async fn tool_retry_effect_is_started_although_the_asking_task_just_ended() {
        let (reached, proceed) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .acts([ambiguous(), ok(json!("second"))])
                .statuses([ToolStatus::NotDone]),
        );
        let opts = Options {
            hold: Some((
                headers::KIND_TOOL_RETRY,
                Arc::clone(&reached),
                Arc::clone(&proceed),
            )),
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        // The asking task is inside its `tool_retry` send: the claim must
        // already be released, so the `ToolRetry` record's effect starts.
        tokio::time::timeout(WAIT, reached.notified())
            .await
            .expect("no tool_retry was sent");
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("second"));
        assert_eq!(tool.call_count(), 2);
        proceed.notify_one();
        assert_sent(&f.next().await, headers::KIND_TOOL_RETRY);
    }

    // ---- Found pending at recovery ---------------------------------------

    #[tokio::test(start_paused = true)]
    async fn recovered_at_most_once_is_marked_unknown_and_never_called() {
        for retries in [0, 1] {
            let tool = Arc::new(
                Scripted::new("t", Semantics::AtMostOnce)
                    .statuses([ToolStatus::Done(Ok(json!(1)))]),
            );
            let mut f = fixture(&[&tool]);
            let origin = f.recovered();
            let started = tokio::time::Instant::now();
            f.call_retried(CALL, "t", json!({}), retries, origin);
            let a = f.next().await;
            assert_sent(&a, headers::KIND_TOOL_UNKNOWN);
            assert_eq!(a.reason(), "owner_changed");
            assert!(a.payload.is_empty());
            assert_eq!(started.elapsed(), Duration::ZERO, "sent after a wait");
            f.assert_silent().await;
            assert_eq!(tool.call_count(), 0, "retries {retries}");
            assert!(tool.asked().is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_at_most_once_still_running_here_is_left_alone() {
        let gate = Arc::new(Semaphore::new(0));
        let tool = Arc::new(
            Scripted::new("t", Semantics::AtMostOnce)
                .acts([Act::Wait(Arc::clone(&gate), Ok(json!("paid")))]),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        called(&tool, 1).await;
        // The partition is lost and opened again by this node; the call runs on.
        f.d.cancel_partition(P).await;
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        // Less than the tool's timeout: the running call must not time out.
        f.assert_silent_for(Duration::from_secs(10)).await;
        gate.add_permits(1);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("paid"));
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_queryable_still_running_here_is_left_alone() {
        let gate = Arc::new(Semaphore::new(0));
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .acts([Act::Wait(Arc::clone(&gate), Ok(json!("booked")))])
                .statuses([ToolStatus::NotDone]),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        called(&tool, 1).await;
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        // Less than the tool's timeout: the running call must not time out.
        f.assert_silent_for(Duration::from_secs(10)).await;
        gate.add_permits(1);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("booked"));
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
        assert!(tool.asked().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_queryable_waits_before_asking_status() {
        let timeout = Duration::from_secs(1);
        let wait = START_WINDOW + timeout + RECOVERY_MARGIN;
        assert_eq!(wait, Duration::from_secs(4));
        // Dispatched as the open finishes, and 1.5 s after it: the wait runs
        // from the open, not from the dispatch.
        for late in [Duration::ZERO, Duration::from_millis(1_500)] {
            let tool = Arc::new(
                Scripted::new("t", Semantics::Queryable)
                    .timeout(timeout)
                    .statuses([ToolStatus::Done(Ok(json!("found")))]),
            );
            let other = Arc::new(Scripted::new("o", Semantics::Idempotent));
            let mut f = fixture(&[&tool, &other]);
            let opened = tokio::time::Instant::now();
            let origin = f.recovered();
            tokio::time::advance(late).await;
            f.call(CALL, "t", json!({}), origin);
            // Another call is handled meanwhile.
            let now = f.now();
            f.call("a:4", "o", json!({}), now);
            let a = f.next().await;
            assert_eq!(a.kind(), headers::KIND_TOOL_RESULT);
            assert_eq!(a.header(headers::CALL_ID), Some("a:4"));
            assert_eq!(opened.elapsed(), late);
            // Nothing asked, nothing sent before the deadline.
            let before = wait - late - Duration::from_millis(1);
            let early = tokio::time::timeout(before, f.attempts.recv()).await;
            assert!(early.is_err(), "sent before the deadline: {early:?}");
            assert!(tool.asked().is_empty(), "asked before the deadline");
            let a = f.next().await;
            assert_sent(&a, headers::KIND_TOOL_RESULT);
            assert_eq!(a.value(), json!("found"));
            let asked = tool.asked();
            assert_eq!(asked.len(), 1);
            assert_eq!(asked[0].1 - opened, wait, "dispatched {late:?} late");
            assert_eq!(asked[0].0.idempotency_key(), CALL);
            assert_eq!(tool.call_count(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_queryable_past_its_deadline_is_asked_at_once() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .timeout(Duration::from_secs(1))
                .statuses([ToolStatus::Done(Ok(json!("found")))]),
        );
        let mut f = fixture(&[&tool]);
        let origin = f.recovered();
        tokio::time::advance(Duration::from_secs(10)).await;
        let started = tokio::time::Instant::now();
        f.call(CALL, "t", json!({}), origin);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        let asked = tool.asked();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0].1, started);
        assert_eq!(tool.call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_queryable_done_sends_the_result_without_calling() {
        let cases = [
            (
                ToolStatus::Done(Ok(json!({"id": 9}))),
                headers::KIND_TOOL_RESULT,
                None,
            ),
            (
                ToolStatus::Done(Err("declined".into())),
                headers::KIND_TOOL_FAILED,
                Some("declined"),
            ),
        ];
        for (status, kind, reason) in cases {
            let tool = Arc::new(Scripted::new("t", Semantics::Queryable).statuses([status]));
            let mut f = fixture(&[&tool]);
            let origin = f.recovered();
            f.call(CALL, "t", json!({}), origin);
            let a = f.next().await;
            assert_sent(&a, kind);
            assert_eq!(a.header(headers::REASON), reason);
            if reason.is_none() {
                assert_eq!(a.value(), json!({"id": 9}));
            }
            f.assert_silent().await;
            assert_eq!(tool.call_count(), 0, "{kind}");
            assert_eq!(tool.asked().len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_queryable_unknown_to_the_end_sends_tool_unknown() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .statuses((0..MAX_TOOL_ATTEMPTS).map(|i| ToolStatus::Unknown(format!("u{i}")))),
        );
        let mut f = fixture(&[&tool]);
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_UNKNOWN);
        assert_eq!(a.reason(), "u4");
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 0);
        assert_eq!(tool.asked().len(), MAX_TOOL_ATTEMPTS as usize);
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_queryable_not_done_sends_tool_retry() {
        // Retries so far, and the retry the `tool_retry` orders.
        for (retries, ordered) in [(0, "1"), (2, "3")] {
            let tool =
                Arc::new(Scripted::new("t", Semantics::Queryable).statuses([ToolStatus::NotDone]));
            let mut f = fixture(&[&tool]);
            let origin = f.recovered();
            f.call_retried(CALL, "t", json!({}), retries, origin);
            let a = f.next().await;
            assert_sent(&a, headers::KIND_TOOL_RETRY);
            assert!(a.payload.is_empty());
            assert_eq!(a.header(headers::REASON), None);
            assert_eq!(a.header(headers::RETRY), Some(ordered));
            f.assert_silent().await;
            assert_eq!(tool.call_count(), 0, "retries {retries}");
            assert_eq!(tool.asked().len(), 1);
            // The `ToolRetry` record orders a run inside a fresh window.
            let now = f.now();
            f.call_retried(CALL, "t", json!({}), retries + 1, now);
            assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
            assert_eq!(tool.call_count(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_queryable_overtaken_by_a_committed_retry_asks_for_the_next_ordinal() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .timeout(Duration::from_secs(1))
                .statuses([ToolStatus::NotDone]),
        );
        let mut f = fixture(&[&tool]);
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        // Retry 1, ordered by the previous owner, is journaled while the
        // recovery waits: its run is refused, the claim being held.
        tokio::time::advance(Duration::from_secs(1)).await;
        let now = f.now();
        f.call_retried(CALL, "t", json!({}), 1, now);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RETRY);
        // Retry 1 is spent: the order is for retry 2, the one `step` takes next.
        assert_eq!(a.header(headers::RETRY), Some("2"));
        assert_eq!(
            tool.call_count(),
            0,
            "a call while the recovery held the claim"
        );
        assert_eq!(tool.asked().len(), 1);
        f.assert_silent().await;
        // The `ToolRetry` of retry 2 runs the tool once.
        let now = f.now();
        f.call_retried(CALL, "t", json!({}), 2, now);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        assert_eq!(tool.call_count(), 1);
        f.assert_silent().await;
    }

    #[tokio::test(start_paused = true)]
    async fn overtaken_recovery_at_the_retry_limit_orders_the_exhausting_retry() {
        // Recovered with 2 retries; retry 3, the last `step` grants, is
        // refused while the recovery waits. The order sent is retry 4, which
        // `step` takes as the next one and fails with `retries_exhausted`.
        let tool =
            Arc::new(Scripted::new("t", Semantics::Queryable).statuses([ToolStatus::NotDone]));
        let mut f = fixture(&[&tool]);
        let origin = f.recovered();
        f.call_retried(CALL, "t", json!({}), 2, origin);
        let now = f.now();
        f.call_retried(CALL, "t", json!({}), truso_core::MAX_TOOL_RETRIES, now);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RETRY);
        let expected = (truso_core::MAX_TOOL_RETRIES + 1).to_string();
        assert_eq!(a.header(headers::RETRY), Some(expected.as_str()));
        assert_eq!(tool.call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_retry_is_forgotten_when_the_claim_is_released() {
        // A recovery overtaken by retry 1 ends with a result; a later
        // recovery of the same call id asks for retry 1 again.
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .statuses([ToolStatus::Done(Ok(json!("found"))), ToolStatus::NotDone]),
        );
        let mut f = fixture(&[&tool]);
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        let now = f.now();
        f.call_retried(CALL, "t", json!({}), 1, now);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RETRY);
        assert_eq!(a.header(headers::RETRY), Some("1"));
        assert_eq!(tool.call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_queryable_wait_is_cancelled_with_its_partition() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable).statuses([ToolStatus::Done(Ok(json!(1)))]),
        );
        let mut f = fixture(&[&tool]);
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        tokio::time::advance(Duration::from_secs(1)).await;
        f.d.cancel_partition(P).await;
        f.assert_silent().await;
        assert!(tool.asked().is_empty());
        assert_eq!(tool.call_count(), 0);
        // Free to be recovered again.
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        assert_eq!(tool.asked().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_idempotent_is_executed_with_the_same_key() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Idempotent).acts([not_executed(), ok(json!(2))]),
        );
        let mut f = fixture(&[&tool]);
        let origin = f.recovered();
        f.call(CALL, "t", json!({"n": 1}), origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!(2));
        f.assert_silent().await;
        let calls = tool.calls();
        assert_eq!(calls.len(), 2);
        for call in &calls {
            assert_eq!(call.idempotency_key(), CALL);
            assert_eq!(call.args, json!({"n": 1}));
        }
        assert!(tool.asked().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn recovered_call_failing_the_check_is_unknown_and_never_called() {
        // The previous owner may have checked it against another registry,
        // allow-list or schema and run it: not "rejected" (did not run) but
        // unknown, with the rejection as the reason.
        for semantics in ALL {
            let tool = Arc::new(Scripted::new("t", semantics));
            let opts = Options {
                allowed: AllowList::Only(["other".to_owned()].into()),
                ..Options::default()
            };
            let mut f = fixture_with(&[&tool], opts);
            let origin = f.recovered();
            f.call(CALL, "t", json!({}), origin);
            let a = f.next().await;
            assert_sent(&a, headers::KIND_TOOL_UNKNOWN);
            assert_eq!(a.reason(), "tool_not_allowed: t");
            f.assert_silent().await;
            assert_eq!(tool.call_count(), 0, "{semantics:?}");
            assert!(tool.asked().is_empty());
        }
    }

    // ---- Every call ------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn unregistered_tool_is_rejected_and_never_called() {
        let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce));
        let mut f = fixture(&[&tool]);
        let origin = f.now();
        f.call(CALL, "delete_all", json!({}), origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_REJECTED);
        assert_eq!(a.reason(), "unregistered_tool: delete_all");
        assert_eq!(a.header(headers::CODEC), Some("text"));
        assert!(a.payload.is_empty());
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn tool_not_on_the_allow_list_is_rejected_and_never_called() {
        let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce));
        let opts = Options {
            allowed: AllowList::Only(["other".to_owned()].into()),
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_REJECTED);
        assert_eq!(a.reason(), "tool_not_allowed: t");
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_arguments_are_rejected_and_never_called() {
        let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce).schema(json!({
            "type": "object",
            "properties": {"n": {"type": "integer"}},
            "required": ["n"]
        })));
        let mut f = fixture(&[&tool]);
        let origin = f.now();
        f.call(CALL, "t", json!({"n": "seven"}), origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_REJECTED);
        assert!(a.reason().starts_with("invalid_arguments: "), "{a:?}");
        assert!(a.reason().contains("/n"), "{a:?}");
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn oversized_result_is_sent_as_failed() {
        let big = json!("x".repeat(2_000));
        let n = serde_json::to_vec(&big).unwrap().len();
        let tool = Arc::new(
            Scripted::new("t", Semantics::AtMostOnce).acts([ok(big), ok(json!("y".repeat(998)))]),
        );
        let opts = Options {
            max_result: 1_000,
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_eq!(
            a.reason(),
            format!("result_too_large: {n} bytes; the tool ran")
        );
        assert!(a.payload.is_empty());
        assert_eq!(tool.call_count(), 1);

        // Exactly at the limit (998 characters and two quotes): delivered.
        let origin = f.now();
        f.call("a:4", "t", json!({}), origin);
        let a = f.next().await;
        assert_eq!(a.kind(), headers::KIND_TOOL_RESULT);
        assert_eq!(a.payload.len(), 1_000);
    }

    /// A blob store in memory with `threshold`, and the store itself.
    fn memory_blobs(threshold: usize) -> (Offload, Arc<truso_blob::ObjectBlobStore>) {
        let store = Arc::new(truso_blob::ObjectBlobStore::memory());
        let offload = Offload {
            store: Arc::clone(&store) as Arc<dyn truso_blob::BlobStore>,
            threshold,
        };
        (offload, store)
    }

    #[tokio::test(start_paused = true)]
    async fn result_over_the_threshold_is_sent_as_a_blob_ref() {
        let value = json!("x".repeat(2_000));
        let json = serde_json::to_vec(&value).unwrap();
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent).acts([ok(value)]));
        let (blobs, store) = memory_blobs(1_000);
        // Over the M2a limit too: with a blob store that limit does not apply.
        let opts = Options {
            max_result: 1_000,
            blobs: Some(blobs),
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert!(a.payload.is_empty(), "payload sent inline");
        assert_eq!(a.header(headers::CODEC), Some("json"));
        let blob = truso_blob::BlobRef::from_header(a.header(headers::BLOB).unwrap()).unwrap();
        assert_eq!(blob, truso_blob::BlobRef::of(&json, "application/json"));
        assert_eq!(
            truso_blob::BlobStore::get(store.as_ref(), &blob)
                .await
                .unwrap(),
            json
        );
        f.assert_silent().await;
    }

    #[tokio::test(start_paused = true)]
    async fn result_at_the_threshold_is_sent_inline() {
        let value = json!("y".repeat(998));
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent).acts([ok(value.clone())]));
        let (blobs, _store) = memory_blobs(1_000);
        let opts = Options {
            blobs: Some(blobs),
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.payload.len(), 1_000);
        assert_eq!(a.value(), value);
        assert_eq!(a.header(headers::BLOB), None);
    }

    #[tokio::test(start_paused = true)]
    async fn result_over_max_blob_bytes_is_result_too_large() {
        // Two quotes around the characters: one byte over the limit.
        let value = json!("z".repeat(truso_blob::MAX_BLOB_BYTES - 1));
        let at_limit = json!("z".repeat(truso_blob::MAX_BLOB_BYTES - 2));
        let tool =
            Arc::new(Scripted::new("t", Semantics::AtMostOnce).acts([ok(value), ok(at_limit)]));
        let (blobs, _store) = memory_blobs(1_000);
        let opts = Options {
            blobs: Some(blobs),
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_eq!(
            a.reason(),
            format!(
                "result_too_large: {} bytes; the tool ran",
                truso_blob::MAX_BLOB_BYTES + 1
            )
        );
        assert!(a.payload.is_empty());
        assert_eq!(a.header(headers::BLOB), None);
        // Exactly at the limit: delivered as a blob.
        let origin = f.now();
        f.call("a:4", "t", json!({}), origin);
        let a = f.next().await;
        assert_eq!(a.kind(), headers::KIND_TOOL_RESULT);
        let blob = truso_blob::BlobRef::from_header(a.header(headers::BLOB).unwrap()).unwrap();
        assert_eq!(blob.size, truso_blob::MAX_BLOB_BYTES as u64);
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_blob_store_the_m2a_limit_holds() {
        let under = json!("u".repeat(99_998));
        let over = json!("o".repeat(100_000));
        let tool =
            Arc::new(Scripted::new("t", Semantics::Idempotent).acts([ok(under.clone()), ok(over)]));
        let opts = Options {
            max_result: 100_000,
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        // Over the default blob threshold, under the limit: sent inline.
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), under);
        assert_eq!(a.header(headers::BLOB), None);
        // Over the limit: result_too_large, as in M2a.
        let origin = f.now();
        f.call("a:4", "t", json!({}), origin);
        let a = f.next().await;
        assert_eq!(a.kind(), headers::KIND_TOOL_FAILED);
        assert_eq!(a.reason(), "result_too_large: 100002 bytes; the tool ran");
    }

    #[tokio::test(start_paused = true)]
    async fn result_whose_put_fails_is_not_sent_and_the_call_stays_pending() {
        let tool =
            Arc::new(Scripted::new("t", Semantics::Idempotent).acts([ok(json!("w".repeat(50)))]));
        let store = Arc::new(crate::blobs::FailingStore::new(|| {
            truso_blob::BlobError::Unavailable("down".into())
        }));
        let opts = Options {
            blobs: Some(Offload {
                store: Arc::clone(&store) as Arc<dyn truso_blob::BlobStore>,
                threshold: 10,
            }),
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        f.assert_silent().await;
        assert_eq!(
            store.calls.load(Ordering::SeqCst),
            crate::blobs::MAX_BLOB_ATTEMPTS
        );
        assert_eq!(tool.call_count(), 1);
        // The claim was released: the call can run again, at a recovery.
        let origin = f.now();
        f.call(CALL, "t", json!({}), origin);
        called(&tool, 2).await;
    }

    #[tokio::test(start_paused = true)]
    async fn outcome_send_is_retried() {
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent).acts([ok(json!(6))]));
        let opts = Options {
            fail_first: 2,
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        assert!(!f.next().await.ok);
        assert!(!f.next().await.ok);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_running_in_this_process_is_not_started_again() {
        for semantics in ALL {
            let gate = Arc::new(Semaphore::new(0));
            let tool = Arc::new(
                Scripted::new("t", semantics).acts([Act::Wait(Arc::clone(&gate), Ok(json!(7)))]),
            );
            let mut f = fixture(&[&tool]);
            f.call_now("t");
            called(&tool, 1).await;
            f.call_now("t");
            let origin = Origin::Recovered {
                opened_at: f.clock.monotonic(),
            };
            f.call(CALL, "t", json!({}), origin);
            gate.add_permits(1);
            assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
            f.assert_silent().await;
            assert_eq!(tool.call_count(), 1, "{semantics:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_partition_leaves_at_most_once_calls_running() {
        let gate = Arc::new(Semaphore::new(0));
        let tool = Arc::new(
            Scripted::new("t", Semantics::AtMostOnce)
                .acts([Act::Wait(Arc::clone(&gate), Ok(json!("paid")))]),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        called(&tool, 1).await;
        f.d.cancel_partition(P).await;
        assert_eq!(tool.running(), 1, "the call was cancelled");
        // A recovery of the partition on this node does not start it again.
        let origin = Origin::Recovered {
            opened_at: f.clock.monotonic(),
        };
        f.call(CALL, "t", json!({}), origin);
        gate.add_permits(1);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("paid"));
        f.assert_silent().await;
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_partition_aborts_idempotent_calls() {
        let idem = Arc::new(Scripted::new("i", Semantics::Idempotent).acts([Act::Hang]));
        let query = Arc::new(Scripted::new("q", Semantics::Queryable).acts([Act::Hang]));
        let mut f = fixture(&[&idem, &query]);
        let origin = f.now();
        f.call("a:2", "i", json!({}), origin);
        f.call("a:4", "q", json!({}), origin);
        called(&idem, 1).await;
        called(&query, 1).await;
        f.d.cancel_partition(P).await;
        assert_eq!((idem.running(), query.running()), (0, 0));
        // Aborted: no timeout, retry or status question follows.
        f.assert_silent().await;
        assert_eq!((idem.call_count(), query.call_count()), (1, 1));
        assert!(query.asked().is_empty());
        // And free to be started again.
        let origin = f.now();
        f.call("a:2", "i", json!({}), origin);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        assert_eq!(idem.call_count(), 2);
    }

    // ---- Encrypted calls ---------------------------------------------------

    /// Text a tool's result or error holds: it must not leave an encrypted
    /// call in plaintext.
    const MARKER: &str = "MARKER-7f3a";

    fn holds_marker(bytes: &[u8]) -> bool {
        bytes.windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
    }

    /// The plaintext of the reason of `a`, sealed for call `call_id` of [`AGENT`].
    fn opened_reason(key: &AgentKey, a: &Attempt, call_id: &str) -> String {
        let reason = a.reason();
        assert!(reason.starts_with("enc:"), "{a:?}");
        assert!(!reason.contains(MARKER), "{a:?}");
        let aad = Aad::OutcomeReason {
            agent_id: AGENT,
            call_id,
        };
        open_text(key, &aad, reason).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn tool_result_and_tool_failure_with_a_key_are_encrypted() {
        let key = AgentKey::generate().unwrap();
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent).acts([
            ok(json!({"text": MARKER})),
            Act::Return(Err(ToolError::Failed(format!("no funds {MARKER}")))),
        ]));
        let mut f = fixture(&[&tool]);
        f.key = Some(key.clone());

        // A result: ciphertext under the call, with truso-enc.
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.header(headers::CODEC), Some("json"));
        assert_eq!(a.header(headers::REASON), None);
        assert!(!holds_marker(&a.payload), "plaintext result sent");
        let enc = EncHeader::parse(a.header(headers::ENC).expect("truso-enc")).unwrap();
        assert_eq!(enc.key_id, key.id());
        let aad = Aad::Outcome {
            agent_id: AGENT,
            call_id: CALL,
        };
        let plain = open(&key, &aad, &enc.nonce, &a.payload).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&plain).unwrap(),
            json!({"text": MARKER})
        );

        // A failure: a sealed reason, and its empty payload sealed too.
        let origin = f.now();
        f.call("a:4", "t", json!({}), origin);
        let a = f.next().await;
        assert_eq!(a.kind(), headers::KIND_TOOL_FAILED);
        assert_eq!(opened_payload(&key, &a, "a:4"), b"");
        assert_eq!(
            opened_reason(&key, &a, "a:4"),
            format!("tool failed: no funds {MARKER}")
        );

        // A rejection: sealed as well.
        let origin = f.now();
        f.call("a:6", MARKER, json!({}), origin);
        let a = f.next().await;
        assert_eq!(a.kind(), headers::KIND_TOOL_REJECTED);
        assert_eq!(
            opened_reason(&key, &a, "a:6"),
            format!("unregistered_tool: {MARKER}")
        );
        f.assert_silent().await;
    }

    #[tokio::test(start_paused = true)]
    async fn large_encrypted_tool_result_is_offloaded_as_ciphertext() {
        let key = AgentKey::generate().unwrap();
        let store = Arc::new(truso_blob::ObjectBlobStore::memory());
        let opts = Options {
            blobs: Some(Offload {
                store: Arc::clone(&store) as Arc<dyn truso_blob::BlobStore>,
                threshold: 8,
            }),
            ..Options::default()
        };
        let tool =
            Arc::new(Scripted::new("t", Semantics::Idempotent).acts([ok(json!({"text": MARKER}))]));
        let mut f = fixture_with(&[&tool], opts);
        f.key = Some(key.clone());
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert!(a.payload.is_empty(), "payload sent inline");
        let enc = EncHeader::parse(a.header(headers::ENC).expect("truso-enc")).unwrap();
        let blob = truso_blob::BlobRef::from_header(a.header(headers::BLOB).unwrap()).unwrap();
        assert_eq!(blob.media_type, "application/octet-stream");
        let stored = truso_blob::BlobStore::get(store.as_ref(), &blob)
            .await
            .unwrap();
        assert!(!holds_marker(&stored), "plaintext blob");
        let aad = Aad::Outcome {
            agent_id: AGENT,
            call_id: CALL,
        };
        let plain = open(&key, &aad, &enc.nonce, &stored).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&plain).unwrap(),
            json!({"text": MARKER})
        );
    }

    /// The plaintext of the payload of `a`, sealed for call `call_id` of
    /// [`AGENT`] and named by its `truso-enc` header.
    fn opened_payload(key: &AgentKey, a: &Attempt, call_id: &str) -> Vec<u8> {
        let enc = EncHeader::parse(a.header(headers::ENC).expect("truso-enc")).unwrap();
        assert_eq!(enc.key_id, key.id());
        let aad = Aad::Outcome {
            agent_id: AGENT,
            call_id,
        };
        open(key, &aad, &enc.nonce, &a.payload).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn tool_retry_order_with_a_key_is_sealed_empty() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Queryable)
                .acts([ambiguous()])
                .statuses([ToolStatus::NotDone]),
        );
        let mut f = fixture(&[&tool]);
        let key = AgentKey::generate().unwrap();
        f.key = Some(key.clone());
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RETRY);
        assert_eq!(a.header(headers::REASON), None);
        assert_eq!(a.header(headers::RETRY), Some("1"));
        assert_eq!(opened_payload(&key, &a, CALL), b"");
    }

    #[tokio::test(start_paused = true)]
    async fn status_reason_starting_with_enc_is_sent_as_is_without_a_key_and_sealed_with_one() {
        let reason = "enc: unsupported";
        let tool = || {
            Arc::new(
                Scripted::new("t", Semantics::Queryable)
                    .acts([ambiguous()])
                    .statuses([ToolStatus::Done(Err(reason.into()))]),
            )
        };
        // Without a key: byte for byte, no truso-enc.
        let plain = tool();
        let mut f = fixture(&[&plain]);
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_eq!(a.reason(), reason);
        assert!(a.payload.is_empty());
        assert_eq!(a.header(headers::ENC), None);
        // With a key: sealed, and truso-enc marks it so.
        let sealed = tool();
        let mut f = fixture(&[&sealed]);
        let key = AgentKey::generate().unwrap();
        f.key = Some(key.clone());
        f.call_now("t");
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_ne!(a.reason(), reason);
        assert_eq!(opened_reason(&key, &a, CALL), reason);
        assert_eq!(opened_payload(&key, &a, CALL), b"");
    }

    #[tokio::test(start_paused = true)]
    async fn tool_call_without_a_key_is_sent_exactly_as_before() {
        let tool = Arc::new(
            Scripted::new("t", Semantics::Idempotent).acts([ok(json!({"text": MARKER})), failed()]),
        );
        let mut f = fixture(&[&tool]);
        f.call_now("t");
        let a = f.next().await;
        assert_eq!(
            a.payload,
            serde_json::to_vec(&json!({"text": MARKER})).unwrap()
        );
        let expected = |kind: &str, codec: &str, call: &str, reason: Option<&str>| {
            let mut h = BTreeMap::from([
                (headers::KIND.to_owned(), kind.to_owned()),
                (headers::CALL_ID.to_owned(), call.to_owned()),
                (headers::CODEC.to_owned(), codec.to_owned()),
            ]);
            if let Some(reason) = reason {
                h.insert(headers::REASON.to_owned(), reason.to_owned());
            }
            h
        };
        assert_eq!(
            a.headers,
            expected(headers::KIND_TOOL_RESULT, "json", CALL, None)
        );
        let origin = f.now();
        f.call("a:4", "t", json!({}), origin);
        let a = f.next().await;
        assert!(a.payload.is_empty());
        assert_eq!(
            a.headers,
            expected(
                headers::KIND_TOOL_FAILED,
                TEXT_CODEC,
                "a:4",
                Some("tool failed: no funds")
            )
        );
    }

    #[tokio::test(start_paused = true)]
    async fn encrypted_tool_call_logs_no_request_or_error_text() {
        let run = |key: Option<AgentKey>| async move {
            let (lines, _guard) = crate::crypt::captured::Lines::capture();
            let tool = Arc::new(
                Scripted::new("t", Semantics::Queryable)
                    .acts([
                        Act::Return(Err(ToolError::NotExecuted(format!("busy {MARKER}")))),
                        Act::Return(Err(ToolError::Ambiguous(format!("reset {MARKER}")))),
                    ])
                    .statuses([
                        ToolStatus::Unknown(format!("lost {MARKER}")),
                        ToolStatus::Done(Err(format!("no funds {MARKER}"))),
                    ]),
            );
            let idem = Arc::new(Scripted::new("i", Semantics::Idempotent).acts([
                Act::Return(Err(ToolError::NotExecuted(format!("down {MARKER}")))),
                ok(json!(1)),
            ]));
            let mut f = fixture(&[&tool, &idem]);
            f.key = key;
            f.call_now("t");
            f.next().await;
            let origin = f.now();
            f.call("a:4", "i", json!({"arg": MARKER}), origin);
            f.next().await;
            let origin = f.now();
            f.call("a:6", MARKER, json!({"arg": MARKER}), origin);
            f.next().await;
            lines.all()
        };
        // Without a key the capture holds the error texts: it works.
        let lines = run(None).await;
        assert!(
            lines.iter().filter(|l| l.contains(MARKER)).count() >= 4,
            "capture saw no error text: {lines:?}"
        );
        let lines = run(Some(AgentKey::generate().unwrap())).await;
        assert!(
            lines.iter().any(|l| l.contains("not_executed")),
            "no kind logged: {lines:?}"
        );
        for line in &lines {
            assert!(!line.contains(MARKER), "content logged: {line}");
        }
    }

    // ---- The limit on concurrent effects -----------------------------------

    /// A [`fixture`] running one effect at a time, and its limit.
    fn one_at_a_time(tools: &[&Arc<Scripted>]) -> (Fixture, EffectLimit) {
        let limit = EffectLimit::new(Some(std::num::NonZeroUsize::MIN));
        let opts = Options {
            limit: limit.clone(),
            ..Options::default()
        };
        (fixture_with(tools, opts), limit)
    }

    /// Lets the spawned tasks run until each of them waits.
    async fn run_tasks() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_committed_queryable_call_never_waits() {
        let back = Arc::new(Scripted::new("b", Semantics::Idempotent));
        let query = Arc::new(
            Scripted::new("q", Semantics::Queryable)
                .acts([Act::Slow(Duration::from_millis(10), Ok(json!(1)))]),
        );
        let (mut f, limit) = one_at_a_time(&[&back, &query]);
        let held = limit.acquire().await;
        let started = tokio::time::Instant::now();
        let origin = f.now();
        for i in 0..20 {
            f.call(&format!("b:{i}"), "b", json!({}), origin);
        }
        run_tasks().await;
        f.call(CALL, "q", json!({}), origin);
        run_tasks().await;
        assert_eq!(query.call_count(), 1, "the call waited");
        assert_eq!(started.elapsed(), Duration::ZERO);
        // Counted apart: it holds no place.
        assert_eq!((limit.running(), limit.unqueued()), (1, 1));
        assert_eq!(limit.queued(), 20);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        run_tasks().await;
        assert_eq!((limit.running(), limit.unqueued()), (1, 0));
        assert_eq!(limit.queued(), 20, "its end let a queued call run");
        assert_eq!(back.call_count(), 0);
        drop(held);
        run_tasks().await;
        assert_eq!(back.call_count(), 20);
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_limit_spends_no_retry_of_a_queryable_call() {
        let holder = Arc::new(Scripted::new("h", Semantics::Idempotent).acts([Act::Slow(
            START_WINDOW + Duration::from_secs(1),
            Ok(json!("slow")),
        )]));
        // Never called, it would say so: `NotDone` orders a retry.
        let query =
            Arc::new(Scripted::new("q", Semantics::Queryable).statuses([ToolStatus::NotDone]));
        let (mut f, limit) = one_at_a_time(&[&holder, &query]);
        let origin = f.now();
        f.call("a:4", "h", json!({}), origin);
        called(&holder, 1).await;
        f.call_now("q");
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        let a = f.next().await;
        assert_eq!(a.kind(), headers::KIND_TOOL_RESULT);
        assert_eq!(a.header(headers::CALL_ID), Some("a:4"));
        f.assert_silent().await;
        assert_eq!(query.call_count(), 1);
        assert!(query.asked().is_empty());
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_stray_retry_order_takes_no_permit() {
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent));
        let (mut f, limit) = one_at_a_time(&[&tool]);
        let _held = limit.acquire().await;
        let origin = f.now();
        f.call_retried(CALL, "t", json!({}), 1, origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_FAILED);
        assert_eq!(a.reason(), "retry_not_supported");
        assert_eq!((limit.running(), limit.queued()), (1, 0));
        assert_eq!(tool.call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_at_most_once_call_found_pending_takes_no_permit() {
        let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce));
        let (mut f, limit) = one_at_a_time(&[&tool]);
        let _held = limit.acquire().await;
        let started = tokio::time::Instant::now();
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_UNKNOWN);
        assert_eq!(a.reason(), "owner_changed");
        assert_eq!(started.elapsed(), Duration::ZERO, "sent after a wait");
        assert_eq!((limit.running(), limit.queued()), (1, 0));
        assert_eq!(tool.call_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_committed_at_most_once_call_never_waits() {
        let tool = Arc::new(Scripted::new("t", Semantics::AtMostOnce));
        let (mut f, limit) = one_at_a_time(&[&tool]);
        let _held = limit.acquire().await;
        f.call_now("t");
        run_tasks().await;
        assert_eq!(tool.call_count(), 1, "the call waited");
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (1, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn an_at_most_once_call_in_progress_keeps_no_call_waiting() {
        let gate = Arc::new(Semaphore::new(0));
        let once = Arc::new(
            Scripted::new("o", Semantics::AtMostOnce)
                .acts([Act::Wait(Arc::clone(&gate), Ok(json!("paid")))]),
        );
        let idem = Arc::new(Scripted::new("i", Semantics::Idempotent));
        let (mut f, limit) = one_at_a_time(&[&once, &idem]);
        let held = limit.acquire().await;
        f.call_now("o");
        run_tasks().await;
        assert_eq!((limit.running(), limit.unqueued()), (1, 1));
        let origin = f.now();
        f.call("a:4", "i", json!({}), origin);
        run_tasks().await;
        assert_eq!(limit.queued(), 1);
        assert_eq!(idem.call_count(), 0, "started over the limit");
        // The place is free, though the other call goes on.
        drop(held);
        let a = f.next().await;
        assert_eq!(a.header(headers::CALL_ID), Some("a:4"));
        assert_eq!(once.running(), 1);
        gate.add_permits(1);
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
        assert_eq!(limit.unqueued(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_dispatcher_ends_running_and_queued_calls() {
        let hangs = |name, semantics| {
            let day = Duration::from_secs(24 * 60 * 60);
            let tool = Scripted::new(name, semantics).timeout(day);
            Arc::new(tool.acts((0..5).map(|_| Act::Hang)))
        };
        let once = hangs("o", Semantics::AtMostOnce);
        let idem = hangs("i", Semantics::Idempotent);
        let (mut f, limit) = one_at_a_time(&[&once, &idem]);
        let origin = f.now();
        for i in 0..5 {
            f.call(&format!("o:{i}"), "o", json!({}), origin);
            f.call(&format!("i:{i}"), "i", json!({}), origin);
        }
        run_tasks().await;
        assert_eq!((once.running(), idem.running()), (5, 1));
        assert_eq!((limit.running(), limit.queued()), (1, 4));
        assert_eq!(limit.unqueued(), 5);
        drop(f);
        run_tasks().await;
        assert_eq!((once.running(), idem.running()), (0, 0));
        assert_eq!((limit.running(), limit.queued()), (0, 0));
        assert_eq!(limit.unqueued(), 0);
        assert_eq!(idem.call_count(), 1, "a queued call ran");
    }

    #[tokio::test(start_paused = true)]
    async fn an_idempotent_call_holds_its_permit_until_its_outcome_is_sent() {
        let (reached, proceed) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let tool = Arc::new(Scripted::new("t", Semantics::Idempotent));
        let limit = EffectLimit::new(Some(std::num::NonZeroUsize::MIN));
        let opts = Options {
            hold: Some((
                headers::KIND_TOOL_RESULT,
                Arc::clone(&reached),
                Arc::clone(&proceed),
            )),
            limit: limit.clone(),
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        f.call_now("t");
        tokio::time::timeout(WAIT, reached.notified())
            .await
            .expect("no outcome was sent");
        assert_eq!(limit.running(), 1, "freed before the outcome was sent");
        proceed.notify_one();
        assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn the_status_wait_holds_no_permit() {
        let timeout = Duration::from_secs(30);
        let query = Arc::new(
            Scripted::new("q", Semantics::Queryable)
                .timeout(timeout)
                .acts([ambiguous()])
                .statuses([ToolStatus::Done(Ok(json!("found")))]),
        );
        let other = Arc::new(Scripted::new("o", Semantics::Idempotent));
        let (mut f, limit) = one_at_a_time(&[&query, &other]);
        let started = tokio::time::Instant::now();
        f.call_now("q");
        called(&query, 1).await;
        let origin = f.now();
        f.call("a:4", "o", json!({}), origin);
        let a = f.next().await;
        assert_eq!(a.header(headers::CALL_ID), Some("a:4"));
        assert_eq!(started.elapsed(), Duration::ZERO, "ran after the wait");
        // The question itself needs a permit again.
        run_tasks().await;
        let held = limit.acquire().await;
        tokio::time::sleep(timeout + Duration::from_secs(1)).await;
        assert!(query.asked().is_empty(), "asked without a permit");
        assert_eq!(limit.queued(), 1);
        drop(held);
        let a = f.next().await;
        assert_sent(&a, headers::KIND_TOOL_RESULT);
        assert_eq!(a.value(), json!("found"));
        assert_eq!(query.call_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_recovered_queryable_call_takes_its_permit_after_the_wait_until_sent() {
        let (reached, proceed) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let tool =
            Arc::new(Scripted::new("t", Semantics::Queryable).statuses([ToolStatus::NotDone]));
        let limit = EffectLimit::new(Some(std::num::NonZeroUsize::MIN));
        let opts = Options {
            hold: Some((
                headers::KIND_TOOL_RETRY,
                Arc::clone(&reached),
                Arc::clone(&proceed),
            )),
            limit: limit.clone(),
            ..Options::default()
        };
        let mut f = fixture_with(&[&tool], opts);
        let origin = f.recovered();
        f.call(CALL, "t", json!({}), origin);
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
        tokio::time::timeout(WAIT, reached.notified())
            .await
            .expect("no tool_retry was sent");
        assert_eq!(limit.running(), 1, "freed before the outcome was sent");
        proceed.notify_one();
        assert_sent(&f.next().await, headers::KIND_TOOL_RETRY);
        run_tasks().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_long_wait_for_a_permit_is_logged_without_content() {
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let tool = Arc::new(Scripted::new(MARKER, Semantics::Idempotent));
        let (mut f, limit) = one_at_a_time(&[&tool]);
        f.key = Some(AgentKey::generate().unwrap());
        // At the threshold: not logged; over it: logged once it has its
        // place, and, if it lasts, while it waits.
        for (wait, logged) in [(5_000, 0), (5_001, 1), (7_000, 2)] {
            let held = limit.acquire().await;
            let origin = f.now();
            f.call(CALL, MARKER, json!({"arg": MARKER}), origin);
            tokio::time::sleep(Duration::from_millis(wait)).await;
            drop(held);
            assert_sent(&f.next().await, headers::KIND_TOOL_RESULT);
            let all = lines.all();
            let waits = all.iter().filter(|l| l.contains("call waited"));
            assert_eq!(waits.count(), logged, "{all:?}");
        }
        let all = lines.all();
        assert!(
            all.iter()
                .any(|l| l.starts_with("INFO") && l.contains("waited_ms=5001")),
            "{all:?}"
        );
        assert!(
            all.iter()
                .any(|l| l.starts_with("WARN") && l.contains("calls are waiting")),
            "{all:?}"
        );
        for line in &all {
            assert!(!line.contains(MARKER), "content logged: {line}");
        }
    }

    #[test]
    fn max_result_follows_the_clients_message_max_bytes() {
        let kafka = |overrides: &[(&str, &str)]| {
            KafkaStorage::new(KafkaConfig {
                bootstrap_servers: "127.0.0.1:9".into(),
                overrides: overrides
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
            })
        };
        assert_eq!(max_result(&kafka(&[])), 1_000_000 - 4_096);
        assert_eq!(
            max_result(&kafka(&[("message.max.bytes", "10000")])),
            10_000 - 4_096
        );
        // The last setting wins, as in the client.
        assert_eq!(
            max_result(&kafka(&[
                ("message.max.bytes", "10000"),
                ("acks", "all"),
                ("message.max.bytes", "20000")
            ])),
            20_000 - 4_096
        );
    }
}
