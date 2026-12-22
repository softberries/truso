//! Header names and well-known values of command and output records.

/// Header carrying a command's kind (default [`KIND_COMMAND`]).
pub const KIND: &str = "truso-kind";
/// Header carrying the payload codec (default `json`).
pub const CODEC: &str = "truso-codec";
/// Header carrying the id of the LLM or tool call an outcome command
/// (`llm_result`, `llm_failed` or a `tool_*` kind) answers.
pub const CALL_ID: &str = "truso-call-id";
/// Header carrying why a call failed, was rejected or has an unknown
/// outcome, on an `llm_failed`, `tool_failed`, `tool_rejected` or
/// `tool_unknown` command.
pub const REASON: &str = "truso-reason";
/// Header of a [`KIND_TOOL_RETRY`] command carrying which retry of the
/// call it orders, counted from 1, in decimal: one more than the
/// retries the call had when the order was sent. An order whose value is
/// not the call's next retry is ignored as a duplicate.
pub const RETRY: &str = "truso-retry";
/// Header of an outcome command whose payload is in the blob store: the
/// payload is empty and the value names the blob,
/// `<64 lowercase hex characters of its SHA-256>:<size in bytes>:<media type>`
/// (decision 038).
pub const BLOB: &str = "truso-blob";
/// Header carrying a caller-chosen command id.
pub const COMMAND_ID: &str = "truso-command-id";
/// Header carrying an output's journal seq.
pub const SEQ: &str = "truso-seq";
/// Header of a dead-lettered record carrying why it was dead-lettered
/// ([`crate::DeadReason::as_str`]).
pub const DEAD_REASON: &str = "truso-dead-reason";
/// Header of a dead-lettered record carrying where it was read:
/// `<source>:<partition>:<offset>`, where `source` is the agent type's
/// [`crate::commands_store`].
pub const DEAD_SOURCE: &str = "truso-dead-source";
/// Header of a dead-lettered record written without its payload, because
/// the record with it was too large: the original payload length in bytes,
/// in decimal.
pub const DEAD_TRUNCATED: &str = "truso-dead-truncated";
/// Header of a command whose payload is encrypted with its agent's key
/// (an effect outcome of an encrypted agent type): which key and nonce
/// sealed it, `<key id>:aes-256-gcm:<nonce>`, where the key id is 16
/// lowercase hex characters and the nonce the standard padded base64 of
/// its 12 bytes (`truso_crypt::EncHeader`). A dead letter of such a command
/// keeps it, and its payload stays as it was.
pub const ENC: &str = "truso-enc";
/// Header of a dead-lettered command whose payload was encrypted when it
/// was dead-lettered, with the key of the agent its key names: the same
/// form as [`ENC`], `<key id>:aes-256-gcm:<nonce>`. A separate name, so a
/// reader knows the payload was sealed as a dead letter, not as an outcome.
pub const DEAD_ENC: &str = "truso-dead-enc";
/// Header of a control command, which orders the runtime itself to do
/// something to the agent; the payload is empty and the value names the
/// operation ([`CONTROL_ERASE`] or [`CONTROL_REGENERATE`]).
pub const CONTROL: &str = "truso-control";
/// Header of a [`CONTROL_REGENERATE`] command naming the summariser that
/// rebuilds the context view; absent means the conversation policy's own
/// summariser.
pub const GENERATOR: &str = "truso-generator";
/// Header of a [`KIND_TIMER_FIRED`] command carrying the id of the timer
/// that came due.
pub const TIMER_ID: &str = "truso-timer-id";
/// Header of a [`KIND_WAIT_TIMED_OUT`] or [`KIND_HUMAN_INPUT`] command
/// carrying the id of the wait it concerns.
pub const WAIT_ID: &str = "truso-wait-id";
/// Header of a [`KIND_TIMER_FIRED`] or [`KIND_WAIT_TIMED_OUT`] command
/// carrying the due time the timer or wait was scheduled for, in
/// milliseconds since the Unix epoch, in decimal. A firing whose due time
/// is not the one the agent holds is rejected as stale.
pub const DUE: &str = "truso-due";
/// Header of a [`KIND_AGENT_MESSAGE`] or [`KIND_AGENT_REPLY`] command
/// carrying the agent type of the agent that sent it.
pub const FROM_TYPE: &str = "truso-from-type";
/// Header of a [`KIND_AGENT_MESSAGE`] or [`KIND_AGENT_REPLY`] command
/// carrying the id of the agent that sent it.
pub const FROM_ID: &str = "truso-from-id";
/// Header carrying the id of the ask a command belongs to: on a
/// [`KIND_AGENT_MESSAGE`] command, the ask it makes (absent if the sender
/// expects no reply); on a [`KIND_AGENT_REPLY`] command, the ask it answers.
pub const ASK_ID: &str = "truso-ask-id";
/// Header of a [`KIND_AGENT_REPLY`] command carrying how the ask ended:
/// [`OUTCOME_ANSWERED`] or [`OUTCOME_REJECTED`].
pub const REPLY_OUTCOME: &str = "truso-reply-outcome";

/// [`KIND`] of a command sent to an agent.
pub const KIND_COMMAND: &str = "command";
/// [`KIND`] of an LLM call's result; the payload is its output as JSON
/// ([`CODEC`] `json`).
pub const KIND_LLM_RESULT: &str = "llm_result";
/// [`KIND`] of an LLM call that ended without a result; the payload is
/// empty and [`REASON`] says why.
pub const KIND_LLM_FAILED: &str = "llm_failed";
/// [`KIND`] of a tool call's result; the payload is the returned value
/// as JSON ([`CODEC`] `json`).
pub const KIND_TOOL_RESULT: &str = "tool_result";
/// [`KIND`] of a tool call that failed for good; the payload is empty
/// and [`REASON`] says why.
pub const KIND_TOOL_FAILED: &str = "tool_failed";
/// [`KIND`] of a tool call whose outcome is not known; the payload is
/// empty and [`REASON`] says why.
pub const KIND_TOOL_UNKNOWN: &str = "tool_unknown";
/// [`KIND`] of a tool call the runtime refused to run; the payload is
/// empty and [`REASON`] says why.
pub const KIND_TOOL_REJECTED: &str = "tool_rejected";
/// [`KIND`] of an order to run a pending tool call again; the payload
/// is empty and [`RETRY`] says which retry it orders.
pub const KIND_TOOL_RETRY: &str = "tool_retry";
/// [`KIND`] of the firing of a timer that came due; the payload is empty,
/// [`TIMER_ID`] names the timer and [`DUE`] its due time.
pub const KIND_TIMER_FIRED: &str = "timer_fired";
/// [`KIND`] of the timeout of a human wait that came due; the payload is
/// empty, [`WAIT_ID`] names the wait and [`DUE`] its due time.
pub const KIND_WAIT_TIMED_OUT: &str = "wait_timed_out";
/// [`KIND`] of a human's reply to a wait; the payload is the reply as JSON
/// ([`CODEC`] `json`) and [`WAIT_ID`] names the wait.
pub const KIND_HUMAN_INPUT: &str = "human_input";
/// [`KIND`] of a message one agent sent to another; the payload is its body
/// as JSON ([`CODEC`] `json`), [`FROM_TYPE`] and [`FROM_ID`] name the sender
/// and [`ASK_ID`], if present, the ask it makes.
pub const KIND_AGENT_MESSAGE: &str = "agent_message";
/// [`KIND`] of the reply to an ask; [`FROM_TYPE`] and [`FROM_ID`] name the
/// agent that replies, [`ASK_ID`] the ask and [`REPLY_OUTCOME`] how it ended.
pub const KIND_AGENT_REPLY: &str = "agent_reply";

/// [`REPLY_OUTCOME`] value of an ask the asked agent answered; the payload
/// is the answer as JSON ([`CODEC`] `json`).
pub const OUTCOME_ANSWERED: &str = "answered";
/// [`REPLY_OUTCOME`] value of an ask that was rejected; there is no answer.
pub const OUTCOME_REJECTED: &str = "rejected";

/// [`CONTROL`] value ordering the agent's erasure: its key is deleted and it
/// is never recreated under the same id.
pub const CONTROL_ERASE: &str = "erase";
/// [`CONTROL`] value ordering the rebuild of the agent's context view from
/// its journal, by the summariser [`GENERATOR`] names.
pub const CONTROL_REGENERATE: &str = "regenerate";
