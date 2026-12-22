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

/// [`CONTROL`] value ordering the agent's erasure: its key is deleted and it
/// is never recreated under the same id.
pub const CONTROL_ERASE: &str = "erase";
/// [`CONTROL`] value ordering the rebuild of the agent's context view from
/// its journal, by the summariser [`GENERATOR`] names.
pub const CONTROL_REGENERATE: &str = "regenerate";
