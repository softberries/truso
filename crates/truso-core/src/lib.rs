//! Core types for Truso: the `Agent` trait, events, envelope, `Ctx` and `Decision`.

pub mod agent;
pub mod codec;
pub mod conversation;
pub mod ctx;
pub mod dedupe;
pub mod envelope;
pub mod ids;
pub mod messages;
pub mod schema;
pub mod step;
pub mod summariser;
#[cfg(test)]
mod test_support;
pub mod timers;
pub mod waits;

pub use agent::{
    Agent, Block, ConverseRequest, Decision, Input, LateResult, LlmFailure, LlmOutput, LlmRequest,
    LlmResult, Message, Role, StopReason, ToolOutcome, ToolRequest, ToolResult, ToolSpec, Usage,
};
pub use codec::{Codec, CodecError, JsonCodec};
pub use conversation::{
    Compaction, ContextView, Conversation, ConversationCall, ConversationChange, DeferredCall,
    Regeneration, Turn, ViewUpdate,
};
pub use ctx::Ctx;
pub use dedupe::{MAX_COMMAND_ID_BYTES, check_command_id};
pub use envelope::{Cause, Encryption, Envelope, EnvelopeError, Kind, Peer};
pub use ids::{AgentId, CallId, Timestamp, WaitId};
pub use messages::{
    AgentMessage, AgentRef, AgentReply, AskTimedOut, MAX_ASK_ID_BYTES, MAX_MESSAGES_PER_DECISION,
    MAX_TARGET_ID_BYTES, MAX_TYPE_NAME_BYTES, Outgoing, OutgoingKind, ReplyOutcome, ReplyTo,
    check_ask_id, check_target,
};
pub use schema::{NotMigrated, SchemaError, migrated_state};
pub use step::{
    AgentCell, EffectRequest, Incoming, IncomingKind, MAX_TOOL_RETRIES, OutputRecord, PendingCall,
    RejectReason, ReplayError, StepOutput, TEXT_CODEC, apply_journal, reason_is_code, refuse,
    replay_reads_payload, skip_journal, step, step_with,
};
pub use summariser::{
    ConversationPolicy, DEFAULT_KEEP_RECENT, RollingSummariser, Summariser, render_summary,
};
pub use timers::{MAX_DELAY, MAX_TIMER_ID_BYTES, MAX_TIMERS, TimerFired};
pub use waits::{HumanInput, MAX_WAITS, WaitEnd, WaitTimedOut};
