//! Kafka journal for Truso: topics, transactional writer, command consumer,
//! journal reader, command producer, outputs tail, dead-letter records and
//! the cluster map of partition owners.
//!
//! This is the only crate in the workspace that depends on `rdkafka`; no
//! `rdkafka` type appears in its public API.

mod cluster;
mod config;
mod consumer;
mod dead;
mod error;
mod outputs;
mod producer;
mod reader;
mod topics;
mod writer;

pub use cluster::{CLUSTER_TOPIC, ClusterMap, ClusterPublisher, Owner};
pub use config::KafkaConfig;
pub use consumer::{CommandConsumer, CommandRecord, ConsumerEvent, GroupMetadata};
pub use dead::{DeadReason, DeadRecord};
pub use error::JournalError;
pub use outputs::{OutputMessage, OutputTail};
pub use producer::{CommandProducer, partition_for};
pub use reader::JournalReader;
pub use topics::{TopicSet, ensure_cluster_topic, ensure_topics, partition_count};
pub use writer::{CommitInfo, TxnWriter};

/// Kafka header names and well-known values of command and output records.
pub mod headers {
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
    /// Header carrying a caller-chosen command id.
    pub const COMMAND_ID: &str = "truso-command-id";
    /// Header carrying an output's journal seq.
    pub const SEQ: &str = "truso-seq";
    /// Header of a dead-lettered record carrying why it was dead-lettered
    /// ([`crate::DeadReason::as_str`]).
    pub const DEAD_REASON: &str = "truso-dead-reason";
    /// Header of a dead-lettered record carrying where it was read:
    /// `<topic>:<partition>:<offset>`.
    pub const DEAD_SOURCE: &str = "truso-dead-source";
    /// Header of a dead-lettered record written without its payload, because
    /// the record with it was too large: the original payload length in bytes,
    /// in decimal.
    pub const DEAD_TRUNCATED: &str = "truso-dead-truncated";

    /// [`KIND`] of a command sent to an agent.
    pub const KIND_COMMAND: &str = "command";
    /// [`KIND`] of an LLM call's result; the payload is the response text.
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
}
