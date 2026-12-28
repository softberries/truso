//! Test support for Truso: an in-memory agent harness, the storage fixture
//! integration tests run on (by `TRUSO_TEST_STORAGE`: a Kafka or a
//! PostgreSQL container), a command client, a journal invariant checker,
//! node processes for crash tests, a manual clock for nodes, an HTTP tool
//! server that logs every call, an MCP server that does the same, a
//! scripted HTTP server that stands in for an LLM provider's API, an
//! out-of-band change of an agent type's stored keys, and golden fixtures
//! of journals and snapshots written by older versions of an agent, and free
//! addresses for servers.

mod checker;
mod client;
mod clock;
mod fixture;
mod golden;
mod harness;
mod http_script;
mod kafka;
mod keys;
mod mcp_server;
mod net;
mod postgres;
mod process;
mod tool_server;

pub use checker::{CheckReport, DedupeRule, JournalChecker, Violation};
pub use client::CommandClient;
pub use clock::ManualClock;
pub use fixture::{Backend, StorageFixture, skip_unless};
pub use golden::{GoldenError, GoldenFixture};
pub use harness::AgentHarness;
pub use http_script::{RecordedRequest, Reply, ScriptedServer};
pub use kafka::{KafkaFixture, StoppedBroker};
pub use keys::change_keys;
pub use mcp_server::{
    META_AGENT_ID, META_CALL_ID, META_IDEMPOTENCY_KEY, McpBehaviour, McpRequest, McpTestServer,
};
pub use net::free_address;
pub use postgres::{Paused, PostgresFixture, Refused};
pub use process::{NodeHandle, ProcessCluster};
pub use tool_server::{Behaviour, Invocation, ToolServer};
