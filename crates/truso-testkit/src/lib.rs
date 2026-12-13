//! Test support for Truso: an in-memory agent harness, a Kafka container
//! fixture, a journal invariant checker, node processes for crash tests, a
//! manual clock for nodes and an HTTP tool server that logs every call.

mod checker;
mod clock;
mod harness;
mod kafka;
mod process;
mod tool_server;

pub use checker::{CheckReport, JournalChecker, Violation};
pub use clock::ManualClock;
pub use harness::AgentHarness;
pub use kafka::{CommandClient, KafkaFixture};
pub use process::{NodeHandle, ProcessCluster};
pub use tool_server::{Behaviour, Invocation, ToolServer};
