//! Test support for Truso: an in-memory agent harness, a Kafka container
//! fixture, a journal invariant checker and node processes for crash tests.

mod checker;
mod harness;
mod kafka;
mod process;

pub use checker::{CheckReport, JournalChecker, Violation};
pub use harness::AgentHarness;
pub use kafka::{CommandClient, KafkaFixture};
pub use process::{NodeHandle, ProcessCluster};
