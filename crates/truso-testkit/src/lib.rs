//! Test support for Truso: an in-memory agent harness, a Kafka container
//! fixture, a journal invariant checker, node processes for crash tests and
//! a manual clock for nodes.

mod checker;
mod clock;
mod harness;
mod kafka;
mod process;

pub use checker::{CheckReport, JournalChecker, Violation};
pub use clock::ManualClock;
pub use harness::AgentHarness;
pub use kafka::{CommandClient, KafkaFixture};
pub use process::{NodeHandle, ProcessCluster};
