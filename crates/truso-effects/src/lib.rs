//! Effect executors for Truso: the LLM provider interface and a fake provider.
//!
//! Executors run outside the Kafka transaction. They know nothing about
//! Kafka: the runtime journals each call's intent before handing it to a
//! provider and delivers the response back to the agent as a command.

mod fake_llm;
mod llm;

pub use fake_llm::FakeLlm;
pub use llm::{LlmError, LlmProvider, LlmResponse};
