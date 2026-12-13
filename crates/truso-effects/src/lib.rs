//! Effect executors for Truso: the LLM provider interface and a fake
//! provider, and the tool interface with the registry that checks a tool
//! call before it runs.
//!
//! Executors run outside the Kafka transaction. They know nothing about
//! Kafka: the runtime journals each call's intent before handing it to a
//! provider or tool and delivers the response back to the agent as a command.

mod fake_llm;
mod llm;
mod registry;
mod tool;

pub use fake_llm::FakeLlm;
pub use llm::{LlmError, LlmProvider, LlmResponse};
pub use registry::{
    AllowList, MAX_REJECTION_REASON, RegistryError, RejectedCall, ToolRegistry, truncate_reason,
};
pub use tool::{Semantics, Tool, ToolCall, ToolError, ToolStatus};
