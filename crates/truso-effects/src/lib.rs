//! Effect executors for Truso: the LLM provider interface, a fake provider,
//! the Anthropic Messages API provider and the OpenAI-compatible Chat
//! Completions provider; the tool interface with the
//! registry that checks a tool call before it runs, and remote tools reached
//! over HTTP and over MCP (streamable HTTP).
//!
//! Executors run outside the Kafka transaction. They know nothing about
//! Kafka: the runtime journals each call's intent before handing it to a
//! provider or tool and delivers the response back to the agent as a command.

mod anthropic;
mod fake_llm;
mod http_tool;
mod llm;
mod mcp;
mod openai;
mod provider;
mod registry;
mod tool;

pub use anthropic::{ANTHROPIC_VERSION, AnthropicProvider};
pub use fake_llm::FakeLlm;
pub use http_tool::{HttpTool, HttpToolError, MAX_RESPONSE_BYTES};
pub use llm::{LLM_TIMEOUT, LlmError, LlmProvider};
pub use mcp::{
    MCP_META_AGENT_ID, MCP_META_CALL_ID, MCP_META_IDEMPOTENCY_KEY, McpError, McpOptions, McpServer,
    McpTool,
};
pub use openai::OpenAiProvider;
pub use provider::ProviderError;
pub use registry::{
    AllowList, MAX_REJECTION_REASON, RegistryError, RejectedCall, ToolRegistry, truncate_reason,
};
pub use tool::{Semantics, Tool, ToolCall, ToolError, ToolStatus};
