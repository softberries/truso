//! The LLM provider interface.

use std::future::Future;
use std::pin::Pin;

use truso_core::LlmRequest;

/// A completed LLM call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LlmResponse {
    /// Response text.
    pub text: String,
}

/// Failure of an LLM call.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LlmError {
    /// The call may succeed if retried (for example a timeout or rate limit).
    #[error("transient LLM error: {0}")]
    Transient(String),
    /// Retrying the same call will not help (for example an invalid request).
    #[error("permanent LLM error: {0}")]
    Permanent(String),
}

/// Executes LLM calls. Shared by every agent type of a node, so it must be
/// safe to call concurrently.
pub trait LlmProvider: Send + Sync + 'static {
    /// Runs one call. May be called more than once for the same request: a
    /// call whose result was not journaled is run again after a restart.
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>>;
}
