//! The LLM provider interface.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use truso_core::{LlmOutput, LlmRequest};

/// How long one attempt at an LLM call may take unless its provider says
/// otherwise ([`LlmProvider::timeout`]): 10 minutes. Requests are not
/// streamed (decision 042), so a call that generates a very large output may
/// exceed it.
pub const LLM_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Failure of an LLM call.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LlmError {
    /// The call may succeed if retried (for example a timeout or rate limit).
    #[error("transient LLM error: {reason}")]
    Transient {
        /// What went wrong.
        reason: String,
        /// How long the provider asked to wait before the next attempt, if
        /// it said.
        retry_after: Option<Duration>,
    },
    /// Retrying the same call will not help (for example an invalid request).
    #[error("permanent LLM error: {0}")]
    Permanent(String),
}

/// Executes LLM calls. Shared by every agent type of a node, so it must be
/// safe to call concurrently.
pub trait LlmProvider: Send + Sync + 'static {
    /// Runs one call. May be called more than once for the same request: a
    /// call whose result was not journaled is run again after a restart.
    /// Leaves [`LlmOutput::latency_ms`] 0: the runtime measures it.
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>>;

    /// How long one attempt may take before the runtime abandons it as a
    /// transient failure. Defaults to [`LLM_TIMEOUT`].
    fn timeout(&self) -> Duration {
        LLM_TIMEOUT
    }
}
