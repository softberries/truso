//! The tool interface.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use truso_core::{AgentId, CallId};

/// What repeating a call to a tool does, declared by the tool (decision 032).
/// The runtime picks how to recover a call whose outcome it did not record
/// from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Semantics {
    /// Running a call twice with the same idempotency key has the effect of
    /// running it once. A failed call is retried with the same key.
    Idempotent,
    /// A call must never run twice. Only the process that committed its
    /// intent runs it; a call with no recorded outcome is reported to the
    /// agent as unknown.
    AtMostOnce,
    /// Whether a call took effect can be asked with [`Tool::status`]; a call
    /// that did not is run again.
    Queryable,
}

/// One call to a tool.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    /// Id of the call; also its idempotency key.
    pub call_id: CallId,
    /// The agent that made the call.
    pub agent_id: AgentId,
    /// Arguments, already validated against the tool's schema.
    pub args: serde_json::Value,
}

impl ToolCall {
    /// The key that identifies this call across retries and restarts: its
    /// call id. A tool with side effects outside Truso passes it on, so the
    /// receiving system can drop a repeated request.
    pub fn idempotency_key(&self) -> &str {
        self.call_id.as_str()
    }
}

/// Failure of a tool call.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ToolError {
    /// The tool ran and failed, or refused the call. Terminal: the call is
    /// not retried.
    #[error("tool failed: {0}")]
    Failed(String),
    /// The call certainly did not take effect (for example the connection
    /// was refused before the request was sent).
    #[error("tool call not executed: {0}")]
    NotExecuted(String),
    /// It is unknown whether the call took effect (for example a timeout
    /// after the request was sent).
    #[error("tool call outcome unknown: {0}")]
    Ambiguous(String),
}

/// What [`Tool::status`] knows about an earlier call.
#[derive(Clone, Debug, PartialEq)]
pub enum ToolStatus {
    /// The call took effect, with this result or failure reason.
    Done(Result<serde_json::Value, String>),
    /// The call did not take effect and never will.
    NotDone,
    /// The status could not be found out, for this reason.
    Unknown(String),
}

/// A tool agents can call. Registered on a node and shared by every agent
/// type it runs, so it must be safe to call concurrently.
///
/// Every tool declares its [`Semantics`] and the JSON Schema of its
/// arguments; neither has a default, so an implementation that leaves one out
/// does not compile:
///
/// ```compile_fail
/// use std::future::Future;
/// use std::pin::Pin;
/// use truso_effects::{Tool, ToolCall, ToolError};
///
/// struct NoSemantics;
///
/// impl Tool for NoSemantics {
///     fn name(&self) -> &str {
///         "no_semantics"
///     }
///     fn schema(&self) -> serde_json::Value {
///         serde_json::json!({"type": "object"})
///     }
///     fn call<'a>(
///         &'a self,
///         _call: &'a ToolCall,
///     ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ToolError>> + Send + 'a>> {
///         Box::pin(async { Ok(serde_json::Value::Null) })
///     }
/// }
/// ```
pub trait Tool: Send + Sync + 'static {
    /// The name agents call the tool by; unique within a node.
    fn name(&self) -> &str;

    /// What repeating a call does.
    fn semantics(&self) -> Semantics;

    /// The JSON Schema the arguments of every call must satisfy. Compiled
    /// once, when the tool is registered; a schema that does not compile is
    /// a registration error. References are resolved offline: a schema can
    /// only refer to itself and to the bundled meta-schemas.
    fn schema(&self) -> serde_json::Value;

    /// The contract on how long a call can take: once this long has passed
    /// since a call started, the tool has either finished it or will never
    /// perform it. The rules for [`Semantics::Queryable`] tools rely on it
    /// (decision 034). Defaults to 30 s.
    fn timeout(&self) -> Duration {
        Duration::from_secs(30)
    }

    /// Checks the tool's own configuration, once, when it is registered
    /// ([`crate::ToolRegistry::register`]); an error fails the registration
    /// with this message. Defaults to `Ok(())`.
    fn validate(&self) -> Result<(), String> {
        Ok(())
    }

    /// Runs one call. Arguments have been validated against
    /// [`Tool::schema`].
    fn call<'a>(
        &'a self,
        call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ToolError>> + Send + 'a>>;

    /// Finds out whether `call` took effect. Asked for a
    /// [`Semantics::Queryable`] tool's call whose outcome was not recorded.
    /// Defaults to [`ToolStatus::Unknown`] with the reason
    /// `no status function`.
    fn status<'a>(
        &'a self,
        call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = ToolStatus> + Send + 'a>> {
        let _ = call;
        Box::pin(std::future::ready(ToolStatus::Unknown(
            "no status function".to_owned(),
        )))
    }
}
