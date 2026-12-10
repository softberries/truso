//! The `Agent` trait and the values that flow through `handle`.

use crate::ctx::Ctx;
use crate::ids::CallId;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

/// A durable, stateful agent: a pure decision function plus a deterministic fold.
///
/// `handle` decides what happens for one input and must have no side effects:
/// time comes from [`Ctx::now`], randomness from [`Ctx::random`], and effects are
/// requested through [`Ctx`]. `apply` folds one accepted event into the state and
/// must be deterministic.
pub trait Agent: Send + Sync + 'static {
    /// Agent type name; the default for the topic name.
    const TYPE: &'static str;
    /// Schema version of this agent's payloads, recorded on every journal record.
    const SCHEMA_VERSION: u32 = 1;
    /// Agent state, rebuilt by folding events.
    type State: Serialize + DeserializeOwned + Default + Clone + Send;
    /// Commands the agent accepts.
    type Command: Serialize + DeserializeOwned + Send;
    /// Events the agent records.
    type Event: Serialize + DeserializeOwned + Send;

    /// Decides the outcome of one input against the current state.
    fn handle(
        state: &Self::State,
        input: Input<Self::Command>,
        ctx: &mut Ctx,
    ) -> Decision<Self::Event>;

    /// Folds one event into the state. Deterministic, no side effects.
    fn apply(state: &mut Self::State, event: &Self::Event);
}

/// An input delivered to [`Agent::handle`].
#[derive(Debug)]
#[non_exhaustive]
pub enum Input<C> {
    /// A command sent to the agent.
    Command(C),
    /// The result of an LLM call the agent made earlier.
    LlmResult(LlmResult),
}

/// The outcome of [`Agent::handle`].
#[derive(Debug)]
pub enum Decision<E> {
    /// The input is accepted and these events are recorded, in order.
    Accept(Vec<E>),
    /// The input is rejected for this reason; nothing is recorded but the rejection.
    Reject(String),
}

/// A request to call an LLM.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmRequest {
    /// Model name, interpreted by the provider.
    pub model: String,
    /// Prompt text.
    pub prompt: String,
}

/// The result of an LLM call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LlmResult {
    /// Id of the call this result answers.
    pub call_id: CallId,
    /// Response text.
    pub text: String,
}
