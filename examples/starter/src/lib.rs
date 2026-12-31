//! A greeter: it asks an LLM to greet people and counts their greetings.
//!
//! An agent is a state and two functions:
//!
//! - `handle` gets one input (a command, or the result of an earlier call)
//!   and decides what happens. It changes nothing itself: it returns events
//!   and asks for effects through `ctx`.
//! - `apply` changes the state by one event.
//!
//! The runtime writes the events to a journal. After a crash, or on another
//! node, it brings the state up to date: it starts from the node's local copy
//! if that matches the journal, else from the last snapshot, else from
//! nothing, and calls `apply` on the events after that.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use serde::{Deserialize, Serialize};
use truso_core::{Agent, CallId, Ctx, Decision, Input, LlmFailure, LlmRequest};

/// Most tokens the model may generate for one greeting.
const MAX_TOKENS: u32 = 256;

static MODEL: OnceLock<String> = OnceLock::new();

/// Sets the model the agents ask, before the node starts. Returns `false`,
/// changing nothing, if one is already set.
pub fn set_model(model: impl Into<String>) -> bool {
    MODEL.set(model.into()).is_ok()
}

/// The greeter agent. There is one [`State`] per agent id.
pub struct Greeter;

/// What one agent remembers. Your code never saves it; the runtime does.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct State {
    /// Greetings each person got, by name.
    pub greetings: BTreeMap<String, u64>,
    /// LLM calls without an answer yet, and the name each one is for.
    pub pending: BTreeMap<CallId, String>,
}

/// What others can ask of the agent, as JSON: `{"greet": "ada"}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Command {
    /// Greets the person with this name.
    Greet(String),
}

/// What happened, as written to the journal. Old events are read again on
/// every rebuild, so a change to this type must still read them.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The LLM was asked to greet `name`.
    Asked {
        /// The call, to match its result to the name.
        call: CallId,
        /// Who the greeting is for.
        name: String,
    },
    /// The LLM answered this call: one more greeting for its name.
    Greeted(CallId),
    /// This call failed for good: no greeting.
    Failed(CallId),
}

/// Output for each greeting: `{"name": "ada", "count": 1, "greeting": "..."}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Greeting {
    /// Who is greeted.
    pub name: String,
    /// Greetings this person got so far, this one included.
    pub count: u64,
    /// The text the LLM wrote.
    pub greeting: String,
}

/// Output for each failed greeting: `{"name": "ada", "error": "..."}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// Who was to be greeted.
    pub name: String,
    /// Why the LLM call failed.
    pub error: String,
}

impl Agent for Greeter {
    const TYPE: &'static str = "greeter";
    type State = State;
    type Command = Command;
    type Event = Event;

    // Only decides. `call_llm` does not call the model: the runtime first
    // records the call in the journal, with the events, and then runs it.
    // The result comes back later as an input of its own.
    fn handle(state: &State, input: Input<Command>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(Command::Greet(name)) => {
                if name.trim().is_empty() {
                    return Decision::Reject("the name is empty".to_owned());
                }
                let model = MODEL.get().map_or("fake", String::as_str);
                let prompt = format!("Write a one-line greeting for {name}.");
                let call = ctx.call_llm(LlmRequest::prompt(model, prompt, MAX_TOKENS));
                Decision::Accept(vec![Event::Asked { call, name }])
            }
            Input::LlmResult(result) => {
                let Some(name) = state.pending.get(&result.call_id) else {
                    return Decision::Reject("unknown call".to_owned());
                };
                ctx.emit(&Greeting {
                    name: name.clone(),
                    count: state.greetings.get(name).copied().unwrap_or(0) + 1,
                    greeting: result.text(),
                });
                Decision::Accept(vec![Event::Greeted(result.call_id)])
            }
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }

    // Called instead of `handle` when an LLM call failed for good.
    fn on_llm_failed(state: &State, failure: LlmFailure, ctx: &mut Ctx) -> Decision<Event> {
        if let Some(name) = state.pending.get(&failure.call_id) {
            ctx.emit(&Failure {
                name: name.clone(),
                error: failure.reason,
            });
        }
        Decision::Accept(vec![Event::Failed(failure.call_id)])
    }

    // The same events must always give the same state. So `apply` uses only
    // its arguments: no clock, no random numbers, no files, no network.
    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Asked { call, name } => {
                state.pending.insert(call.clone(), name.clone());
            }
            Event::Greeted(call) => {
                if let Some(name) = state.pending.remove(call) {
                    *state.greetings.entry(name).or_default() += 1;
                }
            }
            Event::Failed(call) => drop(state.pending.remove(call)),
        }
    }
}
