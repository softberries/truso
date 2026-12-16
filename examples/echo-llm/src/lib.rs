//! An agent that forwards each question to an LLM and records the answer.

use serde::{Deserialize, Serialize};
use truso_core::{Agent, Ctx, Decision, Input, LlmFailure, LlmRequest};

/// Most tokens the agent asks the model to generate per answer.
pub const MAX_TOKENS: u32 = 1024;

/// The echo-LLM agent.
pub struct EchoLlm;

/// Echo-LLM state.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct State {
    /// Answers received so far, oldest first.
    pub answers: Vec<String>,
}

/// Commands the agent accepts.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    /// Asks the LLM `text`.
    Ask {
        /// The text of the user message sent to the LLM.
        text: String,
    },
}

/// Events the agent records.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The LLM answered.
    Answered {
        /// The answer text.
        text: String,
    },
}

/// Output emitted when the LLM answers.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Output {
    /// The answer text.
    pub answer: String,
}

/// Output emitted when an LLM call fails for good: `{"failed": "<call id>"}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct FailedOutput {
    /// Id of the call that failed.
    pub failed: String,
}

impl Agent for EchoLlm {
    const TYPE: &'static str = "echo-llm";
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(_state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(Cmd::Ask { text }) => {
                ctx.call_llm(LlmRequest::prompt("fake", text, MAX_TOKENS));
                Decision::Accept(vec![])
            }
            Input::LlmResult(result) => {
                let text = result.text();
                ctx.emit(&Output {
                    answer: text.clone(),
                });
                Decision::Accept(vec![Event::Answered { text }])
            }
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }

    fn on_llm_failed(_state: &State, failure: LlmFailure, ctx: &mut Ctx) -> Decision<Event> {
        ctx.emit(&FailedOutput {
            failed: failure.call_id.to_string(),
        });
        Decision::Accept(vec![])
    }

    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Answered { text } => state.answers.push(text.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use truso_testkit::AgentHarness;

    #[test]
    fn asks_then_answers_once() {
        let mut h = AgentHarness::<EchoLlm>::new("chat-1");
        h.send(Cmd::Ask { text: "hi".into() });
        let (call, req) = h.pending_llm().remove(0);
        assert_eq!(req, LlmRequest::prompt("fake", "hi", MAX_TOKENS));
        h.resolve_llm(&call, "hello")
            .resolve_llm(&call, "hello again");
        assert_eq!(h.state().answers, ["hello"]);
        assert!(h.pending_llm().is_empty());
        h.assert_replay_matches();
    }

    #[test]
    fn failed_call_emits_its_id_and_is_no_longer_pending() {
        let mut h = AgentHarness::<EchoLlm>::new("chat-1");
        h.send(Cmd::Ask { text: "hi".into() });
        let (call, _) = h.pending_llm().remove(0);
        h.fail_llm(&call, "down").resolve_llm(&call, "late");
        assert_eq!(
            h.outputs::<FailedOutput>(),
            [FailedOutput {
                failed: call.to_string()
            }]
        );
        assert!(h.state().answers.is_empty());
        assert!(h.pending_llm().is_empty());
        h.assert_replay_matches();
    }
}
