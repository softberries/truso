//! An agent that forwards each question to an LLM and records the answer.

use serde::{Deserialize, Serialize};
use truso_core::{Agent, Ctx, Decision, Input, LlmRequest};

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
        /// The prompt sent to the LLM.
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

impl Agent for EchoLlm {
    const TYPE: &'static str = "echo-llm";
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(_state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(Cmd::Ask { text }) => {
                ctx.call_llm(LlmRequest {
                    model: "fake".to_owned(),
                    prompt: text,
                });
                Decision::Accept(vec![])
            }
            Input::LlmResult(result) => {
                ctx.emit(&Output {
                    answer: result.text.clone(),
                });
                Decision::Accept(vec![Event::Answered { text: result.text }])
            }
            _ => Decision::Reject("unsupported input".to_owned()),
        }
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
        assert_eq!(req.prompt, "hi");
        h.resolve_llm(&call, "hello")
            .resolve_llm(&call, "hello again");
        assert_eq!(h.state().answers, ["hello"]);
        assert!(h.pending_llm().is_empty());
        h.assert_replay_matches();
    }
}
