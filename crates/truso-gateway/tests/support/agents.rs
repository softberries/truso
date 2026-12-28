//! The agents no example provides: one that waits for humans, and one with a
//! context view.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::json;
use truso_core::{
    Agent, Block, ConversationPolicy, ConverseRequest, Ctx, Decision, Input, LlmOutput, LlmRequest,
    Message, Role, RollingSummariser, StopReason, Usage,
};
use truso_effects::{LlmError, LlmProvider};

/// No state.
#[derive(Serialize, Deserialize, Default, Clone)]
pub struct Stateless {}

/// No event.
#[derive(Serialize, Deserialize)]
pub enum Never {}

/// A command of [`Clerk`].
#[derive(Serialize, Deserialize)]
pub enum ClerkCmd {
    /// Opens a human wait; the runtime emits its id.
    Ask(String),
    /// Accepted; nothing is emitted.
    Hush,
}

/// Asks humans. A reply is emitted, but `"no"` is refused.
pub struct Clerk;

impl Agent for Clerk {
    const TYPE: &'static str = "clerk";
    type State = Stateless;
    type Command = ClerkCmd;
    type Event = Never;

    fn handle(_: &Stateless, input: Input<ClerkCmd>, ctx: &mut Ctx) -> Decision<Never> {
        match input {
            Input::Command(ClerkCmd::Ask(question)) => {
                ctx.await_human(&question, None);
            }
            Input::Command(ClerkCmd::Hush) => {}
            Input::HumanInput(input) if input.reply != "no" => {
                ctx.emit(&json!({"answered": input.reply}));
            }
            _ => return Decision::Reject("refused".to_owned()),
        }
        Decision::Accept(Vec::new())
    }

    fn apply(_: &mut Stateless, event: &Never) {
        match *event {}
    }
}

/// Sends each command, a text, to the LLM and emits the answer.
pub struct Talker;

impl Agent for Talker {
    const TYPE: &'static str = "talker";
    type State = Stateless;
    type Command = String;
    type Event = Never;

    fn handle(_: &Stateless, input: Input<String>, ctx: &mut Ctx) -> Decision<Never> {
        match input {
            Input::Command(text) => {
                ctx.append(Message::user(text));
                ctx.converse(ConverseRequest {
                    model: "talk".to_owned(),
                    system: None,
                    tools: Vec::new(),
                    max_tokens: 64,
                    params: serde_json::Map::new(),
                });
            }
            Input::LlmResult(result) => {
                ctx.emit(&result.text());
                ctx.append(result.output.message);
            }
            _ => return Decision::Reject("refused".to_owned()),
        }
        Decision::Accept(Vec::new())
    }

    fn apply(_: &mut Stateless, event: &Never) {
        match *event {}
    }
}

/// The model of [`policy`]'s summary calls.
const SUMMARY: &str = "summary";

/// [`Talker`]'s: its third command compacts, which writes a context view.
pub fn policy() -> ConversationPolicy {
    ConversationPolicy {
        max_input_tokens: None,
        max_turns: Some(4),
        keep_recent: 2,
        summariser: Arc::new(RollingSummariser {
            model: SUMMARY.to_owned(),
            max_tokens: 64,
        }),
        others: Vec::new(),
    }
}

/// Answers every call but the summary calls after the first, which never end.
#[derive(Default)]
pub struct SummaryOnce {
    summarised: AtomicBool,
}

impl LlmProvider for SummaryOnce {
    fn complete<'a>(
        &'a self,
        request: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        Box::pin(async move {
            if request.model == SUMMARY && self.summarised.swap(true, Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(LlmOutput {
                message: Message {
                    role: Role::Assistant,
                    content: vec![Block::Text {
                        text: "fine".to_owned(),
                    }],
                },
                stop: StopReason::EndTurn,
                usage: Usage::default(),
                model: request.model.clone(),
                latency_ms: 0,
            })
        })
    }
}
