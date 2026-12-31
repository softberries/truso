//! The bench agent: the three kinds of work a benchmark measures, against
//! the [stub](crate::stub).
//!
//! | Command | Work |
//! |---|---|
//! | [`Cmd::Step`] | adds one to the counter |
//! | [`Cmd::Ask`] | one LLM call, then adds one |
//! | [`Cmd::Flow`] | an LLM call, the tool [`TOOL`], a second LLM call, then adds one |
//!
//! Every command carries a marker, by which the stub's ledger and the
//! agent's outputs are matched to it. A command that completes emits one
//! [`Output`]; one whose LLM or tool call ends without a result emits one
//! [`FailedOutput`]. Several commands of one agent may be in flight at once.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::json;
use truso_core::{
    Agent, CallId, Ctx, Decision, Input, LlmFailure, LlmRequest, LlmResult, ToolOutcome, ToolResult,
};
use truso_effects::{HttpTool, HttpToolError, Semantics};

/// The model every LLM call asks for.
pub const MODEL: &str = "bench";
/// Name of the tool a [`Cmd::Flow`] calls.
pub const TOOL: &str = "charge";
/// Most tokens of one answer; the stub's answers are a few words.
pub(crate) const MAX_TOKENS: u32 = 64;

/// The tool [`TOOL`] served by the stub at `stub_url`, as an
/// [`Semantics::Idempotent`] tool.
///
/// # Errors
///
/// If `stub_url` does not make an absolute `http` or `https` URL, or the
/// HTTP client cannot be built.
pub fn charge_tool(stub_url: &str) -> Result<HttpTool, HttpToolError> {
    let schema = json!({
        "type": "object",
        "properties": { "marker": { "type": "string" } },
        "required": ["marker"],
    });
    let url = format!("{}/tool/charge", stub_url.trim_end_matches('/'));
    HttpTool::new(TOOL, url, Semantics::Idempotent, schema)
}

/// The bench agent.
pub struct BenchAgent;

/// Commands the agent accepts. A marker that is empty or holds whitespace is
/// rejected: the stub could not read it back from a prompt.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    /// A plain step.
    Step {
        /// What identifies the command.
        marker: String,
    },
    /// A step with one LLM call.
    Ask {
        /// What identifies the command.
        marker: String,
    },
    /// A flow of an LLM call, a tool call and an LLM call.
    Flow {
        /// What identifies the command.
        marker: String,
    },
}

/// Emitted once per completed command.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Output {
    /// The command's marker.
    pub marker: String,
    /// The counter after the command.
    pub value: i64,
}

/// Emitted when a command's LLM or tool call ended without a result; the
/// counter is unchanged. It has no `value`, which tells it from an
/// [`Output`] on the output stream.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct FailedOutput {
    /// The command's marker.
    pub marker: String,
}

/// What the call a command is waiting for is.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// The LLM call of a [`Cmd::Ask`].
    Ask,
    /// The first LLM call of a [`Cmd::Flow`].
    Plan,
    /// The tool call of a [`Cmd::Flow`].
    Charge,
    /// The second LLM call of a [`Cmd::Flow`].
    Report,
}

/// A command in flight.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Job {
    /// The command's marker.
    pub marker: String,
    /// The call it is waiting for.
    pub stage: Stage,
}

/// Bench-agent state.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct State {
    /// Commands completed.
    pub value: i64,
    /// Commands in flight, by the call each is waiting for.
    pub jobs: BTreeMap<CallId, Job>,
}

/// Events the agent records.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A [`Cmd::Step`] completed.
    Stepped,
    /// A command made a call.
    Called {
        /// The command's earlier call, now answered; none for its first.
        answered: Option<CallId>,
        /// The call it made.
        call_id: CallId,
        /// The command.
        job: Job,
    },
    /// The command waiting for this call completed.
    Completed {
        /// Its last call.
        call_id: CallId,
    },
    /// The command waiting for this call failed.
    Failed {
        /// The call that ended without a result.
        call_id: CallId,
    },
}

/// Emits the output of a command completing against `state`.
fn complete(state: &State, marker: String, ctx: &mut Ctx) {
    ctx.emit(&Output {
        marker,
        value: state.value + 1,
    });
}

/// Calls the LLM for the command `marker`, the `position`th time.
fn call_llm(ctx: &mut Ctx, marker: &str, position: u32) -> CallId {
    let prompt = format!("bench {marker} {position}");
    ctx.call_llm(LlmRequest::prompt(MODEL, prompt, MAX_TOKENS))
}

/// Ends the command waiting for `call_id`, if there is one, as failed.
fn fail(state: &State, call_id: CallId, ctx: &mut Ctx) -> Decision<Event> {
    let Some(job) = state.jobs.get(&call_id) else {
        return Decision::Accept(vec![]);
    };
    ctx.emit(&FailedOutput {
        marker: job.marker.clone(),
    });
    Decision::Accept(vec![Event::Failed { call_id }])
}

fn command(state: &State, command: Cmd, ctx: &mut Ctx) -> Decision<Event> {
    let (Cmd::Step { marker } | Cmd::Ask { marker } | Cmd::Flow { marker }) = &command;
    if marker.is_empty() || marker.contains(char::is_whitespace) {
        return Decision::Reject("unusable marker".to_owned());
    }
    let (marker, stage) = match command {
        Cmd::Step { marker } => {
            complete(state, marker, ctx);
            return Decision::Accept(vec![Event::Stepped]);
        }
        Cmd::Ask { marker } => (marker, Stage::Ask),
        Cmd::Flow { marker } => (marker, Stage::Plan),
    };
    let call_id = call_llm(ctx, &marker, 1);
    Decision::Accept(vec![Event::Called {
        answered: None,
        call_id,
        job: Job { marker, stage },
    }])
}

fn llm_answered(state: &State, result: LlmResult, ctx: &mut Ctx) -> Decision<Event> {
    let answered = result.call_id;
    let Some(job) = state.jobs.get(&answered) else {
        return Decision::Accept(vec![]);
    };
    let marker = job.marker.clone();
    match job.stage {
        Stage::Ask | Stage::Report => {
            complete(state, marker, ctx);
            Decision::Accept(vec![Event::Completed { call_id: answered }])
        }
        Stage::Plan => {
            let call_id = ctx.call_tool(TOOL, &json!({ "marker": marker }));
            Decision::Accept(vec![Event::Called {
                answered: Some(answered),
                call_id,
                job: Job {
                    marker,
                    stage: Stage::Charge,
                },
            }])
        }
        // The job waits for its tool, not for an LLM.
        Stage::Charge => Decision::Accept(vec![]),
    }
}

fn tool_answered(state: &State, result: ToolResult, ctx: &mut Ctx) -> Decision<Event> {
    let answered = result.call_id;
    // A failed, refused or unknown outcome is final: nothing more arrives
    // that would complete the command.
    if !matches!(result.outcome, ToolOutcome::Ok(_)) {
        return fail(state, answered, ctx);
    }
    let Some(job) = state.jobs.get(&answered) else {
        return Decision::Accept(vec![]);
    };
    let marker = job.marker.clone();
    let call_id = call_llm(ctx, &marker, 2);
    Decision::Accept(vec![Event::Called {
        answered: Some(answered),
        call_id,
        job: Job {
            marker,
            stage: Stage::Report,
        },
    }])
}

impl Agent for BenchAgent {
    const TYPE: &'static str = "bench";
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(cmd) => command(state, cmd, ctx),
            Input::LlmResult(result) => llm_answered(state, result, ctx),
            Input::ToolResult(result) => tool_answered(state, result, ctx),
            // Its command has already failed.
            Input::LateResult(_) => Decision::Accept(vec![]),
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }

    fn on_llm_failed(state: &State, failure: LlmFailure, ctx: &mut Ctx) -> Decision<Event> {
        fail(state, failure.call_id, ctx)
    }

    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Stepped => state.value += 1,
            Event::Called {
                answered,
                call_id,
                job,
            } => {
                if let Some(answered) = answered {
                    state.jobs.remove(answered);
                }
                state.jobs.insert(call_id.clone(), job.clone());
            }
            Event::Completed { call_id } => {
                state.jobs.remove(call_id);
                state.value += 1;
            }
            Event::Failed { call_id } => {
                state.jobs.remove(call_id);
            }
        }
    }
}
