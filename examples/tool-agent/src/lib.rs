//! An agent that calls a tool for each `Run` command and records how every
//! call ended, and the three HTTP tools it is run with.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;
use truso_core::{Agent, Ctx, Decision, Input, ToolOutcome};
use truso_effects::{HttpTool, HttpToolError, Semantics};

/// The tool-calling agent.
pub struct ToolAgent;

/// Tool-agent state.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct State {
    /// Every call made, by call id, with the outcomes it got so far, oldest
    /// first: none while pending, one when resolved, two for an unknown
    /// outcome followed by a late result.
    pub calls: BTreeMap<String, Vec<Outcome>>,
}

/// Commands the agent accepts.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    /// Calls `tool` with the arguments `{"n": n}`.
    Run {
        /// Name of the tool to call.
        tool: String,
        /// The argument passed to the tool.
        n: u64,
    },
}

/// How a call ended, as the agent records it.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// The tool returned a value.
    Ok,
    /// The call failed for good.
    Failed,
    /// The runtime refused to run the call.
    Rejected,
    /// Whether the tool ran is not known.
    Unknown,
    /// A call resolved as unknown returned a value after all.
    LateOk,
    /// A call resolved as unknown failed after all.
    LateFailed,
}

/// Events the agent records. Each `Resolved` is also emitted as an output.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A tool call was requested.
    Called {
        /// Id of the call.
        call_id: String,
    },
    /// A tool call got an outcome.
    Resolved {
        /// Id of the call.
        call_id: String,
        /// What the outcome was.
        outcome: Outcome,
    },
}

impl Agent for ToolAgent {
    const TYPE: &'static str = "tool-agent";
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(_state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        let (call_id, outcome) = match input {
            Input::Command(Cmd::Run { tool, n }) => {
                let call_id = ctx.call_tool(&tool, &json!({ "n": n }));
                return Decision::Accept(vec![Event::Called {
                    call_id: call_id.to_string(),
                }]);
            }
            Input::ToolResult(result) => {
                let outcome = match result.outcome {
                    ToolOutcome::Ok(_) => Outcome::Ok,
                    ToolOutcome::Failed(_) => Outcome::Failed,
                    ToolOutcome::Rejected(_) => Outcome::Rejected,
                    ToolOutcome::Unknown(_) => Outcome::Unknown,
                };
                (result.call_id, outcome)
            }
            Input::LateResult(late) => {
                let outcome = match late.outcome {
                    Ok(_) => Outcome::LateOk,
                    Err(_) => Outcome::LateFailed,
                };
                (late.call_id, outcome)
            }
            _ => return Decision::Reject("unsupported input".to_owned()),
        };
        let resolved = Event::Resolved {
            call_id: call_id.to_string(),
            outcome,
        };
        ctx.emit(&resolved);
        Decision::Accept(vec![resolved])
    }

    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Called { call_id } => {
                state.calls.entry(call_id.clone()).or_default();
            }
            Event::Resolved { call_id, outcome } => {
                state
                    .calls
                    .entry(call_id.clone())
                    .or_default()
                    .push(*outcome);
            }
        }
    }
}

/// The tools the agent is run with, by name, with their semantics: `idem`
/// ([`Semantics::Idempotent`]), `amo` ([`Semantics::AtMostOnce`]) and
/// `query` ([`Semantics::Queryable`]).
pub const TOOLS: [(&str, Semantics); 3] = [
    ("idem", Semantics::Idempotent),
    ("amo", Semantics::AtMostOnce),
    ("query", Semantics::Queryable),
];

/// The [`TOOLS`] as [`HttpTool`]s: each posts to `<base_url>/<name>`, and
/// `query` asks its status at `<base_url>/query/status`. Each takes the
/// arguments `{"n": <integer>}` and has the timeout `timeout`.
///
/// # Errors
///
/// If `base_url` does not make an absolute `http` or `https` URL, or the
/// HTTP client cannot be built.
pub fn http_tools(base_url: &str, timeout: Duration) -> Result<Vec<HttpTool>, HttpToolError> {
    let base_url = base_url.trim_end_matches('/');
    let schema = json!({
        "type": "object",
        "properties": { "n": { "type": "integer" } },
        "required": ["n"],
    });
    TOOLS
        .iter()
        .map(|&(name, semantics)| {
            let url = format!("{base_url}/{name}");
            let tool = HttpTool::new(name, &url, semantics, schema.clone())?.timeout(timeout);
            Ok(if semantics == Semantics::Queryable {
                tool.status_url(format!("{url}/status"))
            } else {
                tool
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use truso_core::Kind;
    use truso_testkit::AgentHarness;

    fn run(h: &mut AgentHarness<ToolAgent>, tool: &str, n: u64) -> truso_core::CallId {
        h.send(Cmd::Run {
            tool: tool.into(),
            n,
        });
        let pending = h.pending_tools();
        pending.last().expect("a pending tool call").0.clone()
    }

    #[test]
    fn run_calls_the_tool() {
        let mut h = AgentHarness::<ToolAgent>::new("t-1");
        let call = run(&mut h, "amo", 7);
        let (id, request) = h.pending_tools().remove(0);
        assert_eq!(id, call);
        assert_eq!(request.tool, "amo");
        assert_eq!(request.args, json!({"n": 7}));
        assert_eq!(h.state().calls[call.as_str()], []);
        assert!(h.outputs::<Event>().is_empty());
        h.assert_replay_matches();
    }

    #[test]
    fn each_outcome_is_recorded() {
        let mut h = AgentHarness::<ToolAgent>::new("t-1");
        let ok = run(&mut h, "idem", 1);
        h.resolve_tool(&ok, json!({"echo": 1}));
        let failed = run(&mut h, "idem", 2);
        h.fail_tool(&failed, "boom");
        let rejected = run(&mut h, "nope", 3);
        h.reject_tool(&rejected, "unknown_tool");
        let unknown = run(&mut h, "amo", 4);
        h.unknown_tool(&unknown, "owner_changed");
        assert!(h.pending_tools().is_empty());
        let expected = [
            (&ok, Outcome::Ok),
            (&failed, Outcome::Failed),
            (&rejected, Outcome::Rejected),
            (&unknown, Outcome::Unknown),
        ];
        for (call, outcome) in expected {
            assert_eq!(h.state().calls[call.as_str()], [outcome], "{call}");
        }
        let outputs: Vec<Event> = expected
            .iter()
            .map(|(call, outcome)| Event::Resolved {
                call_id: call.to_string(),
                outcome: *outcome,
            })
            .collect();
        assert_eq!(h.outputs::<Event>(), outputs);
        h.assert_replay_matches();
    }

    #[test]
    fn late_result_is_recorded() {
        let mut h = AgentHarness::<ToolAgent>::new("t-1");
        let ok = run(&mut h, "amo", 1);
        h.unknown_tool(&ok, "owner_changed")
            .resolve_tool(&ok, json!({"echo": 1}));
        let failed = run(&mut h, "amo", 2);
        h.unknown_tool(&failed, "owner_changed")
            .fail_tool(&failed, "boom")
            // At most one late result: a second one is ignored.
            .resolve_tool(&failed, json!(null));
        assert_eq!(
            h.state().calls[ok.as_str()],
            [Outcome::Unknown, Outcome::LateOk]
        );
        assert_eq!(
            h.state().calls[failed.as_str()],
            [Outcome::Unknown, Outcome::LateFailed]
        );
        let late = h
            .journal()
            .iter()
            .filter(|e| e.kind() == Kind::LateResult)
            .count();
        assert_eq!(late, 2);
        assert_eq!(
            h.outputs::<Event>().last(),
            Some(&Event::Resolved {
                call_id: failed.to_string(),
                outcome: Outcome::LateFailed
            })
        );
        h.assert_replay_matches();
    }
}
