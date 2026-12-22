//! The waiter agent of the timer and wait chaos tests (`tests/waits.rs`):
//! schedules timers, asks a human once, and emits one output for each
//! firing, accepted reply and timeout.
//!
//! Included by path by the chaos node, which runs it, and by the test, which
//! builds its commands and folds its journals.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;
use truso_core::{Agent, Ctx, Decision, Input};

/// The waiter agent.
pub struct Waiter;

/// Commands the agent accepts.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    /// Schedules the timers [`timer_id`]`(1)` to `(timers)`, the `i`-th due
    /// `i * delay_ms` after the command, and opens one wait that times out
    /// `timeout_ms` after it. Records no event.
    Arm {
        /// How many timers to schedule.
        timers: u32,
        /// The first timer's delay and the time between two, in
        /// milliseconds.
        delay_ms: u64,
        /// The wait's timeout, in milliseconds.
        timeout_ms: u64,
    },
}

/// The id of the `i`-th timer of an `Arm`, from 1: a text found in no other
/// text a node writes unless that text holds a timer id.
pub fn timer_id(i: u32) -> String {
    format!("tick-{i}-qz7")
}

/// What an input of the agent was: the `what` of its [`Note`], and the event
/// recorded for it.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum What {
    /// A timer fired.
    Fired,
    /// A reply was accepted.
    Answered,
    /// The wait timed out.
    TimedOut,
}

/// What each firing, accepted reply and timeout emits.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Note {
    /// What it was.
    pub what: What,
    /// The timer id, or the wait id.
    pub id: String,
}

/// Waiter state: how many of each input it accepted.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct Counts {
    /// Timers fired.
    pub fired: u32,
    /// Replies accepted.
    pub answered: u32,
    /// Waits timed out.
    pub timed_out: u32,
}

/// Emits the [`Note`] of an input and records it.
fn note(ctx: &mut Ctx, what: What, id: String) -> Decision<What> {
    ctx.emit(&Note { what, id });
    Decision::Accept(vec![what])
}

impl Agent for Waiter {
    const TYPE: &'static str = "waiter";
    type State = Counts;
    type Command = Cmd;
    type Event = What;

    fn handle(_state: &Counts, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<What> {
        match input {
            Input::Command(Cmd::Arm {
                timers,
                delay_ms,
                timeout_ms,
            }) => {
                for i in 1..=timers {
                    let after = Duration::from_millis(delay_ms.saturating_mul(u64::from(i)));
                    ctx.schedule(&timer_id(i), after);
                }
                ctx.await_human(
                    &json!({"approve": timers}),
                    Some(Duration::from_millis(timeout_ms)),
                );
                Decision::Accept(vec![])
            }
            Input::TimerFired(fired) => note(ctx, What::Fired, fired.id),
            Input::HumanInput(input) => note(ctx, What::Answered, input.wait.0),
            Input::WaitTimedOut(out) => note(ctx, What::TimedOut, out.wait.0),
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }

    fn apply(state: &mut Counts, event: &What) {
        match event {
            What::Fired => state.fired += 1,
            What::Answered => state.answered += 1,
            What::TimedOut => state.timed_out += 1,
        }
    }
}
