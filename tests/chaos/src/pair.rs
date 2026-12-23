//! The caller and callee agents of the message chaos tests
//! (`tests/messages.rs`): a caller sends numbered messages and asks to a
//! callee, which emits one output for each and answers every second ask.
//!
//! Included by path by the chaos node, which runs them, and by the test,
//! which builds their commands and folds their journals.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use truso_core::{Agent, AgentRef, Ctx, Decision, Input, ReplyOutcome};

/// The caller agent.
pub struct Caller;

/// Commands the caller accepts.
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum CallerCmd {
    /// Sends the callee `to` `n` messages, then one ask that times out
    /// after `timeout_ms`. Each takes the caller's next number, from 1. A
    /// round of no messages is an ask alone: it has number 0 and records no
    /// event, so that `MessageSent` is the first record of its journal that
    /// a node running another agent type cannot fold.
    Round {
        /// How many messages to send before the ask.
        n: u32,
        /// The callee, as `<agent type>/<agent id>`: the type's name is
        /// given to a node when it starts, so the agent cannot know it.
        to: String,
        /// The ask's timeout, in milliseconds.
        timeout_ms: u64,
    },
}

/// Caller state: how many messages it sent and how its asks ended.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct Calls {
    /// Messages sent, asks included: the last number taken.
    pub sent: u32,
    /// Asks answered.
    pub answered: u32,
    /// Asks rejected.
    pub rejected: u32,
    /// Asks timed out.
    pub timed_out: u32,
}

/// Events the caller records.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallerEvent {
    /// A round sent this many messages, its ask included.
    Sent(u32),
    /// An ask ended.
    Ended(End),
}

/// How an ask ended.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum End {
    /// It was answered.
    Answered,
    /// It was rejected.
    Rejected,
    /// It timed out.
    TimedOut,
}

/// What the caller emits for each reply and each timeout.
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Called {
    /// How the ask ended.
    pub end: End,
    /// The ask's id.
    pub ask: String,
    /// The number an answer holds: that of the ask it answers.
    pub number: Option<u32>,
}

/// The callee agent.
pub struct Callee;

/// Commands the callee accepts, as messages of a caller only.
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum CalleeCmd {
    /// One numbered message or ask.
    Say {
        /// Its number.
        number: u32,
        /// [`say_text`] of the number.
        text: String,
    },
}

/// Callee state: how many messages it handled.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct Handled {
    /// Messages handled, asks included.
    pub messages: u32,
    /// Asks handled; those with an even count were answered.
    pub asks: u32,
}

/// What the callee records and emits for each message.
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Heard {
    /// The sender.
    pub from: AgentRef,
    /// The message's number.
    pub number: u32,
    /// Whether it asked for a reply.
    pub ask: bool,
}

/// The callee's reply to an ask.
#[derive(Serialize, Deserialize)]
struct Answer {
    /// The ask's number.
    number: u32,
    /// [`say_text`] of the number.
    text: String,
}

/// The text of message `number`: a text found in nothing else a node
/// writes, so that a log holding it holds a message's body.
pub fn say_text(number: u32) -> String {
    format!("say-{number}-qz7")
}

impl Agent for Caller {
    const TYPE: &'static str = "caller";
    type State = Calls;
    type Command = CallerCmd;
    type Event = CallerEvent;

    fn handle(state: &Calls, input: Input<CallerCmd>, ctx: &mut Ctx) -> Decision<CallerEvent> {
        let (end, ask, number) = match input {
            Input::Command(CallerCmd::Round { n, to, timeout_ms }) => {
                let Some((agent_type, id)) = to.split_once('/') else {
                    return Decision::Reject(
                        "the callee is not <agent type>/<agent id>".to_owned(),
                    );
                };
                let say = |number| CalleeCmd::Say {
                    number,
                    text: say_text(number),
                };
                let timeout = Duration::from_millis(timeout_ms);
                if n == 0 {
                    ctx.ask(agent_type, id, &say(0), timeout);
                    return Decision::Accept(vec![]);
                }
                for i in 1..=n {
                    ctx.send(agent_type, id, &say(state.sent + i));
                }
                ctx.ask(agent_type, id, &say(state.sent + n + 1), timeout);
                return Decision::Accept(vec![CallerEvent::Sent(n + 1)]);
            }
            Input::Reply(reply) => match reply.outcome {
                ReplyOutcome::Answered(value) => match serde_json::from_value::<Answer>(value) {
                    Ok(answer) => (End::Answered, reply.ask, Some(answer.number)),
                    Err(_) => return Decision::Reject("not a callee's answer".to_owned()),
                },
                ReplyOutcome::Rejected => (End::Rejected, reply.ask, None),
            },
            Input::AskTimedOut(out) => (End::TimedOut, out.ask, None),
            _ => return Decision::Reject("unsupported input".to_owned()),
        };
        ctx.emit(&Called {
            end,
            ask: ask.0,
            number,
        });
        Decision::Accept(vec![CallerEvent::Ended(end)])
    }

    fn apply(state: &mut Calls, event: &CallerEvent) {
        match event {
            CallerEvent::Sent(n) => state.sent += n,
            CallerEvent::Ended(End::Answered) => state.answered += 1,
            CallerEvent::Ended(End::Rejected) => state.rejected += 1,
            CallerEvent::Ended(End::TimedOut) => state.timed_out += 1,
        }
    }
}

impl Agent for Callee {
    const TYPE: &'static str = "callee";
    type State = Handled;
    type Command = CalleeCmd;
    type Event = Heard;

    fn handle(state: &Handled, input: Input<CalleeCmd>, ctx: &mut Ctx) -> Decision<Heard> {
        let Input::Message(message) = input else {
            return Decision::Reject("unsupported input".to_owned());
        };
        let CalleeCmd::Say { number, .. } = message.body;
        let heard = Heard {
            from: message.from,
            number,
            ask: message.reply_to.is_some(),
        };
        if let Some(to) = message.reply_to
            && !state.asks.is_multiple_of(2)
        {
            let text = say_text(number);
            ctx.reply(&to, &Answer { number, text });
        }
        ctx.emit(&heard);
        Decision::Accept(vec![heard])
    }

    fn apply(state: &mut Handled, event: &Heard) {
        state.messages += 1;
        state.asks += u32::from(event.ask);
    }
}
