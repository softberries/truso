//! A counter agent: adds amounts and emits the new total.

use serde::{Deserialize, Serialize};
use truso_core::{Agent, Ctx, Decision, Input};

/// The counter agent.
pub struct Counter;

/// Counter state.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct State {
    /// Sum of all added amounts.
    pub value: i64,
}

/// Commands the counter accepts.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    /// Adds `amount` to the counter.
    Add {
        /// Amount to add; may be negative.
        amount: i64,
    },
}

/// Events the counter records.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// An amount was added.
    Added {
        /// Amount added.
        amount: i64,
    },
}

/// Output emitted for every accepted `Add`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Output {
    /// The counter value after the `Add`.
    pub value: i64,
}

impl Agent for Counter {
    const TYPE: &'static str = "counter";
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(Cmd::Add { amount }) => {
                ctx.emit(&Output {
                    value: state.value + amount,
                });
                Decision::Accept(vec![Event::Added { amount }])
            }
            _ => Decision::Reject("counter accepts only Add commands".to_owned()),
        }
    }

    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Added { amount } => state.value += amount,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::collection::vec;
    use proptest::prelude::*;
    use truso_core::Kind;
    use truso_testkit::AgentHarness;

    #[test]
    fn adds_and_emits() {
        let mut h = AgentHarness::<Counter>::new("acct-1");
        h.send(Cmd::Add { amount: 2 }).send(Cmd::Add { amount: 3 });
        assert_eq!(h.state().value, 5);
        assert_eq!(
            h.outputs::<Output>(),
            [Output { value: 2 }, Output { value: 5 }]
        );
        h.assert_replay_matches();
    }

    proptest! {
        #[test]
        fn replay_matches_for_any_sequence(amounts in vec(-1000i64..1000, 0..200)) {
            let mut h = AgentHarness::<Counter>::new("a");
            for a in &amounts {
                h.send(Cmd::Add { amount: *a });
            }
            prop_assert_eq!(h.state().value, amounts.iter().sum::<i64>());
            h.assert_replay_matches();
        }
    }

    #[test]
    fn garbage_command_is_rejected_and_state_unchanged() {
        let mut h = AgentHarness::<Counter>::new("a");
        h.send(Cmd::Add { amount: 1 })
            .send_raw(b"{")
            .send(Cmd::Add { amount: 1 });
        assert_eq!(h.state().value, 2);
        assert_eq!(
            h.journal()
                .iter()
                .filter(|e| e.kind() == Kind::InputRejected)
                .count(),
            1
        );
    }
}
