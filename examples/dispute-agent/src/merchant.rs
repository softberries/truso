//! The merchant agent: one per merchant.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use truso_core::{Agent, Ctx, Decision, Input};

use crate::config;
use crate::dispute::Outcome;

/// Id of the recurring digest timer.
const DIGEST: &str = "digest";

/// The merchant agent. Its disputes tell it when they open and close; it
/// counts them and emits a [`Digest`] every
/// [`digest_every`](crate::AppConfig::digest_every), from its first dispute
/// on.
pub struct Merchant;

/// Merchant-agent state.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct MerchantState {
    /// Ids of the open disputes.
    pub open: BTreeSet<String>,
    /// How many disputes closed.
    pub closed: u64,
    /// How many of them the card network ruled for the merchant.
    pub won: u64,
    /// How many digests were emitted.
    pub digests: u64,
    /// Whether the digest timer runs.
    pub ticking: bool,
}

/// What a dispute tells its merchant. Taken only as a message from another
/// agent, whose id is the dispute's; a client that sends one is refused.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum MerchantCommand {
    /// The dispute opened.
    DisputeOpened,
    /// The dispute closed.
    DisputeClosed {
        /// How it ended.
        outcome: Outcome,
    },
}

/// Events the merchant agent records.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum MerchantEvent {
    /// A dispute opened.
    DisputeOpened {
        /// Id of the dispute.
        dispute_id: String,
    },
    /// A dispute closed.
    DisputeClosed {
        /// Id of the dispute.
        dispute_id: String,
        /// How it ended.
        outcome: Outcome,
    },
    /// A digest was emitted.
    DigestSent,
}

/// Outputs of the merchant agent, tagged by `type`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MerchantOutput {
    /// The merchant's figures at a firing of its digest timer.
    Digest(Digest),
}

/// The figures of one digest.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Digest {
    /// Number of the digest, from 1.
    pub number: u64,
    /// Disputes open.
    pub open: u64,
    /// Disputes closed so far.
    pub closed: u64,
    /// Closed disputes the card network ruled for the merchant.
    pub won: u64,
    /// Share of the closed disputes won, in percent, rounded down; `None`
    /// while none is closed.
    pub win_rate_percent: Option<u64>,
}

impl Agent for Merchant {
    const TYPE: &'static str = "merchant";
    type State = MerchantState;
    type Command = MerchantCommand;
    type Event = MerchantEvent;

    fn handle(
        state: &MerchantState,
        input: Input<MerchantCommand>,
        ctx: &mut Ctx,
    ) -> Decision<MerchantEvent> {
        match input {
            Input::Message(message) => {
                let dispute_id = message.from.id;
                let open = state.open.contains(&dispute_id);
                match message.body {
                    MerchantCommand::DisputeOpened if !open => {
                        if !state.ticking {
                            ctx.schedule(DIGEST, config().digest_every);
                        }
                        Decision::Accept(vec![MerchantEvent::DisputeOpened { dispute_id }])
                    }
                    MerchantCommand::DisputeClosed { outcome } if open => {
                        Decision::Accept(vec![MerchantEvent::DisputeClosed {
                            dispute_id,
                            outcome,
                        }])
                    }
                    MerchantCommand::DisputeOpened => {
                        Decision::Reject("the dispute is already open".to_owned())
                    }
                    MerchantCommand::DisputeClosed { .. } => {
                        Decision::Reject("the dispute is not open".to_owned())
                    }
                }
            }
            Input::TimerFired(timer) if timer.id == DIGEST => {
                ctx.schedule(DIGEST, config().digest_every);
                ctx.emit(&MerchantOutput::Digest(Digest {
                    number: state.digests + 1,
                    open: state.open.len() as u64,
                    closed: state.closed,
                    won: state.won,
                    win_rate_percent: (state.won * 100).checked_div(state.closed),
                }));
                Decision::Accept(vec![MerchantEvent::DigestSent])
            }
            Input::Command(_) => {
                Decision::Reject("only a dispute reports to a merchant".to_owned())
            }
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }

    fn apply(state: &mut MerchantState, event: &MerchantEvent) {
        match event {
            MerchantEvent::DisputeOpened { dispute_id } => {
                state.open.insert(dispute_id.clone());
                state.ticking = true;
            }
            MerchantEvent::DisputeClosed {
                dispute_id,
                outcome,
            } => {
                state.open.remove(dispute_id);
                state.closed += 1;
                state.won += u64::from(*outcome == Outcome::Won);
            }
            MerchantEvent::DigestSent => state.digests += 1,
        }
    }
}
