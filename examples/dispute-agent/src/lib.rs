//! Truso's reference app: handles card chargebacks with two agent types.
//!
//! [`Dispute`], one agent per chargeback, gathers evidence with tools, has
//! an LLM assess it, waits for the merchant when the amount is large, and
//! submits the response to the card network. [`Merchant`], one agent per
//! merchant, counts its disputes and emits a digest at a fixed interval.
//!
//! Built with the feature `v2`, the dispute agent is at schema version 2:
//! its state holds a risk band, and it reads what version 1 wrote.

mod bounded;
mod dispute;
mod merchant;
mod tools;
pub mod world;

use std::sync::{LazyLock, OnceLock};
use std::time::Duration;

pub use bounded::Bounded;
#[cfg(feature = "v2")]
pub use dispute::RiskBand;
pub use dispute::{
    ASSESS, Assessment, ChargebackEvent, Decision, Dispute, DisputeCommand, DisputeEvent,
    DisputeOutput, DisputeReport, DisputeState, HumanReason, MerchantReply, Outcome, Stage,
};
pub use merchant::{
    Digest, Merchant, MerchantCommand, MerchantEvent, MerchantOutput, MerchantState,
};
pub use tools::{
    Cardholder, FRAUD, FraudReport, NetworkAnswer, ORDER, OrderRecord, SHIPMENT, SUBMIT,
    ShipmentRecord, TOOL_TIMEOUT, tools,
};

/// The settings of both agents, the same for every agent of a process.
///
/// Only `handle` reads them, so replay does not depend on them: a deadline
/// or timer keeps the due time it was journaled with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppConfig {
    /// How long a dispute waits for its merchant before it expires.
    pub merchant_deadline: Duration,
    /// A dispute over this amount, in cents, waits for its merchant.
    pub wait_threshold_cents: u64,
    /// Time from one digest of a merchant to the next.
    pub digest_every: Duration,
    /// Model of every LLM call.
    pub model: String,
}

/// Seven days for the merchant, a threshold of 500.00, a daily digest and
/// the model `claude-opus-5-5`.
impl Default for AppConfig {
    fn default() -> Self {
        AppConfig {
            merchant_deadline: Duration::from_secs(7 * 24 * 60 * 60),
            wait_threshold_cents: 50_000,
            digest_every: Duration::from_secs(24 * 60 * 60),
            model: "claude-opus-5-5".to_owned(),
        }
    }
}

/// The disputed amount, in cents, of the chargeback `dispute_id`. The feeder
/// builds events with it and `world` answers `/order` with it, so that the
/// evidence agrees with the case.
///
/// The number the id ends in, modulo 10, picks the class; the amount within
/// the class varies with the whole id. With the scripted model and the default
/// [`AppConfig::wait_threshold_cents`]:
///
/// - 0 and 1: 1000 to 2499, under the threshold; the model says to accept;
/// - 2 to 5: 2500 to 50000, under the threshold; fought directly;
/// - 6 to 9: 50001 to 200000, over it; the merchant is asked.
///
/// An id that ends in no number takes its class from its hash.
pub fn amount_cents(dispute_id: &str) -> u64 {
    // FNV-1a.
    let hash = dispute_id
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        });
    let stem = dispute_id.trim_end_matches(|c: char| c.is_ascii_digit());
    let number = &dispute_id[stem.len()..];
    let class = number.parse::<u64>().unwrap_or(hash) % 10;
    let threshold = AppConfig::default().wait_threshold_cents;
    let (low, high) = match class {
        0 | 1 => (1_000, world::ACCEPT_BELOW_CENTS - 1),
        2..=5 => (world::ACCEPT_BELOW_CENTS, threshold),
        _ => (threshold + 1, 200_000),
    };
    low + hash % (high - low + 1)
}

static CONFIG: OnceLock<AppConfig> = OnceLock::new();
static DEFAULT_CONFIG: LazyLock<AppConfig> = LazyLock::new(AppConfig::default);

/// Sets the configuration for the life of the process. Returns `false`,
/// changing nothing, if one is already set. Call it before the node starts:
/// until then the agents use [`AppConfig::default`].
pub fn configure(config: AppConfig) -> bool {
    CONFIG.set(config).is_ok()
}

/// The configuration in force. Reads the setting without writing it.
fn config() -> &'static AppConfig {
    CONFIG.get().unwrap_or_else(|| &DEFAULT_CONFIG)
}
