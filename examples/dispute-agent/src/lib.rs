//! Truso's reference app: handles card chargebacks with two agent types.
//!
//! [`Dispute`], one agent per chargeback, gathers evidence with tools, has
//! an LLM assess it, waits for the merchant when the amount is large, and
//! submits the response to the card network. [`Merchant`], one agent per
//! merchant, counts its disputes and emits a digest at a fixed interval.
//!
//! Built with the feature `v2`, the dispute agent is at schema version 2:
//! its state holds a risk band, and it reads what version 1 wrote.

mod dispute;
mod merchant;
mod tools;
pub mod world;

use std::sync::{LazyLock, OnceLock};
use std::time::Duration;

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
