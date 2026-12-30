//! The payment system of the demo: sends chargeback events to the dispute
//! agents through the HTTP gateway, with the event's id as the idempotency
//! key, and waits until each is processed.
//!
//! ```text
//! feeder --gateway URL --token-env NAME [--count N] [--merchants M]
//!        [--duplicates] [--shuffle] [--seed S]
//! ```
//!
//! The token is read from the variable `--token-env` names and never printed.
//! Event `n` (from 0) is `evt-cb-<seed>-<n>`, of dispute `cb-<seed>-<n>`,
//! order `order-cb-<seed>-<n>` and merchant `merchant-<n % M>`, for
//! [`amount_cents`] of the dispute. `--duplicates` sends every event twice,
//! `--shuffle` in an order the seed fixes.
//!
//! One JSON line goes to stdout per send: `event_id`, `dispute_id`,
//! `merchant_id`, `amount_cents` and `outcome` (`accepted`, `duplicate`,
//! `pending`, `stored` or `error`). An `error` line also has `error`, a text,
//! and `maybe_stored`: whether the command may have been stored although the
//! send failed. `false` does not mean that nothing was: a command that was
//! rejected is stored too. The exit code is 0 only if every send ended `accepted` or
//! `duplicate`. After five sends in a row ended `error` the run stops.

use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use dispute_agent::{ChargebackEvent, Dispute, DisputeCommand, amount_cents};
use serde_json::{Value, json};
use tokio::time::timeout;
use truso_client::{Client, SendOptions, SendOutcome, Wait};
use truso_core::Agent as _;

/// How long the gateway waits for an agent to decide: long enough for a
/// partition to be taken over.
const PROCESSED: Duration = Duration::from_secs(60);
/// The deadline of one send, its retries included.
const SEND: Duration = Duration::from_secs(180);
/// How many sends in a row may end in an error before the run stops.
const MAX_ERRORS_IN_A_ROW: usize = 5;
/// The longest name `--token-env` takes. A token of the gateway is longer.
const MAX_NAME: usize = 64;

/// Reason codes of the card networks, as the events carry them.
const REASONS: [&str; 3] = ["13.1", "10.4", "4853"];

/// Sends chargeback events to the dispute agents through the gateway.
#[derive(Parser)]
struct Args {
    /// Base URL of the gateway.
    #[arg(long)]
    gateway: String,
    /// Variable holding the bearer token, which needs the role `send` on
    /// `dispute`.
    #[arg(long, value_name = "NAME")]
    token_env: String,
    /// How many chargebacks.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u64).range(1..))]
    count: u64,
    /// Over how many merchants.
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u64).range(1..))]
    merchants: u64,
    /// Send every event twice.
    #[arg(long)]
    duplicates: bool,
    /// Send out of order.
    #[arg(long)]
    shuffle: bool,
    /// Part of every id, and the order of `--shuffle`.
    #[arg(long, default_value_t = 1)]
    seed: u64,
}

/// Event `n` of the run `seed`, over `merchants` merchants.
fn event(seed: u64, n: u64, merchants: u64) -> ChargebackEvent {
    let dispute_id = format!("cb-{seed}-{n}");
    let reason = REASONS[usize::try_from(n % 3).unwrap_or_default()];
    ChargebackEvent {
        event_id: format!("evt-{dispute_id}"),
        merchant_id: format!("merchant-{}", n % merchants),
        order_id: format!("order-{dispute_id}"),
        amount_cents: amount_cents(&dispute_id),
        currency: "EUR".to_owned(),
        reason: reason.to_owned(),
        dispute_id,
    }
}

/// Puts `items` in an order `seed` fixes (Fisher-Yates over SplitMix64).
fn shuffle<T>(items: &mut [T], seed: u64) {
    let mut state = seed;
    for last in (1..items.len()).rev() {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let below = u64::try_from(last + 1).unwrap_or(u64::MAX);
        items.swap(last, usize::try_from(z % below).unwrap_or_default());
    }
}

/// Sends one event and returns its line.
async fn send(client: &Client, event: &ChargebackEvent) -> anyhow::Result<Value> {
    let command = serde_json::to_value(DisputeCommand::Open(event.clone()))?;
    let options = SendOptions::default()
        .idempotency_key(&event.event_id)
        .wait(Wait::Processed)
        .wait_timeout(PROCESSED);
    let agent = client.agent(Dispute::TYPE, &event.dispute_id);
    // The client's errors name no token, payload or id.
    let (outcome, error) = match timeout(SEND, agent.send(command, options)).await {
        Ok(Ok(SendOutcome::Accepted(_))) => ("accepted", None),
        Ok(Ok(SendOutcome::Duplicate(_))) => ("duplicate", None),
        Ok(Ok(SendOutcome::Pending(_))) => ("pending", None),
        Ok(Ok(SendOutcome::Stored(_))) => ("stored", None),
        // `maybe_stored` is also true of a connection never made, of which
        // nothing was sent.
        Ok(Err(error)) => {
            let maybe_stored = error.maybe_stored() && !error.is_connect();
            ("error", Some((error.to_string(), maybe_stored)))
        }
        // Given up on while under way.
        Err(_) => ("error", Some((format!("no answer in {SEND:?}"), true))),
    };
    let mut line = json!({
        "event_id": event.event_id,
        "dispute_id": event.dispute_id,
        "merchant_id": event.merchant_id,
        "amount_cents": event.amount_cents,
        "outcome": outcome,
    });
    if let Some((error, maybe_stored)) = error {
        line["error"] = error.into();
        line["maybe_stored"] = maybe_stored.into();
    }
    Ok(line)
}

/// The token in the variable `name`. No error quotes `name`: it may be a
/// token passed by mistake.
fn token(name: &str) -> anyhow::Result<String> {
    let plausible = name.len() <= MAX_NAME
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    anyhow::ensure!(
        plausible,
        "--token-env takes the name of a variable (letters, digits and _, at most {MAX_NAME}), \
         not a token"
    );
    std::env::var(name)
        .ok()
        .filter(|token| !token.is_empty())
        .context("the variable --token-env names holds no token")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let token = token(&args.token_env)?;
    let client = Client::new(&args.gateway, Some(&token)).context("--gateway")?;

    let copies = if args.duplicates { 2 } else { 1 };
    let mut events: Vec<ChargebackEvent> = (0..args.count)
        .flat_map(|n| std::iter::repeat_n(event(args.seed, n, args.merchants), copies))
        .collect();
    if args.shuffle {
        shuffle(&mut events, args.seed);
    }
    let mut failed = 0_usize;
    let mut errors_in_a_row = 0;
    for (sent, event) in (1..).zip(&events) {
        let line = send(&client, event).await?;
        let outcome = line["outcome"].as_str();
        if !matches!(outcome, Some("accepted" | "duplicate")) {
            failed += 1;
        }
        errors_in_a_row = if outcome == Some("error") {
            errors_in_a_row + 1
        } else {
            0
        };
        println!("{line}");
        anyhow::ensure!(
            errors_in_a_row < MAX_ERRORS_IN_A_ROW,
            "stopped after {MAX_ERRORS_IN_A_ROW} sends in a row ended in error: {} of {} sends \
             were not made",
            events.len() - sent,
            events.len()
        );
    }
    anyhow::ensure!(
        failed == 0,
        "{failed} of {} sends did not end accepted or duplicate",
        events.len()
    );
    Ok(())
}
