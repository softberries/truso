//! The HTTP tools of the dispute agent and the shapes of their answers.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use truso_effects::{HttpTool, HttpToolError, Semantics};
use url::Url;

/// Tool that looks up the disputed order; answers an [`OrderRecord`].
pub const ORDER: &str = "order";
/// Tool that looks up the order's shipment; answers a [`ShipmentRecord`].
pub const SHIPMENT: &str = "shipment";
/// Tool that scores the payment for fraud; answers a [`FraudReport`].
pub const FRAUD: &str = "fraud";
/// Tool that submits the response to the card network; answers a
/// [`NetworkAnswer`].
pub const SUBMIT: &str = "submit";

/// Timeout of every tool call. For [`SUBMIT`] it is also the time after
/// which the card network must no longer perform a request it received.
pub const TOOL_TIMEOUT: Duration = Duration::from_secs(10);

/// Answer of [`ORDER`]. Other fields are ignored.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct OrderRecord {
    /// What was ordered.
    pub item: String,
    /// What was paid, in cents.
    pub amount_cents: u64,
}

/// Answer of [`SHIPMENT`]. Other fields, the proof-of-delivery document
/// among them, are ignored: they stay in the journal's record of the call.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ShipmentRecord {
    /// Who carried the parcel.
    pub carrier: String,
    /// Whether it was delivered.
    pub delivered: bool,
}

/// The highest score a [`FraudReport`] may hold.
pub(crate) const MAX_FRAUD_SCORE: u8 = 100;

/// Answer of [`FRAUD`].
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct FraudReport {
    /// Likelihood that the payment was fraudulent, 0 to 100. A higher
    /// score is not an answer: the dispute is left to a person.
    pub score: u8,
    /// Who holds the card.
    pub cardholder: Cardholder,
}

/// Personal data of the cardholder. It is kept in the dispute's state and
/// journal only: no output, message, tool argument or LLM request holds it.
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(transparent)]
pub struct Cardholder(String);

/// Never the data.
impl fmt::Debug for Cardholder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Answer of [`SUBMIT`].
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct NetworkAnswer {
    /// The card network's reference of the submission.
    pub reference: String,
    /// Whether the card network ruled for the merchant.
    pub won: bool,
}

/// The dispute agent's tools, each posting to `<world>/<name>`.
///
/// The three lookups are [`Semantics::Idempotent`]: they change nothing, so
/// one with no recorded outcome is called again. [`SUBMIT`] is
/// [`Semantics::Queryable`]: one with no recorded outcome is first asked
/// about at `<world>/submit/status`, and sent again only if it was not
/// done.
///
/// # Errors
///
/// If `world` is not an `http` or `https` URL, or the HTTP client cannot be
/// built.
pub fn tools(world: &Url) -> Result<Vec<HttpTool>, HttpToolError> {
    let base = world.as_str().trim_end_matches('/');
    let string = || json!({"type": "string"});
    let cents = || json!({"type": "integer", "minimum": 0});
    let lookup = || object(json!({"dispute_id": string(), "order_id": string()}), &[]);
    let submission = object(
        json!({
            "dispute_id": string(),
            "amount_cents": cents(),
            "currency": string(),
            "draft": string(),
            "merchant_note": string(),
        }),
        &["merchant_note"],
    );
    let tool = |name: &str, semantics, schema| {
        HttpTool::new(name, format!("{base}/{name}"), semantics, schema)
            .map(|tool| tool.timeout(TOOL_TIMEOUT))
    };
    Ok(vec![
        tool(ORDER, Semantics::Idempotent, lookup())?,
        tool(SHIPMENT, Semantics::Idempotent, lookup())?,
        tool(FRAUD, Semantics::Idempotent, lookup())?,
        tool(SUBMIT, Semantics::Queryable, submission)?
            .status_url(format!("{base}/{SUBMIT}/status")),
    ])
}

/// JSON Schema of an object with `properties`, all required but `optional`.
fn object(properties: Value, optional: &[&str]) -> Value {
    let required: Vec<&String> = properties
        .as_object()
        .into_iter()
        .flat_map(|properties| properties.keys())
        .filter(|name| !optional.contains(&name.as_str()))
        .collect();
    json!({"type": "object", "required": required, "properties": properties})
}
