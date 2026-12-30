//! The dispute agent: one per chargeback.

use std::collections::BTreeMap;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
#[cfg(feature = "v2")]
use truso_core::SchemaError;
use truso_core::{
    Agent, Block, CallId, ConverseRequest, Ctx, Decision as Decided, Input, LlmFailure, LlmOutput,
    LlmRequest, Message, StopReason, ToolOutcome, ToolSpec, WaitId,
};

use crate::config;
use crate::merchant::{Merchant, MerchantCommand};
use crate::tools::{
    FRAUD, FraudReport, MAX_FRAUD_SCORE, NetworkAnswer, ORDER, OrderRecord, SHIPMENT, SUBMIT,
    ShipmentRecord,
};

/// Name of the tool the model must call to return its [`Assessment`]. It is
/// never run: its arguments are the answer.
pub const ASSESS: &str = "assess";

/// Most tokens the model may generate per call.
const MAX_TOKENS: u32 = 4096;

/// System text of the assessment call.
const ASSESS_SYSTEM: &str = "You assess card chargebacks for the merchant. The user message is \
the case file, as JSON. Decide whether the merchant should fight the chargeback or accept it, \
and call the tool `assess` exactly once with your decision, your reasons and the draft of the \
response to the card network. Write the draft even if you recommend accepting: the merchant may \
decide otherwise. Do not answer in text.";

/// System text of an answer to a merchant's note, before the case file.
const NOTE_SYSTEM: &str = "You answer a merchant's questions about one card chargeback, briefly \
and only from the case file below and the conversation. The case file, as JSON:";

/// The dispute agent. Its id is the dispute's id.
pub struct Dispute;

/// A payment event that opens a dispute.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct ChargebackEvent {
    /// Id of the event.
    pub event_id: String,
    /// Id of the dispute; must be the id of the agent it is sent to.
    pub dispute_id: String,
    /// Id of the merchant charged back.
    pub merchant_id: String,
    /// Id of the disputed order.
    pub order_id: String,
    /// Disputed amount, in cents.
    pub amount_cents: u64,
    /// Currency of the amount.
    pub currency: String,
    /// The cardholder's bank's reason, as a code.
    pub reason: String,
}

/// Commands the dispute agent accepts.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum DisputeCommand {
    /// Opens the dispute. Rejected if it is open already.
    Open(ChargebackEvent),
    /// Asks the model a question about the case, in a conversation the
    /// dispute keeps; answered with [`DisputeOutput::NoteAnswered`].
    /// Rejected while the answer to an earlier note is pending.
    MerchantNote {
        /// The text of the note.
        text: String,
    },
    /// Emits [`DisputeOutput::Report`]; changes nothing.
    Report,
}

/// What to do about a chargeback.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    /// Contest it with the card network.
    Fight,
    /// Let it stand.
    Accept,
}

/// The model's assessment of the evidence: the arguments of [`ASSESS`].
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Assessment {
    /// What the model recommends.
    pub decision: Decision,
    /// Why.
    pub reasons: Vec<String>,
    /// Draft of the response to the card network; not blank.
    pub draft: String,
}

/// A merchant's reply to the wait of [`DisputeOutput::NeedsMerchant`]:
/// `{"decision": "fight" | "accept", "note": <text, optional>}`. Any other
/// reply is rejected and the wait stays open.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct MerchantReply {
    /// What the merchant decided.
    pub decision: Decision,
    /// Text to submit beside the draft.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// How far a dispute is.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    /// Not opened yet.
    #[default]
    New,
    /// Waiting for the lookups.
    Gathering,
    /// Waiting for the model's assessment.
    Assessing,
    /// Waiting for the merchant.
    AwaitingMerchant,
    /// Waiting for the card network.
    Submitting,
    /// Ended; see [`Outcome`].
    Closed,
}

/// How a dispute ended.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// Fought, and the card network ruled for the merchant.
    Won,
    /// Fought, and the card network ruled against the merchant.
    Lost,
    /// The chargeback was accepted.
    Accepted,
    /// The merchant did not reply in time.
    Expired,
    /// The agent could not finish it: it is left to a person.
    NeedsHuman,
}

/// Why a dispute is left to a person. A fixed code: what the tool or the
/// model said may hold personal data and is only in the journal.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HumanReason {
    /// A lookup failed, or its answer has another shape.
    EvidenceUnavailable,
    /// The model did not answer with one well-formed [`ASSESS`] call.
    AssessmentUnusable,
    /// The assessment call failed for good.
    AssessmentFailed,
    /// The submission was reported as failed: the card network refused it, it
    /// could not be sent, or its answer could not be taken, such as one that is
    /// too large. In the last case the response may have been filed, and the
    /// reason alone does not tell the cases apart: ask the network before
    /// sending again.
    SubmissionFailed,
    /// Whether the submission was performed is not known, or its answer has
    /// another shape.
    SubmissionUnknown,
}

/// How risky the payment was, from its fraud score (schema version 2).
#[cfg(feature = "v2")]
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RiskBand {
    /// A score under 30.
    Low,
    /// A score from 30 to 69.
    Medium,
    /// A score of 70 or more.
    High,
}

#[cfg(feature = "v2")]
impl RiskBand {
    /// The band of a fraud score.
    fn of(score: u64) -> RiskBand {
        match score {
            0..30 => RiskBand::Low,
            30..70 => RiskBand::Medium,
            _ => RiskBand::High,
        }
    }
}

/// Dispute-agent state. The conversation about merchant notes is kept by
/// the runtime ([`Ctx::conversation`]).
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
pub struct DisputeState {
    /// How far the dispute is.
    pub stage: Stage,
    /// The event that opened it.
    pub case: Option<ChargebackEvent>,
    /// Tool calls without an outcome yet: call id to tool name.
    pub calls: BTreeMap<CallId, String>,
    /// What [`ORDER`] answered.
    pub order: Option<OrderRecord>,
    /// What [`SHIPMENT`] answered.
    pub shipment: Option<ShipmentRecord>,
    /// What [`FRAUD`] answered.
    pub fraud: Option<FraudReport>,
    /// The band of the fraud score; set with `fraud`.
    #[cfg(feature = "v2")]
    pub risk_band: Option<RiskBand>,
    /// The pending assessment call.
    pub assess_call: Option<CallId>,
    /// The model's assessment.
    pub assessment: Option<Assessment>,
    /// The open wait for the merchant.
    pub wait: Option<WaitId>,
    /// The merchant's reply.
    pub reply: Option<MerchantReply>,
    /// What was decided.
    pub decision: Option<Decision>,
    /// What the card network answered.
    pub submission: Option<NetworkAnswer>,
    /// How the dispute ended.
    pub outcome: Option<Outcome>,
    /// Why it was left to a person, if it was; a late failure turns
    /// [`HumanReason::SubmissionUnknown`] into
    /// [`HumanReason::SubmissionFailed`].
    pub human_reason: Option<HumanReason>,
    /// The pending call that answers a merchant's note.
    pub note_call: Option<CallId>,
    /// How many merchant notes were taken.
    pub notes: u64,
}

/// Events the dispute agent records.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum DisputeEvent {
    /// The dispute opened and its lookups were requested.
    Opened {
        /// The event that opened it.
        case: ChargebackEvent,
        /// The lookups: call id to tool name.
        calls: BTreeMap<CallId, String>,
    },
    /// [`ORDER`] answered.
    OrderFound {
        /// Id of the call.
        call_id: CallId,
        /// Its answer.
        order: OrderRecord,
    },
    /// [`SHIPMENT`] answered.
    ShipmentFound {
        /// Id of the call.
        call_id: CallId,
        /// Its answer.
        shipment: ShipmentRecord,
    },
    /// [`FRAUD`] answered.
    FraudScored {
        /// Id of the call.
        call_id: CallId,
        /// Its answer.
        report: FraudReport,
        /// The band of its score.
        #[cfg(feature = "v2")]
        risk_band: RiskBand,
    },
    /// The model was asked to assess the evidence.
    AssessmentRequested {
        /// Id of the call.
        call_id: CallId,
    },
    /// The model assessed the evidence.
    Assessed {
        /// Its assessment.
        assessment: Assessment,
    },
    /// The merchant was asked to decide.
    MerchantAsked {
        /// The wait for the reply.
        wait: WaitId,
    },
    /// The merchant replied.
    MerchantReplied {
        /// The reply.
        reply: MerchantReply,
    },
    /// The dispute was decided.
    Decided {
        /// The decision.
        decision: Decision,
    },
    /// The response was sent to the card network.
    SubmissionRequested {
        /// Id of the call.
        call_id: CallId,
    },
    /// The card network answered.
    Submitted {
        /// Its answer.
        answer: NetworkAnswer,
    },
    /// The merchant did not reply in time.
    Expired,
    /// The dispute was left to a person.
    HandedOver {
        /// Why.
        reason: HumanReason,
    },
    /// The card network's answer to a submission reported unknown came after
    /// all. The dispute stays with its person.
    AnsweredLate {
        /// The answer.
        answer: NetworkAnswer,
    },
    /// A submission reported unknown was later reported as failed. The dispute
    /// stays with its person.
    RefusedLate,
    /// The model was asked to answer a merchant's note.
    NoteAsked {
        /// Id of the call.
        call_id: CallId,
    },
    /// The call answering a merchant's note ended.
    NoteClosed,
}

/// Outputs of the dispute agent, tagged by `type`
/// (`{"type":"decided","decision":"fight"}`).
///
/// Beside [`DisputeOutput::NeedsMerchant`] the runtime emits its own output
/// for the wait, `{"wait": <id>, "request": …}`, which has no `type`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DisputeOutput {
    /// The dispute opened.
    Opened,
    /// Every lookup answered.
    EvidenceGathered,
    /// The merchant must decide, with a [`MerchantReply`].
    NeedsMerchant {
        /// The wait to reply to.
        wait_id: WaitId,
        /// Seconds until the dispute expires.
        deadline_s: u64,
    },
    /// The merchant replied.
    MerchantReplied,
    /// The dispute was decided.
    Decided {
        /// The decision.
        decision: Decision,
    },
    /// The card network answered the submission.
    Submitted,
    /// The merchant did not reply in time.
    Expired,
    /// The dispute is left to a person.
    NeedsHuman {
        /// Why.
        reason: HumanReason,
    },
    /// The answer to a merchant's note.
    NoteAnswered {
        /// The answer; `None` if the call failed or the model gave none.
        answer: Option<String>,
    },
    /// The state summary asked for with [`DisputeCommand::Report`].
    Report(DisputeReport),
}

/// Summary of a dispute's state, without the cardholder's data.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DisputeReport {
    /// Id of the dispute.
    pub dispute_id: String,
    /// Id of its merchant.
    pub merchant_id: String,
    /// Disputed amount, in cents.
    pub amount_cents: u64,
    /// Currency of the amount.
    pub currency: String,
    /// How far the dispute is.
    pub stage: Stage,
    /// How it ended.
    pub outcome: Option<Outcome>,
    /// Why it was left to a person, if it was; a late failure turns
    /// [`HumanReason::SubmissionUnknown`] into
    /// [`HumanReason::SubmissionFailed`].
    pub human_reason: Option<HumanReason>,
    /// The lookups that answered, by tool name.
    pub evidence: Vec<String>,
    /// The payment's fraud score.
    pub fraud_score: Option<u8>,
    /// The band of the fraud score.
    #[cfg(feature = "v2")]
    pub risk_band: Option<RiskBand>,
    /// What the model recommended.
    pub recommendation: Option<Decision>,
    /// The model's reasons.
    pub reasons: Vec<String>,
    /// What was decided.
    pub decision: Option<Decision>,
    /// What the card network answered to the submission, also if it answered
    /// after the dispute was left to a person.
    pub submission: Option<NetworkAnswer>,
    /// How many merchant notes were taken.
    pub notes: u64,
}

impl DisputeState {
    /// The summary of this state, opened by `case`.
    fn report(&self, case: &ChargebackEvent) -> DisputeReport {
        let evidence = [
            (ORDER, self.order.is_some()),
            (SHIPMENT, self.shipment.is_some()),
            (FRAUD, self.fraud.is_some()),
        ];
        DisputeReport {
            dispute_id: case.dispute_id.clone(),
            merchant_id: case.merchant_id.clone(),
            amount_cents: case.amount_cents,
            currency: case.currency.clone(),
            stage: self.stage,
            outcome: self.outcome,
            human_reason: self.human_reason,
            evidence: evidence
                .into_iter()
                .filter(|(_, answered)| *answered)
                .map(|(tool, _)| tool.to_owned())
                .collect(),
            fraud_score: self.fraud.as_ref().map(|fraud| fraud.score),
            #[cfg(feature = "v2")]
            risk_band: self.risk_band,
            recommendation: self.assessment.as_ref().map(|a| a.decision),
            reasons: self
                .assessment
                .as_ref()
                .map(|a| a.reasons.clone())
                .unwrap_or_default(),
            decision: self.decision,
            submission: self.submission.clone(),
            notes: self.notes,
        }
    }

    /// What the model is told about the case, as JSON: never the
    /// cardholder.
    fn case_file(&self, case: &ChargebackEvent) -> String {
        json!({
            "dispute_id": case.dispute_id,
            "merchant_id": case.merchant_id,
            "order_id": case.order_id,
            "amount_cents": case.amount_cents,
            "currency": case.currency,
            "reason": case.reason,
            "order": self.order,
            "shipment": self.shipment,
            "fraud_score": self.fraud.as_ref().map(|fraud| fraud.score),
            "decision": self.decision,
            "outcome": self.outcome,
        })
        .to_string()
    }
}

impl Agent for Dispute {
    const TYPE: &'static str = "dispute";
    const SCHEMA_VERSION: u32 = if cfg!(feature = "v2") { 2 } else { 1 };
    type State = DisputeState;
    type Command = DisputeCommand;
    type Event = DisputeEvent;

    fn handle(
        state: &DisputeState,
        input: Input<DisputeCommand>,
        ctx: &mut Ctx,
    ) -> Decided<DisputeEvent> {
        let Some(case) = &state.case else {
            return match input {
                Input::Command(DisputeCommand::Open(case)) => open(case, ctx),
                _ => reject("the dispute is not open"),
            };
        };
        match input {
            Input::Command(DisputeCommand::Open(_)) => reject("the dispute is already open"),
            Input::Command(DisputeCommand::MerchantNote { text }) => {
                if ctx.conversation_busy() {
                    return reject("the answer to a note is pending");
                }
                ctx.append(Message::user(text));
                let call_id = ctx.converse(ConverseRequest {
                    model: config().model.clone(),
                    system: Some(format!("{NOTE_SYSTEM}\n{}", state.case_file(case))),
                    tools: Vec::new(),
                    max_tokens: MAX_TOKENS,
                    params: Map::new(),
                });
                Decided::Accept(vec![DisputeEvent::NoteAsked { call_id }])
            }
            Input::Command(DisputeCommand::Report) => {
                ctx.emit(&DisputeOutput::Report(state.report(case)));
                Decided::Accept(vec![])
            }
            Input::ToolResult(result) => match state.stage {
                Stage::Gathering => evidence(state, case, result.call_id, result.outcome, ctx),
                Stage::Submitting => submitted(case, result.outcome, ctx),
                // A lookup of a dispute already left to a person.
                _ => Decided::Accept(vec![]),
            },
            Input::LateResult(late) => late_answer(state, case, late.outcome, ctx),
            Input::LlmResult(result) if state.note_call.as_ref() == Some(&result.call_id) => {
                note_answered(Some(result.output), ctx)
            }
            Input::LlmResult(result) if state.assess_call.as_ref() == Some(&result.call_id) => {
                match assessment(&result.output) {
                    Some(assessment) => assessed(case, assessment, ctx),
                    None => hand_over(case, HumanReason::AssessmentUnusable, ctx),
                }
            }
            Input::HumanInput(input) if state.wait.as_ref() == Some(&input.wait) => {
                // The error's text may quote the reply: not kept.
                let (Ok(reply), Some(assessment)) = (
                    serde_json::from_value::<MerchantReply>(input.reply),
                    &state.assessment,
                ) else {
                    return reject("the reply is not a merchant's decision");
                };
                ctx.emit(&DisputeOutput::MerchantReplied);
                let decision = reply.decision;
                let note = reply.note.clone();
                let mut events = vec![DisputeEvent::MerchantReplied { reply }];
                events.extend(decide(case, decision, &assessment.draft, note, ctx));
                Decided::Accept(events)
            }
            Input::WaitTimedOut(timed_out) if state.wait.as_ref() == Some(&timed_out.wait) => {
                ctx.emit(&DisputeOutput::Expired);
                tell_closed(case, Outcome::Expired, ctx);
                Decided::Accept(vec![DisputeEvent::Expired])
            }
            _ => reject("unsupported input"),
        }
    }

    fn on_llm_failed(
        state: &DisputeState,
        failure: LlmFailure,
        ctx: &mut Ctx,
    ) -> Decided<DisputeEvent> {
        if state.note_call.as_ref() == Some(&failure.call_id) {
            return note_answered(None, ctx);
        }
        match &state.case {
            Some(case) if state.assess_call.as_ref() == Some(&failure.call_id) => {
                hand_over(case, HumanReason::AssessmentFailed, ctx)
            }
            _ => Decided::Accept(vec![]),
        }
    }

    fn apply(state: &mut DisputeState, event: &DisputeEvent) {
        match event {
            DisputeEvent::Opened { case, calls } => {
                state.stage = Stage::Gathering;
                state.case = Some(case.clone());
                state.calls.clone_from(calls);
            }
            DisputeEvent::OrderFound { call_id, order } => {
                state.calls.remove(call_id);
                state.order = Some(order.clone());
            }
            DisputeEvent::ShipmentFound { call_id, shipment } => {
                state.calls.remove(call_id);
                state.shipment = Some(shipment.clone());
            }
            DisputeEvent::FraudScored {
                call_id,
                report,
                #[cfg(feature = "v2")]
                risk_band,
            } => {
                state.calls.remove(call_id);
                state.fraud = Some(report.clone());
                #[cfg(feature = "v2")]
                {
                    state.risk_band = Some(*risk_band);
                }
            }
            DisputeEvent::AssessmentRequested { call_id } => {
                state.stage = Stage::Assessing;
                state.assess_call = Some(call_id.clone());
            }
            DisputeEvent::Assessed { assessment } => {
                state.assess_call = None;
                state.assessment = Some(assessment.clone());
            }
            DisputeEvent::MerchantAsked { wait } => {
                state.stage = Stage::AwaitingMerchant;
                state.wait = Some(wait.clone());
            }
            DisputeEvent::MerchantReplied { reply } => {
                state.wait = None;
                state.reply = Some(reply.clone());
            }
            DisputeEvent::Decided { decision } => {
                state.decision = Some(*decision);
                if *decision == Decision::Accept {
                    close(state, Outcome::Accepted);
                }
            }
            DisputeEvent::SubmissionRequested { call_id } => {
                state.stage = Stage::Submitting;
                state.calls.insert(call_id.clone(), SUBMIT.to_owned());
            }
            DisputeEvent::Submitted { answer } => {
                state.submission = Some(answer.clone());
                close(state, outcome_of(answer));
            }
            DisputeEvent::Expired => close(state, Outcome::Expired),
            DisputeEvent::HandedOver { reason } => {
                state.human_reason = Some(*reason);
                close(state, Outcome::NeedsHuman);
            }
            DisputeEvent::AnsweredLate { answer } => state.submission = Some(answer.clone()),
            DisputeEvent::RefusedLate => state.human_reason = Some(HumanReason::SubmissionFailed),
            DisputeEvent::NoteAsked { call_id } => {
                state.note_call = Some(call_id.clone());
                state.notes += 1;
            }
            DisputeEvent::NoteClosed => state.note_call = None,
        }
    }

    /// Version 1 to 2: adds `risk_band` to `FraudScored`.
    #[cfg(feature = "v2")]
    fn upcast_event(_from: u32, mut event: Value) -> Result<Value, SchemaError> {
        if let Some(scored) = event.get_mut("FraudScored") {
            let band = band_of(&scored["report"])?;
            scored["risk_band"] = band;
        }
        Ok(event)
    }

    /// Version 1 to 2: adds `risk_band`, from the fraud report if there is
    /// one.
    #[cfg(feature = "v2")]
    fn migrate_state(_from: u32, mut state: Value) -> Result<Option<Value>, SchemaError> {
        if !state.is_object() {
            return Err(SchemaError::new("the state is not an object"));
        }
        state["risk_band"] = match &state["fraud"] {
            Value::Null => Value::Null,
            report => band_of(report)?,
        };
        Ok(Some(state))
    }
}

/// The risk band, as JSON, of a version-1 fraud report.
#[cfg(feature = "v2")]
fn band_of(report: &Value) -> Result<Value, SchemaError> {
    let score = report["score"]
        .as_u64()
        .ok_or(SchemaError::new("a fraud report without a score"))?;
    Ok(json!(RiskBand::of(score)))
}

/// Ends the dispute in `state`.
fn close(state: &mut DisputeState, outcome: Outcome) {
    state.stage = Stage::Closed;
    state.outcome = Some(outcome);
    state.calls.clear();
    state.assess_call = None;
    state.wait = None;
}

fn reject(reason: &str) -> Decided<DisputeEvent> {
    Decided::Reject(reason.to_owned())
}

/// Opens the dispute: requests the lookups and tells the merchant.
fn open(case: ChargebackEvent, ctx: &mut Ctx) -> Decided<DisputeEvent> {
    if case.dispute_id != ctx.agent_id().to_string() {
        return reject("the event is about another dispute");
    }
    let args = json!({"dispute_id": case.dispute_id, "order_id": case.order_id});
    let calls = [ORDER, SHIPMENT, FRAUD]
        .into_iter()
        .map(|tool| (ctx.call_tool(tool, &args), tool.to_owned()))
        .collect();
    ctx.emit(&DisputeOutput::Opened);
    ctx.send(
        Merchant::TYPE,
        &case.merchant_id,
        &MerchantCommand::DisputeOpened,
    );
    Decided::Accept(vec![DisputeEvent::Opened { case, calls }])
}

/// Takes the outcome of a lookup; the last one asks for the assessment.
fn evidence(
    state: &DisputeState,
    case: &ChargebackEvent,
    call_id: CallId,
    outcome: ToolOutcome,
    ctx: &mut Ctx,
) -> Decided<DisputeEvent> {
    let tool = state.calls.get(&call_id).map(String::as_str);
    let Some(found) = found(tool, call_id, outcome) else {
        return hand_over(case, HumanReason::EvidenceUnavailable, ctx);
    };
    let mut gathered = state.clone();
    Dispute::apply(&mut gathered, &found);
    let mut events = vec![found];
    if gathered.calls.is_empty() {
        ctx.emit(&DisputeOutput::EvidenceGathered);
        let call_id = ctx.call_llm(LlmRequest {
            model: config().model.clone(),
            system: Some(ASSESS_SYSTEM.to_owned()),
            messages: vec![Message::user(gathered.case_file(case))],
            tools: vec![assess_tool()],
            max_tokens: MAX_TOKENS,
            params: Map::new(),
        });
        events.push(DisputeEvent::AssessmentRequested { call_id });
    }
    Decided::Accept(events)
}

/// The event of a lookup's answer; `None` if it has none of the right
/// shape.
fn found(tool: Option<&str>, call_id: CallId, outcome: ToolOutcome) -> Option<DisputeEvent> {
    Some(match tool? {
        ORDER => DisputeEvent::OrderFound {
            call_id,
            order: answer(outcome)?,
        },
        SHIPMENT => DisputeEvent::ShipmentFound {
            call_id,
            shipment: answer(outcome)?,
        },
        FRAUD => {
            let report: FraudReport = answer(outcome)?;
            if report.score > MAX_FRAUD_SCORE {
                return None;
            }
            DisputeEvent::FraudScored {
                call_id,
                #[cfg(feature = "v2")]
                risk_band: RiskBand::of(report.score.into()),
                report,
            }
        }
        _ => return None,
    })
}

/// The value a tool returned, decoded. The reason there is none is dropped:
/// it may quote the answer.
fn answer<T: DeserializeOwned>(outcome: ToolOutcome) -> Option<T> {
    match outcome {
        ToolOutcome::Ok(value) => serde_json::from_value(value).ok(),
        ToolOutcome::Failed(_) | ToolOutcome::Rejected(_) | ToolOutcome::Unknown(_) => None,
    }
}

/// The tool offered to the model for its assessment.
fn assess_tool() -> ToolSpec {
    ToolSpec {
        name: ASSESS.to_owned(),
        description: "Records your assessment of the chargeback.".to_owned(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "decision": {
                    "type": "string",
                    "enum": [Decision::Fight, Decision::Accept],
                    "description": "Whether to fight the chargeback or accept it.",
                },
                "reasons": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "The reasons for the decision, one sentence each.",
                },
                "draft": {
                    "type": "string",
                    "description": "Draft of the response to the card network. Never empty.",
                },
            },
            "required": ["decision", "reasons", "draft"],
        }),
    }
}

/// The assessment in the model's answer: the arguments of its one tool use,
/// if that is a well-formed [`ASSESS`] call.
fn assessment(output: &LlmOutput) -> Option<Assessment> {
    if output.stop != StopReason::ToolUse {
        return None;
    }
    let mut uses = output
        .message
        .content
        .iter()
        .filter_map(|block| match block {
            Block::ToolUse { name, input, .. } => Some((name, input)),
            _ => None,
        });
    let (Some((name, input)), None) = (uses.next(), uses.next()) else {
        return None;
    };
    if name != ASSESS {
        return None;
    }
    let assessment = Assessment::deserialize(input).ok()?;
    (!assessment.draft.trim().is_empty()).then_some(assessment)
}

/// Decides on the assessment, or asks the merchant if the amount is over
/// the threshold.
fn assessed(
    case: &ChargebackEvent,
    assessment: Assessment,
    ctx: &mut Ctx,
) -> Decided<DisputeEvent> {
    let mut events = Vec::new();
    if case.amount_cents > config().wait_threshold_cents {
        let deadline = config().merchant_deadline;
        let request = json!({
            "dispute_id": case.dispute_id,
            "amount_cents": case.amount_cents,
            "currency": case.currency,
            "recommendation": assessment.decision,
            "reasons": assessment.reasons,
        });
        let wait = ctx.await_human(&request, Some(deadline));
        ctx.emit(&DisputeOutput::NeedsMerchant {
            wait_id: wait.clone(),
            deadline_s: deadline.as_secs(),
        });
        events.push(DisputeEvent::Assessed { assessment });
        events.push(DisputeEvent::MerchantAsked { wait });
    } else {
        let decided = decide(case, assessment.decision, &assessment.draft, None, ctx);
        events.push(DisputeEvent::Assessed { assessment });
        events.extend(decided);
    }
    Decided::Accept(events)
}

/// Records `decision` and acts on it: submits the response, or closes the
/// dispute.
fn decide(
    case: &ChargebackEvent,
    decision: Decision,
    draft: &str,
    merchant_note: Option<String>,
    ctx: &mut Ctx,
) -> Vec<DisputeEvent> {
    ctx.emit(&DisputeOutput::Decided { decision });
    let mut events = vec![DisputeEvent::Decided { decision }];
    match decision {
        Decision::Fight => {
            let mut args = json!({
                "dispute_id": case.dispute_id,
                "amount_cents": case.amount_cents,
                "currency": case.currency,
                "draft": draft,
            });
            if let Some(note) = merchant_note {
                args["merchant_note"] = Value::String(note);
            }
            let call_id = ctx.call_tool(SUBMIT, &args);
            events.push(DisputeEvent::SubmissionRequested { call_id });
        }
        Decision::Accept => tell_closed(case, Outcome::Accepted, ctx),
    }
    events
}

/// Takes the outcome of the submission. A failure does not prove that nothing
/// was filed: see [`HumanReason::SubmissionFailed`].
fn submitted(case: &ChargebackEvent, outcome: ToolOutcome, ctx: &mut Ctx) -> Decided<DisputeEvent> {
    if matches!(outcome, ToolOutcome::Failed(_) | ToolOutcome::Rejected(_)) {
        return hand_over(case, HumanReason::SubmissionFailed, ctx);
    }
    let Some(answer) = answer::<NetworkAnswer>(outcome) else {
        return hand_over(case, HumanReason::SubmissionUnknown, ctx);
    };
    ctx.emit(&DisputeOutput::Submitted);
    tell_closed(case, outcome_of(&answer), ctx);
    Decided::Accept(vec![DisputeEvent::Submitted { answer }])
}

/// Takes the outcome of a call reported unknown before. Only one of the
/// submission matters: it is recorded once, and the merchant is told of a
/// win. One that cannot be read tells nothing new.
fn late_answer(
    state: &DisputeState,
    case: &ChargebackEvent,
    outcome: Result<Value, String>,
    ctx: &mut Ctx,
) -> Decided<DisputeEvent> {
    // An unknown lookup leaves the dispute to a person before it submits.
    if state.human_reason != Some(HumanReason::SubmissionUnknown) || state.submission.is_some() {
        return Decided::Accept(vec![]);
    }
    let Ok(value) = outcome else {
        return Decided::Accept(vec![DisputeEvent::RefusedLate]);
    };
    let Ok(answer) = serde_json::from_value::<NetworkAnswer>(value) else {
        return Decided::Accept(vec![]);
    };
    if answer.won {
        ctx.send(
            Merchant::TYPE,
            &case.merchant_id,
            &MerchantCommand::SubmissionWonLate,
        );
    }
    Decided::Accept(vec![DisputeEvent::AnsweredLate { answer }])
}

fn outcome_of(answer: &NetworkAnswer) -> Outcome {
    if answer.won {
        Outcome::Won
    } else {
        Outcome::Lost
    }
}

/// Leaves the dispute to a person.
fn hand_over(case: &ChargebackEvent, reason: HumanReason, ctx: &mut Ctx) -> Decided<DisputeEvent> {
    ctx.emit(&DisputeOutput::NeedsHuman { reason });
    tell_closed(case, Outcome::NeedsHuman, ctx);
    Decided::Accept(vec![DisputeEvent::HandedOver { reason }])
}

/// Tells the merchant how the dispute ended.
fn tell_closed(case: &ChargebackEvent, outcome: Outcome, ctx: &mut Ctx) {
    ctx.send(
        Merchant::TYPE,
        &case.merchant_id,
        &MerchantCommand::DisputeClosed { outcome },
    );
}

/// Answers a merchant's note with the text of `output`. Without one the
/// note is dropped from the conversation, so that the next note sends one
/// the model can continue.
fn note_answered(output: Option<LlmOutput>, ctx: &mut Ctx) -> Decided<DisputeEvent> {
    let answer = output
        .map(|output| output.message)
        .filter(|message| !message.text().trim().is_empty());
    ctx.emit(&DisputeOutput::NoteAnswered {
        answer: answer.as_ref().map(Message::text),
    });
    match answer {
        Some(message) => ctx.append(message),
        None => ctx.retract(1),
    }
    Decided::Accept(vec![DisputeEvent::NoteClosed])
}
