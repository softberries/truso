//! The dispute and merchant agents: each step in the in-memory harness, and
//! the whole flow on a real node on the storage of `TRUSO_TEST_STORAGE`.
//!
//! With `HTTP_PROXY` set and no `NO_PROXY=127.0.0.1`, the node test goes
//! through the proxy and fails.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use dispute_agent::{
    ASSESS, AppConfig, ChargebackEvent, Dispute, DisputeCommand, DisputeEvent, DisputeState, FRAUD,
    FraudReport, Merchant, MerchantCommand, MerchantOutput, ORDER, Outcome, SHIPMENT, SUBMIT,
    Stage, configure, tools,
};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep, timeout};
use truso_core::{
    Agent, AgentRef, Block, CallId, ConversationPolicy, Kind, LlmOutput, LlmRequest, Message, Role,
    RollingSummariser, StopReason, Usage, WaitId,
};
use truso_effects::{OpenAiProvider, Semantics, Tool};
use truso_runtime::{AgentOptions, Node};
use truso_storage::Storage;
use truso_testkit::{
    AgentHarness, CommandClient, RecordedRequest, Reply, ScriptedServer, StorageFixture,
};
use url::Url;

/// Upper bound on any wait for the node or the storage.
const T: Duration = Duration::from_secs(90);
/// The dispute of the harness tests.
const ID: &str = "d-1";
/// Amounts under and over [`config`]'s threshold.
const SMALL: u64 = 10_000;
const LARGE: u64 = 90_000;
/// The journal and snapshot the dispute agent wrote at schema version 1.
const V1: &str = "tests/fixtures/v1";

/// The configuration of every test in this process.
fn config() -> AppConfig {
    AppConfig {
        merchant_deadline: Duration::from_secs(15),
        wait_threshold_cents: 50_000,
        digest_every: Duration::from_secs(1),
        model: "test-model".into(),
    }
}

fn case(id: &str, amount_cents: u64) -> ChargebackEvent {
    ChargebackEvent {
        event_id: format!("evt-{id}"),
        dispute_id: id.into(),
        merchant_id: "m-1".into(),
        order_id: format!("order-{id}"),
        amount_cents,
        currency: "EUR".into(),
        reason: "product_not_received".into(),
    }
}

fn marker(id: &str) -> String {
    format!("CARDHOLDER-{id}")
}

/// What the outside answers to a call of `tool` for dispute `id`.
fn tool_answer(tool: &str, id: &str) -> Value {
    match tool {
        ORDER => json!({"item": "Headphones", "amount_cents": 10_000}),
        SHIPMENT => json!({
            "carrier": "ACME Post",
            "delivered": true,
            "proof_of_delivery": "signed ".repeat(1_000),
        }),
        FRAUD => json!({"score": 42, "cardholder": marker(id)}),
        SUBMIT => json!({"reference": format!("ref-{id}"), "won": true}),
        other => panic!("no such tool: {other}"),
    }
}

// ---- Harness -----------------------------------------------------------------

fn harness() -> AgentHarness<Dispute> {
    configure(config());
    AgentHarness::new(ID)
}

/// The pending call of `tool`.
fn tool_call(h: &AgentHarness<Dispute>, tool: &str) -> (CallId, Value) {
    let mut calls: Vec<_> = h
        .pending_tools()
        .into_iter()
        .filter(|(_, request)| request.tool == tool)
        .collect();
    assert_eq!(calls.len(), 1, "pending calls of {tool}");
    let (id, request) = calls.remove(0);
    (id, request.args)
}

fn llm_call(h: &AgentHarness<Dispute>) -> (CallId, LlmRequest) {
    let mut calls = h.pending_llm();
    assert_eq!(calls.len(), 1, "pending LLM calls");
    calls.remove(0)
}

fn resolve(h: &mut AgentHarness<Dispute>, tool: &str) {
    let (call, _) = tool_call(h, tool);
    h.resolve_tool(&call, tool_answer(tool, ID));
}

/// A harness whose dispute has its evidence and waits for the assessment.
fn assessing(amount: u64) -> AgentHarness<Dispute> {
    let mut h = harness();
    h.send(DisputeCommand::Open(case(ID, amount)));
    for tool in [FRAUD, ORDER, SHIPMENT] {
        resolve(&mut h, tool);
    }
    h
}

fn output(content: Vec<Block>, stop: StopReason) -> LlmOutput {
    LlmOutput {
        message: Message {
            role: Role::Assistant,
            content,
        },
        stop,
        usage: Usage::default(),
        model: "test-model".into(),
        latency_ms: 0,
    }
}

fn assess_use(input: Value) -> Block {
    Block::ToolUse {
        id: "tu_1".into(),
        name: ASSESS.into(),
        input,
    }
}

fn assessment(decision: &str) -> Value {
    json!({"decision": decision, "reasons": ["delivered"], "draft": "The parcel arrived."})
}

fn assess(h: &mut AgentHarness<Dispute>, decision: &str) {
    let (call, _) = llm_call(h);
    let block = assess_use(assessment(decision));
    h.resolve_llm_with(&call, output(vec![block], StopReason::ToolUse));
}

/// The `type` of an output; `wait` for the one the runtime writes for a wait.
fn type_of(output: &Value) -> String {
    match output["type"].as_str() {
        Some(name) => name.to_owned(),
        None => {
            assert!(output["wait"].is_string(), "output without type: {output}");
            "wait".to_owned()
        }
    }
}

fn types(h: &AgentHarness<Dispute>) -> Vec<String> {
    h.outputs::<Value>().iter().map(type_of).collect()
}

/// The messages sent to the merchant, decoded.
fn told(h: &AgentHarness<Dispute>) -> Vec<MerchantCommand> {
    h.sent()
        .iter()
        .map(|m| {
            assert_eq!(m.to.agent_type, Merchant::TYPE);
            assert_eq!(m.to.id, "m-1");
            serde_json::from_slice(&m.body).unwrap()
        })
        .collect()
}

/// Checks what holds after every scenario: replay gives the live state, and
/// the cardholder marker is in no output, LLM request, message or `Debug`
/// text.
fn check(h: &AgentHarness<Dispute>) {
    h.assert_replay_matches();
    let mut texts = vec![format!("{:?}", h.state())];
    texts.extend(h.outputs::<Value>().iter().map(Value::to_string));
    texts.extend(h.pending_llm().iter().map(|call| format!("{call:?}")));
    texts.extend(h.pending_tools().iter().map(|call| format!("{call:?}")));
    texts.extend(
        h.sent()
            .iter()
            .map(|m| String::from_utf8_lossy(&m.body).into_owned()),
    );
    for text in texts {
        assert!(!text.contains("CARDHOLDER"), "the marker is in {text}");
    }
}

#[test]
fn small_dispute_is_decided_and_submitted() {
    let mut h = harness();
    h.send(DisputeCommand::Open(case(ID, SMALL)));
    assert_eq!(types(&h), ["opened"]);
    assert_eq!(h.pending_tools().len(), 3);
    assert_eq!(told(&h), [MerchantCommand::DisputeOpened]);
    resolve(&mut h, ORDER);
    resolve(&mut h, SHIPMENT);
    assert_eq!(types(&h), ["opened"]);
    assert!(h.pending_llm().is_empty());
    resolve(&mut h, FRAUD);
    assert_eq!(types(&h), ["opened", "evidence_gathered"]);

    let (_, request) = llm_call(&h);
    assert_eq!(request.model, "test-model");
    assert_eq!(request.tools.len(), 1);
    assert_eq!(request.tools[0].name, ASSESS);
    let file: Value = serde_json::from_str(&request.messages[0].text()).unwrap();
    assert_eq!(file["dispute_id"], ID);
    assert_eq!(file["amount_cents"], SMALL);
    assert_eq!(file["fraud_score"], 42);
    check(&h);

    assess(&mut h, "fight");
    let (_, args) = tool_call(&h, SUBMIT);
    assert_eq!(args["dispute_id"], ID);
    assert_eq!(args["draft"], "The parcel arrived.");
    check(&h);
    resolve(&mut h, SUBMIT);
    assert_eq!(
        types(&h),
        ["opened", "evidence_gathered", "decided", "submitted"]
    );
    assert_eq!(h.outputs::<Value>()[2]["decision"], "fight");
    assert_eq!(h.state().stage, Stage::Closed);
    assert_eq!(h.state().outcome, Some(Outcome::Won));
    assert_eq!(
        told(&h),
        [
            MerchantCommand::DisputeOpened,
            MerchantCommand::DisputeClosed {
                outcome: Outcome::Won
            }
        ]
    );
    check(&h);
}

#[test]
fn the_proof_document_stays_out_of_the_state() {
    let h = assessing(SMALL);
    let state = serde_json::to_string(h.state()).unwrap();
    assert!(state.len() < 4096, "state of {} bytes", state.len());
}

#[test]
fn accepted_dispute_is_not_submitted() {
    let mut h = assessing(SMALL);
    assess(&mut h, "accept");
    assert_eq!(types(&h), ["opened", "evidence_gathered", "decided"]);
    assert!(h.pending_tools().is_empty());
    assert_eq!(h.state().outcome, Some(Outcome::Accepted));
    check(&h);
}

#[test]
fn large_dispute_is_decided_by_the_merchants_reply() {
    let mut h = assessing(LARGE);
    assess(&mut h, "accept");
    let outputs = h.outputs::<Value>();
    assert_eq!(
        types(&h),
        ["opened", "evidence_gathered", "wait", "needs_merchant"]
    );
    let (wait, due) = h.open_waits().remove(0);
    assert!(due.is_some());
    assert_eq!(outputs[3]["wait_id"], json!(wait));
    assert_eq!(outputs[3]["deadline_s"], 15);

    // A reply that is not one leaves the wait open.
    h.reply(&wait, &json!({"decision": "maybe"}));
    assert_eq!(h.open_waits().len(), 1);
    assert_eq!(h.state().stage, Stage::AwaitingMerchant);

    // The merchant overrules the model.
    h.reply(
        &wait,
        &json!({"decision": "fight", "note": "Signed for at the door."}),
    );
    assert!(h.open_waits().is_empty());
    assert_eq!(types(&h)[4..], ["merchant_replied", "decided"]);
    let (_, args) = tool_call(&h, SUBMIT);
    assert_eq!(args["merchant_note"], "Signed for at the door.");
    resolve(&mut h, SUBMIT);
    assert_eq!(h.state().outcome, Some(Outcome::Won));
    check(&h);
}

#[test]
fn passed_deadline_expires_the_dispute_once() {
    let mut h = assessing(LARGE);
    assess(&mut h, "fight");
    let (wait, _) = h.open_waits().remove(0);
    h.advance(Duration::from_secs(14)).fire_due();
    assert_eq!(h.state().stage, Stage::AwaitingMerchant);
    h.advance(Duration::from_secs(1)).fire_due();
    h.advance(Duration::from_secs(60)).fire_due();
    h.reply(&wait, &json!({"decision": "fight"}));
    let expired = types(&h).iter().filter(|t| *t == "expired").count();
    assert_eq!(expired, 1);
    assert_eq!(types(&h).last().unwrap(), "expired");
    assert_eq!(h.state().outcome, Some(Outcome::Expired));
    assert!(h.pending_tools().is_empty());
    check(&h);
}

/// Every answer that is not one well-formed `assess` call ends the dispute
/// with a person, and never with a decision.
#[test]
fn off_shape_assessment_needs_a_human() {
    let text = || Block::Text {
        text: "I would fight it.".into(),
    };
    let good = || assess_use(assessment("fight"));
    let other = Block::ToolUse {
        id: "tu_1".into(),
        name: "other".into(),
        input: assessment("fight"),
    };
    let cases = [
        (vec![text()], StopReason::EndTurn),
        (vec![], StopReason::Refusal),
        (vec![good()], StopReason::MaxTokens),
        (vec![good(), good()], StopReason::ToolUse),
        (vec![other], StopReason::ToolUse),
        (
            vec![assess_use(
                json!({"decision": "maybe", "reasons": [], "draft": "x"}),
            )],
            StopReason::ToolUse,
        ),
        (
            vec![assess_use(
                json!({"decision": "fight", "reasons": [], "draft": " "}),
            )],
            StopReason::ToolUse,
        ),
    ];
    for (content, stop) in cases {
        let mut h = assessing(SMALL);
        let (call, _) = llm_call(&h);
        h.resolve_llm_with(&call, output(content, stop));
        let last = h.outputs::<Value>().pop().unwrap();
        assert_eq!(
            last,
            json!({"type": "needs_human", "reason": "assessment_unusable"})
        );
        assert_eq!(h.state().outcome, Some(Outcome::NeedsHuman));
        assert!(h.pending_tools().is_empty());
        check(&h);
    }
    // Text beside the call does not spoil it.
    let mut h = assessing(SMALL);
    let (call, _) = llm_call(&h);
    h.resolve_llm_with(&call, output(vec![text(), good()], StopReason::ToolUse));
    assert_eq!(types(&h).last().unwrap(), "decided");
}

#[test]
fn failed_effects_need_a_human() {
    let reason = |h: &AgentHarness<Dispute>| h.outputs::<Value>().pop().unwrap()["reason"].clone();

    let mut h = assessing(SMALL);
    let (call, _) = llm_call(&h);
    h.fail_llm(&call, "overloaded");
    assert_eq!(reason(&h), "assessment_failed");
    check(&h);

    // One lookup fails, with an error quoting the marker: the others' later
    // outcomes change nothing.
    let mut h = harness();
    h.send(DisputeCommand::Open(case(ID, SMALL)));
    let (call, _) = tool_call(&h, FRAUD);
    h.fail_tool(&call, &format!("400 {}", marker(ID)));
    assert_eq!(reason(&h), "evidence_unavailable");
    resolve(&mut h, ORDER);
    let (call, _) = tool_call(&h, SHIPMENT);
    h.fail_tool(&call, "boom");
    assert_eq!(types(&h), ["opened", "needs_human"]);
    assert!(h.pending_llm().is_empty());
    check(&h);

    // An answer of another shape.
    let mut h = harness();
    h.send(DisputeCommand::Open(case(ID, SMALL)));
    let (call, _) = tool_call(&h, FRAUD);
    h.resolve_tool(&call, json!({"cardholder": marker(ID)}));
    assert_eq!(reason(&h), "evidence_unavailable");
    check(&h);

    let mut h = assessing(SMALL);
    assess(&mut h, "fight");
    let (call, _) = tool_call(&h, SUBMIT);
    h.fail_tool(&call, "400 refused");
    assert_eq!(reason(&h), "submission_failed");

    let mut h = assessing(SMALL);
    assess(&mut h, "fight");
    let (call, _) = tool_call(&h, SUBMIT);
    h.unknown_tool(&call, "owner_changed")
        .resolve_tool(&call, tool_answer(SUBMIT, ID));
    assert_eq!(reason(&h), "submission_unknown");
    assert_eq!(h.state().outcome, Some(Outcome::NeedsHuman));
    check(&h);
}

#[test]
fn open_is_accepted_once_and_only_for_its_own_dispute() {
    let mut h = harness();
    h.send(DisputeCommand::Report);
    h.send(DisputeCommand::MerchantNote { text: "Hi".into() });
    h.send(DisputeCommand::Open(case("d-2", SMALL)));
    assert!(types(&h).is_empty());
    h.send(DisputeCommand::Open(case(ID, SMALL)));
    h.send(DisputeCommand::Open(case(ID, SMALL)));
    assert_eq!(types(&h), ["opened"]);
    assert_eq!(h.pending_tools().len(), 3);
    check(&h);
}

#[test]
fn report_returns_the_state_summary() {
    let mut h = assessing(LARGE);
    assess(&mut h, "fight");
    let before = h.state().clone();
    h.send(DisputeCommand::Report);
    assert_eq!(h.state(), &before, "a report changes nothing");
    let report = h.outputs::<Value>().pop().unwrap();
    let mut expected = json!({
        "type": "report",
        "dispute_id": ID,
        "merchant_id": "m-1",
        "amount_cents": LARGE,
        "currency": "EUR",
        "stage": "awaiting_merchant",
        "outcome": null,
        "evidence": [ORDER, SHIPMENT, FRAUD],
        "fraud_score": 42,
        "recommendation": "fight",
        "reasons": ["delivered"],
        "decision": null,
        "submission": null,
        "notes": 0,
    });
    if cfg!(feature = "v2") {
        expected["risk_band"] = json!("medium");
    }
    assert_eq!(report, expected);
    check(&h);
}

#[test]
fn merchant_notes_are_a_conversation() {
    let mut h = harness().with_conversation(ConversationPolicy {
        max_turns: Some(4),
        keep_recent: 2,
        ..ConversationPolicy::new(Arc::new(RollingSummariser {
            model: "test-model".into(),
            max_tokens: 256,
        }))
    });
    h.send(DisputeCommand::Open(case(ID, SMALL)));
    for tool in [ORDER, SHIPMENT, FRAUD] {
        resolve(&mut h, tool);
    }
    assess(&mut h, "accept");
    let note = |text: &str| DisputeCommand::MerchantNote { text: text.into() };

    h.send(note("Was it signed for?"));
    // One at a time.
    h.send(note("Hello?"));
    let (call, request) = llm_call(&h);
    assert!(request.tools.is_empty());
    assert_eq!(request.messages, [Message::user("Was it signed for?")]);
    assert!(request.system.unwrap().contains("ACME Post"));
    check(&h);
    h.resolve_llm(&call, "Yes, it was.");
    assert_eq!(
        h.outputs::<Value>().pop().unwrap(),
        json!({"type": "note_answered", "answer": "Yes, it was."})
    );
    assert_eq!(h.conversation().len(), 2);

    // A note without an answer leaves the conversation as it was.
    h.send(note("And now?"));
    let (call, _) = llm_call(&h);
    h.fail_llm(&call, "overloaded");
    let none = json!({"type": "note_answered", "answer": null});
    assert_eq!(h.outputs::<Value>().pop().unwrap(), none);
    assert_eq!(h.conversation().len(), 2);
    h.send(note("And now?"));
    let (call, _) = llm_call(&h);
    h.resolve_llm_with(&call, output(vec![], StopReason::Refusal));
    assert_eq!(h.outputs::<Value>().pop().unwrap(), none);
    assert_eq!(h.conversation().len(), 2);

    // The exchange outgrows the policy: a summary replaces the old turns.
    for n in 0..3 {
        h.send(note(&format!("Question {n}")));
        while let Some((call, _)) = h.pending_llm().pop() {
            h.resolve_llm(&call, "Answer.");
        }
    }
    assert!(h.view().is_some());
    assert_eq!(h.state().notes, 6);
    assert_eq!(h.state().outcome, Some(Outcome::Accepted));
    check(&h);
}

/// A note may be asked while the assessment is pending: each answer goes to
/// the call it answers.
#[test]
fn note_and_assessment_do_not_mix() {
    let mut h = assessing(SMALL);
    let (assess_call, _) = llm_call(&h);
    h.send(DisputeCommand::MerchantNote { text: "Hi".into() });
    let (note_call, _) = h
        .pending_llm()
        .into_iter()
        .find(|(call, _)| *call != assess_call)
        .unwrap();
    h.resolve_llm(&note_call, "Hello.");
    assert_eq!(h.state().stage, Stage::Assessing);
    assess(&mut h, "accept");
    assert_eq!(h.state().outcome, Some(Outcome::Accepted));
    check(&h);
}

/// Folds `events` into a fresh state.
fn fold(events: &[DisputeEvent]) -> DisputeState {
    let mut state = DisputeState::default();
    for event in events {
        Dispute::apply(&mut state, event);
    }
    state
}

#[test]
fn applying_the_same_events_twice_gives_equal_state() {
    let mut h = assessing(LARGE);
    assess(&mut h, "accept");
    let (wait, _) = h.open_waits().remove(0);
    h.reply(&wait, &json!({"decision": "fight"}));
    resolve(&mut h, SUBMIT);
    let events: Vec<DisputeEvent> = h
        .journal()
        .iter()
        .filter(|e| e.kind() == Kind::Event)
        .map(|e| serde_json::from_slice(&e.payload).unwrap())
        .collect();
    assert!(events.len() >= 9, "{} events", events.len());
    let state = fold(&events);
    assert_eq!(state, fold(&events));
    assert_eq!(&state, h.state());
}

#[test]
fn debug_output_hides_the_cardholder() {
    let report: FraudReport = serde_json::from_value(tool_answer(FRAUD, ID)).unwrap();
    assert!(
        serde_json::to_string(&report)
            .unwrap()
            .contains(&marker(ID))
    );
    let debug = format!("{report:?}");
    assert!(
        debug.contains("42") && !debug.contains("CARDHOLDER"),
        "{debug}"
    );
}

#[test]
fn merchant_counts_its_disputes_and_sends_digests() {
    configure(config());
    let mut h = AgentHarness::<Merchant>::new("m-1");
    let from = |id: &str| AgentRef {
        agent_type: Dispute::TYPE.into(),
        id: id.into(),
    };
    let closed = |outcome| MerchantCommand::DisputeClosed { outcome };
    // Only a dispute reports to a merchant.
    h.send(MerchantCommand::DisputeOpened);
    assert!(h.state().open.is_empty() && h.pending_timers().is_empty());

    for id in ["d-1", "d-2", "d-3", "d-4"] {
        h.deliver(&from(id), &MerchantCommand::DisputeOpened);
    }
    assert_eq!(h.pending_timers().len(), 1);
    h.deliver(&from("d-1"), &closed(Outcome::Won));
    h.deliver(&from("d-2"), &closed(Outcome::Expired));
    h.deliver(&from("d-3"), &closed(Outcome::Won));
    // Closed already: counted once.
    h.deliver(&from("d-3"), &closed(Outcome::Won));
    assert!(h.outputs::<Value>().is_empty());
    h.advance(Duration::from_secs(1)).fire_due();
    h.advance(Duration::from_secs(1)).fire_due();
    let digest = |number| {
        json!({"type": "digest", "number": number, "open": 1, "closed": 3, "won": 2,
               "win_rate_percent": 66})
    };
    assert_eq!(h.outputs::<Value>(), [digest(1), digest(2)]);
    assert_eq!(h.pending_timers().len(), 1, "the digest recurs");
    h.assert_replay_matches();
}

#[test]
fn tools_declare_their_semantics() {
    for base in ["http://world:8080", "http://world:8080/"] {
        let tools = tools(&Url::parse(base).unwrap()).unwrap();
        let declared: Vec<_> = tools.iter().map(|t| (t.name(), t.semantics())).collect();
        assert_eq!(
            declared,
            [
                (ORDER, Semantics::Idempotent),
                (SHIPMENT, Semantics::Idempotent),
                (FRAUD, Semantics::Idempotent),
                (SUBMIT, Semantics::Queryable),
            ]
        );
        for tool in &tools {
            assert_eq!(tool.validate(), Ok(()), "{}", tool.name());
        }
    }
}

// ---- Schema versions -----------------------------------------------------------

/// Writes the version-1 fixture, a dispute waiting for its merchant; refuses
/// if it exists. It was run once, without `v2`, and its files checked in.
#[cfg(not(feature = "v2"))]
#[test]
#[ignore = "writes the checked-in fixture"]
fn write_v1_fixture() {
    let mut h = assessing(LARGE);
    assess(&mut h, "fight");
    h.save_fixture(V1).unwrap();
}

#[cfg(not(feature = "v2"))]
#[test]
fn v1_fixture_is_still_what_version_1_reads() {
    assert_eq!(Dispute::SCHEMA_VERSION, 1);
    truso_testkit::GoldenFixture::load(V1)
        .unwrap()
        .check::<Dispute>()
        .unwrap();
}

/// Version 2 reads a version-1 journal (through the upcaster) and a
/// version-1 state (through the migration) to the same state, with
/// `risk_band` filled, and the dispute goes on.
#[cfg(feature = "v2")]
#[test]
fn v1_events_and_state_are_read_by_v2() {
    use dispute_agent::RiskBand;

    configure(config());
    assert_eq!(Dispute::SCHEMA_VERSION, 2);
    let old: Value =
        serde_json::from_str(&std::fs::read_to_string(format!("{V1}/state.json")).unwrap())
            .unwrap();
    assert!(old.get("risk_band").is_none(), "not a version-1 state");
    let migrated = truso_core::migrated_state::<Dispute>(1, old).unwrap();
    assert_eq!(migrated.risk_band, Some(RiskBand::Medium));

    let mut h = AgentHarness::<Dispute>::from_fixture(V1).unwrap();
    assert!(h.journal().iter().all(|e| e.schema_version == 1));
    assert_eq!(h.state(), &migrated);

    let (wait, _) = h.open_waits().remove(0);
    h.reply(&wait, &json!({"decision": "fight"}));
    resolve(&mut h, SUBMIT);
    assert_eq!(h.state().outcome, Some(Outcome::Won));
    assert_eq!(h.state().risk_band, Some(RiskBand::Medium));
    check(&h);

    // A state from before the fraud score has no band yet.
    let new = serde_json::to_value(DisputeState::default()).unwrap();
    let mut old = new.clone();
    old.as_object_mut().unwrap().remove("risk_band");
    let state = truso_core::migrated_state::<Dispute>(1, old).unwrap();
    assert_eq!(state, DisputeState::default());
}

// ---- A real node -----------------------------------------------------------------

/// Partition count of both agent types.
const PARTITIONS: i32 = 2;

/// Stands in for everything outside: the four tools and an
/// OpenAI-compatible LLM. A dispute whose id starts with `odd` gets an
/// off-shape assessment, any other `fight`.
fn outside(request: &RecordedRequest) -> Reply {
    if request.path != "/v1/chat/completions" {
        let id = request.body["dispute_id"].as_str().unwrap_or_default();
        return Reply::json(200, &tool_answer(request.path.trim_start_matches('/'), id));
    }
    let messages = request.body["messages"].to_string();
    let (message, finish) = if messages.contains("odd-") {
        (json!({"role": "assistant", "content": "Hm."}), "stop")
    } else {
        let arguments = assessment("fight").to_string();
        let call = json!({"id": "call_1", "type": "function",
                          "function": {"name": ASSESS, "arguments": arguments}});
        (
            json!({"role": "assistant", "content": null, "tool_calls": [call]}),
            "tool_calls",
        )
    };
    Reply::json(
        200,
        &json!({
            "id": "chatcmpl-01",
            "object": "chat.completion",
            "created": 1_765_000_000,
            "model": "test-model",
            "choices": [{"index": 0, "message": message, "finish_reason": finish}],
            "usage": {"prompt_tokens": 12, "completion_tokens": 34, "total_tokens": 46}
        }),
    )
}

/// Reads the outputs of `client`'s type until `done` holds, or fails with
/// `what` after [`T`].
async fn outputs_until(
    client: &CommandClient,
    what: &str,
    done: impl Fn(&BTreeMap<String, Vec<Value>>) -> bool,
) -> BTreeMap<String, Vec<Value>> {
    let deadline = Instant::now() + T;
    loop {
        let mut by_agent: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for (agent, _, output) in client
            .outputs::<Value>(usize::MAX, Duration::from_secs(1))
            .await
        {
            by_agent.entry(agent).or_default().push(output);
        }
        if done(&by_agent) {
            return by_agent;
        }
        assert!(Instant::now() < deadline, "no {what}; seen: {by_agent:?}");
        sleep(Duration::from_millis(200)).await;
    }
}

fn agent_types(outputs: &BTreeMap<String, Vec<Value>>, agent: &str) -> Vec<String> {
    outputs
        .get(agent)
        .map(|outputs| outputs.iter().map(type_of).collect())
        .unwrap_or_default()
}

/// The whole app on one node, encrypted: a small dispute, one the merchant
/// replies to, one that expires and one with an off-shape assessment, and
/// the digest of their merchant.
#[tokio::test(flavor = "multi_thread")]
async fn the_app_on_a_node() {
    configure(config());
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    for name in [Dispute::TYPE, Merchant::TYPE] {
        storage.ensure(name, PARTITIONS).await.unwrap();
    }
    let server = ScriptedServer::start().await;
    server.respond_with(outside);
    let llm = OpenAiProvider::new(format!("{}/v1", server.url()), None).unwrap();
    let mut builder = Node::builder()
        .storage(fixture.storage())
        .llm(Arc::new(llm));
    for tool in tools(&Url::parse(&server.url()).unwrap()).unwrap() {
        builder = builder.tool(Arc::new(tool));
    }
    let node = builder
        .register::<Dispute>(
            AgentOptions::new(PARTITIONS)
                .tools([ORDER, SHIPMENT, FRAUD, SUBMIT])
                .encrypted(true),
        )
        .register::<Merchant>(AgentOptions::new(PARTITIONS).encrypted(true))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let running = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));

    let disputes = CommandClient::new(Arc::clone(&storage), Dispute::TYPE);
    let merchants = CommandClient::new(Arc::clone(&storage), Merchant::TYPE);
    let cases = [
        ("small-1", SMALL),
        ("reply-1", LARGE),
        ("late-1", LARGE),
        ("odd-1", SMALL),
    ];
    for (id, amount) in cases {
        disputes
            .send_json(id, &DisputeCommand::Open(case(id, amount)))
            .await;
    }

    let waiting = outputs_until(&disputes, "wait of reply-1", |o| {
        agent_types(o, "reply-1").contains(&"needs_merchant".to_owned())
    })
    .await;
    let wait = waiting["reply-1"]
        .iter()
        .find_map(|o| o["wait_id"].as_str())
        .unwrap();
    disputes
        .reply(
            "reply-1",
            &WaitId(wait.to_owned()),
            br#"{"decision":"fight"}"#,
        )
        .await
        .unwrap();
    outputs_until(&disputes, "end of every dispute", |o| {
        [
            ("small-1", "submitted"),
            ("reply-1", "submitted"),
            ("late-1", "expired"),
            ("odd-1", "needs_human"),
        ]
        .iter()
        .all(|(id, last)| agent_types(o, id).contains(&(*last).to_owned()))
    })
    .await;
    for (id, _) in cases {
        disputes.send_json(id, &DisputeCommand::Report).await;
    }
    let ended = outputs_until(&disputes, "every report", |o| {
        cases
            .iter()
            .all(|(id, _)| agent_types(o, id).contains(&"report".to_owned()))
    })
    .await;
    let digests = outputs_until(&merchants, "final digest", |o| {
        o.get("m-1")
            .and_then(|digests| digests.last())
            .is_some_and(|d| d["closed"] == 4)
    })
    .await;
    stop.send(()).unwrap();
    timeout(T, running)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();

    let start = ["opened", "evidence_gathered"];
    let expected: [(&str, &[&str]); 4] = [
        ("small-1", &["decided", "submitted", "report"]),
        (
            "reply-1",
            &[
                "wait",
                "needs_merchant",
                "merchant_replied",
                "decided",
                "submitted",
                "report",
            ],
        ),
        ("late-1", &["wait", "needs_merchant", "expired", "report"]),
        ("odd-1", &["needs_human", "report"]),
    ];
    for (id, rest) in expected {
        assert_eq!(agent_types(&ended, id), [&start, rest].concat(), "{id}");
    }
    let last = digests["m-1"].last().unwrap();
    let MerchantOutput::Digest(digest) = serde_json::from_value(last.clone()).unwrap();
    assert_eq!((digest.open, digest.closed, digest.won), (0, 4, 2));
    assert_eq!(digest.win_rate_percent, Some(50));

    // The outside's own record: one submission per fought dispute.
    let submitted: Vec<String> = server
        .requests()
        .iter()
        .filter(|r| r.path == "/submit")
        .map(|r| r.body["dispute_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(submitted.len(), 2, "{submitted:?}");
    assert_eq!(
        submitted.into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from(["reply-1".to_owned(), "small-1".to_owned()])
    );
    for request in server.requests() {
        assert!(!request.body.to_string().contains("CARDHOLDER"));
    }

    // The marker, which the fraud tool did return, is in no output and in no
    // raw journal record.
    for name in [Dispute::TYPE, Merchant::TYPE] {
        marker_is_absent(&storage, name).await;
    }
}

async fn marker_is_absent(storage: &Arc<dyn Storage>, name: &str) {
    let holds = |bytes: &[u8]| bytes.windows(10).any(|w| w == b"CARDHOLDER");
    let mut results = 0;
    for p in 0..PARTITIONS {
        let reader = storage.reader();
        for (_, env) in reader.read_partition(name, p, 0).await.unwrap() {
            results += usize::from(env.kind() == Kind::ToolResult);
            assert!(!holds(&env.encode_to_vec()), "in the journal of {name}");
        }
        for out in reader.read_outputs(name, p).await.unwrap() {
            assert!(!holds(&out.payload), "in an output of {name}");
        }
    }
    assert!(name != Dispute::TYPE || results > 0, "no tool result read");
}
