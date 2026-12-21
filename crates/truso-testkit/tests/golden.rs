//! Golden fixtures: a fixture saved by an older version of an agent is
//! read by the current one, and every way that can go wrong is reported.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use truso_core::{
    Agent, ConversationPolicy, ConverseRequest, Ctx, Decision, Input, Kind, LlmOutput, LlmRequest,
    Message, NotMigrated, ReplayError, SchemaError, Summariser,
};
use truso_testkit::{AgentHarness, GoldenError, GoldenFixture};

// ---- Test agents -------------------------------------------------------------
//
// Two agents of one type, differing in `SCHEMA_VERSION`. V1 events are
// `{"Added":{"amount":5}}` and its state `{"value":5}`; V2 events are
// `{"Added":{"amount":5,"source":"..."}}` and its state `{"total":5}`.
// Both also keep a note (`Note` command, `Noted` event, a `note` field
// left out of the state while empty) so a test can put a marker in the
// state, and call the model on `Ask`, adding 1 when it answers.

/// The marker a test puts in an agent's state.
const SECRET: &str = "SECRET-MARKER";

/// A command of the test agents.
#[derive(Serialize, Deserialize)]
enum Cmd {
    /// Adds `amount`.
    Add { amount: i64 },
    /// Sets the note to `text`.
    Note { text: String },
    /// Calls the model; its answer adds 1.
    Ask,
}

/// The state of [`V1`].
#[derive(Serialize, Deserialize, Default, Clone)]
struct V1State {
    value: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    note: String,
}

/// An event of [`V1`].
#[derive(Serialize, Deserialize)]
enum V1Event {
    Added { amount: i64 },
    Noted { text: String },
}

/// The agent at schema version 1.
struct V1;

impl Agent for V1 {
    const TYPE: &'static str = "versioned";
    const SCHEMA_VERSION: u32 = 1;
    type State = V1State;
    type Command = Cmd;
    type Event = V1Event;

    fn handle(_: &V1State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<V1Event> {
        match input {
            Input::Command(Cmd::Add { amount }) => {
                Decision::Accept(vec![V1Event::Added { amount }])
            }
            Input::Command(Cmd::Note { text }) => Decision::Accept(vec![V1Event::Noted { text }]),
            Input::Command(Cmd::Ask) => {
                ctx.call_llm(LlmRequest::prompt("m-1", "how much?", 16));
                Decision::Accept(vec![])
            }
            Input::LlmResult(_) => Decision::Accept(vec![V1Event::Added { amount: 1 }]),
            _ => Decision::Reject("unexpected input".to_owned()),
        }
    }

    fn apply(state: &mut V1State, event: &V1Event) {
        match event {
            V1Event::Added { amount } => state.value += amount,
            V1Event::Noted { text } => state.note.clone_from(text),
        }
    }
}

/// The state of the agents at schema version 2.
#[derive(Serialize, Deserialize, Default, Clone)]
struct V2State {
    total: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    note: String,
}

/// An event of the agents at schema version 2.
#[derive(Serialize, Deserialize)]
enum V2Event {
    Added { amount: i64, source: String },
    Noted { text: String },
}

/// An upcast hook, as [`Agent::upcast_event`].
type Upcast = fn(u32, Value) -> Result<Value, SchemaError>;
/// A state migration hook, as [`Agent::migrate_state`].
type Migrate = fn(u32, Value) -> Result<Option<Value>, SchemaError>;

/// Inserts `"source":"legacy"` into an `Added` event; other events are
/// unchanged.
fn legacy_source(_: u32, mut event: Value) -> Result<Value, SchemaError> {
    if let Some(added) = event.get_mut("Added").and_then(Value::as_object_mut) {
        added.insert("source".to_owned(), json!("legacy"));
    }
    Ok(event)
}

/// `{"value":n}` becomes `{"total":n}`, the note kept.
fn value_to_total(_: u32, mut state: Value) -> Result<Option<Value>, SchemaError> {
    let Some(value) = state.as_object_mut().and_then(|s| s.remove("value")) else {
        return Ok(None);
    };
    state["total"] = value;
    Ok(Some(state))
}

/// Defines an agent at schema version 2 with the hooks `upcast` and `migrate`.
macro_rules! v2_agent {
    ($name:ident, $upcast:expr, $migrate:expr) => {
        struct $name;

        impl Agent for $name {
            const TYPE: &'static str = "versioned";
            const SCHEMA_VERSION: u32 = 2;
            type State = V2State;
            type Command = Cmd;
            type Event = V2Event;

            fn handle(_: &V2State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<V2Event> {
                let live = |amount| V2Event::Added {
                    amount,
                    source: "live".to_owned(),
                };
                match input {
                    Input::Command(Cmd::Add { amount }) => Decision::Accept(vec![live(amount)]),
                    Input::Command(Cmd::Note { text }) => {
                        Decision::Accept(vec![V2Event::Noted { text }])
                    }
                    Input::Command(Cmd::Ask) => {
                        ctx.call_llm(LlmRequest::prompt("m-1", "how much?", 16));
                        Decision::Accept(vec![])
                    }
                    Input::LlmResult(_) => Decision::Accept(vec![live(1)]),
                    _ => Decision::Reject("unexpected input".to_owned()),
                }
            }

            fn apply(state: &mut V2State, event: &V2Event) {
                match event {
                    V2Event::Added { amount, .. } => state.total += amount,
                    V2Event::Noted { text } => state.note.clone_from(text),
                }
            }

            fn upcast_event(from: u32, event: Value) -> Result<Value, SchemaError> {
                let upcast: Upcast = $upcast;
                upcast(from, event)
            }

            fn migrate_state(from: u32, state: Value) -> Result<Option<Value>, SchemaError> {
                let migrate: Migrate = $migrate;
                migrate(from, state)
            }
        }
    };
}

v2_agent!(V2, legacy_source, value_to_total);
v2_agent!(V2NoHooks, |_, event| Ok(event), |_, _| Ok(None));
v2_agent!(V2NoMigration, legacy_source, |_, _| Ok(None));
v2_agent!(V2OffByOne, legacy_source, |from, state| {
    let mut migrated = value_to_total(from, state)?;
    if let Some(total) = migrated.as_mut().map(|s| &mut s["total"]) {
        *total = json!(total.as_i64().unwrap_or_default() + 1);
    }
    Ok(migrated)
});

// ---- Helpers -----------------------------------------------------------------

/// A V1 harness for `acct-1` that added 2 and 3, saved to `dir`.
fn save_v1(dir: &Path) {
    let mut h = AgentHarness::<V1>::new("acct-1");
    h.send(Cmd::Add { amount: 2 }).send(Cmd::Add { amount: 3 });
    h.save_fixture(dir).unwrap();
}

fn load(dir: &Path) -> GoldenFixture {
    GoldenFixture::load(dir).unwrap()
}

// ---- Tests -------------------------------------------------------------------

#[test]
fn fixture_round_trips_at_the_same_version() {
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    load(dir.path()).check::<V1>().unwrap();
    let state = fs::read_to_string(dir.path().join("state.json")).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&state).unwrap(),
        json!({"value": 5})
    );
    assert!(state.ends_with('\n'));
}

#[test]
fn v2_reads_a_v1_fixture_after_the_expected_state_is_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    let journal = fs::read(dir.path().join("journal.b64")).unwrap();
    let snapshots = fs::read(dir.path().join("snapshots.b64")).unwrap();
    assert!(!snapshots.is_empty(), "the harness saves its snapshot");

    let fixture = load(dir.path());
    assert!(matches!(
        fixture.check::<V2>(),
        Err(GoldenError::StateDiffers { which: "replay" })
    ));
    fixture.write_expected_state::<V2>().unwrap();
    load(dir.path()).check::<V2>().unwrap();

    let state: Value =
        serde_json::from_slice(&fs::read(dir.path().join("state.json")).unwrap()).unwrap();
    assert_eq!(state, json!({"total": 5}));
    assert_eq!(fs::read(dir.path().join("journal.b64")).unwrap(), journal);
    assert_eq!(
        fs::read(dir.path().join("snapshots.b64")).unwrap(),
        snapshots
    );
}

#[test]
fn breaking_change_without_an_upcaster_fails_naming_the_record() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = AgentHarness::<V1>::new("acct-1");
    h.send(Cmd::Add { amount: 2 });
    let first_event = h
        .journal()
        .iter()
        .position(|e| e.kind() == Kind::Event)
        .unwrap();
    h.save_fixture(dir.path()).unwrap();

    match load(dir.path()).check::<V2NoHooks>() {
        Err(GoldenError::Replay {
            index,
            kind: Kind::Event,
            found: 1,
            node: 2,
            source: ReplayError::Decode(_),
        }) => assert_eq!(index, first_event),
        other => panic!("expected a replay error on the first event, got {other:?}"),
    }
}

#[test]
fn migration_that_differs_from_replay_is_caught() {
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    let fixture = load(dir.path());
    fixture.write_expected_state::<V2OffByOne>().unwrap();
    assert!(matches!(
        load(dir.path()).check::<V2OffByOne>(),
        Err(GoldenError::StateDiffers { which: "snapshot" })
    ));
}

#[test]
fn missing_migration_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    load(dir.path())
        .write_expected_state::<V2NoMigration>()
        .unwrap();
    match load(dir.path()).check::<V2NoMigration>() {
        Err(GoldenError::NotMigrated {
            agent,
            from: 1,
            node: 2,
            why: NotMigrated::NoMigration,
        }) => assert_eq!(agent, "acct-1"),
        other => panic!("expected NotMigrated, got {other:?}"),
    }
}

#[test]
fn newer_fixture_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = AgentHarness::<V2>::new("acct-1");
    h.send(Cmd::Add { amount: 2 });
    h.save_fixture(dir.path()).unwrap();
    match load(dir.path()).check::<V1>() {
        Err(GoldenError::Replay {
            index: 0,
            found: 2,
            node: 1,
            source: ReplayError::NewerSchema { found: 2, node: 1 },
            ..
        }) => {}
        other => panic!("expected NewerSchema, got {other:?}"),
    }
}

#[test]
fn harness_refuses_a_newer_fixture() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = AgentHarness::<V2>::new("acct-1");
    h.send(Cmd::Add { amount: 2 });
    h.save_fixture(dir.path()).unwrap();
    match AgentHarness::<V1>::from_fixture(dir.path()) {
        Err(GoldenError::Replay {
            found: 2,
            node: 1,
            source: ReplayError::NewerSchema { .. },
            ..
        }) => {}
        Err(other) => panic!("expected NewerSchema, got {other:?}"),
        Ok(_) => panic!("a V1 harness read a V2 fixture"),
    }
}

#[test]
fn corrupt_fixture_files_are_reported_with_file_and_line() {
    // Bad base64 on line 2 of the journal.
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    let journal_path = dir.path().join("journal.b64");
    let journal = fs::read_to_string(&journal_path).unwrap();
    let mut lines: Vec<&str> = journal.lines().collect();
    lines[1] = "not base64!";
    fs::write(&journal_path, lines.join("\n") + "\n").unwrap();
    match GoldenFixture::load(dir.path()) {
        Err(GoldenError::Malformed {
            file: "journal.b64",
            line: 2,
            ..
        }) => {}
        Err(other) => panic!("expected a malformed journal line 2, got {other:?}"),
        Ok(_) => panic!("a corrupt journal loaded"),
    }

    // A snapshot line with four fields.
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    fs::write(dir.path().join("snapshots.b64"), "YQ==\t1\t1\t3\n").unwrap();
    match GoldenFixture::load(dir.path()) {
        Err(GoldenError::Malformed {
            file: "snapshots.b64",
            line: 1,
            ..
        }) => {}
        Err(other) => panic!("expected a malformed snapshot line, got {other:?}"),
        Ok(_) => panic!("a corrupt snapshot file loaded"),
    }

    // No expected state.
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    fs::remove_file(dir.path().join("state.json")).unwrap();
    assert!(matches!(
        load(dir.path()).check::<V1>(),
        Err(GoldenError::MissingExpectedState)
    ));
}

#[test]
fn save_fixture_does_not_overwrite_a_journal() {
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    let journal = fs::read(dir.path().join("journal.b64")).unwrap();
    let state = fs::read(dir.path().join("state.json")).unwrap();

    let mut other = AgentHarness::<V1>::new("acct-2");
    other.send(Cmd::Add { amount: 9 });
    assert!(matches!(
        other.save_fixture(dir.path()),
        Err(GoldenError::Exists {
            file: "journal.b64"
        })
    ));
    assert_eq!(fs::read(dir.path().join("journal.b64")).unwrap(), journal);
    assert_eq!(fs::read(dir.path().join("state.json")).unwrap(), state);
}

#[test]
fn save_fixture_refuses_a_stray_state_file_and_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("state.json"), "{}\n").unwrap();
    let mut h = AgentHarness::<V1>::new("acct-1");
    h.send(Cmd::Add { amount: 2 });
    assert!(matches!(
        h.save_fixture(dir.path()),
        Err(GoldenError::Exists { file: "state.json" })
    ));
    assert_eq!(
        fs::read_to_string(dir.path().join("state.json")).unwrap(),
        "{}\n"
    );
    assert!(!dir.path().join("journal.b64").exists());
    assert!(!dir.path().join("snapshots.b64").exists());

    // A stray snapshots file, likewise.
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("snapshots.b64"), "").unwrap();
    assert!(matches!(
        h.save_fixture(dir.path()),
        Err(GoldenError::Exists {
            file: "snapshots.b64"
        })
    ));
    assert!(!dir.path().join("journal.b64").exists());
    assert!(!dir.path().join("state.json").exists());
}

#[test]
fn fixture_with_crlf_line_endings_loads() {
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    for file in ["journal.b64", "snapshots.b64"] {
        let path = dir.path().join(file);
        let text = fs::read_to_string(&path).unwrap();
        assert!(!text.contains('\r'));
        fs::write(&path, text.replace('\n', "\r\n")).unwrap();
    }
    load(dir.path()).check::<V1>().unwrap();
}

#[test]
fn fixture_without_a_snapshots_file_checks_the_replay_only() {
    let dir = tempfile::tempdir().unwrap();
    save_v1(dir.path());
    fs::remove_file(dir.path().join("snapshots.b64")).unwrap();
    load(dir.path()).check::<V1>().unwrap();
    // Only the replay is compared: a migration off by one goes unseen.
    load(dir.path())
        .write_expected_state::<V2OffByOne>()
        .unwrap();
    load(dir.path()).check::<V2OffByOne>().unwrap();
    // And the replay still is.
    fs::write(dir.path().join("state.json"), "{\"total\": 6}\n").unwrap();
    assert!(matches!(
        load(dir.path()).check::<V2>(),
        Err(GoldenError::StateDiffers { which: "replay" })
    ));
}

#[test]
fn snapshot_in_the_middle_of_the_journal_is_checked_with_its_tail() {
    // The snapshot after 2 adds; the journal and state after 4.
    let (early, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut h = AgentHarness::<V1>::new("acct-1");
    h.send(Cmd::Add { amount: 2 }).send(Cmd::Add { amount: 3 });
    h.save_fixture(early.path()).unwrap();
    h.send(Cmd::Add { amount: 4 }).send(Cmd::Add { amount: 5 });
    h.save_fixture(dir.path()).unwrap();
    let snapshot = fs::read(early.path().join("snapshots.b64")).unwrap();
    assert_ne!(
        fs::read(dir.path().join("snapshots.b64")).unwrap(),
        snapshot,
        "the snapshots differ"
    );
    fs::write(dir.path().join("snapshots.b64"), &snapshot).unwrap();

    load(dir.path()).check::<V1>().unwrap();
    load(dir.path()).write_expected_state::<V2>().unwrap();
    load(dir.path()).check::<V2>().unwrap();
    let state: Value =
        serde_json::from_slice(&fs::read(dir.path().join("state.json")).unwrap()).unwrap();
    assert_eq!(state, json!({"total": 14}));

    load(dir.path())
        .write_expected_state::<V2OffByOne>()
        .unwrap();
    assert!(matches!(
        load(dir.path()).check::<V2OffByOne>(),
        Err(GoldenError::StateDiffers { which: "snapshot" })
    ));
}

#[test]
fn harness_continues_from_a_v1_fixture_with_a_pending_call() {
    let dir = tempfile::tempdir().unwrap();
    let mut h = AgentHarness::<V1>::new("acct-1");
    h.send(Cmd::Add { amount: 2 }).send(Cmd::Ask);
    let (call, request) = h.pending_llm().remove(0);
    h.save_fixture(dir.path()).unwrap();

    let mut h2 = AgentHarness::<V2>::from_fixture(dir.path()).unwrap();
    assert_eq!(h2.pending_llm(), [(call.clone(), request)]);
    assert_eq!(h2.journal().len(), h.journal().len());
    assert_eq!(h2.state().total, 2);
    h2.resolve_llm(&call, "one more");
    assert!(h2.pending_llm().is_empty());
    assert_eq!(h2.state().total, 3);
    h2.assert_replay_matches();
    // The answer continues the journal's command offsets and time.
    let last_v1 = h.journal().last().unwrap();
    let answer = h2.journal().last().unwrap();
    let offset = |e: &truso_core::Envelope| e.cause.as_ref().unwrap().offset;
    assert_eq!(offset(answer), offset(last_v1) + 1);
    assert_eq!(answer.timestamp_ms, last_v1.timestamp_ms);
}

#[test]
fn golden_errors_hold_no_state() {
    /// A V1 fixture whose state holds the marker, in a fresh directory.
    fn secret_v1() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let mut h = AgentHarness::<V1>::new("acct-1");
        h.send(Cmd::Add { amount: 2 }).send(Cmd::Note {
            text: SECRET.to_owned(),
        });
        h.save_fixture(dir.path()).unwrap();
        dir
    }

    let mut errors: Vec<GoldenError> = Vec::new();

    let dir = secret_v1();
    errors.push(load(dir.path()).check::<V2>().unwrap_err());
    errors.push(load(dir.path()).check::<V2NoHooks>().unwrap_err());
    load(dir.path())
        .write_expected_state::<V2OffByOne>()
        .unwrap();
    errors.push(load(dir.path()).check::<V2OffByOne>().unwrap_err());
    load(dir.path())
        .write_expected_state::<V2NoMigration>()
        .unwrap();
    errors.push(load(dir.path()).check::<V2NoMigration>().unwrap_err());

    let dir = tempfile::tempdir().unwrap();
    let mut h = AgentHarness::<V2>::new("acct-1");
    h.send(Cmd::Note {
        text: SECRET.to_owned(),
    });
    h.save_fixture(dir.path()).unwrap();
    errors.push(load(dir.path()).check::<V1>().unwrap_err());
    errors.push(AgentHarness::<V1>::from_fixture(dir.path()).err().unwrap());
    errors.push(h.save_fixture(dir.path()).unwrap_err());

    // The marker's line in the expected state is not valid JSON.
    let dir = secret_v1();
    fs::write(
        dir.path().join("state.json"),
        format!("{{\"note\": {SECRET}}}\n"),
    )
    .unwrap();
    errors.push(GoldenFixture::load(dir.path()).err().unwrap());

    assert_eq!(errors.len(), 8);
    for error in &errors {
        let mut text = format!("{error} {error:?}");
        let mut source = std::error::Error::source(error);
        while let Some(inner) = source {
            text.push_str(&format!(" {inner} {inner:?}"));
            source = inner.source();
        }
        assert!(!text.contains(SECRET), "an error holds the state: {text}");
    }
}

// ---- Conversation fixtures -----------------------------------------------------

/// Talks through the runtime-kept conversation.
struct Talker;

impl Agent for Talker {
    const TYPE: &'static str = "talker";
    type State = u32;
    type Command = String;
    type Event = ();

    fn handle(_: &u32, input: Input<String>, ctx: &mut Ctx) -> Decision<()> {
        match input {
            Input::Command(text) => {
                ctx.append(Message::user(text));
                ctx.converse(ConverseRequest {
                    model: "m".into(),
                    system: None,
                    tools: vec![],
                    max_tokens: 64,
                    params: serde_json::Map::new(),
                });
                Decision::Accept(vec![])
            }
            Input::LlmResult(result) => {
                ctx.append(result.output.message);
                Decision::Accept(vec![()])
            }
            _ => Decision::Reject("unexpected input".into()),
        }
    }

    fn apply(state: &mut u32, _: &()) {
        *state += 1;
    }
}

/// Summariser that asks model `sum`.
struct Sum;

impl Summariser for Sum {
    fn name(&self) -> &str {
        "sum"
    }

    fn request(&self, previous: Option<&str>, turns: &[Message]) -> LlmRequest {
        let texts: Vec<String> = turns.iter().map(Message::text).collect();
        LlmRequest::prompt("sum", format!("{previous:?}|{}", texts.join("|")), 32)
    }

    fn summary(&self, output: &LlmOutput) -> Option<String> {
        Some(output.message.text()).filter(|text| !text.is_empty())
    }

    fn render(&self, summary: &str) -> String {
        format!("[S] {summary}")
    }
}

#[test]
fn fixture_with_a_conversation_round_trips() {
    let mut h = AgentHarness::<Talker>::new("talk-1").with_conversation(ConversationPolicy {
        max_input_tokens: None,
        max_turns: Some(6),
        keep_recent: 2,
        summariser: Arc::new(Sum),
        others: Vec::new(),
    });
    for n in 0..3 {
        h.send(format!("q{n}"));
        let (call, _) = h.pending_llm().remove(0);
        h.resolve_llm(&call, &format!("r{n}"));
    }
    h.send("q3".into());
    let summary = h
        .pending_llm()
        .into_iter()
        .find(|(_, request)| request.model == "sum")
        .unwrap();
    h.resolve_llm(&summary.0, "S");
    assert!(h.view().is_some(), "the fixture holds a compaction");
    assert!(!h.conversation().is_empty(), "the snapshot holds turns");

    let dir = tempfile::tempdir().unwrap();
    h.save_fixture(dir.path()).unwrap();
    load(dir.path()).check::<Talker>().unwrap();
}
