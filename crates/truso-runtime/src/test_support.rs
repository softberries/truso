//! Helpers shared by the unit tests of this crate: a panic silencer, the
//! schema-evolution test agents, a conversation test agent, a storage of
//! agent types and the chunks of a fake journal.

use std::collections::HashMap;
use std::panic;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use truso_core::{Agent, Ctx, Decision, Envelope, Input, SchemaError};
use truso_storage::{
    BoxFuture, CommandSink, CommandSource, FollowFrom, JournalChunk, JournalFollow, JournalRead,
    KeyRead, OutputFollow, OutputSource, OwnerMap, SnapshotRead, Storage, StorageError,
};

/// The chunk of at most `max` records a fake journal returns, where
/// `records` are all of its records from the offset asked.
pub(crate) fn chunk_of(
    mut records: Vec<(i64, Envelope)>,
    max: usize,
) -> Result<JournalChunk, StorageError> {
    if max == 0 {
        return Err(StorageError::Config("a chunk of 0 records".into()));
    }
    let more = records.len() > max;
    records.truncate(max);
    let next = records
        .last()
        .filter(|_| more)
        .map(|(offset, _)| offset + 1);
    Ok(JournalChunk { records, next })
}

/// The message of every panic a test raises on purpose.
pub(crate) const BOOM: &str = "test boom";

/// A panic hook, as `panic::take_hook` returns it.
type Hook = Box<dyn Fn(&panic::PanicHookInfo<'_>) + Sync + Send>;

/// Silences panics with the message [`BOOM`] while held, passing every
/// other panic to the previous hook, which is restored on drop. Holders
/// are serialized: the hook is global to the test process.
pub(crate) struct BoomSilenced {
    previous: Option<Arc<Hook>>,
    _serial: std::sync::MutexGuard<'static, ()>,
}

/// Silences panics with the message [`BOOM`] until the result is dropped.
pub(crate) fn silence_boom() -> BoomSilenced {
    static HOOK: Mutex<()> = Mutex::new(());
    let serial = HOOK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let previous = Arc::new(panic::take_hook());
    let delegate = Arc::clone(&previous);
    panic::set_hook(Box::new(move |info| {
        let payload = info.payload();
        let message = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
        if message != Some(BOOM) {
            delegate(info);
        }
    }));
    BoomSilenced {
        previous: Some(previous),
        _serial: serial,
    }
}

impl Drop for BoomSilenced {
    fn drop(&mut self) {
        let _ = panic::take_hook();
        if let Some(Ok(hook)) = self.previous.take().map(Arc::try_unwrap) {
            panic::set_hook(hook);
        }
    }
}

// ---- Schema-evolution test agents ------------------------------------------
//
// Two agents of one type, differing in `SCHEMA_VERSION`. V1 events are
// `{"Added":{"amount":5}}` and its state `{"value":5}`; V2 events are
// `{"Added":{"amount":5,"source":"..."}}` and its state `{"total":5}`. Both
// take counter commands, `{"Add":{"amount":5}}`.

/// A command of the test agents, shaped as a counter command.
#[derive(Serialize, Deserialize)]
pub(crate) enum Cmd {
    /// Adds `amount`.
    Add {
        /// The amount to add.
        amount: i64,
    },
}

/// The state of [`V1`].
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct V1State {
    /// The sum of the amounts added.
    pub value: i64,
}

/// An event of [`V1`].
#[derive(Serialize, Deserialize)]
pub(crate) enum V1Event {
    /// An amount was added.
    Added {
        /// The amount added.
        amount: i64,
    },
}

/// The agent at schema version 1.
pub(crate) struct V1;

impl Agent for V1 {
    const TYPE: &'static str = "versioned";
    const SCHEMA_VERSION: u32 = 1;
    type State = V1State;
    type Command = Cmd;
    type Event = V1Event;

    fn handle(_state: &V1State, input: Input<Cmd>, _ctx: &mut Ctx) -> Decision<V1Event> {
        match input {
            Input::Command(Cmd::Add { amount }) => {
                Decision::Accept(vec![V1Event::Added { amount }])
            }
            _ => Decision::Reject("only Add".to_owned()),
        }
    }

    fn apply(state: &mut V1State, event: &V1Event) {
        let V1Event::Added { amount } = event;
        state.value += amount;
    }
}

/// The state of the agents at schema version 2 and later.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct V2State {
    /// The sum of the amounts added.
    pub total: i64,
}

/// An event of the agents at schema version 2 and later.
#[derive(Serialize, Deserialize)]
pub(crate) enum V2Event {
    /// An amount was added.
    Added {
        /// The amount added.
        amount: i64,
        /// Where the amount came from: `live`, or `legacy` when upcast.
        source: String,
    },
}

/// A state migration hook, as [`Agent::migrate_state`].
type Migrate = fn(u32, Value) -> Result<Option<Value>, SchemaError>;

/// The upcaster of every later agent: inserts `"source":"legacy"` into
/// an `Added` event.
fn legacy_source(_from: u32, mut event: Value) -> Result<Value, SchemaError> {
    let added = event
        .get_mut("Added")
        .and_then(Value::as_object_mut)
        .ok_or(SchemaError::new("not an Added event"))?;
    added.insert("source".to_owned(), json!("legacy"));
    Ok(event)
}

/// The migration of [`V2`]: `{"value":n}` becomes `{"total":n}`.
fn value_to_total(_from: u32, state: Value) -> Result<Option<Value>, SchemaError> {
    Ok(state.get("value").map(|n| json!({ "total": n })))
}

/// Defines an agent of the later shape at `version` whose
/// [`Agent::migrate_state`] is `migrate`.
macro_rules! later_agent {
    ($(#[$doc:meta])* $name:ident, $version:expr, $migrate:expr) => {
        $(#[$doc])*
        pub(crate) struct $name;

        impl Agent for $name {
            const TYPE: &'static str = "versioned";
            const SCHEMA_VERSION: u32 = $version;
            type State = V2State;
            type Command = Cmd;
            type Event = V2Event;

            fn handle(_state: &V2State, input: Input<Cmd>, _ctx: &mut Ctx) -> Decision<V2Event> {
                match input {
                    Input::Command(Cmd::Add { amount }) => Decision::Accept(vec![V2Event::Added {
                        amount,
                        source: "live".to_owned(),
                    }]),
                    _ => Decision::Reject("only Add".to_owned()),
                }
            }

            fn apply(state: &mut V2State, event: &V2Event) {
                let V2Event::Added { amount, .. } = event;
                state.total += amount;
            }

            fn upcast_event(from: u32, event: Value) -> Result<Value, SchemaError> {
                legacy_source(from, event)
            }

            fn migrate_state(from: u32, state: Value) -> Result<Option<Value>, SchemaError> {
                let migrate: Migrate = $migrate;
                migrate(from, state)
            }
        }
    };
}

later_agent!(
    /// The agent at schema version 2, with both hooks.
    V2,
    2,
    value_to_total
);
later_agent!(
    /// [`V2`] without a state migration (upcaster only).
    V2NoMigration,
    2,
    |_, _| Ok(None)
);
later_agent!(
    /// [`V2`] whose migration returns a state that does not decode.
    V2BadMigration,
    2,
    |_, _| Ok(Some(json!({ "wrong": 1 })))
);
later_agent!(
    /// [`V2`] whose migration panics with [`BOOM`].
    V2PanicMigration,
    2,
    |_, _| panic!("{BOOM}")
);
later_agent!(
    /// [`V2`] whose migration has none for a state of value 7, and
    /// migrates every other.
    V2NoMigrationFor7,
    2,
    |from, state| {
        if state.get("value") == Some(&json!(7)) {
            return Ok(None);
        }
        value_to_total(from, state)
    }
);

/// How many times [`V2Counted`]'s migration was called.
pub(crate) static V2_COUNTED_CALLS: AtomicUsize = AtomicUsize::new(0);

later_agent!(
    /// [`V2`] counting its migration calls in [`V2_COUNTED_CALLS`]. One
    /// test only uses it, so the count is that test's.
    V2Counted,
    2,
    |from, state| {
        V2_COUNTED_CALLS.fetch_add(1, Ordering::SeqCst);
        value_to_total(from, state)
    }
);

/// The versions [`V3`]'s migration was called from, in call order.
pub(crate) static V3_MIGRATED_FROM: Mutex<Vec<u32>> = Mutex::new(Vec::new());

later_agent!(
    /// The agent at schema version 3, of [`V2`]'s shape: migrates
    /// version-1 state in one call, recording the version in
    /// [`V3_MIGRATED_FROM`]. One test only uses it.
    V3,
    3,
    |from, state| {
        V3_MIGRATED_FROM
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(from);
        if from != 1 {
            return Err(SchemaError::new("migrates only from version 1"));
        }
        value_to_total(from, state)
    }
);

// ---- Conversation test agent -----------------------------------------------
//
// `Talk` keeps its conversation in the runtime: a `Say` appends the user's
// text and makes a conversation call; an LLM result appends the reply.
// `Scripted` summarises deterministically. Both mirror truso-core's test
// agents of the same names.

/// The request every [`Talk`] conversation call makes.
pub(crate) fn req() -> truso_core::ConverseRequest {
    truso_core::ConverseRequest {
        model: "m".into(),
        system: Some("Be brief.".into()),
        tools: vec![],
        max_tokens: 64,
        params: serde_json::Map::new(),
    }
}

/// Test agent that talks through the runtime-kept conversation.
pub(crate) struct Talk;

/// State of [`Talk`]: how many replies it appended.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct TalkState {
    /// Replies appended.
    pub replies: u32,
}

/// Commands of [`Talk`].
#[derive(Serialize, Deserialize)]
pub(crate) enum TalkCmd {
    /// `append(user(text))`, then `converse(req())`.
    Say(String),
}

/// Events of [`Talk`].
#[derive(Serialize, Deserialize)]
pub(crate) enum TalkEvent {
    /// A reply was appended.
    Replied,
}

impl Agent for Talk {
    const TYPE: &'static str = "talk";
    type State = TalkState;
    type Command = TalkCmd;
    type Event = TalkEvent;

    fn handle(_state: &TalkState, input: Input<TalkCmd>, ctx: &mut Ctx) -> Decision<TalkEvent> {
        match input {
            Input::Command(TalkCmd::Say(text)) => {
                ctx.append(truso_core::Message::user(text));
                ctx.converse(req());
                Decision::Accept(vec![])
            }
            Input::LlmResult(result) => {
                ctx.append(result.output.message);
                Decision::Accept(vec![TalkEvent::Replied])
            }
            _ => Decision::Reject("talk takes no tool outcome".into()),
        }
    }

    fn apply(state: &mut TalkState, event: &TalkEvent) {
        let TalkEvent::Replied = event;
        state.replies += 1;
    }
}

/// Test summariser, named `"scripted"`: the summary is the output's text
/// if it ended its turn and is not empty; renders it as `"[S] {summary}"`.
pub(crate) struct Scripted;

impl truso_core::Summariser for Scripted {
    fn name(&self) -> &str {
        "scripted"
    }

    fn request(
        &self,
        previous: Option<&str>,
        turns: &[truso_core::Message],
    ) -> truso_core::LlmRequest {
        let texts: Vec<String> = turns.iter().map(truso_core::Message::text).collect();
        truso_core::LlmRequest::prompt("sum", format!("{previous:?}|{}", texts.join("|")), 32)
    }

    fn summary(&self, output: &truso_core::LlmOutput) -> Option<String> {
        let text = output.message.text();
        (output.stop == truso_core::StopReason::EndTurn && !text.is_empty()).then_some(text)
    }

    fn render(&self, summary: &str) -> String {
        format!("[S] {summary}")
    }
}

/// A policy compacting past `turns` turns, keeping `keep`, with [`Scripted`].
pub(crate) fn policy(turns: usize, keep: usize) -> truso_core::ConversationPolicy {
    truso_core::ConversationPolicy {
        max_input_tokens: None,
        max_turns: Some(turns),
        keep_recent: keep,
        summariser: Arc::new(Scripted),
        others: Vec::new(),
    }
}

/// What a dispatcher that never regenerates runs regenerations with: the
/// journal of a cluster that is never reached, and no policy.
pub(crate) fn no_regen() -> crate::dispatch::RegenSetup {
    let storage = truso_kafka::KafkaStorage::new(truso_kafka::KafkaConfig {
        bootstrap_servers: "127.0.0.1:9".into(),
        overrides: Vec::new(),
    });
    crate::dispatch::RegenSetup {
        journal: storage.reader(),
        policy: None,
    }
}

// ---- Message targets -------------------------------------------------------

/// A storage that knows which agent types are set up and nothing else: every
/// method but [`Storage::find_partitions`] panics.
#[derive(Default)]
pub(crate) struct TypesStorage {
    /// The partition count of each agent type set up.
    types: Mutex<HashMap<String, i32>>,
    /// Whether lookups fail.
    failing: AtomicBool,
    /// Every agent type looked up, in order.
    lookups: Mutex<Vec<String>>,
}

impl TypesStorage {
    /// A storage with `types` set up, each with its partition count.
    pub(crate) fn new(types: &[(&str, i32)]) -> Self {
        let storage = TypesStorage::default();
        for (name, partitions) in types {
            storage.set_up(name, *partitions);
        }
        storage
    }

    /// Sets agent type `name` up with `partitions` partitions.
    pub(crate) fn set_up(&self, name: &str, partitions: i32) {
        self.types
            .lock()
            .unwrap()
            .insert(name.to_owned(), partitions);
    }

    /// Makes every later lookup fail, or succeed again.
    pub(crate) fn fail(&self, failing: bool) {
        self.failing.store(failing, Ordering::SeqCst);
    }

    /// The agent types looked up so far, failed lookups included.
    pub(crate) fn lookups(&self) -> Vec<String> {
        self.lookups.lock().unwrap().clone()
    }
}

impl Storage for TypesStorage {
    fn find_partitions<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Option<i32>, StorageError>> {
        Box::pin(async move {
            self.lookups.lock().unwrap().push(agent_type.to_owned());
            if self.failing.load(Ordering::SeqCst) {
                return Err(StorageError::Fatal("storage is down".into()));
            }
            Ok(self.types.lock().unwrap().get(agent_type).copied())
        })
    }

    fn ensure<'a>(&'a self, _: &'a str, _: i32) -> BoxFuture<'a, Result<(), StorageError>> {
        unreachable!("only lookups")
    }

    fn partition_count<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<i32, StorageError>> {
        unreachable!("only lookups")
    }

    fn commands<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>> {
        unreachable!("only lookups")
    }

    fn command_sink(&self, _: &str) -> Result<Arc<dyn CommandSink>, StorageError> {
        unreachable!("only lookups")
    }

    fn reader(&self) -> Arc<dyn JournalRead> {
        unreachable!("only lookups")
    }

    fn owners(&self) -> Arc<dyn OwnerMap> {
        unreachable!("only lookups")
    }

    fn outputs<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn OutputSource>, StorageError>> {
        unreachable!("only lookups")
    }

    fn follow_journal<'a>(
        &'a self,
        _: &'a str,
        _: i32,
        _: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn JournalFollow>, StorageError>> {
        unreachable!("only lookups")
    }

    fn follow_outputs<'a>(
        &'a self,
        _: &'a str,
        _: i32,
        _: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn OutputFollow>, StorageError>> {
        unreachable!("only lookups")
    }

    fn max_record_bytes(&self) -> usize {
        unreachable!("only lookups")
    }

    fn keys(&self) -> Arc<dyn KeyRead> {
        unreachable!("only lookups")
    }

    fn snapshots(&self) -> Arc<dyn SnapshotRead> {
        unreachable!("only lookups")
    }
}
