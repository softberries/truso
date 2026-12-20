//! Helpers shared by the unit tests of this crate: a panic silencer and
//! the schema-evolution test agents.

use std::panic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use truso_core::{Agent, Ctx, Decision, Input, SchemaError};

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
