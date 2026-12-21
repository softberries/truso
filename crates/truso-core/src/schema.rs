//! Schema evolution: the error of the agent hooks and the migration of
//! state written under an older schema version.

use crate::agent::Agent;
use std::panic::{self, AssertUnwindSafe};

/// Why an [`Agent::upcast_event`] or [`Agent::migrate_state`] hook refused.
///
/// Built only from a `&'static str`: the hooks see plaintext, and an owned
/// message could carry payload content into logs. Its `Debug` and `Display`
/// output is the reason alone.
///
/// A hook returns this rather than panicking: a caught panic still has its
/// message printed by the process's panic hook, so a hook must never
/// `unwrap`, `expect` or panic with text derived from the value it was given.
#[derive(Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct SchemaError(&'static str);

impl SchemaError {
    /// An error with this reason. The reason must not hold payload content.
    pub const fn new(reason: &'static str) -> Self {
        SchemaError(reason)
    }

    /// The reason given to [`SchemaError::new`].
    pub const fn reason(&self) -> &'static str {
        self.0
    }
}

impl std::fmt::Debug for SchemaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

/// Why state of an older schema version was not migrated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotMigrated {
    /// The agent has no migration for this version ([`Agent::migrate_state`]
    /// returned `Ok(None)`).
    NoMigration,
    /// The hook returned an error with this reason.
    Failed(&'static str),
    /// The hook panicked.
    Panicked,
    /// The hook's result is not a valid state.
    Undecodable,
}

impl NotMigrated {
    /// A short static description, free of payload content.
    pub const fn as_str(&self) -> &'static str {
        match self {
            NotMigrated::NoMigration => "no migration",
            NotMigrated::Failed(reason) => reason,
            NotMigrated::Panicked => "the hook panicked",
            NotMigrated::Undecodable => "the migrated state does not decode",
        }
    }
}

/// Runs `A::migrate_state(from, state)` with panics caught, then decodes the
/// result into `A::State`.
pub fn migrated_state<A: Agent>(
    from: u32,
    state: serde_json::Value,
) -> Result<A::State, NotMigrated> {
    let migrated = panic::catch_unwind(AssertUnwindSafe(|| A::migrate_state(from, state)))
        .map_err(|_| NotMigrated::Panicked)?
        .map_err(|e| NotMigrated::Failed(e.reason()))?
        .ok_or(NotMigrated::NoMigration)?;
    serde_json::from_value(migrated).map_err(|_| NotMigrated::Undecodable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{Decision, Input};
    use crate::ctx::Ctx;
    use crate::test_support::{BOOM, with_boom_silenced};
    use serde::{Deserialize, Serialize};
    use serde_json::{Value, json};

    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
    struct State {
        total: i64,
    }

    macro_rules! v2_agent {
        ($name:ident, $migrate:expr) => {
            struct $name;
            impl Agent for $name {
                const TYPE: &'static str = "schema-test";
                const SCHEMA_VERSION: u32 = 2;
                type State = State;
                type Command = ();
                type Event = ();
                fn handle(_: &State, _: Input<()>, _: &mut Ctx) -> Decision<()> {
                    Decision::Accept(vec![])
                }
                fn apply(_: &mut State, _: &()) {}
                fn migrate_state(from: u32, state: Value) -> Result<Option<Value>, SchemaError> {
                    let migrate: fn(u32, Value) -> Result<Option<Value>, SchemaError> = $migrate;
                    migrate(from, state)
                }
            }
        };
    }

    v2_agent!(V2, |_, v| Ok(Some(json!({"total": v["value"]}))));
    v2_agent!(V2NoMigration, |_, _| Ok(None));
    v2_agent!(V2BadMigration, |_, _| Ok(Some(json!({"wrong": 1}))));
    v2_agent!(V2PanicMigration, |_, _| panic!("{BOOM}"));
    v2_agent!(V2FailedMigration, |_, _| Err(SchemaError::new("too old")));

    #[test]
    fn migrated_state_decodes_the_hook_result() {
        let state = migrated_state::<V2>(1, json!({"value": 5})).unwrap();
        assert_eq!(state.total, 5);
    }

    #[test]
    fn migrated_state_none_is_no_migration() {
        assert_eq!(
            migrated_state::<V2NoMigration>(1, json!({"value": 5})).unwrap_err(),
            NotMigrated::NoMigration
        );
    }

    #[test]
    fn migrated_state_panic_is_caught() {
        let result =
            with_boom_silenced(|| migrated_state::<V2PanicMigration>(1, json!({"value": 5})));
        assert_eq!(result.unwrap_err(), NotMigrated::Panicked);
    }

    #[test]
    fn migrated_state_bad_shape_is_undecodable() {
        assert_eq!(
            migrated_state::<V2BadMigration>(1, json!({"value": 5})).unwrap_err(),
            NotMigrated::Undecodable
        );
    }

    #[test]
    fn migrated_state_hook_error_carries_its_reason() {
        let err = migrated_state::<V2FailedMigration>(1, json!({})).unwrap_err();
        assert_eq!(err, NotMigrated::Failed("too old"));
        assert_eq!(err.as_str(), "too old");
    }

    #[test]
    fn schema_error_debug_and_display_are_the_reason_only() {
        let e = SchemaError::new("no source");
        assert_eq!(e.to_string(), "no source");
        assert_eq!(format!("{e:?}"), "no source");
        assert_eq!(e.reason(), "no source");
    }
}
