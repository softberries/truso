//! The tools of a node, the allow-list of an agent type, and the check a
//! tool call passes before it runs (decisions 010, 031, 034).

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use truso_core::ToolRequest;

use crate::tool::Tool;

/// The tools an agent type may call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AllowList {
    /// Every registered tool.
    All,
    /// Only the tools with these names.
    Only(BTreeSet<String>),
}

impl AllowList {
    /// Whether the tool named `tool` is on the list.
    fn permits(&self, tool: &str) -> bool {
        match self {
            AllowList::All => true,
            AllowList::Only(names) => names.contains(tool),
        }
    }
}

/// The most bytes the reason of a [`RejectedCall`] (its `Display` text,
/// prefix included) can take; a longer one is cut and ends in `…`.
pub const MAX_REJECTION_REASON: usize = 512;

/// Why a tool call is refused without running. Its `Display` is the reason
/// journaled with the rejection: a prefix naming the variant, then its text,
/// cut so the whole is at most [`MAX_REJECTION_REASON`] bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RejectedCall {
    /// No tool of this name is registered; holds the requested name.
    Unregistered(String),
    /// The tool is registered but not on the agent type's allow-list; holds
    /// its name.
    NotAllowed(String),
    /// The arguments do not satisfy the tool's schema. Holds the location of
    /// the first failure (a JSON Pointer built from argument keys and array
    /// indices) and the validator's message, which can name argument keys and
    /// operands of the schema, never an argument value.
    InvalidArguments(String),
}

impl fmt::Display for RejectedCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (prefix, text) = match self {
            RejectedCall::Unregistered(t) => ("unregistered_tool: ", t),
            RejectedCall::NotAllowed(t) => ("tool_not_allowed: ", t),
            RejectedCall::InvalidArguments(t) => ("invalid_arguments: ", t),
        };
        f.write_str(&truncate_reason(
            &format!("{prefix}{text}"),
            MAX_REJECTION_REASON,
        ))
    }
}

/// `reason` cut to at most `max` bytes: unchanged if it fits, otherwise cut
/// at the last character boundary that leaves room for a trailing `…` (3
/// bytes) and ended with it. With `max` under 3 bytes the cut text has no
/// marker.
pub fn truncate_reason(reason: &str, max: usize) -> Cow<'_, str> {
    const MARKER: char = '…';
    if reason.len() <= max {
        return Cow::Borrowed(reason);
    }
    let Some(room) = max.checked_sub(MARKER.len_utf8()) else {
        return Cow::Borrowed(&reason[..reason.floor_char_boundary(max)]);
    };
    let mut cut = reason[..reason.floor_char_boundary(room)].to_owned();
    cut.push(MARKER);
    Cow::Owned(cut)
}

impl std::error::Error for RejectedCall {}

/// Failure to register a tool.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RegistryError {
    /// A tool of this name is already registered.
    #[error("tool {0:?} registered twice")]
    Duplicate(String),
    /// The tool's [`Tool::timeout`] is zero: no call could ever finish.
    #[error("tool {0:?} has a zero timeout")]
    ZeroTimeout(String),
    /// The tool's [`Tool::validate`] refused its configuration.
    #[error("tool {tool:?} is misconfigured: {reason}")]
    Invalid {
        /// Name of the tool.
        tool: String,
        /// The message [`Tool::validate`] returned.
        reason: String,
    },
    /// The tool's argument schema does not compile.
    #[error("schema of tool {tool:?} does not compile: {reason}")]
    InvalidSchema {
        /// Name of the tool.
        tool: String,
        /// What the compiler reported.
        reason: String,
    },
}

/// A registered tool and its compiled argument schema.
#[derive(Clone)]
struct Registered {
    tool: Arc<dyn Tool>,
    schema: Arc<jsonschema::Validator>,
}

/// The tools of a node, by name, each with its compiled argument schema.
/// Cloning is cheap: clones share the tools.
#[derive(Clone, Default)]
pub struct ToolRegistry {
    tools: Arc<HashMap<String, Registered>>,
}

impl ToolRegistry {
    /// Registers `tool`, compiling its schema. Fails if a tool of the same
    /// name is registered, its timeout is zero, its [`Tool::validate`]
    /// refuses its configuration or the schema does not compile.
    ///
    /// The schema's draft is read from its `$schema` keyword, Draft 2020-12
    /// if it has none. Nothing is fetched: a `$ref` to anything but the
    /// schema itself or a bundled meta-schema fails to compile.
    pub fn register(&mut self, tool: Arc<dyn Tool>) -> Result<(), RegistryError> {
        let name = tool.name().to_owned();
        if self.tools.contains_key(&name) {
            return Err(RegistryError::Duplicate(name));
        }
        if tool.timeout().is_zero() {
            return Err(RegistryError::ZeroTimeout(name));
        }
        if let Err(reason) = tool.validate() {
            return Err(RegistryError::Invalid { tool: name, reason });
        }
        let schema = jsonschema::options()
            .offline()
            .build(&tool.schema())
            .map_err(|e| RegistryError::InvalidSchema {
                tool: name.clone(),
                reason: e.to_string(),
            })?;
        Arc::make_mut(&mut self.tools).insert(
            name,
            Registered {
                tool,
                schema: Arc::new(schema),
            },
        );
        Ok(())
    }

    /// Whether a tool named `name` is registered.
    pub fn contains(&self, name: &str) -> bool {
        self.tools.contains_key(name)
    }

    /// Checks a call before it runs: the tool is registered, on `allowed`,
    /// and the arguments satisfy its schema. Returns the tool to run.
    ///
    /// A rejection's reason can contain the requested tool name, argument
    /// keys (in the failing location, a JSON Pointer that is empty for the
    /// whole value, and in messages such as one listing unexpected
    /// properties) and operands of the schema; argument values are replaced
    /// by `value`. Only the first failure is reported, and the reason is
    /// bounded by [`MAX_REJECTION_REASON`].
    pub fn check(
        &self,
        allowed: &AllowList,
        request: &ToolRequest,
    ) -> Result<Arc<dyn Tool>, RejectedCall> {
        let Some(registered) = self.tools.get(&request.tool) else {
            return Err(RejectedCall::Unregistered(request.tool.clone()));
        };
        if !allowed.permits(&request.tool) {
            return Err(RejectedCall::NotAllowed(request.tool.clone()));
        }
        registered.schema.validate(&request.args).map_err(|e| {
            RejectedCall::InvalidArguments(format!("at '{}': {}", e.instance_path(), e.masked()))
        })?;
        Ok(Arc::clone(&registered.tool))
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;

    use serde_json::{Value, json};

    use super::*;
    use crate::tool::{Semantics, ToolCall, ToolError};

    /// A tool that echoes its arguments, with the given name and schema.
    struct Echo {
        name: &'static str,
        schema: Value,
    }

    impl Tool for Echo {
        fn name(&self) -> &str {
            self.name
        }
        fn semantics(&self) -> Semantics {
            Semantics::Idempotent
        }
        fn schema(&self) -> Value {
            self.schema.clone()
        }
        fn call<'a>(
            &'a self,
            call: &'a ToolCall,
        ) -> Pin<Box<dyn Future<Output = Result<Value, ToolError>> + Send + 'a>> {
            Box::pin(async move { Ok(call.args.clone()) })
        }
    }

    fn transfer_schema() -> Value {
        json!({
            "type": "object",
            "properties": {
                "to": {"type": "string"},
                "amount": {"type": "integer", "minimum": 1}
            },
            "required": ["to", "amount"]
        })
    }

    /// A registry holding `transfer` (with [`transfer_schema`]) and `lookup`
    /// (any object).
    fn registry() -> ToolRegistry {
        let mut r = ToolRegistry::default();
        r.register(Arc::new(Echo {
            name: "transfer",
            schema: transfer_schema(),
        }))
        .unwrap();
        r.register(Arc::new(Echo {
            name: "lookup",
            schema: json!({"type": "object"}),
        }))
        .unwrap();
        r
    }

    fn only(names: &[&str]) -> AllowList {
        AllowList::Only(names.iter().map(|n| (*n).to_owned()).collect())
    }

    fn request(tool: &str, args: Value) -> ToolRequest {
        ToolRequest {
            tool: tool.to_owned(),
            args,
        }
    }

    #[test]
    fn unregistered_tool_is_rejected() {
        let r = registry();
        let err = r
            .check(&AllowList::All, &request("delete_all", json!({})))
            .err()
            .unwrap();
        assert_eq!(err, RejectedCall::Unregistered("delete_all".into()));
        assert_eq!(err.to_string(), "unregistered_tool: delete_all");
        assert!(!r.contains("delete_all"));
        assert!(r.contains("transfer"));
    }

    #[test]
    fn tool_outside_the_allow_list_is_rejected() {
        let r = registry();
        let args = json!({"to": "bob", "amount": 5});
        let err = r
            .check(&only(&["lookup"]), &request("transfer", args.clone()))
            .err()
            .unwrap();
        assert_eq!(err, RejectedCall::NotAllowed("transfer".into()));
        assert_eq!(err.to_string(), "tool_not_allowed: transfer");
        // An empty list allows nothing.
        let err = r
            .check(&only(&[]), &request("transfer", args))
            .err()
            .unwrap();
        assert_eq!(err.to_string(), "tool_not_allowed: transfer");
    }

    #[test]
    fn arguments_that_fail_the_schema_are_rejected() {
        let r = registry();
        let allowed = only(&["transfer"]);
        let err = r
            .check(
                &allowed,
                &request("transfer", json!({"to": "bob", "amount": 0})),
            )
            .err()
            .unwrap();
        let reason = err.to_string();
        assert!(matches!(err, RejectedCall::InvalidArguments(_)), "{reason}");
        assert!(reason.starts_with("invalid_arguments: "), "{reason}");
        assert!(reason.contains("/amount"), "reason names no path: {reason}");

        let missing = r
            .check(&allowed, &request("transfer", json!({"to": "bob"})))
            .err()
            .unwrap()
            .to_string();
        assert!(missing.starts_with("invalid_arguments: "), "{missing}");
        assert!(missing.contains("amount"), "{missing}");

        let not_an_object = r
            .check(&allowed, &request("transfer", json!("bob")))
            .err()
            .unwrap();
        assert!(matches!(not_an_object, RejectedCall::InvalidArguments(_)));
    }

    #[test]
    fn valid_call_returns_the_tool() {
        let r = registry();
        let tool = r
            .check(
                &only(&["transfer"]),
                &request("transfer", json!({"to": "bob", "amount": 5})),
            )
            .unwrap();
        assert_eq!(tool.name(), "transfer");
        let tool = r
            .check(&AllowList::All, &request("lookup", json!({"id": 7})))
            .unwrap();
        assert_eq!(tool.name(), "lookup");
    }

    #[test]
    fn duplicate_tool_name_is_an_error() {
        let mut r = registry();
        let err = r
            .register(Arc::new(Echo {
                name: "lookup",
                schema: json!({"type": "string"}),
            }))
            .unwrap_err();
        assert_eq!(err, RegistryError::Duplicate("lookup".into()));
        // The first registration stands.
        assert!(
            r.check(&AllowList::All, &request("lookup", json!({})))
                .is_ok()
        );
    }

    /// A tool named `slow` whose calls may take `timeout`.
    struct Timed(std::time::Duration);

    impl Tool for Timed {
        fn name(&self) -> &str {
            "slow"
        }
        fn semantics(&self) -> Semantics {
            Semantics::AtMostOnce
        }
        fn schema(&self) -> Value {
            json!({})
        }
        fn timeout(&self) -> std::time::Duration {
            self.0
        }
        fn call<'a>(
            &'a self,
            _call: &'a ToolCall,
        ) -> Pin<Box<dyn Future<Output = Result<Value, ToolError>> + Send + 'a>> {
            Box::pin(async { Ok(Value::Null) })
        }
    }

    #[test]
    fn zero_timeout_is_an_error() {
        let mut r = ToolRegistry::default();
        let err = r
            .register(Arc::new(Timed(std::time::Duration::ZERO)))
            .unwrap_err();
        assert_eq!(err, RegistryError::ZeroTimeout("slow".into()));
        assert!(!r.contains("slow"));
        r.register(Arc::new(Timed(std::time::Duration::from_nanos(1))))
            .unwrap();
        assert!(r.contains("slow"));
    }

    /// A tool whose [`Tool::validate`] returns the held value.
    struct Checked(Result<(), String>);

    impl Tool for Checked {
        fn name(&self) -> &str {
            "checked"
        }
        fn semantics(&self) -> Semantics {
            Semantics::Queryable
        }
        fn schema(&self) -> Value {
            json!({})
        }
        fn validate(&self) -> Result<(), String> {
            self.0.clone()
        }
        fn call<'a>(
            &'a self,
            _call: &'a ToolCall,
        ) -> Pin<Box<dyn Future<Output = Result<Value, ToolError>> + Send + 'a>> {
            Box::pin(async { Ok(Value::Null) })
        }
    }

    #[test]
    fn tool_that_fails_validation_is_not_registered() {
        let mut r = ToolRegistry::default();
        let err = r
            .register(Arc::new(Checked(Err("no status URL".into()))))
            .unwrap_err();
        assert_eq!(
            err,
            RegistryError::Invalid {
                tool: "checked".into(),
                reason: "no status URL".into()
            }
        );
        assert_eq!(
            err.to_string(),
            "tool \"checked\" is misconfigured: no status URL"
        );
        assert!(!r.contains("checked"));
        r.register(Arc::new(Checked(Ok(())))).unwrap();
        assert!(r.contains("checked"));
    }

    #[test]
    fn truncate_reason_cuts_on_a_char_boundary_with_a_marker() {
        assert_eq!(truncate_reason("short", 5), "short");
        assert!(matches!(truncate_reason("short", 5), Cow::Borrowed(_)));
        assert_eq!(truncate_reason("abcdef", 5), "ab…");
        // "é" is 2 bytes: 7 bytes of room for text holds three of them.
        let cut = truncate_reason("éééééé", 10);
        assert_eq!(cut, "ééé…");
        assert!(cut.len() <= 10);
        // No room for the marker.
        assert_eq!(truncate_reason("éé", 3), "…");
        assert_eq!(truncate_reason("éé", 2), "é");
        assert_eq!(truncate_reason("abc", 0), "");
    }

    #[test]
    fn schema_that_does_not_compile_is_an_error() {
        let mut r = ToolRegistry::default();
        let err = r
            .register(Arc::new(Echo {
                name: "bad",
                schema: json!({"type": 12}),
            }))
            .unwrap_err();
        assert!(
            matches!(&err, RegistryError::InvalidSchema { tool, .. } if tool == "bad"),
            "{err}"
        );
        // A reference that would need fetching does not compile either.
        let err = r
            .register(Arc::new(Echo {
                name: "remote",
                schema: json!({"$ref": "https://example.com/schema.json"}),
            }))
            .unwrap_err();
        assert!(
            matches!(&err, RegistryError::InvalidSchema { tool, .. } if tool == "remote"),
            "{err}"
        );
        assert!(!r.contains("bad"));
        assert!(!r.contains("remote"));
    }

    #[test]
    fn rejection_reason_never_contains_the_argument_value() {
        let r = registry();
        let sentinel = "SENTINEL-4c1f-secret";
        let reason = r
            .check(
                &AllowList::All,
                &request("transfer", json!({"to": sentinel, "amount": sentinel})),
            )
            .err()
            .unwrap()
            .to_string();
        assert!(reason.starts_with("invalid_arguments: "), "{reason}");
        assert!(reason.contains("/amount"), "{reason}");
        assert!(!reason.contains(sentinel), "{reason}");
    }

    /// An oversized tool name of multi-byte characters.
    fn long_name() -> String {
        "ü".repeat(1_000)
    }

    /// A registry holding `strict`, which takes only an `a` property,
    /// `ints`, whose properties must all be integers, and a tool named
    /// [`long_name`].
    fn strict_registry() -> ToolRegistry {
        let mut r = ToolRegistry::default();
        r.register(Arc::new(Echo {
            name: "strict",
            schema: json!({
                "type": "object",
                "properties": {"a": {"type": "integer"}},
                "additionalProperties": false
            }),
        }))
        .unwrap();
        r.register(Arc::new(Echo {
            name: "ints",
            schema: json!({"type": "object", "additionalProperties": {"type": "integer"}}),
        }))
        .unwrap();
        r.register(Arc::new(Echo {
            name: long_name().leak(),
            schema: json!({}),
        }))
        .unwrap();
        r
    }

    /// An oversized key, starting with `b` then multi-byte characters.
    fn long_key() -> String {
        format!("b{}", "é€".repeat(400))
    }

    /// Arguments with one oversized key, which sorts first and so is the
    /// one reported, and many short keys.
    fn oversized_args() -> Value {
        let mut args = serde_json::Map::new();
        args.insert(long_key(), json!(1));
        for i in 0..200 {
            args.insert(format!("k{i}"), json!(i));
        }
        Value::Object(args)
    }

    #[test]
    fn rejection_reason_is_bounded() {
        let r = strict_registry();
        let long_name = long_name();
        let cases = [
            (
                r.check(&AllowList::All, &request("strict", oversized_args())),
                "invalid_arguments: ",
            ),
            (
                r.check(&AllowList::All, &request("ints", json!({long_key(): "x"}))),
                "invalid_arguments: ",
            ),
            (
                r.check(
                    &AllowList::All,
                    &request(&format!("x{long_name}"), json!({})),
                ),
                "unregistered_tool: ",
            ),
            (
                r.check(&only(&[]), &request(&long_name, json!({}))),
                "tool_not_allowed: ",
            ),
        ];
        for (result, prefix) in cases {
            let reason = result.err().unwrap().to_string();
            assert!(reason.len() <= MAX_REJECTION_REASON, "{}", reason.len());
            assert!(reason.starts_with(prefix), "{reason}");
            // The oversized key or name is cut, with the marker, at the last
            // character boundary that fits: slicing a `str` inside a
            // multi-byte character would have panicked.
            assert!(reason.ends_with('…'), "{reason}");
            assert!(reason.len() > MAX_REJECTION_REASON - 4, "{}", reason.len());
        }
        // A reason within the limit is not cut.
        assert_eq!(
            RejectedCall::Unregistered("x".into()).to_string(),
            "unregistered_tool: x"
        );
    }

    #[test]
    fn rejection_reason_is_deterministic() {
        let r = strict_registry();
        let reason = || {
            r.check(&AllowList::All, &request("strict", oversized_args()))
                .err()
                .unwrap()
                .to_string()
        };
        assert_eq!(reason(), reason());
    }
}
