//! Helpers shared by the node tests of this crate: the captured-log layer
//! and the node ids it filters by.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Level, Metadata};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

/// Text the leak tests put in commands, events, turns and summaries: no
/// captured log line and no error text may hold it.
pub const MARKER: &str = "SECRET-MARKER";

/// The id of node `label` of agent type `name`.
pub fn node_id(name: &str, label: &str) -> String {
    format!("{name}-{label}")
}

/// The log lines of the whole process at debug and above, captured by the
/// global subscriber's only layer: the lines that name an agent type, as
/// their fields (the message under `message`, the level under `level`), and
/// every event or span field set that holds [`MARKER`], rendered.
#[derive(Clone, Default)]
pub struct Log {
    lines: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
    leaks: Arc<Mutex<Vec<String>>>,
}

impl Log {
    /// The process-wide instance, installed on first use.
    pub fn global() -> &'static Log {
        static GLOBAL: OnceLock<Log> = OnceLock::new();
        GLOBAL.get_or_init(|| {
            let log = Log::default();
            let subscriber = tracing_subscriber::registry().with(log.clone());
            tracing::subscriber::set_global_default(subscriber).expect("set global subscriber");
            log
        })
    }

    /// The lines of agent type `name` with message `message` that node
    /// `node` logged, in order.
    pub fn lines(&self, name: &str, node: &str, message: &str) -> Vec<BTreeMap<String, String>> {
        let lines = self.lines.lock().unwrap();
        lines
            .iter()
            .filter(|l| l.get("agent_type").map(String::as_str) == Some(name))
            .filter(|l| l.get("node_id").map(String::as_str) == Some(&node_id(name, node)))
            .filter(|l| l["message"] == message)
            .cloned()
            .collect()
    }

    /// What node `node` logged on recovering partitions of agent type
    /// `name`, one entry per recovery, in order.
    pub fn recovered(&self, name: &str, node: &str) -> Vec<Recovery> {
        let field = |l: &BTreeMap<String, String>, field: &str| -> String {
            l.get(field)
                .unwrap_or_else(|| panic!("no {field} in {l:?}"))
                .clone()
        };
        let number = |l: &BTreeMap<String, String>, f: &str| -> usize {
            field(l, f)
                .parse()
                .unwrap_or_else(|_| panic!("{f} is not a number in {l:?}"))
        };
        self.lines(name, node, "partition recovered")
            .iter()
            .map(|l| Recovery {
                replayed: number(l, "replayed"),
                from_snapshots: number(l, "from_snapshots"),
                wiped: field(l, "wiped") == "true",
            })
            .collect()
    }

    /// The captured field sets that hold [`MARKER`].
    pub fn leaks(&self) -> Vec<String> {
        self.leaks.lock().unwrap().clone()
    }

    fn check(&self, fields: &BTreeMap<String, String>) {
        if fields
            .iter()
            .any(|(k, v)| k.contains(MARKER) || v.contains(MARKER))
        {
            self.leaks.lock().unwrap().push(format!("{fields:?}"));
        }
    }
}

/// One "partition recovered" line.
#[derive(Debug)]
pub struct Recovery {
    /// Journal records replayed.
    pub replayed: usize,
    /// Agents opened from their snapshots.
    pub from_snapshots: usize,
    /// Whether the local store was wiped first.
    pub wiped: bool,
}

/// The fields of one log line or span, as text.
#[derive(Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> Layer<S> for Log {
    fn enabled(&self, metadata: &Metadata<'_>, _ctx: Context<'_, S>) -> bool {
        *metadata.level() != Level::TRACE
    }

    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        fields
            .0
            .insert("level".to_owned(), event.metadata().level().to_string());
        self.check(&fields.0);
        if fields.0.contains_key("agent_type") && fields.0.contains_key("message") {
            self.lines.lock().unwrap().push(fields.0);
        }
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, _id: &Id, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        attrs.record(&mut fields);
        self.check(&fields.0);
    }

    fn on_record(&self, _id: &Id, values: &Record<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        values.record(&mut fields);
        self.check(&fields.0);
    }
}
