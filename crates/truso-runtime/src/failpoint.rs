//! Fail points: named places where a test can make the process abort or hold.
//!
//! With the `failpoints` feature, `TRUSO_FAILPOINT=<name>:<n>` makes the n-th
//! call of `hit(<name>)` abort the process, as a crash would.
//! `TRUSO_FAILPOINT=<name>:<n>:hold` makes it print `failpoint-hold <name>`
//! to stderr instead, then block the calling thread until the file named by
//! `TRUSO_FAILPOINT_RELEASE` exists. Without the feature, [`hit`] compiles to
//! nothing.
//!
//! The fail points: `after_blob_put_before_commit` (with a blob store,
//! after a transaction's journal payloads were stored as blobs and before
//! the transaction begins), `before_txn_begin`, `after_send_before_commit`
//! and `after_commit_before_apply` in the processing loop; `erase_before_commit`
//! (just before the commit of a transaction that erases an agent) and
//! `erase_after_commit` (right after that commit succeeded), hit only by
//! such a transaction; `snapshot_before_commit` and `snapshot_after_commit`,
//! the same around the commit of a transaction that writes a snapshot;
//! `before_tool_call`
//! (before each call of a tool, and for a `Queryable` tool before its start
//! window is checked) and `after_tool_call_before_outcome_send` (before a
//! tool call's outcome is sent, rejections excepted: after the call ended,
//! or, for a call found pending at takeover that is not run again, the
//! `owner_changed` outcome or the outcome learned from the status function)
//! in tool execution.

/// Marks the fail point `name`. Aborts or holds on the hit selected by
/// `TRUSO_FAILPOINT` (feature `failpoints` only); otherwise does nothing.
#[cfg(not(feature = "failpoints"))]
#[inline(always)]
pub fn hit(_name: &'static str) {}

/// Marks the fail point `name`. Aborts or holds on the hit selected by
/// `TRUSO_FAILPOINT` (feature `failpoints` only); otherwise does nothing.
#[cfg(feature = "failpoints")]
pub fn hit(name: &'static str) {
    use std::sync::OnceLock;

    static TRIGGER: OnceLock<Option<Trigger>> = OnceLock::new();
    let trigger = TRIGGER.get_or_init(|| {
        let spec = std::env::var(ENV).ok()?;
        let trigger = Trigger::parse(&spec);
        if trigger.is_none() {
            tracing::warn!(
                %spec,
                "ignoring malformed {ENV}, expected <name>:<n> or <name>:<n>:hold"
            );
        }
        trigger
    });
    match trigger.as_ref().filter(|t| t.hit(name)).map(|t| t.action) {
        None => {}
        Some(Action::Abort) => std::process::abort(),
        Some(Action::Hold) => hold(name),
    }
}

/// Environment variable selecting the fail point.
#[cfg(feature = "failpoints")]
const ENV: &str = "TRUSO_FAILPOINT";
/// Environment variable naming the file whose creation ends a hold.
#[cfg(feature = "failpoints")]
const RELEASE_ENV: &str = "TRUSO_FAILPOINT_RELEASE";
/// How often a hold checks for its release file.
#[cfg(feature = "failpoints")]
const RELEASE_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// Prints `failpoint-hold <name>` to stderr, then blocks the calling thread
/// until the file named by `TRUSO_FAILPOINT_RELEASE` exists. Aborts if that
/// variable is unset: the hold could never end.
#[cfg(feature = "failpoints")]
fn hold(name: &str) {
    let Some(release) = std::env::var_os(RELEASE_ENV) else {
        eprintln!("failpoint {name}: hold needs {RELEASE_ENV}; aborting");
        std::process::abort();
    };
    let release = std::path::PathBuf::from(release);
    eprintln!("failpoint-hold {name}");
    while !release.exists() {
        std::thread::sleep(RELEASE_POLL);
    }
}

/// What a fail point does on its selected hit.
#[cfg(feature = "failpoints")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    /// Abort the process, as a crash would.
    Abort,
    /// Block the calling thread until the release file exists.
    Hold,
}

/// The fail point selected by `TRUSO_FAILPOINT`, its action and hit count.
#[cfg(feature = "failpoints")]
#[derive(Debug)]
struct Trigger {
    name: String,
    on_hit: u64,
    action: Action,
    hits: std::sync::atomic::AtomicU64,
}

#[cfg(feature = "failpoints")]
impl Trigger {
    /// Parses `<name>:<n>` or `<name>:<n>:hold`, with `n >= 1`.
    fn parse(spec: &str) -> Option<Trigger> {
        let (rest, action) = match spec.rsplit_once(':') {
            Some((rest, "hold")) => (rest, Action::Hold),
            _ => (spec, Action::Abort),
        };
        let (name, n) = rest.rsplit_once(':')?;
        let on_hit: u64 = n.trim().parse().ok().filter(|n| *n >= 1)?;
        let name = name.trim();
        if name.is_empty() {
            return None;
        }
        Some(Trigger {
            name: name.to_owned(),
            on_hit,
            action,
            hits: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Counts a hit of `name`; true on exactly the selected hit.
    fn hit(&self, name: &str) -> bool {
        name == self.name
            && self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1 == self.on_hit
    }
}

#[cfg(all(test, feature = "failpoints"))]
mod tests {
    use super::*;

    #[test]
    fn parses_name_count_and_action() {
        let t = Trigger::parse("x:3").unwrap();
        assert_eq!(
            (t.name.as_str(), t.on_hit, t.action),
            ("x", 3, Action::Abort)
        );
        let t = Trigger::parse("x:3:hold").unwrap();
        assert_eq!(
            (t.name.as_str(), t.on_hit, t.action),
            ("x", 3, Action::Hold)
        );
        let t = Trigger::parse("after_send_before_commit:3").unwrap();
        assert_eq!((t.name.as_str(), t.on_hit), ("after_send_before_commit", 3));
        for bad in [
            "",
            "x",
            "x:",
            ":2",
            "x:0",
            "x:-1",
            "x:y",
            "x:3:other",
            "x:3:",
            "x:hold",
            ":3:hold",
            "x:0:hold",
        ] {
            assert!(Trigger::parse(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn fires_on_the_nth_hit_of_its_name_only() {
        let t = Trigger::parse("p:2").unwrap();
        assert!(!t.hit("other"));
        assert!(!t.hit("p"));
        assert!(!t.hit("other"));
        assert!(t.hit("p"));
        assert!(!t.hit("p"));
    }
}
