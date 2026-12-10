//! Fail points: named places where a test can make the process abort.
//!
//! With the `failpoints` feature, `TRUSO_FAILPOINT=<name>:<n>` makes the n-th
//! call of `hit(<name>)` abort the process, as a crash would. Without the
//! feature, [`hit`] compiles to nothing.

/// Marks the fail point `name`. Aborts the process on the hit selected by
/// `TRUSO_FAILPOINT` (feature `failpoints` only); otherwise does nothing.
#[cfg(not(feature = "failpoints"))]
#[inline(always)]
pub fn hit(_name: &'static str) {}

/// Marks the fail point `name`. Aborts the process on the hit selected by
/// `TRUSO_FAILPOINT` (feature `failpoints` only); otherwise does nothing.
#[cfg(feature = "failpoints")]
pub fn hit(name: &'static str) {
    use std::sync::OnceLock;

    static TRIGGER: OnceLock<Option<Trigger>> = OnceLock::new();
    let trigger = TRIGGER.get_or_init(|| {
        let spec = std::env::var(ENV).ok()?;
        let trigger = Trigger::parse(&spec);
        if trigger.is_none() {
            tracing::warn!(%spec, "ignoring malformed {ENV}, expected <name>:<n>");
        }
        trigger
    });
    if trigger.as_ref().is_some_and(|t| t.hit(name)) {
        std::process::abort();
    }
}

/// Environment variable selecting the fail point.
#[cfg(feature = "failpoints")]
const ENV: &str = "TRUSO_FAILPOINT";

/// The fail point selected by `TRUSO_FAILPOINT` and its hit count.
#[cfg(feature = "failpoints")]
#[derive(Debug)]
struct Trigger {
    name: String,
    on_hit: u64,
    hits: std::sync::atomic::AtomicU64,
}

#[cfg(feature = "failpoints")]
impl Trigger {
    /// Parses `<name>:<n>` with `n >= 1`.
    fn parse(spec: &str) -> Option<Trigger> {
        let (name, n) = spec.rsplit_once(':')?;
        let on_hit: u64 = n.trim().parse().ok().filter(|n| *n >= 1)?;
        let name = name.trim();
        if name.is_empty() {
            return None;
        }
        Some(Trigger {
            name: name.to_owned(),
            on_hit,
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
    fn parses_name_and_count() {
        let t = Trigger::parse("after_send_before_commit:3").unwrap();
        assert_eq!((t.name.as_str(), t.on_hit), ("after_send_before_commit", 3));
        for bad in ["", "x", "x:", ":2", "x:0", "x:-1", "x:y"] {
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
