//! The takeover bound shared by the chaos tests that kill or stop a node
//! (`cluster.rs`, `zombie.rs`), apart from `common` because not every test
//! file uses it.

use std::time::Duration;

/// Takeover bound used unless `TRUSO_TAKEOVER_BOUND_MS` replaces it: the
/// next whole second above twice the worst takeover measured (2.16 s over
/// four full runs of `cluster.rs` on one machine, see `docs/notes/m1.md`).
const DEFAULT_TAKEOVER_BOUND: Duration = Duration::from_secs(5);

/// How long, beyond the liveness timeout, a partition of a killed or stopped
/// node may take to be served by another node: `TRUSO_TAKEOVER_BOUND_MS` if
/// set (the workflows loosen it on runners, which were not measured), else
/// 5 s.
///
/// # Panics
///
/// If `TRUSO_TAKEOVER_BOUND_MS` is set but not a whole number.
pub fn takeover_bound() -> Duration {
    const VAR: &str = "TRUSO_TAKEOVER_BOUND_MS";
    std::env::var(VAR).map_or(DEFAULT_TAKEOVER_BOUND, |v| {
        Duration::from_millis(
            v.parse()
                .unwrap_or_else(|e| panic!("{VAR}={v:?} is not a number: {e}")),
        )
    })
}
