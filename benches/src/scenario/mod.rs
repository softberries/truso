//! The scenarios of `truso-bench` and what they share.

pub mod step;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, ensure};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use time::OffsetDateTime;

use crate::result::Variant;
use crate::servers::Servers;

/// Open files the driver and each of its children need: a socket for each of
/// the 1000 requests in flight, the connections to the servers, and some room.
const OPEN_FILES: u64 = 4096;

/// What a scenario is run with.
pub struct Ctx {
    /// The servers to measure against.
    pub servers: Servers,
    /// Directory of the result files. Logs and state go into `work` in it.
    pub out: PathBuf,
    /// Reduced sizes; the results are marked as quick.
    pub quick: bool,
    /// What to measure, in the order the runs take turns. No repeats.
    pub variants: Vec<Variant>,
    /// The command line of the harness, stored in every result.
    pub command_line: Vec<String>,
}

/// The soft limit to set so that `needed` files can be open: `None` if it
/// allows that already, an error if the hard limit does not.
fn raised(limit: Rlimit, needed: u64) -> anyhow::Result<Option<Rlimit>> {
    // `None` is unlimited.
    let Some(current) = limit.current.filter(|current| *current < needed) else {
        return Ok(None);
    };
    if let Some(maximum) = limit.maximum {
        ensure!(
            maximum >= needed,
            "the open-file limit is {current} and cannot be raised above {maximum}; \
             the benchmarks need {needed} (see ulimit -n)"
        );
    }
    Ok(Some(Rlimit {
        current: Some(needed),
        maximum: limit.maximum,
    }))
}

/// Raises the soft limit on open files, which the children inherit. The
/// default of macOS, 256, is too low for the load.
fn raise_open_files() -> anyhow::Result<()> {
    if let Some(limit) = raised(getrlimit(Resource::Nofile), OPEN_FILES)? {
        setrlimit(Resource::Nofile, limit).with_context(|| {
            format!("cannot raise the open-file limit to {OPEN_FILES} (see ulimit -n)")
        })?;
    }
    Ok(())
}

/// A run id no other run has had.
fn run_id() -> anyhow::Result<String> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("the clock is before 1970")?;
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    Ok(format!("{}_{n}", now.as_nanos()))
}

/// The time now, as `2026-12-30T10:00:00Z`.
fn utc_now() -> String {
    let now = OffsetDateTime::now_utc();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_open_file_limit_is_raised_only_as_far_as_needed_and_allowed() -> anyhow::Result<()> {
        let limit = |current, maximum| Rlimit { current, maximum };
        for enough in [limit(Some(4096), Some(4096)), limit(None, None)] {
            assert_eq!(raised(enough, 4096)?, None);
        }
        for maximum in [None, Some(4096), Some(100_000)] {
            let low = limit(Some(256), maximum);
            assert_eq!(raised(low, 4096)?, Some(limit(Some(4096), maximum)));
        }
        let error = raised(limit(Some(256), Some(1024)), 4096).err();
        let error = error.map(|e| e.to_string()).unwrap_or_default();
        assert!(error.contains("1024") && error.contains("4096"), "{error}");
        Ok(())
    }
}
