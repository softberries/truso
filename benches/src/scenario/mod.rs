//! The scenarios of `truso-bench` and what they share.

pub mod agents;
pub mod recovery;
pub mod step;

use std::collections::VecDeque;
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail, ensure};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use time::OffsetDateTime;

use crate::load::{self, Plan};
use crate::procs::{self, Stack};
use crate::result::{self, Variant};
use crate::servers::Servers;
use crate::target::Target;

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
    /// Makes [`recovery`] a probe: only its crash part, in which no kill waits
    /// for the backlog of the one before. The results are marked as a probe.
    pub no_settle: bool,
    /// The most effects a Truso node runs at once
    /// ([`effect_limit`](crate::procs::effect_limit)).
    pub max_concurrent_effects: Option<usize>,
    /// What to measure, in the order the runs take turns. No repeats.
    pub variants: Vec<Variant>,
    /// The command line of the harness, stored in every result.
    pub command_line: Vec<String>,
    /// The Docker container of the Kafka broker, in which the sizes of its
    /// topics can be read; `None`: they are not measured.
    pub kafka_container: Option<String>,
}

/// The runs of a cell, in order: the warm-ups of every variant, then the
/// measured runs, the variants taking turns. The warm-up is run 0, the
/// measured runs count from 1. `V` is a [`Variant`], or one of several ways to
/// run it.
struct Schedule<V>(VecDeque<(u32, V)>);

impl<V: Copy + PartialEq> Schedule<V> {
    /// `warmups` warm-up runs and `runs` measured runs of each variant. More
    /// than one warm-up is an error: a run number names one result, and 0 is
    /// the only one of a warm-up.
    fn new(variants: &[V], warmups: u32, runs: u32) -> anyhow::Result<Schedule<V>> {
        ensure!(warmups <= 1, "a cell has at most one warm-up run");
        let runs = (1 - warmups)..=runs;
        Ok(Schedule(
            runs.flat_map(|run| variants.iter().map(move |variant| (run, *variant)))
                .collect(),
        ))
    }

    /// Takes the next run.
    fn next(&mut self) -> Option<(u32, V)> {
        self.0.pop_front()
    }

    /// Takes every further run of `variant` out, after one of them failed.
    fn drop_variant(&mut self, variant: V) {
        self.0.retain(|(_, other)| *other != variant);
    }
}

/// The load that precedes the measured load `plan` on a fresh stack: one
/// command of its kind to each of its agents, as fast as the cap allows.
fn priming_plan(plan: &Plan) -> Plan {
    Plan {
        commands: plan.agents,
        rate: 0,
        // Its completions are not taken for those of `plan`.
        marker_prefix: format!("prime-{}", plan.marker_prefix),
        ..plan.clone()
    }
}

/// Sends the priming load of `plan` to `target` and waits until it has
/// completed, so that what a process does only once (connections, producers,
/// agents seen for the first time) is not measured. Returns its number of
/// commands.
async fn prime(target: Arc<dyn Target>, plan: &Plan) -> anyhow::Result<u64> {
    Ok(load::run(target, &priming_plan(plan)).await?.completed)
}

/// Fails if `ctx.out` holds results of `scenario`, which would not be
/// overwritten: better now than after the runs.
fn ensure_no_results(ctx: &Ctx, scenario: &str) -> anyhow::Result<()> {
    let listing = || format!("cannot read {}", ctx.out.display());
    let entries = match fs::read_dir(&ctx.out) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        entries => entries.with_context(listing)?,
    };
    for entry in entries {
        let name = entry.with_context(listing)?.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(&format!("{scenario}__")) && name.ends_with(".json") {
            bail!(
                "{} already holds results of scenario {scenario}: use a new directory",
                ctx.out.display()
            );
        }
    }
    Ok(())
}

/// Reports a run that failed: on stderr, and in [`result::FAILURES_FILE`] of
/// `ctx.out`, which the report lists.
fn run_failed(
    ctx: &Ctx,
    scenario: &str,
    cell: &str,
    variant: Variant,
    run: u32,
    error: &anyhow::Error,
) {
    // The messages of the stack name the variant too.
    let what = format!("{scenario} {cell} {} run {run}", variant.name());
    report_failure(ctx, &what, error);
}

/// Reports that `what` failed, as `run_failed` does. That the file cannot be
/// written is said on stderr: a failure is not to stop what still runs.
pub fn report_failure(ctx: &Ctx, what: &str, error: &anyhow::Error) {
    eprintln!("{what} failed: {error:#}");
    if let Err(e) = result::log_failure(&ctx.out, &utc_now(), what, error) {
        eprintln!("{e:#}");
    }
}

/// What every note of [`effects_note`] contains, for the report to find it.
pub(crate) const EFFECTS_NOTE: &str = "at once on the node";

/// The note on how many effects a Truso node runs at once, if started with
/// `max_concurrent_effects`; none for a baseline.
fn effects_note(variant: Variant, max_concurrent_effects: Option<usize>) -> Option<String> {
    if matches!(variant, Variant::Naive | Variant::Floor) {
        return None;
    }
    let origin = match max_concurrent_effects {
        None => "the runtime's default",
        Some(_) => "set with --max-concurrent-effects",
    };
    let limit = procs::effect_limit(max_concurrent_effects).map_or_else(
        || "no limit on the effects".to_owned(),
        |limit| format!("at most {limit} effects"),
    );
    Some(format!("{limit} {EFFECTS_NOTE} ({origin})"))
}

/// The context of an error of a run: what failed, and whether it was because
/// the node or service is gone.
fn failure(stack: &Stack, variant: Variant, what: &str) -> String {
    let ended = match stack.subject().exited() {
        Ok(Some(status)) => format!(" (the node or service ended: {status})"),
        _ => String::new(),
    };
    format!("{}: {what}{ended}", variant.name())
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
/// default of macOS, 256, is too low for the load. Every scenario does this;
/// a caller that writes before it runs one does it first.
///
/// # Errors
///
/// If the hard limit is too low, or the limit cannot be set.
pub fn raise_open_files() -> anyhow::Result<()> {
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
    fn warm_ups_come_first_and_the_variants_take_turns() {
        use Variant::{Floor as F, Naive as N};
        let all = |warmups, runs| {
            let schedule = Schedule::new(&[N, F], warmups, runs);
            schedule.map(|s| s.0.into_iter().collect::<Vec<_>>()).ok()
        };
        let paced = [0, 1, 2, 3].map(|run| [(run, N), (run, F)]).concat();
        assert_eq!(all(1, 3), Some(paced));
        let peak = [0, 1, 2, 3, 4, 5].map(|run| [(run, N), (run, F)]);
        assert_eq!(all(1, 5), Some(peak.concat()));
        assert_eq!(all(0, 1), Some(vec![(1, N), (1, F)]));
        assert_eq!(all(2, 1), None);
    }

    #[test]
    fn a_variant_that_failed_has_no_further_run_in_the_cell() -> anyhow::Result<()> {
        use Variant::{Floor as F, Naive as N};
        let mut schedule = Schedule::new(&[N, F], 1, 2)?;
        assert_eq!(schedule.next(), Some((0, N)));
        schedule.drop_variant(N);
        let left: Vec<_> = std::iter::from_fn(|| schedule.next()).collect();
        assert_eq!(left, [(0, F), (1, F), (2, F)]);
        Ok(())
    }

    #[test]
    fn the_priming_load_reaches_every_agent_once_under_other_markers() {
        let plan = Plan {
            kind: crate::target::Kind::Ask,
            agents: 200,
            commands: 1000,
            rate: 200,
            in_flight: 1000,
            marker_prefix: "m".to_owned(),
        };
        let prime = priming_plan(&plan);
        assert_eq!((prime.commands, prime.agents, prime.rate), (200, 200, 0));
        assert_eq!((prime.kind, prime.in_flight), (plan.kind, plan.in_flight));
        assert!(!prime.marker_prefix.starts_with(&plan.marker_prefix));
    }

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
