//! Scenario 3, recovery: how long it takes until a killed node or service
//! gives its first output again, and what crashes cost.
//!
//! *Time part.* A journal is built by plain steps, the process is killed with
//! SIGKILL and started again at once, and the time from the kill to the first
//! output of a command sent after it is taken. Truso twice: on the state
//! directory it had, and on an empty one as another node.
//!
//! *Crash part.* A paced load of flows goes on while the process is killed
//! and started again, over and over. A command whose send failed is sent
//! again, as a client does. One that Truso's storage acknowledged is not,
//! unless everything stands still ([`QUIET`]): a copy would complete in the
//! place of a command Truso skipped. Then the damage is counted
//! ([`crate::accounting`]).
//!
//! As a *probe* ([`Ctx::no_settle`]) only the crash part is run, and no kill
//! waits for the backlog of the one before ([`PROBE_KILL_AFTER`]).

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail, ensure};
use rdkafka::ClientConfig;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;
use truso_storage::partition_for;

use super::{
    Ctx, Schedule, effects_note, ensure_no_results, failure, prime, raise_open_files, run_failed,
    run_id, utc_now,
};
use crate::accounting::{Sent, Tally, follow_counters, tally};
use crate::load::{self, IN_FLIGHT, Plan, Session};
use crate::procs::{PARTITIONS, Recovered, Stack, StackOpts};
use crate::result::{self, RunResult, SCHEMA, Variant};
use crate::stub::Ledger;
use crate::target::{Done, Kind, Target};

const SCENARIO: &str = "recovery";
/// The cell of the crash part.
pub(crate) const CRASH_CELL: &str = "crash-flow";
/// Liveness timeout of Truso nodes with `--quick`: the shortest session
/// timeout a Kafka broker accepts by default. At the default of 45 s the
/// waits alone would take longer than all of a quick run may.
pub(crate) const QUICK_LIVENESS: Duration = Duration::from_secs(6);

/// Agents of the journal in the time part.
const JOURNAL_AGENTS: u64 = 100;
/// Journal records a [`Kind::Step`] appends.
const RECORDS_PER_STEP: u64 = 3;
/// From this many records on a run is too long to make one more as a
/// warm-up, and to make five of them.
const HUGE: u64 = 1_000_000;
/// Longest wait for the first output after a kill.
const FIRST_OUTPUT_TIMEOUT: Duration = Duration::from_secs(300);
const PROBE_PREFIX: &str = "probe-";

/// The provider's delay in the crash part.
const LLM_DELAY: Duration = Duration::from_millis(100);
/// A kill comes this many milliseconds after the load has settled again: at
/// least the first, less than the second.
const KILL_AFTER_MS: (u64, u64) = (2000, 6000);
/// How long the load goes on, once what a kill left behind has completed,
/// before it counts as settled.
const LOAD_AFTER_BACKLOG: Duration = Duration::from_secs(2);
/// The backlog of a kill is worked off once everything sent completes within
/// this time.
const CAUGHT_UP: Duration = Duration::from_secs(2);
/// Longest time for that, after which the variant does not keep up with the
/// load.
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(300);
/// In a probe a kill comes this long after the replacement of the one before
/// was ready; the first, after the load began.
const PROBE_KILL_AFTER: Duration = Duration::from_secs(5);
/// How long the stub's ledger is asked for in a probe. A node that overloaded the host
/// may have left it without free ports for a while.
const LEDGER_TIMEOUT: Duration = Duration::from_secs(90);
/// How often to look whether the commands waited for have completed.
const POLL: Duration = Duration::from_millis(20);
/// The first and the longest wait, without progress on the commands waited
/// for, before those whose send failed are sent again.
const RESEND_AFTER: (Duration, Duration) = (Duration::from_secs(2), Duration::from_secs(30));
/// How long no command at all has to complete, on a node that is ready, before
/// the acknowledged ones are sent again. A correct Truso never needs that, so
/// what completes only after it is damage. Shorter than [`GIVE_UP_AFTER`], so
/// that a copy has the time in between to show that Truso still works.
pub(crate) const QUIET: Duration = Duration::from_secs(60);
/// How long without progress on the commands waited for until the rest is
/// given up as lost. Shorter than [`CATCH_UP_TIMEOUT`], so that a loss is
/// counted and not taken for an overload.
const GIVE_UP_AFTER: Duration = Duration::from_secs(120);
/// How long repeats have to show up after everything has completed. A flow
/// takes little more than two provider delays.
const LATE_REPEATS: Duration = Duration::from_secs(2);
/// What the priming load left each agent's counter at: a command to each.
const PRIMED: i64 = 1;
/// Seeds from here on are not exact as a metric.
const SEED_LIMIT: u64 = 1 << 53;

/// Returned by [`run`] if a Truso variant lost or repeated something. The
/// process then exits with code 3.
#[derive(Debug, thiserror::Error)]
#[error("a Truso variant lost or repeated work; see the DEFECT lines")]
pub struct DefectFound;

/// How a Truso node is replaced in the time part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Restart {
    SameDir,
    EmptyDir,
}

/// What a time cell takes turns with; a baseline has no state directory.
type Way = (Variant, Option<Restart>);

/// The journal and the number of runs of a time cell.
struct Size {
    records: u64,
    warmups: u32,
    runs: u32,
}

fn sizes_of(quick: bool) -> Vec<Size> {
    let records: &[u64] = if quick {
        &[3000]
    } else {
        &[10_000, 100_000, HUGE]
    };
    let size = |&records| Size {
        records,
        warmups: u32::from(!quick && records < HUGE),
        runs: match (quick, records < HUGE) {
            (true, _) => 1,
            (false, true) => 5,
            (false, false) => 3,
        },
    };
    records.iter().map(size).collect()
}

/// The load and the kills of the crash part.
struct Crash {
    agents: u64,
    rate: u64,
    kills: usize,
}

fn crash_of(quick: bool) -> Crash {
    if quick {
        Crash {
            agents: 200,
            rate: 50,
            kills: 3,
        }
    } else {
        Crash {
            agents: 1000,
            rate: 200,
            kills: 20,
        }
    }
}

fn is_truso(variant: Variant) -> bool {
    matches!(variant, Variant::TrusoKafka | Variant::TrusoPostgres)
}

fn ways(variants: &[Variant]) -> Vec<Way> {
    let ways = |&variant: &Variant| {
        if is_truso(variant) {
            vec![
                (variant, Some(Restart::SameDir)),
                (variant, Some(Restart::EmptyDir)),
            ]
        } else {
            vec![(variant, None)]
        }
    };
    variants.iter().flat_map(ways).collect()
}

pub(crate) fn cell_name(records: u64, restart: Option<Restart>) -> String {
    let suffix = match restart {
        Some(Restart::SameDir) => "-same-dir",
        Some(Restart::EmptyDir) => "-empty-dir",
        None => "",
    };
    format!("recover-{records}{suffix}")
}

/// The time cells of the plan: the records of each journal and its measured
/// runs.
pub(crate) fn planned_times(quick: bool) -> impl Iterator<Item = (u64, u32)> {
    let cell = |size: Size| (size.records, size.runs);
    sizes_of(quick).into_iter().map(cell)
}

/// The kills of the crash part of the plan.
pub(crate) fn planned_kills(quick: bool) -> usize {
    crash_of(quick).kills
}

/// The least and the most journal records an agent has after a journal of about
/// `records` was built.
pub(crate) fn records_per_agent(records: u64) -> (u64, u64) {
    let steps = records / RECORDS_PER_STEP;
    let of_agent = |steps: u64| steps * RECORDS_PER_STEP;
    (
        of_agent(steps / JOURNAL_AGENTS),
        of_agent(steps.div_ceil(JOURNAL_AGENTS)),
    )
}

/// How long after the load has settled each of `kills` kills comes. The same
/// seed gives the same moments, and more kills only add to them.
pub fn kill_moments(seed: u64, kills: usize) -> Vec<Duration> {
    // SplitMix64: spelled out, so that a seed means the same for ever.
    let mut state = seed;
    let mut random = || {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    };
    let (from, to) = KILL_AFTER_MS;
    (0..kills)
        .map(|_| Duration::from_millis(from + random() % (to - from)))
        .collect()
}

/// Runs the time part, its cells as [`step::run`](super::step::run) does,
/// and then the crash part once for each variant. The kill moments of the
/// crash part come from `seed`, or from the clock; it is printed and in the
/// results. A probe is the crash part alone.
///
/// # Errors
///
/// At once if the open-file limit is too low, `ctx.out` holds results of
/// this scenario already or the seed is 2^53 or more; at the end
/// [`DefectFound`] if a Truso variant lost or repeated something (every
/// result is written), else an error if any run failed.
pub async fn run(ctx: &Ctx, seed: Option<u64>) -> anyhow::Result<()> {
    let seed = match seed {
        Some(seed) => seed,
        None => unix_time()?.as_nanos() as u64 % (1 << 32),
    };
    ensure!(seed < SEED_LIMIT, "the seed must be below {SEED_LIMIT}");
    raise_open_files()?;
    ensure_no_results(ctx, SCENARIO)?;
    println!("{SCENARIO} seed={seed}");
    let mut ends = Ends::default();
    let timed = if ctx.no_settle {
        Vec::new()
    } else {
        sizes_of(ctx.quick)
    };
    for size in timed {
        let mut schedule = Schedule::new(&ways(&ctx.variants), size.warmups, size.runs)?;
        while let Some((run, way)) = schedule.next() {
            if let Err(e) = time_run(ctx, &size, way, run).await {
                ends.failed += 1;
                schedule.drop_variant(way);
                let cell = cell_name(size.records, way.1);
                run_failed(ctx, SCENARIO, &cell, way.0, run, &e);
            }
        }
    }
    for &variant in &ctx.variants {
        let crashed = crash_run(ctx, variant, seed).await;
        let ended = crashed.and_then(|crashed| {
            // Before anything that can still fail.
            if let Some(line) = crashed.defect {
                ends.defects += 1;
                println!("{line}");
            }
            crashed.written
        });
        if let Err(e) = ended {
            ends.failed += 1;
            run_failed(ctx, SCENARIO, CRASH_CELL, variant, 1, &e);
        }
    }
    ends.result()
}

/// How the runs of the scenario ended.
#[derive(Default)]
struct Ends {
    failed: u32,
    defects: u32,
}

impl Ends {
    /// A defect outweighs a failed run.
    fn result(&self) -> anyhow::Result<()> {
        if self.defects > 0 {
            return Err(DefectFound.into());
        }
        let failed = self.failed;
        ensure!(failed == 0, "{failed} runs of scenario {SCENARIO} failed");
        Ok(())
    }
}

/// The metrics of which any amount is damage Truso must never do.
pub(crate) const DAMAGE: [&str; 6] = [
    "lost",
    "applied_twice",
    "side_effects_repeated",
    "state_regressions",
    "value_gaps",
    "acked_completed_only_after_resend",
];

/// What the crash part counted for one variant.
#[derive(Clone, Copy, Debug, Default)]
struct Counts {
    tally: Tally,
    /// The agents' final values were not read, so neither what is lost nor
    /// what was applied twice is known.
    values_unknown: bool,
    /// A probe that broke off before anything was waited for: only commands
    /// that completed are counted, so that none is lost was not seen.
    nothing_waited_for: bool,
    /// The stub's ledger was not read, so what was called again is not known.
    ledger_unread: bool,
    /// `None` for a baseline.
    truso: Option<TrusoCounts>,
    failed_outputs: u64,
    unreadable_outputs: u64,
}

/// What can be counted for Truso only.
#[derive(Clone, Copy, Debug, Default)]
struct TrusoCounts {
    /// From the values in the outputs, as the next (see
    /// [`Counters`](crate::accounting::Counters)); the answers of a baseline
    /// are in no order.
    state_regressions: u64,
    value_gaps: u64,
    /// See [`Session::completed_only_after_resend`]; a baseline completes a
    /// command by acknowledging it.
    acked_completed_only_after_resend: u64,
}

/// The line that reports what Truso must never do, if it did. Commands that
/// ended in a failed output, or in one that could not be read, are among the
/// lost; the numbers of those outputs are given too. What was not counted is
/// said to be so.
fn defect(variant: Variant, counts: &Counts, seed: u64) -> Option<String> {
    let metrics = damage_metrics(counts);
    let damage = DAMAGE.map(|name| (name, metrics.get(name)));
    let damaged = is_truso(variant) && damage.iter().any(|(_, n)| n.is_some_and(|&n| n > 0.0));
    damaged.then(|| {
        let shown = |n: Option<&f64>| n.map_or_else(|| "not-counted".to_owned(), f64::to_string);
        let damage = damage
            .map(|(name, n)| format!("{name}={}", shown(n)))
            .join(" ");
        format!(
            "DEFECT {} {damage} failed_outputs={} unreadable_outputs={} seed={seed}",
            variant.name(),
            counts.failed_outputs,
            counts.unreadable_outputs,
        )
    })
}

fn unix_time() -> anyhow::Result<Duration> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("the clock is before 1970")
}

fn stack_opts(ctx: &Ctx, llm_delay: Duration) -> anyhow::Result<StackOpts> {
    Ok(StackOpts {
        run_id: run_id()?,
        llm_delay,
        work_dir: ctx.out.join("work"),
        state_dir: None,
        liveness_timeout: ctx.quick.then_some(QUICK_LIVENESS),
        max_concurrent_effects: ctx.max_concurrent_effects,
    })
}

/// The note on how long the storage waits for a dead node; none for a
/// baseline.
fn liveness_note(variant: Variant, quick: bool) -> Option<String> {
    let what = match variant {
        Variant::TrusoKafka => "the consumer group's session.timeout.ms",
        Variant::TrusoPostgres => "the liveness timeout of truso-postgres",
        Variant::Naive | Variant::Floor => return None,
    };
    let (value, origin) = if quick {
        let ms = QUICK_LIVENESS.as_millis();
        (format!("{ms} ms"), "set for --quick, not the default")
    } else if variant == Variant::TrusoPostgres {
        let ms = truso_postgres::LIVENESS_TIMEOUT.as_millis();
        (format!("{ms} ms"), "its default")
    } else {
        // Truso leaves it to librdkafka, the one linked here and in the node.
        let read = ClientConfig::new()
            .create_native_config()
            .and_then(|config| config.get("session.timeout.ms"));
        let value = read.map_or_else(|_| "not read".to_owned(), |ms| format!("{ms} ms"));
        (value, "librdkafka's default")
    };
    Some(format!(
        "liveness timeout in effect: {value} ({what}, {origin}), counted from the killed \
         node's last heartbeat; its partitions change hands only after that"
    ))
}

fn write(
    ctx: &Ctx,
    variant: Variant,
    cell: String,
    run: u32,
    started_utc: String,
    metrics: BTreeMap<String, f64>,
    notes: Vec<String>,
) -> anyhow::Result<()> {
    let result = RunResult {
        schema: SCHEMA,
        scenario: SCENARIO.to_owned(),
        variant,
        cell,
        run,
        warmup: run == 0,
        quick: ctx.quick,
        probe: ctx.no_settle,
        started_utc,
        command_line: ctx.command_line.clone(),
        metrics,
        notes,
    };
    result::write(&ctx.out, &result)
        .with_context(|| format!("{}: writing the result", variant.name()))?;
    Ok(())
}

/// One agent of the journal for each partition.
fn probe_agents(plan: &Plan) -> anyhow::Result<Vec<String>> {
    let partitions = i32::try_from(PARTITIONS)?;
    (0..partitions)
        .map(|partition| {
            (0..plan.agents)
                .map(|n| plan.agent(n))
                .find(|agent| partition_for(agent, partitions) == partition)
                .context("a partition has no agent")
        })
        .collect()
}

async fn time_run(ctx: &Ctx, size: &Size, way: Way, run: u32) -> anyhow::Result<()> {
    let (variant, restart) = way;
    let mut stack = Stack::start(variant, &ctx.servers, &stack_opts(ctx, Duration::ZERO)?).await?;
    let plan = Plan {
        kind: Kind::Step,
        agents: JOURNAL_AGENTS,
        commands: size.records / RECORDS_PER_STEP,
        rate: 0,
        in_flight: IN_FLIGHT,
        marker_prefix: "m".to_owned(),
    };
    let probes = probe_agents(&plan)?;
    let built = load::run(stack.target()?, &plan).await;
    built.with_context(|| failure(&stack, variant, "building the journal"))?;
    let new_dir = match restart {
        Some(Restart::EmptyDir) => stack.state_dir().map(|d| d.with_file_name("state-empty")),
        _ => None,
    };

    let target = stack.target()?;
    let mut completions = target.completions().await?;
    let started_utc = utc_now();
    let (killed, killed_unix) = (Instant::now(), unix_time()?);
    stack.kill_subject();
    stack.restart_subject(new_dir).await?;
    if target.completes_on_send() {
        // Truso's storage takes commands while no node runs; a service has
        // to be there first.
        stack.wait_ready().await?;
    }
    let first = first_output(&target, probes, &mut completions);
    let first = tokio::time::timeout(FIRST_OUTPUT_TIMEOUT, first).await;
    let first_output = killed.elapsed();
    first
        .unwrap_or_else(|_| bail!("none within {FIRST_OUTPUT_TIMEOUT:?}"))
        .with_context(|| failure(&stack, variant, "waiting for the first output"))?;

    let ms = |d: Duration| d.as_secs_f64() * 1e3;
    let mut metrics = BTreeMap::from([
        ("kill_to_first_output_ms".to_owned(), ms(first_output)),
        ("journal_records".to_owned(), size.records as f64),
    ]);
    let mut notes = vec![format!(
        "{} steps over {} agents preceded the kill, all completed, with no other priming",
        plan.commands, plan.agents
    )];
    if is_truso(variant) {
        stack.wait_ready().await?;
        metrics.extend(recovery_metrics(&stack.recovered_lines(), ms(killed_unix)));
        notes.push(
            "the probes were sent right after the new process was started and waited in the \
             storage; the first output ends the time"
                .to_owned(),
        );
        notes.push(
            "wait_for_ownership_ms is from the kill to the start of the first recovery, which \
             is logged at its end with a length in whole milliseconds; clamped at 0"
                .to_owned(),
        );
    } else {
        notes.push(
            "the probes were sent once /healthz answered, which was asked every 5 ms".to_owned(),
        );
    }
    notes.extend(liveness_note(variant, ctx.quick));
    notes.extend(effects_note(variant, ctx.max_concurrent_effects));
    if variant == Variant::Floor {
        notes.push("the floor recovers nothing: its state is gone with the process".to_owned());
    }
    if !ctx.quick && size.warmups == 0 {
        notes.push("no warm-up run at this size: it would take as long as a measured one".into());
    }
    notes.extend(target.notes());
    let cell = cell_name(size.records, restart);
    write(ctx, variant, cell.clone(), run, started_utc, metrics, notes)?;
    println!(
        "{SCENARIO} {cell} {} run {run}: kill_to_first_output_ms={:.0}",
        variant.name(),
        ms(first_output)
    );
    Ok(())
}

/// Sends a step to each of `agents` and waits for the first of them to
/// complete.
async fn first_output(
    target: &Arc<dyn Target>,
    agents: Vec<String>,
    completions: &mut mpsc::Receiver<Done>,
) -> anyhow::Result<()> {
    let mut sends = JoinSet::new();
    for (n, agent) in agents.into_iter().enumerate() {
        let target = Arc::clone(target);
        let marker = format!("{PROBE_PREFIX}{n}");
        sends.spawn(async move { target.send(&agent, Kind::Step, &marker).await });
    }
    loop {
        tokio::select! {
            done = completions.recv() => match done {
                Some(done) if done.marker.starts_with(PROBE_PREFIX) => return Ok(()),
                Some(_) => {}
                None => bail!("the completions ended: {}", target.notes().join("; ")),
            },
            Some(sent) = sends.join_next() => sent.context("a send ended abnormally")??,
        }
    }
}

/// What the node logged about its recoveries after a kill at `killed_unix_ms`.
/// Should a partition have come twice, only its first recovery counts.
fn recovery_metrics(lines: &[Recovered], killed_unix_ms: f64) -> Vec<(String, f64)> {
    let mut firsts: BTreeMap<i32, &Recovered> = BTreeMap::new();
    for line in lines {
        firsts.entry(line.partition).or_insert(line);
    }
    let sum = |value: fn(&Recovered) -> u64| firsts.values().map(|r| value(r)).sum::<u64>() as f64;
    let owned = lines
        .first()
        .map_or(0.0, |r| r.logged_unix_ms - r.took_ms - killed_unix_ms);
    let max_took = firsts.values().map(|r| r.took_ms).fold(0.0, f64::max);
    [
        ("wait_for_ownership_ms", owned.max(0.0)),
        ("recovery_max_took_ms", max_took),
        ("from_snapshots", sum(|r| r.from_snapshots)),
        ("replayed", sum(|r| r.replayed)),
    ]
    .map(|(name, value)| (name.to_owned(), value))
    .into()
}

/// One kill of the crash part.
struct Kill {
    /// Time since the load had settled; in a probe, since the replacement of
    /// the kill before was ready.
    after: Duration,
    /// Commands the target had in hand ([`Session::in_flight`]).
    in_flight: u64,
    /// From the kill until the replacement was ready.
    down: Duration,
    /// From then until the backlog was worked off ([`CAUGHT_UP`]); `None` in a
    /// probe, which does not wait for that.
    catch_up: Option<Duration>,
}

/// How far the crash part of a variant got.
#[derive(Default)]
struct Progress {
    /// The kills whose backlog was worked off, or given up; in a probe, those
    /// whose replacement got ready.
    kills: Vec<Kill>,
    /// Commands given up as lost so far.
    given_up: u64,
    /// So many of the commands sent first have been waited for: those without
    /// a completion were given up.
    waited_for: u64,
    /// The backlog of the last kill was not worked off in time.
    stuck: bool,
}

/// How the crash part of a variant ended, once the damage was counted.
struct Crashed {
    /// The [`defect`] line.
    defect: Option<String>,
    /// Whether the result was written, for as many kills as planned.
    written: anyhow::Result<()>,
}

/// Kills and restarts the node or service under the load of `session`, each
/// time waiting until the backlog is worked off, unless it is a `probe`.
///
/// # Errors
///
/// If the replacement does not get ready or ends by itself, or, unless it is a
/// `probe`, does not keep up with the load. `progress` holds the kills before.
async fn kill_repeatedly(
    stack: &mut Stack,
    session: &Session,
    moments: Vec<Duration>,
    probe: bool,
    progress: &mut Progress,
) -> anyhow::Result<()> {
    let variant = stack.variant();
    for after in moments {
        tokio::time::sleep(after).await;
        // It has to be this kill that ends it.
        if stack.subject().exited()?.is_some() {
            bail!(failure(stack, variant, "running the load"));
        }
        let in_flight = session.in_flight();
        let killed = Instant::now();
        stack.kill_subject();
        // The load goes on meanwhile.
        stack.restart_subject(None).await?;
        stack.wait_ready().await?;
        let ready = Instant::now();
        let mut kill = Kill {
            after,
            in_flight,
            down: ready - killed,
            catch_up: None,
        };
        if probe {
            progress.kills.push(kill);
            continue;
        }
        let caught_up = catch_up(session, &|| alive(stack), progress.given_up).await;
        let caught_up = caught_up.with_context(|| failure(stack, variant, SETTLING))?;
        progress.given_up = caught_up.given_up;
        progress.waited_for = caught_up.waited_for;
        kill.catch_up = Some(ready.elapsed());
        progress.kills.push(kill);
        if caught_up.stuck {
            progress.stuck = true;
            break;
        }
        tokio::time::sleep(LOAD_AFTER_BACKLOG).await;
    }
    Ok(())
}

const SETTLING: &str = "waiting for commands to complete";

/// Ends the load of `session`: waits until everything sent has completed,
/// sends one more command to each of `agents` agents and waits for those too.
///
/// On Truso they queue behind everything already in their agents' partitions,
/// copies included, so that a repeat still queued shows before the count. On a
/// baseline nothing is queued once every request has its answer.
///
/// `waited_for` is set to how many of the commands sent first have been waited
/// for, also if it fails later: those without a completion were given up.
///
/// # Errors
///
/// Those of [`settle`].
async fn wind_down(
    session: &Session,
    alive: &dyn Fn() -> anyhow::Result<()>,
    agents: u64,
    waited_for: &mut u64,
) -> anyhow::Result<()> {
    session.pause();
    let sent = session.sent();
    settle(session, alive, sent, 0).await?;
    *waited_for = sent;
    let round = session.sent() + agents;
    session.resume();
    while session.sent() < round {
        tokio::time::sleep(POLL).await;
    }
    session.pause();
    settle(session, alive, session.sent(), 0).await?;
    tokio::time::sleep(LATE_REPEATS).await;
    Ok(())
}

/// The commands of `plan` to count: the first `waited_for`, and of those sent
/// after them the ones that completed. Of the others it is not known what
/// became of them; there are none unless the run broke off.
fn counted(plan: &Plan, markers: Vec<String>, completions: &[Done], waited_for: u64) -> Vec<Sent> {
    let completed: HashSet<&str> = completions.iter().map(|d| d.marker.as_str()).collect();
    let markers = markers.into_iter().enumerate();
    markers
        .map(|(n, marker)| (n as u64, marker))
        .filter(|(n, marker)| *n < waited_for || completed.contains(marker.as_str()))
        .map(|(n, marker)| Sent {
            agent: plan.agent(n),
            marker,
        })
        .collect()
}

/// Runs the crash part of `variant` and writes its result, also if it breaks
/// off after the first kill was dealt with, or, in a probe, at any time under
/// the load; then with the kills until there, marked, and the error is
/// returned.
async fn crash_run(ctx: &Ctx, variant: Variant, seed: u64) -> anyhow::Result<Crashed> {
    let crash = crash_of(ctx.quick);
    let mut stack = Stack::start(variant, &ctx.servers, &stack_opts(ctx, LLM_DELAY)?).await?;
    let plan = Plan {
        kind: Kind::Flow,
        agents: crash.agents,
        // Paused when the last kill is dealt with, not at a number.
        commands: u64::MAX,
        rate: crash.rate,
        in_flight: IN_FLIGHT,
        marker_prefix: "c".to_owned(),
    };
    let target = stack.target()?;
    let primed = prime(stack.target()?, &plan).await;
    let primed = primed.with_context(|| failure(&stack, variant, "priming"))?;

    let started_utc = utc_now();
    let session = Session::start(stack.target()?, &plan).await?;
    let mut progress = Progress::default();
    let probe = ctx.no_settle;
    let moments = if probe {
        vec![PROBE_KILL_AFTER; crash.kills]
    } else {
        kill_moments(seed, crash.kills)
    };
    let mut ended = kill_repeatedly(&mut stack, &session, moments, probe, &mut progress).await;
    let mut wound_down = 0;
    if ended.is_ok() {
        ended = wind_down(&session, &|| alive(&stack), plan.agents, &mut wound_down)
            .await
            .with_context(|| failure(&stack, variant, SETTLING));
    }
    let broke_off = ended.err();
    let Progress {
        kills,
        waited_for,
        stuck,
        ..
    } = progress;
    if kills.is_empty()
        && !probe
        && let Some(e) = broke_off
    {
        return Err(e);
    }

    session.pause();
    let waited_for = match broke_off {
        None => session.sent(),
        // No kill of a probe waited for anything.
        Some(_) if probe => wound_down,
        Some(_) => waited_for,
    };
    let (failed_sends, sent_again) = (session.failed_sends(), session.sent_again());
    let uncounted = session.unanswered() - session.unanswered_of_first(waited_for);
    let after_resend = session.completed_only_after_resend();
    let markers = session.markers_sent();
    let outcome = session.finish();
    let sent = counted(&plan, markers, &outcome.completions, waited_for);
    let (values, truso) = if is_truso(variant) {
        let counters = follow_counters(&sent, &outcome.completions, PRIMED);
        let truso = TrusoCounts {
            state_regressions: counters.state_regressions,
            value_gaps: counters.value_gaps,
            acked_completed_only_after_resend: after_resend,
        };
        (Some(counters.final_values), Some(truso))
    } else if broke_off.is_some() {
        // There may be nobody to ask, and requests that broke off may or may
        // not be in the values.
        (None, None)
    } else {
        // The floor began at 0 again after every kill.
        let start = if variant == Variant::Floor { 0 } else { PRIMED };
        let values = asked_values(&target, &plan, start).await;
        let values = values.with_context(|| failure(&stack, variant, "reading the final values"));
        (Some(values?), None)
    };
    let (ledger, unread) = if probe {
        ledger_or_why_not(ledger(&stack).await)
    } else {
        match stack.ledger().await {
            Ok(ledger) => (ledger, None),
            Err(e) => return Err(broke_off.unwrap_or(e)),
        }
    };
    let counts = Counts {
        values_unknown: values.is_none(),
        nothing_waited_for: probe && broke_off.is_some() && waited_for == 0,
        ledger_unread: unread.is_some(),
        tally: tally(
            &sent,
            &outcome.completions,
            &values.unwrap_or_default(),
            &ledger,
        ),
        truso,
        failed_outputs: target.failed_outputs(),
        unreadable_outputs: target.unreadable_outputs(),
    };

    let cut_short = match broke_off {
        Some(e) if probe => Some(probe_cut_short(
            kills.len(),
            crash.kills,
            waited_for,
            uncounted,
            &e,
        )),
        broke_off => cut_short(kills.len(), crash.kills, stuck, broke_off),
    };
    let idle_kills = kills.iter().filter(|kill| kill.in_flight == 0).count();
    let mut metrics = damage_metrics(&counts);
    metrics.extend(
        [
            ("failed_sends", failed_sends as f64),
            ("commands_sent_again", sent_again as f64),
            ("kills", kills.len() as f64),
            ("kills_with_nothing_in_flight", idle_kills as f64),
            (STOPPED_EARLY, f64::from(u8::from(cut_short.is_some()))),
            ("seed", seed as f64),
            ("rate", plan.rate as f64),
            ("llm_delay_ms", LLM_DELAY.as_millis() as f64),
            ("priming_commands", primed as f64),
        ]
        .map(|(name, value)| (name.to_owned(), value)),
    );
    let mut notes = crash_notes(variant, primed, &kills, probe);
    notes.extend(cut_short.clone());
    notes.extend(unread.clone());
    notes.extend(liveness_note(variant, ctx.quick));
    notes.extend(effects_note(variant, ctx.max_concurrent_effects));
    notes.extend(outcome.notes);
    println!(
        "{SCENARIO} {CRASH_CELL} {} run 1: {}",
        variant.name(),
        shown(&metrics)
    );
    let cell = CRASH_CELL.to_owned();
    let written = write(ctx, variant, cell, 1, started_utc, metrics, notes);
    Ok(Crashed {
        defect: defect(variant, &counts, seed),
        written: written.and_then(|()| {
            let failed: Vec<_> = cut_short.into_iter().chain(unread).collect();
            ensure!(failed.is_empty(), failed.join("; "));
            Ok(())
        }),
    })
}

/// The ledger, or an empty one and the note on what is not known without it.
fn ledger_or_why_not(ledger: anyhow::Result<Ledger>) -> (Ledger, Option<String>) {
    match ledger {
        Ok(ledger) => (ledger, None),
        Err(e) => {
            let why = format!(
                "side_effects_repeated, llm_calls_repeated and tool_requests_repeated are not \
                 measured: {e:#}"
            );
            (Ledger::default(), Some(why))
        }
    }
}

/// What reached the stub, asked for again for [`LEDGER_TIMEOUT`] if it cannot
/// be read.
async fn ledger(stack: &Stack) -> anyhow::Result<Ledger> {
    let deadline = Instant::now() + LEDGER_TIMEOUT;
    loop {
        let ledger = stack.ledger().await;
        if ledger.is_ok() || Instant::now() >= deadline {
            return ledger;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The metric that is 1 if the crash part ended before its plan did.
pub(crate) const STOPPED_EARLY: &str = "stopped_early";

/// Why a crash run of `done` kills ended before its plan did; `None` if it did
/// not.
fn cut_short(
    done: usize,
    planned: usize,
    stuck: bool,
    broke_off: Option<anyhow::Error>,
) -> Option<String> {
    let stopped = format!("stopped after {done} of {planned} kills:");
    if let Some(e) = broke_off {
        return Some(format!(
            "{stopped} {e:#}. Counted is what was waited for after the last of these kills and \
             what completed later; commands sent later that did not complete are not counted. For \
             a baseline lost and applied_twice are absent: its final values were not read"
        ));
    }
    stuck.then(|| {
        format!(
            "{stopped} the backlog was not worked off within {CATCH_UP_TIMEOUT:?}, and commands \
             were given up after {GIVE_UP_AFTER:?} without any completion of them; those that \
             completed later are not in lost"
        )
    })
}

/// Why a probe of `done` kills broke off with `e`, and what it counted:
/// `uncounted` commands had no completion and were not waited for.
fn probe_cut_short(
    done: usize,
    planned: usize,
    waited_for: u64,
    uncounted: u64,
    e: &anyhow::Error,
) -> String {
    let counted = if waited_for == 0 {
        "nothing was waited for, so only commands that completed are counted, and lost is absent \
         unless a final counter is short of them"
            .to_owned()
    } else {
        format!(
            "counted are the first {waited_for} commands sent, which were waited for after the \
             last kill or given up, and those sent later that completed"
        )
    };
    format!(
        "stopped after {done} of {planned} kills: {e:#}. This was a probe: {counted}. \
         {uncounted} commands that had no completion when it broke off are not counted, and what \
         became of them is not known. For a baseline lost and applied_twice are absent: its final \
         values were not read"
    )
}

/// What was counted, by metric name; what was not is absent.
fn damage_metrics(counts: &Counts) -> BTreeMap<String, f64> {
    let tally = &counts.tally;
    let mut metrics = vec![
        ("commands", tally.commands),
        ("failed_outputs", counts.failed_outputs),
        ("unreadable_outputs", counts.unreadable_outputs),
    ];
    if !counts.ledger_unread {
        metrics.push(("side_effects_repeated", tally.side_effects_repeated));
        metrics.push(("llm_calls_repeated", tally.llm_calls_repeated));
        metrics.push(("tool_requests_repeated", tally.tool_requests_repeated));
    }
    if !counts.values_unknown {
        // One that is there is a loss all the same.
        if tally.lost > 0 || !counts.nothing_waited_for {
            metrics.push(("lost", tally.lost));
        }
        metrics.push(("applied_twice", tally.applied_twice));
    }
    if let Some(truso) = counts.truso {
        metrics.push(("state_regressions", truso.state_regressions));
        metrics.push(("value_gaps", truso.value_gaps));
        let healed = truso.acked_completed_only_after_resend;
        metrics.push(("acked_completed_only_after_resend", healed));
    }
    let owned = |(name, value): (&str, u64)| (name.to_owned(), value as f64);
    metrics.into_iter().map(owned).collect()
}

/// `metrics` on one line.
fn shown(metrics: &BTreeMap<String, f64>) -> String {
    let shown = metrics
        .iter()
        .map(|(name, value)| format!("{name}={value}"));
    shown.collect::<Vec<_>>().join(" ")
}

/// Fails if the node or service has ended.
fn alive(stack: &Stack) -> anyhow::Result<()> {
    if stack.subject().exited()?.is_some() {
        bail!("{} is gone", stack.variant().name());
    }
    Ok(())
}

/// How the backlog of a kill ended.
struct CaughtUp {
    /// Commands given up so far.
    given_up: u64,
    /// The commands sent first that were waited for.
    waited_for: u64,
    /// Some were given up and the rest was not worked off in time.
    stuck: bool,
}

/// Waits until the backlog of a kill is worked off; the replacement is ready.
///
/// Kills that come faster than that would add up to an overload, and that is
/// not what this measures. The load goes on behind the backlog, which is
/// gone once what was sent last completes as fast as ever.
///
/// What failed to be sent during the outage is sent again at once. What was
/// acknowledged is only waited for. While the load goes on, a command Truso
/// skipped does not make it quiet ([`QUIET`]), because later ones complete: it
/// is given up after [`GIVE_UP_AFTER`], the kills go on, and [`wind_down`]
/// finds out whether a copy completes. That wait fits into
/// [`CATCH_UP_TIMEOUT`].
///
/// # Errors
///
/// Those of [`settle`], and if the variant is still busy with the backlog
/// after [`CATCH_UP_TIMEOUT`] and no command was given up: an overload.
async fn catch_up(
    session: &Session,
    alive: &dyn Fn() -> anyhow::Result<()>,
    mut given_up: u64,
) -> anyhow::Result<CaughtUp> {
    let started = Instant::now();
    // What fails now is sent again below.
    let _ = session.resend_failed().await;
    loop {
        let last = Instant::now();
        let waited_for = session.sent();
        given_up = settle(session, alive, waited_for, given_up).await?;
        let caught_up = last.elapsed() < CAUGHT_UP;
        let late = started.elapsed() >= CATCH_UP_TIMEOUT;
        // Commands given up may be lost, and a loss has to be counted, not
        // reported as an overload. Those that complete later after all are
        // not counted as lost.
        if caught_up || (late && given_up > 0) {
            return Ok(CaughtUp {
                given_up,
                waited_for,
                stuck: !caught_up,
            });
        }
        ensure!(
            !late,
            "the backlog of a kill was not worked off within {CATCH_UP_TIMEOUT:?}; no command \
             was given up as lost"
        );
    }
}

/// Waits until all but `given_up` of the first `count` commands sent have
/// completed, or until none of them has for [`GIVE_UP_AFTER`]. The node or
/// service is ready. Returns how many of the commands are still unanswered.
///
/// While they complete nothing is sent again, which would only add to the
/// target's work. Once they stop, those whose send failed are, again and
/// again ([`RESEND_AFTER`]). The acknowledged ones are after no command of the
/// load has completed for [`QUIET`].
///
/// # Errors
///
/// If commands are unanswered and it is not the target that is to blame, or
/// cannot be told: the process ended, the completions cannot be followed, or
/// sends still fail in the end.
async fn settle(
    session: &Session,
    alive: &dyn Fn() -> anyhow::Result<()>,
    count: u64,
    given_up: u64,
) -> anyhow::Result<u64> {
    let started = Instant::now();
    let (mut wait, longest) = RESEND_AFTER;
    let mut unanswered = session.unanswered_of_first(count);
    let (mut progress, mut resent) = (started, started);
    // When the acknowledged were last sent again, and how that ended.
    let (mut copied_at, mut copied) = (started, Ok(0));
    while unanswered > given_up {
        tokio::time::sleep(POLL).await;
        alive()?;
        if session.completions_ended() {
            // Fails at once and says why.
            session.drain(Duration::ZERO).await?;
        }
        let now = session.unanswered_of_first(count);
        if now < unanswered {
            (unanswered, progress) = (now, Instant::now());
            continue;
        }
        if progress.elapsed() > GIVE_UP_AFTER {
            session.resend_failed().await?;
            copied?;
            break;
        }
        if progress.max(resent).elapsed() > wait {
            // One that fails again is sent again after the next wait.
            let _ = session.resend_failed().await;
            resent = Instant::now();
            wait = (wait * 2).min(longest);
        }
        let last = session.last_completion().unwrap_or(started);
        if last.max(copied_at).elapsed() > QUIET {
            copied = session.resend_acknowledged().await;
            copied_at = Instant::now();
        }
    }
    Ok(session.unanswered_of_first(count))
}

/// How many commands of the crash load the counter of each agent of a
/// baseline shows, if it was at `start` before.
async fn asked_values(
    target: &Arc<dyn Target>,
    plan: &Plan,
    start: i64,
) -> anyhow::Result<BTreeMap<String, i64>> {
    let mut values = BTreeMap::new();
    for agent in (0..plan.agents).map(|n| plan.agent(n)) {
        if let Some(value) = target.value(&agent).await? {
            values.insert(agent, value - start);
        }
    }
    Ok(values)
}

/// What a reader of the tally has to know.
fn crash_notes(variant: Variant, primed: u64, kills: &[Kill], probe: bool) -> Vec<String> {
    let list = |value: fn(&Kill) -> String| kills.iter().map(value).collect::<Vec<_>>().join(", ");
    let mut notes = vec![
        format!("a priming load of {primed} commands preceded the crash load; it is not counted"),
        format!(
            "commands in flight at each kill (sent, not completed): {}",
            list(|kill| kill.in_flight.to_string())
        ),
    ];
    if !probe {
        notes.push(format!(
            "each kill came this many ms after the load had settled: {}",
            list(|kill| kill.after.as_millis().to_string())
        ));
    }
    notes.push(format!(
        "ms from each kill until the replacement was ready: {}",
        list(|kill| kill.down.as_millis().to_string())
    ));
    notes.push(if probe {
        format!(
            "a probe (--no-settle): each kill came {} ms after the replacement of the one before \
             was ready, the first that long after the load began, and none waited until the \
             backlog of the one before was gone; only after the last planned kill does the load \
             end and is everything sent waited for, or given up",
            PROBE_KILL_AFTER.as_millis()
        )
    } else {
        let catch_up = |kill: &Kill| {
            let ms = kill.catch_up.map(|d| d.as_millis().to_string());
            ms.unwrap_or_else(|| "not waited for".to_owned())
        };
        format!(
            "ms from then until the backlog was worked off (all that was sent completed within \
             {} s): {}; only {} s after that the load counts as \
             settled, so that kills do not add up to an overload",
            CAUGHT_UP.as_secs(),
            list(catch_up),
            LOAD_AFTER_BACKLOG.as_secs()
        )
    });
    let during = if is_truso(variant) {
        format!(
            "the load went on while the node was down: the storage took the commands, which \
             waited there; in flight includes commands so queued. Acknowledged commands were not \
             sent again unless no command had completed for {} s on a node that was ready; \
             acked_completed_only_after_resend counts those that completed only after that. A \
             command Truso skipped shows there or in lost; so would one that completed by itself \
             after such a time, which cannot be told apart",
            QUIET.as_secs()
        )
    } else {
        let when = if probe { "last kill" } else { "restart" };
        format!(
            "the load went on while the service was down: those requests failed at once and \
             were sent again after the {when}; in flight is requests without an answer yet"
        )
    };
    notes.push(during);
    let counted = match variant {
        Variant::TrusoKafka | Variant::TrusoPostgres => {
            "the final value of an agent is the counter in its last output; commands sent again \
             had the same command id, and one dropped as a duplicate outputs nothing, so the \
             counters in an agent's outputs have to go up by exactly one: state_regressions \
             counts outputs not above the one before (state gone back, or a step output twice), \
             value_gaps the values left out (steps applied without a readable output); either is \
             damage. Not seen: what was applied and gone again between two outputs, and what \
             happened to an agent after its last output"
        }
        Variant::Naive => {
            "state_regressions and value_gaps are not measured for a baseline: its answers have \
             no order. applied_twice is what the final values show beyond the answered requests: requests \
             carried out whose answer died with the service, and that were sent again; within \
             one agent a loss and a repeat cancel in the final value"
        }
        // The arithmetic, per agent: lost = unanswered + max(0, completed -
        // final value). The counters began at 0 after the last restart and
        // nothing was killed since, so the final value is exactly the
        // commands applied since then, each of which was answered.
        Variant::Floor => {
            "state_regressions and value_gaps are not measured for a baseline: its answers have \
             no order. The floor starts empty after every kill, so its final values hold only what was \
             applied after the last one; lost = commands never answered + for each agent the \
             answered commands beyond its final value; a command applied twice across a kill \
             does not show, its first application being gone"
        }
    };
    notes.push(counted.to_owned());
    let effects = if is_truso(variant) {
        "side_effects_repeated depends on the tool: Truso sends an Idempotency-Key with each tool \
         call and the stub honours it, so a call made again has no second effect; how many were \
         made again is tool_requests_repeated, and with a tool that ignores the key each of them \
         would be a repeated side effect"
    } else {
        "side_effects_repeated depends on the client: this baseline sends no Idempotency-Key, so \
         every request in tool_requests_repeated is a repeated side effect; with \
         this stub a baseline that passed a stable key would not repeat the side effect"
    };
    notes.push(effects.to_owned());
    notes
}

#[cfg(test)]
mod tests {
    use anyhow::anyhow;
    use clap::ValueEnum;
    use truso_storage::BoxFuture;

    use super::*;

    #[test]
    fn the_sizes_are_those_of_the_plan() {
        let sizes = |quick| {
            let sizes = sizes_of(quick).into_iter();
            sizes
                .map(|s| (s.records, s.warmups, s.runs))
                .collect::<Vec<_>>()
        };
        let full = [(10_000, 1, 5), (100_000, 1, 5), (1_000_000, 0, 3)];
        assert_eq!(sizes(false), full);
        assert_eq!(sizes(true), [(3000, 0, 1)]);
        let crash = |quick| {
            let crash = crash_of(quick);
            (crash.agents, crash.rate, crash.kills)
        };
        assert_eq!(crash(false), (1000, 200, 20));
        assert_eq!(crash(true), (200, 50, 3));
    }

    #[test]
    fn the_kill_moments_are_a_function_of_the_seed() {
        let moments = kill_moments(7, 1000);
        assert_eq!(moments, kill_moments(7, 1000));
        assert_eq!(moments[..3], kill_moments(7, 3));
        assert_ne!(moments, kill_moments(8, 1000));
        // SplitMix64's published first output for seed 0.
        let first = 2000 + 0xe220_a839_7b1d_cdaf_u64 % 4000;
        assert_eq!(kill_moments(0, 1), [Duration::from_millis(first)]);
        let (from, to) = (Duration::from_secs(2), Duration::from_secs(6));
        assert!(moments.iter().all(|m| (from..to).contains(m)));
        // Over the whole range.
        let early = moments.iter().filter(|m| m.as_secs() < 4).count();
        assert!((400..600).contains(&early), "{early}");
    }

    #[test]
    fn only_truso_has_defects_and_only_for_damage() {
        let harmless = Counts {
            tally: Tally {
                commands: 9,
                llm_calls_repeated: 5,
                tool_requests_repeated: 5,
                ..Tally::default()
            },
            truso: Some(TrusoCounts::default()),
            failed_outputs: 5,
            unreadable_outputs: 6,
            ..Counts::default()
        };
        assert_eq!(defect(Variant::TrusoKafka, &harmless, 1), None);
        let truso = |damage: fn(&mut TrusoCounts)| {
            let mut counts = TrusoCounts::default();
            damage(&mut counts);
            Some(counts)
        };
        let damage: [&dyn Fn(&mut Counts); 6] = [
            &|c| c.tally.lost = 2,
            &|c| c.tally.applied_twice = 2,
            &|c| c.tally.side_effects_repeated = 2,
            &|c| c.truso = truso(|t| t.state_regressions = 2),
            &|c| c.truso = truso(|t| t.value_gaps = 2),
            &|c| c.truso = truso(|t| t.acked_completed_only_after_resend = 2),
        ];
        for damage in damage {
            let mut counts = harmless;
            damage(&mut counts);
            for variant in [Variant::TrusoKafka, Variant::TrusoPostgres] {
                let line = defect(variant, &counts, 42).unwrap_or_default();
                assert!(line.starts_with("DEFECT") && line.contains("seed=42"));
                assert!(line.contains(variant.name()) && line.contains("=2"));
                assert!(line.contains("failed_outputs=5"), "{line}");
                assert!(line.contains("unreadable_outputs=6"), "{line}");
            }
            assert_eq!(defect(Variant::Naive, &counts, 1), None);
            assert_eq!(defect(Variant::Floor, &counts, 1), None);
        }
    }

    #[test]
    fn a_defect_outweighs_a_result_that_was_not_written() {
        let ends = |failed, defects| Ends { failed, defects }.result();
        let defect = |r: anyhow::Result<()>| r.is_err_and(|e| e.is::<DefectFound>());
        assert!(ends(0, 0).is_ok());
        assert!(ends(1, 0).is_err() && !defect(ends(1, 0)));
        assert!(defect(ends(0, 1)) && defect(ends(1, 1)));
    }

    #[test]
    fn what_was_not_counted_is_absent() {
        let mut counts = Counts::default();
        let baseline = damage_metrics(&counts);
        for name in &DAMAGE[3..] {
            assert!(!baseline.contains_key(*name), "{name}");
        }
        assert_eq!(baseline["lost"], 0.0);
        counts.values_unknown = true;
        let metrics = damage_metrics(&counts);
        assert!(!metrics.contains_key("lost") && !metrics.contains_key("applied_twice"));
        assert!(metrics.contains_key("side_effects_repeated"));
        counts.values_unknown = false;
        counts.truso = Some(TrusoCounts {
            state_regressions: 1,
            value_gaps: 2,
            acked_completed_only_after_resend: 3,
        });
        let metrics = damage_metrics(&counts);
        assert_eq!(DAMAGE[3..].iter().map(|n| metrics[*n]).sum::<f64>(), 6.0);
        assert!(DAMAGE.iter().all(|name| metrics.contains_key(*name)));
    }

    #[test]
    fn every_result_says_on_what_the_side_effects_depend() {
        for variant in Variant::value_variants() {
            let notes = crash_notes(*variant, 1, &[], false).join("\n");
            assert!(notes.contains("Idempotency-Key"), "{notes}");
            assert!(notes.contains("tool_requests_repeated"), "{notes}");
            let unordered = "state_regressions and value_gaps are not measured for a baseline";
            assert_eq!(notes.contains(unordered), !is_truso(*variant), "{notes}");
            assert!(is_truso(*variant) || !notes.contains("Truso"), "{notes}");
        }
    }

    #[test]
    fn a_probe_says_that_no_kill_waited() {
        let kill = |catch_up| Kill {
            after: PROBE_KILL_AFTER,
            in_flight: 7,
            down: Duration::from_secs(1),
            catch_up,
        };
        let settled = crash_notes(Variant::Naive, 1, &[kill(Some(CAUGHT_UP))], false).join("\n");
        assert!(
            settled.contains("worked off (all that was sent"),
            "{settled}"
        );
        assert!(settled.contains("were sent again after the restart"));
        let probe = crash_notes(Variant::Naive, 1, &[kill(None)], true).join("\n");
        assert!(probe.contains("5000 ms after the replacement"), "{probe}");
        assert!(probe.contains("not completed): 7"), "{probe}");
        assert!(!probe.contains("settled"), "{probe}");
        assert!(probe.contains("were sent again after the last kill"));
    }

    #[test]
    fn the_effect_limit_in_effect_is_noted_for_truso() {
        let note = |limit| effects_note(Variant::TrusoKafka, limit).unwrap_or_default();
        assert_eq!(
            note(None),
            "at most 256 effects at once on the node (the runtime's default)"
        );
        let set = "(set with --max-concurrent-effects)";
        assert_eq!(
            note(Some(8)),
            format!("at most 8 effects at once on the node {set}")
        );
        assert_eq!(
            note(Some(0)),
            format!("no limit on the effects at once on the node {set}")
        );
        assert_eq!(effects_note(Variant::Naive, Some(8)), None);
    }

    #[test]
    fn a_run_that_broke_off_counts_what_was_waited_for_and_what_completed() {
        let plan = plan();
        let markers = |n: std::ops::Range<u64>| n.map(|n| format!("c-{n}")).collect::<Vec<_>>();
        let done = |n: u64, value| Done {
            marker: format!("c-{n}"),
            value,
        };
        // 0 to 3 were waited for and 1 was given up; of 4 to 7 only 5 has
        // completed when the run breaks off.
        let completions = [done(0, 2), done(2, 2), done(3, 2), done(5, 2)];
        let sent = counted(&plan, markers(0..8), &completions, 4);
        let names: Vec<_> = sent.iter().map(|sent| sent.marker.as_str()).collect();
        assert_eq!(names, ["c-0", "c-1", "c-2", "c-3", "c-5"]);
        assert_eq!(sent[4].agent, "load-1");
        let values = follow_counters(&sent, &completions, PRIMED).final_values;
        let tally = tally(&sent, &completions, &values, &Default::default());
        assert_eq!((tally.commands, tally.lost, tally.applied_twice), (5, 1, 0));

        let why = |stuck, e| cut_short(4, 20, stuck, e);
        assert_eq!(why(false, None), None);
        let broke_off = why(false, Some(anyhow!("naive is gone"))).unwrap_or_default();
        assert!(broke_off.starts_with("stopped after 4 of 20 kills: naive is gone."));
        assert!(why(true, None).is_some_and(|why| why.contains("not worked off")));
    }

    #[test]
    fn an_agent_of_the_smallest_journal_is_at_the_snapshot_threshold() {
        assert_eq!(records_per_agent(10_000), (99, 102));
        assert_eq!(records_per_agent(100_000), (999, 1002));
        assert_eq!(records_per_agent(3000), (30, 30));
    }

    /// Works off the commands of all agents one after the other and completes
    /// each once, however often it is sent.
    struct Lane {
        queue: mpsc::UnboundedSender<String>,
        queued: std::sync::Mutex<Option<mpsc::UnboundedReceiver<String>>>,
        /// How often each command was sent.
        copies: std::sync::Mutex<BTreeMap<String, u32>>,
        behaviour: Behaviour,
    }

    #[derive(Clone, Copy)]
    struct Behaviour {
        /// Whether a command is taken, by its agent, its marker and how often
        /// it was sent before. All are acknowledged.
        takes: fn(&str, &str, u32) -> bool,
        /// How long a command takes.
        lasts: fn(&str) -> Duration,
    }

    impl Target for Lane {
        fn send(&self, agent: &str, _: Kind, marker: &str) -> BoxFuture<'_, anyhow::Result<()>> {
            let mut copies = self.copies.lock().unwrap_or_else(|e| e.into_inner());
            let copies = copies.entry(marker.to_owned()).or_default();
            if (self.behaviour.takes)(agent, marker, *copies) {
                let _ = self.queue.send(marker.to_owned());
            }
            *copies += 1;
            Box::pin(async { Ok(()) })
        }

        fn completions(&self) -> BoxFuture<'_, anyhow::Result<mpsc::Receiver<Done>>> {
            let queued = self.queued.lock().ok().and_then(|mut queued| queued.take());
            let lasts = self.behaviour.lasts;
            Box::pin(async move {
                let mut queued = queued.context("followed twice")?;
                let (tx, rx) = mpsc::channel(16);
                tokio::spawn(async move {
                    let mut values = BTreeMap::new();
                    let mut seen = std::collections::BTreeSet::new();
                    while let Some(marker) = queued.recv().await {
                        if !seen.insert(marker.clone()) {
                            continue;
                        }
                        tokio::time::sleep(lasts(&marker)).await;
                        let n: u64 = marker[2..].parse().unwrap_or_default();
                        let value = values.entry(n % AGENTS).or_insert(PRIMED);
                        *value += 1;
                        let value = *value;
                        let _ = tx.send(Done { marker, value }).await;
                    }
                });
                Ok(rx)
            })
        }

        fn value(&self, _: &str) -> BoxFuture<'_, anyhow::Result<Option<i64>>> {
            Box::pin(async { Ok(None) })
        }
    }

    const AGENTS: u64 = 4;

    /// A command a second.
    fn plan() -> Plan {
        Plan {
            kind: Kind::Flow,
            agents: AGENTS,
            commands: u64::MAX,
            rate: 1,
            in_flight: IN_FLIGHT,
            marker_prefix: "c".to_owned(),
        }
    }

    /// A load on a lane that has been going on for 10 s.
    async fn loaded(behaviour: Behaviour) -> anyhow::Result<Session> {
        let (queue, queued) = mpsc::unbounded_channel();
        let lane = Lane {
            queue,
            queued: std::sync::Mutex::new(Some(queued)),
            copies: std::sync::Mutex::default(),
            behaviour,
        };
        let session = Session::start(Arc::new(lane), &plan()).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        Ok(session)
    }

    fn at_once(_: &str) -> Duration {
        Duration::from_millis(1)
    }

    /// Catches up as after a kill.
    async fn catch_up_with(behaviour: Behaviour) -> anyhow::Result<CaughtUp> {
        catch_up(&loaded(behaviour).await?, &|| Ok(()), 0).await
    }

    /// Catches up, winds the load down and counts, as the crash part does.
    /// Also returns how many commands were sent again.
    async fn count_with(behaviour: Behaviour) -> anyhow::Result<(Counts, u64)> {
        let session = loaded(behaviour).await?;
        catch_up(&session, &|| Ok(()), 0).await?;
        wind_down(&session, &|| Ok(()), AGENTS, &mut 0).await?;
        let (sent, markers) = (session.sent(), session.markers_sent());
        let again = session.sent_again();
        let acked_completed_only_after_resend = session.completed_only_after_resend();
        let outcome = session.finish();
        let sent = counted(&plan(), markers, &outcome.completions, sent);
        let counters = follow_counters(&sent, &outcome.completions, PRIMED);
        let values = &counters.final_values;
        let counts = Counts {
            tally: tally(&sent, &outcome.completions, values, &Default::default()),
            truso: Some(TrusoCounts {
                state_regressions: counters.state_regressions,
                value_gaps: counters.value_gaps,
                acked_completed_only_after_resend,
            }),
            ..Counts::default()
        };
        Ok((counts, again))
    }

    /// Winds a probe down on a target that never completes c-5 and that is gone
    /// once `gone` says so of the commands sent before and by then, and counts
    /// as the crash part does.
    async fn probe_broken_off(gone: fn(u64, u64) -> bool) -> anyhow::Result<(u64, Counts)> {
        let session = loaded(Behaviour {
            takes: |_, marker, _| marker != "c-5",
            lasts: at_once,
        })
        .await?;
        let before = session.sent();
        let alive = || {
            ensure!(!gone(before, session.sent()), "gone");
            Ok(())
        };
        let mut waited_for = 0;
        let ended = wind_down(&session, &alive, AGENTS, &mut waited_for).await;
        assert!(ended.is_err_and(|e| e.to_string() == "gone"));
        let markers = session.markers_sent();
        let outcome = session.finish();
        let sent = counted(&plan(), markers, &outcome.completions, waited_for);
        let values = follow_counters(&sent, &outcome.completions, PRIMED).final_values;
        let counts = Counts {
            tally: tally(&sent, &outcome.completions, &values, &Default::default()),
            nothing_waited_for: waited_for == 0,
            truso: Some(TrusoCounts::default()),
            ..Counts::default()
        };
        Ok((waited_for, counts))
    }

    #[tokio::test(start_paused = true)]
    async fn a_probe_that_waited_for_nothing_does_not_say_that_nothing_is_lost()
    -> anyhow::Result<()> {
        let (waited_for, mut counts) = probe_broken_off(|_, _| true).await?;
        assert_eq!((waited_for, counts.tally.lost), (0, 0));
        assert!(!damage_metrics(&counts).contains_key("lost"));
        assert_eq!(defect(Variant::TrusoKafka, &counts, 42), None);
        // Other damage is reported, and the line does not say lost=0.
        counts.tally.applied_twice = 1;
        let line = defect(Variant::TrusoKafka, &counts, 42).unwrap_or_default();
        assert!(line.contains("lost=not-counted applied_twice=1"), "{line}");
        // A counter that is short of the completions is a loss.
        counts.tally.lost = 2;
        assert_eq!(damage_metrics(&counts)["lost"], 2.0);
        Ok(())
    }

    /// The commands given up before the target is gone stay lost.
    #[tokio::test(start_paused = true)]
    async fn a_probe_that_breaks_off_in_the_closing_round_keeps_its_losses() -> anyhow::Result<()> {
        let (waited_for, counts) = probe_broken_off(|before, sent| sent > before).await?;
        assert!(waited_for > 5);
        assert_eq!(damage_metrics(&counts)["lost"], 1.0);
        let line = defect(Variant::TrusoKafka, &counts, 42).unwrap_or_default();
        assert!(line.contains("lost=1"), "{line}");
        Ok(())
    }

    #[test]
    fn a_probe_without_the_ledger_keeps_the_damage_it_knows() {
        let (ledger, why) = ledger_or_why_not(Err(anyhow!("no answer")));
        assert_eq!(ledger, Ledger::default());
        let why = why.unwrap_or_default();
        assert!(why.contains("not measured: no answer"), "{why}");
        let mut counts = Counts {
            ledger_unread: true,
            truso: Some(TrusoCounts::default()),
            ..Counts::default()
        };
        let metrics = damage_metrics(&counts);
        for name in [
            "side_effects_repeated",
            "llm_calls_repeated",
            "tool_requests_repeated",
        ] {
            assert!(!metrics.contains_key(name), "{name}");
        }
        assert_eq!(defect(Variant::TrusoKafka, &counts, 42), None);
        counts.tally.lost = 3;
        let line = defect(Variant::TrusoKafka, &counts, 42).unwrap_or_default();
        assert!(line.contains("lost=3"), "{line}");
        assert!(line.contains("side_effects_repeated=not-counted"), "{line}");
    }

    #[test]
    fn a_probe_that_broke_off_says_what_it_counted() {
        let why = |waited_for| probe_cut_short(20, 20, waited_for, 7, &anyhow!("node is gone"));
        for waited_for in [0, 900] {
            let why = why(waited_for);
            assert!(why.starts_with("stopped after 20 of 20 kills: node is gone."));
            assert!(why.contains("7 commands that had no completion"), "{why}");
            assert_eq!(why.contains("nothing was waited for"), waited_for == 0);
            assert_eq!(why.contains("the first 900 commands"), waited_for == 900);
        }
    }

    /// The loss a resend would heal: nothing but the new metric shows it.
    #[tokio::test(start_paused = true)]
    async fn a_command_that_completes_only_when_sent_again_is_a_defect() -> anyhow::Result<()> {
        let skips_one = Behaviour {
            takes: |_, marker, copies| marker != "c-5" || copies > 0,
            lasts: at_once,
        };
        // While the load goes on it is waited for, given up and not sent again.
        let session = loaded(skips_one).await?;
        let started = Instant::now();
        let caught_up = catch_up(&session, &|| Ok(()), 0).await?;
        assert_eq!((caught_up.given_up, caught_up.stuck), (1, false));
        assert_eq!(session.sent_again(), 0);
        let took = started.elapsed();
        assert!(took >= GIVE_UP_AFTER && took < CATCH_UP_TIMEOUT, "{took:?}");
        drop(session);

        let (counts, again) = count_with(skips_one).await?;
        assert_eq!((counts.tally.lost, again), (0, 1));
        let metrics = damage_metrics(&counts);
        assert_eq!(metrics["acked_completed_only_after_resend"], 1.0);
        let line = defect(Variant::TrusoKafka, &counts, 42).unwrap_or_default();
        assert!(line.contains("lost=0"), "{line}");
        assert!(
            line.contains("acked_completed_only_after_resend=1"),
            "{line}"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_that_never_completes_is_lost() -> anyhow::Result<()> {
        let skips_one = Behaviour {
            takes: |_, marker, _| marker != "c-5",
            lasts: at_once,
        };
        let (counts, _) = count_with(skips_one).await?;
        assert_eq!(counts.tally.lost, 1);
        assert!(defect(Variant::TrusoPostgres, &counts, 42).is_some());
        Ok(())
    }

    /// Outputs that are late are not a defect: neither when each command is
    /// slow, nor when everything stands still for almost [`QUIET`].
    #[tokio::test(start_paused = true)]
    async fn a_correct_target_that_is_slow_raises_nothing() -> anyhow::Result<()> {
        let slow: [fn(&str) -> Duration; 2] = [
            |_| Duration::from_millis(900),
            |marker| match marker {
                "c-9" => QUIET - Duration::from_secs(2),
                _ => Duration::from_millis(1),
            },
        ];
        for lasts in slow {
            let (counts, again) = count_with(Behaviour {
                takes: |_, _, _| true,
                lasts,
            })
            .await?;
            assert_eq!(again, 0);
            assert!(counts.tally.commands > 10);
            assert_eq!(defect(Variant::TrusoKafka, &counts, 42), None, "{counts:?}");
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_partition_that_stopped_for_good_is_a_loss_and_not_an_overload() -> anyhow::Result<()>
    {
        let caught_up = catch_up_with(Behaviour {
            takes: |agent, _, _| agent != "load-0",
            lasts: at_once,
        })
        .await?;
        assert!(caught_up.stuck);
        assert!(caught_up.given_up > 0);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_variant_that_does_not_keep_up_is_not_a_loss() {
        let error = catch_up_with(Behaviour {
            takes: |_, _, _| true,
            lasts: |_| Duration::from_millis(1500),
        })
        .await;
        let error = error.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(error.contains("not worked off"), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_variant_without_a_backlog_goes_on_at_once() -> anyhow::Result<()> {
        let started = Instant::now();
        let caught_up = catch_up_with(Behaviour {
            takes: |_, _, _| true,
            lasts: at_once,
        })
        .await?;
        assert!(!caught_up.stuck && caught_up.given_up == 0);
        assert!(started.elapsed() < Duration::from_secs(12));
        Ok(())
    }

    #[test]
    fn every_partition_gets_a_probe() -> anyhow::Result<()> {
        let plan = Plan {
            kind: Kind::Step,
            agents: JOURNAL_AGENTS,
            commands: 1,
            rate: 0,
            in_flight: 1,
            marker_prefix: "m".to_owned(),
        };
        let agents = probe_agents(&plan)?;
        let partitions: Vec<i32> = agents.iter().map(|agent| partition_for(agent, 8)).collect();
        assert_eq!(partitions, (0..8).collect::<Vec<_>>());
        Ok(())
    }

    #[test]
    fn the_wait_for_ownership_ends_where_the_first_recovery_began() {
        let line = |partition, took_ms, logged_unix_ms| Recovered {
            partition,
            took_ms,
            from_snapshots: 2,
            replayed: 3,
            logged_unix_ms,
        };
        // Partition 0 came twice.
        let lines = [
            line(0, 20.0, 10_120.0),
            line(1, 30.0, 10_140.0),
            line(0, 90.0, 10_300.0),
        ];
        let metrics = |killed| BTreeMap::from_iter(recovery_metrics(&lines, killed));
        let got = metrics(10_000.0);
        assert_eq!(got["wait_for_ownership_ms"], 100.0);
        assert_eq!(got["recovery_max_took_ms"], 30.0);
        assert_eq!((got["from_snapshots"], got["replayed"]), (4.0, 6.0));
        assert_eq!(metrics(10_100.5)["wait_for_ownership_ms"], 0.0);
    }

    #[test]
    fn the_liveness_timeout_is_the_one_in_effect() {
        let note = |variant, quick| liveness_note(variant, quick).unwrap_or_default();
        assert!(note(Variant::TrusoPostgres, false).contains(" 10000 ms"));
        assert!(note(Variant::TrusoKafka, false).contains(" 45000 ms"));
        assert!(note(Variant::TrusoKafka, true).contains(" 6000 ms"));
        assert_eq!(liveness_note(Variant::Naive, false), None);
    }
}
