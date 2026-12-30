//! Scenario 3, recovery: how long it takes until a killed node or service
//! gives its first output again, and what crashes cost.
//!
//! *Time part.* A journal is built by plain steps, the process is killed with
//! SIGKILL and started again at once, and the time from the kill to the first
//! output of a command sent after it is taken. Truso twice: on the state
//! directory it had, and on an empty one as another node.
//!
//! *Crash part.* A paced load of flows goes on while the process is killed
//! and started again, over and over; what got no answer is sent again. Then
//! the damage is counted ([`crate::accounting`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, anyhow, bail, ensure};
use rdkafka::ClientConfig;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;
use truso_storage::partition_for;

use super::{Ctx, Schedule, ensure_no_results, failure, prime, raise_open_files, run_id, utc_now};
use crate::accounting::{Sent, Tally, follow_counters, tally};
use crate::load::{self, Plan, Session};
use crate::procs::{PARTITIONS, Recovered, Stack, StackOpts};
use crate::result::{self, RunResult, SCHEMA, Variant};
use crate::target::{Done, Kind, Target};

const SCENARIO: &str = "recovery";
const CRASH_CELL: &str = "crash-flow";
/// Most sends unfinished at once.
const IN_FLIGHT: usize = 1000;
/// Liveness timeout of Truso nodes with `--quick`: the shortest session
/// timeout a Kafka broker accepts by default. At the default of 45 s the
/// waits alone would take longer than all of a quick run may.
const QUICK_LIVENESS: Duration = Duration::from_secs(6);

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
/// How often to look whether the commands waited for have completed.
const POLL: Duration = Duration::from_millis(20);
/// The first and the longest wait without a completion before what is
/// unanswered is sent again.
const RESEND_AFTER: (Duration, Duration) = (Duration::from_secs(2), Duration::from_secs(30));
/// How long without a single completion until the rest is given up as lost.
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
/// results.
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
    for size in sizes_of(ctx.quick) {
        let mut schedule = Schedule::new(&ways(&ctx.variants), size.warmups, size.runs);
        while let Some((run, way)) = schedule.next() {
            if let Err(e) = time_run(ctx, &size, way, run).await {
                ends.failed += 1;
                schedule.drop_variant(way);
                let (cell, variant) = (cell_name(size.records, way.1), way.0.name());
                eprintln!("{SCENARIO} {cell} {variant} run {run} failed: {e:#}");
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
            let variant = variant.name();
            eprintln!("{SCENARIO} {CRASH_CELL} {variant} run 1 failed: {e:#}");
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

/// What the crash part counted for one variant.
#[derive(Clone, Copy, Debug, Default)]
struct Counts {
    tally: Tally,
    /// From the values in the outputs; `None` for a baseline, whose answers
    /// are in no order.
    sequence: Option<Sequence>,
    failed_outputs: u64,
    unreadable_outputs: u64,
}

/// See [`Counters`](crate::accounting::Counters).
#[derive(Clone, Copy, Debug, Default)]
struct Sequence {
    state_regressions: u64,
    value_gaps: u64,
}

/// The line that reports what Truso must never do, if it did. Commands that
/// ended in a failed output, or in one that could not be read, are among the
/// lost; the numbers of those outputs are given too.
fn defect(variant: Variant, counts: &Counts, seed: u64) -> Option<String> {
    let Counts {
        tally,
        failed_outputs,
        unreadable_outputs,
        ..
    } = counts;
    let Sequence {
        state_regressions,
        value_gaps,
    } = counts.sequence.unwrap_or_default();
    let damage = [
        tally.lost,
        tally.applied_twice,
        tally.side_effects_repeated,
        state_regressions,
        value_gaps,
    ];
    (is_truso(variant) && damage.iter().any(|&n| n > 0)).then(|| {
        format!(
            "DEFECT {} lost={} applied_twice={} side_effects_repeated={} \
             state_regressions={state_regressions} value_gaps={value_gaps} \
             failed_outputs={failed_outputs} unreadable_outputs={unreadable_outputs} seed={seed}",
            variant.name(),
            tally.lost,
            tally.applied_twice,
            tally.side_effects_repeated,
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
    /// Time since the load had settled.
    after: Duration,
    /// Commands the target had in hand ([`Session::in_flight`]).
    in_flight: u64,
    /// From the kill until the replacement was ready.
    down: Duration,
    /// From then until the backlog was worked off ([`CAUGHT_UP`]).
    catch_up: Duration,
}

/// How the crash part of a variant ended, once the damage was counted.
struct Crashed {
    /// The [`defect`] line.
    defect: Option<String>,
    /// Whether the result was written, for as many kills as planned.
    written: anyhow::Result<()>,
}

/// Runs the crash part of `variant` and writes its result.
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
    let settling = |stack: &Stack| failure(stack, variant, "waiting for commands to complete");
    let mut kills = Vec::new();
    let mut given_up = 0;
    for after in kill_moments(seed, crash.kills) {
        tokio::time::sleep(after).await;
        // It has to be this kill that ends it.
        if stack.subject().exited()?.is_some() {
            bail!(failure(&stack, variant, "running the load"));
        }
        let in_flight = session.in_flight();
        let killed = Instant::now();
        stack.kill_subject();
        // The load goes on meanwhile.
        stack.restart_subject(None).await?;
        stack.wait_ready().await?;
        let ready = Instant::now();
        let caught_up = catch_up(&session, &|| alive(&stack, variant), given_up).await;
        let caught_up = caught_up.with_context(|| settling(&stack))?;
        given_up = caught_up.given_up;
        kills.push(Kill {
            after,
            in_flight,
            down: ready - killed,
            catch_up: ready.elapsed(),
        });
        if caught_up.stuck {
            break;
        }
        tokio::time::sleep(LOAD_AFTER_BACKLOG).await;
    }
    let alive = || alive(&stack, variant);
    session.pause();
    let settled = settle(&session, &alive, session.sent(), 0).await;
    settled.with_context(|| settling(&stack))?;
    // One more command to each agent. They are handled after everything sent
    // before, so once they have completed no repeat is still queued.
    let round = session.sent() + plan.agents;
    session.resume();
    while session.sent() < round {
        tokio::time::sleep(POLL).await;
    }
    session.pause();
    let settled = settle(&session, &alive, session.sent(), 0).await;
    settled.with_context(|| settling(&stack))?;
    tokio::time::sleep(LATE_REPEATS).await;

    let markers = session.markers_sent().into_iter().enumerate();
    let sent: Vec<Sent> = markers
        .map(|(n, marker)| Sent {
            agent: plan.agent(n as u64),
            marker,
        })
        .collect();
    let failed_sends = session.failed_sends();
    let outcome = session.finish();
    let (values, sequence) = if is_truso(variant) {
        let counters = follow_counters(&sent, &outcome.completions, PRIMED);
        let sequence = Sequence {
            state_regressions: counters.state_regressions,
            value_gaps: counters.value_gaps,
        };
        (counters.final_values, Some(sequence))
    } else {
        // The floor began at 0 again after every kill.
        let start = if variant == Variant::Floor { 0 } else { PRIMED };
        let values = asked_values(&target, &plan, start).await;
        let values = values.with_context(|| failure(&stack, variant, "reading the final values"));
        (values?, None)
    };
    let ledger = stack.ledger().await?;
    let tally = tally(&sent, &outcome.completions, &values, &ledger);
    let counts = Counts {
        tally,
        sequence,
        failed_outputs: target.failed_outputs(),
        unreadable_outputs: target.unreadable_outputs(),
    };

    let idle_kills = kills.iter().filter(|kill| kill.in_flight == 0).count();
    let mut metrics = damage_metrics(&counts);
    metrics.extend(
        [
            ("failed_sends", failed_sends as f64),
            ("kills", kills.len() as f64),
            ("kills_with_nothing_in_flight", idle_kills as f64),
            ("seed", seed as f64),
            ("rate", plan.rate as f64),
            ("llm_delay_ms", LLM_DELAY.as_millis() as f64),
            ("priming_commands", primed as f64),
        ]
        .map(|(name, value)| (name.to_owned(), value)),
    );
    let mut notes = crash_notes(variant, primed, &kills);
    let cut_short = (kills.len() < crash.kills).then(|| {
        format!(
            "stopped after {} of {} kills: the backlog was not worked off within \
             {CATCH_UP_TIMEOUT:?}, and commands were given up after {GIVE_UP_AFTER:?} without \
             any completion; those that completed later are not in lost",
            kills.len(),
            crash.kills
        )
    });
    notes.extend(cut_short.clone());
    notes.extend(liveness_note(variant, ctx.quick));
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
        written: written.and_then(|()| cut_short.map_or(Ok(()), |why| Err(anyhow!(why)))),
    })
}

/// What was counted, by metric name. A baseline has no sequence metrics.
fn damage_metrics(counts: &Counts) -> BTreeMap<String, f64> {
    let tally = &counts.tally;
    let mut metrics = vec![
        ("commands", tally.commands),
        ("lost", tally.lost),
        ("applied_twice", tally.applied_twice),
        ("side_effects_repeated", tally.side_effects_repeated),
        ("llm_calls_repeated", tally.llm_calls_repeated),
        ("tool_requests_repeated", tally.tool_requests_repeated),
        ("failed_outputs", counts.failed_outputs),
        ("unreadable_outputs", counts.unreadable_outputs),
    ];
    if let Some(sequence) = counts.sequence {
        metrics.push(("state_regressions", sequence.state_regressions));
        metrics.push(("value_gaps", sequence.value_gaps));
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
fn alive(stack: &Stack, variant: Variant) -> anyhow::Result<()> {
    if stack.subject().exited()?.is_some() {
        bail!("{} is gone", variant.name());
    }
    Ok(())
}

/// How the backlog of a kill ended.
struct CaughtUp {
    /// Commands given up so far.
    given_up: u64,
    /// Some were given up and the rest was not worked off in time.
    stuck: bool,
}

/// Waits until the backlog of a kill is worked off.
///
/// Kills that come faster than that would add up to an overload, and that is
/// not what this measures. The load goes on behind the backlog, which is
/// gone once what was sent last completes as fast as ever.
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
    let _ = session.resend_unanswered().await;
    loop {
        let last = Instant::now();
        given_up = settle(session, alive, session.sent(), given_up).await?;
        let caught_up = last.elapsed() < CAUGHT_UP;
        let late = started.elapsed() >= CATCH_UP_TIMEOUT;
        // Commands given up may be lost, and a loss has to be counted, not
        // reported as an overload. Those that complete later after all are
        // not counted as lost.
        if caught_up || (late && given_up > 0) {
            let stuck = !caught_up;
            return Ok(CaughtUp { given_up, stuck });
        }
        ensure!(
            !late,
            "the backlog of a kill was not worked off within {CATCH_UP_TIMEOUT:?}; no command \
             was given up as lost"
        );
    }
}

/// Waits until all but `given_up` of the first `count` commands sent have
/// completed, or until none has for [`GIVE_UP_AFTER`]. While completions
/// arrive nothing is sent again, which would only add to the target's work;
/// once they stop, whatever is unanswered is, again and again. Returns how
/// many of the commands are still unanswered.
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
    let (mut wait, longest) = RESEND_AFTER;
    let mut unanswered = session.unanswered_of_first(count);
    let (mut progress, mut resent) = (Instant::now(), Instant::now());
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
        } else if progress.max(resent).elapsed() > wait {
            let sent = session.resend_unanswered().await;
            if progress.elapsed() > GIVE_UP_AFTER {
                sent?;
                break;
            }
            resent = Instant::now();
            wait = (wait * 2).min(longest);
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
fn crash_notes(variant: Variant, primed: u64, kills: &[Kill]) -> Vec<String> {
    let list = |value: fn(&Kill) -> String| kills.iter().map(value).collect::<Vec<_>>().join(", ");
    let mut notes = vec![
        format!("a priming load of {primed} commands preceded the crash load; it is not counted"),
        format!(
            "commands in flight at each kill (sent, not completed): {}",
            list(|kill| kill.in_flight.to_string())
        ),
        format!(
            "each kill came this many ms after the load had settled: {}",
            list(|kill| kill.after.as_millis().to_string())
        ),
        format!(
            "ms from each kill until the replacement was ready: {}",
            list(|kill| kill.down.as_millis().to_string())
        ),
        format!(
            "ms from then until the backlog was worked off (all that was sent completed within \
             2 s): {}; only 2 s after that the load counts as settled, so that kills do not add \
             up to an overload",
            list(|kill| kill.catch_up.as_millis().to_string())
        ),
    ];
    let during = if is_truso(variant) {
        "the load went on while the node was down: the storage took the commands, which waited \
         there; in flight includes commands so queued"
    } else {
        "the load went on while the service was down: those requests failed at once and were \
         sent again after the restart; in flight is requests without an answer yet"
    };
    notes.push(during.to_owned());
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
            "applied_twice is what the final values show beyond the answered requests: requests \
             carried out whose answer died with the service, and that were sent again; within \
             one agent a loss and a repeat cancel in the final value, and there is no sequence \
             of outputs to tell them apart"
        }
        // The arithmetic, per agent: lost = unanswered + max(0, completed -
        // final value). The counters began at 0 after the last restart and
        // nothing was killed since, so the final value is exactly the
        // commands applied since then, each of which was answered.
        Variant::Floor => {
            "the floor starts empty after every kill, so its final values hold only what was \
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
         every request in tool_requests_repeated is a repeated side effect; a baseline that \
         passed a stable key would match Truso in this metric with the same stub"
    };
    notes.push(effects.to_owned());
    notes
}

#[cfg(test)]
mod tests {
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
            sequence: Some(Sequence::default()),
            failed_outputs: 5,
            unreadable_outputs: 6,
        };
        assert_eq!(defect(Variant::TrusoKafka, &harmless, 1), None);
        let regressed = Sequence {
            state_regressions: 2,
            value_gaps: 0,
        };
        let skipped = Sequence {
            state_regressions: 0,
            value_gaps: 2,
        };
        let damage: [&dyn Fn(&mut Counts); 5] = [
            &|c| c.tally.lost = 2,
            &|c| c.tally.applied_twice = 2,
            &|c| c.tally.side_effects_repeated = 2,
            &|c| c.sequence = Some(regressed),
            &|c| c.sequence = Some(skipped),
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
    fn a_baseline_has_no_sequence_metrics() {
        let mut counts = Counts::default();
        assert!(!damage_metrics(&counts).contains_key("state_regressions"));
        counts.sequence = Some(Sequence {
            state_regressions: 1,
            value_gaps: 2,
        });
        let metrics = damage_metrics(&counts);
        assert_eq!(metrics["state_regressions"], 1.0);
        assert_eq!(metrics["value_gaps"], 2.0);
    }

    #[test]
    fn every_result_says_on_what_the_side_effects_depend() {
        for variant in Variant::value_variants() {
            let notes = crash_notes(*variant, 1, &[]).join("\n");
            assert!(notes.contains("Idempotency-Key"), "{notes}");
            assert!(notes.contains("tool_requests_repeated"), "{notes}");
        }
    }

    /// Completes each command `answers` accepts once, one every `every`.
    struct Lane {
        queue: mpsc::UnboundedSender<String>,
        queued: std::sync::Mutex<Option<mpsc::UnboundedReceiver<String>>>,
        answers: fn(&str) -> bool,
        every: Duration,
    }

    impl Target for Lane {
        fn send(&self, agent: &str, _: Kind, marker: &str) -> BoxFuture<'_, anyhow::Result<()>> {
            if (self.answers)(agent) {
                let _ = self.queue.send(marker.to_owned());
            }
            Box::pin(async { Ok(()) })
        }

        fn completions(&self) -> BoxFuture<'_, anyhow::Result<mpsc::Receiver<Done>>> {
            let queued = self.queued.lock().ok().and_then(|mut queued| queued.take());
            let every = self.every;
            Box::pin(async move {
                let mut queued = queued.context("followed twice")?;
                let (tx, rx) = mpsc::channel(16);
                tokio::spawn(async move {
                    let mut seen = std::collections::BTreeSet::new();
                    while let Some(marker) = queued.recv().await {
                        if !seen.insert(marker.clone()) {
                            continue;
                        }
                        tokio::time::sleep(every).await;
                        let _ = tx.send(Done { marker, value: 0 }).await;
                    }
                });
                Ok(rx)
            })
        }

        fn value(&self, _: &str) -> BoxFuture<'_, anyhow::Result<Option<i64>>> {
            Box::pin(async { Ok(None) })
        }
    }

    /// Catches up under a load of one command a second to four agents.
    async fn catch_up_with(answers: fn(&str) -> bool, every: Duration) -> anyhow::Result<CaughtUp> {
        let (queue, queued) = mpsc::unbounded_channel();
        let lane = Lane {
            queue,
            queued: std::sync::Mutex::new(Some(queued)),
            answers,
            every,
        };
        let plan = Plan {
            kind: Kind::Flow,
            agents: 4,
            commands: u64::MAX,
            rate: 1,
            in_flight: IN_FLIGHT,
            marker_prefix: "c".to_owned(),
        };
        let session = Session::start(Arc::new(lane), &plan).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        catch_up(&session, &|| Ok(()), 0).await
    }

    #[tokio::test(start_paused = true)]
    async fn a_partition_that_stopped_for_good_is_a_loss_and_not_an_overload() -> anyhow::Result<()>
    {
        let caught_up = catch_up_with(|agent| agent != "load-0", Duration::from_millis(1)).await?;
        assert!(caught_up.stuck);
        assert!(caught_up.given_up > 0);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_variant_that_does_not_keep_up_is_not_a_loss() {
        let error = catch_up_with(|_| true, Duration::from_millis(1500)).await;
        let error = error.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(error.contains("not worked off"), "{error}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_variant_without_a_backlog_goes_on_at_once() -> anyhow::Result<()> {
        let started = Instant::now();
        let caught_up = catch_up_with(|_| true, Duration::from_millis(1)).await?;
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
