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

use anyhow::{Context, bail, ensure};
use rdkafka::ClientConfig;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;
use truso_storage::partition_for;

use super::{Ctx, Schedule, ensure_no_results, failure, prime, raise_open_files, run_id, utc_now};
use crate::accounting::{Sent, Tally, tally};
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
/// Seeds from here on are not exact as a metric.
const SEED_LIMIT: u64 = 1 << 53;

/// Returned by [`run`] if a Truso variant lost or repeated something. The
/// process then exits with code 3.
#[derive(Debug, thiserror::Error)]
#[error("a Truso variant lost or repeated work; see the DEFECT lines")]
pub struct DefectFound;

/// How a Truso node is replaced in the time part.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Restart {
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

fn cell_name(records: u64, restart: Option<Restart>) -> String {
    let suffix = match restart {
        Some(Restart::SameDir) => "-same-dir",
        Some(Restart::EmptyDir) => "-empty-dir",
        None => "",
    };
    format!("recover-{records}{suffix}")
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
    let mut failed = 0;
    for size in sizes_of(ctx.quick) {
        let mut schedule = Schedule::new(&ways(&ctx.variants), size.warmups, size.runs);
        while let Some((run, way)) = schedule.next() {
            if let Err(e) = time_run(ctx, &size, way, run).await {
                failed += 1;
                schedule.drop_variant(way);
                let (cell, variant) = (cell_name(size.records, way.1), way.0.name());
                eprintln!("{SCENARIO} {cell} {variant} run {run} failed: {e:#}");
            }
        }
    }
    let mut defects = 0;
    for &variant in &ctx.variants {
        match crash_run(ctx, variant, seed).await {
            Ok((tally, failed_outputs)) => {
                if let Some(line) = defect(variant, &tally, failed_outputs, seed) {
                    defects += 1;
                    println!("{line}");
                }
            }
            Err(e) => {
                failed += 1;
                let variant = variant.name();
                eprintln!("{SCENARIO} {CRASH_CELL} {variant} run 1 failed: {e:#}");
            }
        }
    }
    if defects > 0 {
        return Err(DefectFound.into());
    }
    ensure!(failed == 0, "{failed} runs of scenario {SCENARIO} failed");
    Ok(())
}

/// The line that reports what Truso must never do, if it did. Commands that
/// ended in a failed output are among the lost; their number is given too.
fn defect(variant: Variant, tally: &Tally, failed_outputs: u64, seed: u64) -> Option<String> {
    let harmed = tally.lost > 0 || tally.applied_twice > 0 || tally.side_effects_repeated > 0;
    (is_truso(variant) && harmed).then(|| {
        format!(
            "DEFECT {} lost={} applied_twice={} side_effects_repeated={} \
             failed_outputs={failed_outputs} seed={seed}",
            variant.name(),
            tally.lost,
            tally.applied_twice,
            tally.side_effects_repeated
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

/// Runs the crash part of `variant` and writes its result. Returns the tally
/// and the number of failed outputs.
async fn crash_run(ctx: &Ctx, variant: Variant, seed: u64) -> anyhow::Result<(Tally, u64)> {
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
        // What fails now is sent again below.
        let _ = session.resend_unanswered().await;
        // Kills that come faster than the backlog of the time without a node
        // is worked off would add up to an overload, and that is not what
        // this measures. The load goes on behind the backlog, which is gone
        // once what was sent last completes as fast as ever.
        loop {
            let last = Instant::now();
            given_up = settle(&session, &stack, variant, session.sent(), given_up).await?;
            if last.elapsed() < CAUGHT_UP {
                break;
            }
            ensure!(
                ready.elapsed() < CATCH_UP_TIMEOUT,
                "{}: the backlog of a kill was not worked off within {CATCH_UP_TIMEOUT:?}",
                variant.name()
            );
        }
        kills.push(Kill {
            after,
            in_flight,
            down: ready - killed,
            catch_up: ready.elapsed(),
        });
        tokio::time::sleep(LOAD_AFTER_BACKLOG).await;
    }
    session.pause();
    settle(&session, &stack, variant, session.sent(), 0).await?;
    // One more command to each agent. They are handled after everything sent
    // before, so once they have completed no repeat is still queued.
    let round = session.sent() + plan.agents;
    session.resume();
    while session.sent() < round {
        tokio::time::sleep(POLL).await;
    }
    session.pause();
    settle(&session, &stack, variant, session.sent(), 0).await?;
    tokio::time::sleep(LATE_REPEATS).await;

    let markers = session.markers_sent().into_iter().enumerate();
    let sent: Vec<Sent> = markers
        .map(|(n, marker)| Sent {
            agent: plan.agent(n as u64),
            marker,
        })
        .collect();
    let failed_sends = session.failed_sends();
    let failed_outputs = target.failed_outputs();
    let outcome = session.finish();
    let values = final_values(&target, &plan, variant, &sent, &outcome.completions).await;
    let values = values.with_context(|| failure(&stack, variant, "reading the final values"))?;
    let ledger = stack.ledger().await?;
    let tally = tally(&sent, &outcome.completions, &values, &ledger);

    let idle_kills = kills.iter().filter(|kill| kill.in_flight == 0).count();
    let metrics = [
        ("commands", tally.commands as f64),
        ("lost", tally.lost as f64),
        ("applied_twice", tally.applied_twice as f64),
        ("side_effects_repeated", tally.side_effects_repeated as f64),
        ("llm_calls_repeated", tally.llm_calls_repeated as f64),
        (
            "tool_requests_repeated",
            tally.tool_requests_repeated as f64,
        ),
        ("failed_outputs", failed_outputs as f64),
        ("failed_sends", failed_sends as f64),
        ("kills", kills.len() as f64),
        ("kills_with_nothing_in_flight", idle_kills as f64),
        ("seed", seed as f64),
        ("rate", plan.rate as f64),
        ("llm_delay_ms", LLM_DELAY.as_millis() as f64),
        ("priming_commands", primed as f64),
    ];
    let metrics = metrics.map(|(name, value)| (name.to_owned(), value));
    let mut notes = crash_notes(variant, primed, &kills);
    notes.extend(liveness_note(variant, ctx.quick));
    notes.extend(outcome.notes);
    let cell = CRASH_CELL.to_owned();
    write(ctx, variant, cell, 1, started_utc, metrics.into(), notes)?;
    println!(
        "{SCENARIO} {CRASH_CELL} {} run 1: commands={} lost={} applied_twice={} \
         side_effects_repeated={} llm_calls_repeated={} tool_requests_repeated={} \
         failed_outputs={failed_outputs} kills={} kills_with_nothing_in_flight={idle_kills}",
        variant.name(),
        tally.commands,
        tally.lost,
        tally.applied_twice,
        tally.side_effects_repeated,
        tally.llm_calls_repeated,
        tally.tool_requests_repeated,
        kills.len(),
    );
    Ok((tally, failed_outputs))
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
    stack: &Stack,
    variant: Variant,
    count: u64,
    given_up: u64,
) -> anyhow::Result<u64> {
    let settling = || failure(stack, variant, "waiting for commands to complete");
    let (mut wait, longest) = RESEND_AFTER;
    let mut unanswered = session.unanswered_of_first(count);
    let (mut progress, mut resent) = (Instant::now(), Instant::now());
    while unanswered > given_up {
        tokio::time::sleep(POLL).await;
        if session.completions_ended() || stack.subject().exited()?.is_some() {
            bail!(
                "{}: {unanswered} of {count} have not; {}",
                settling(),
                stack.target()?.notes().join("; ")
            );
        }
        let now = session.unanswered_of_first(count);
        if now < unanswered {
            (unanswered, progress) = (now, Instant::now());
        } else if progress.max(resent).elapsed() > wait {
            let sent = session.resend_unanswered().await;
            if progress.elapsed() > GIVE_UP_AFTER {
                sent.with_context(settling)?;
                break;
            }
            resent = Instant::now();
            wait = (wait * 2).min(longest);
        }
    }
    Ok(session.unanswered_of_first(count))
}

/// How many commands of the crash load each agent's counter shows.
///
/// The baselines are asked. Truso has no such query, but every output holds
/// the counter after its command, so the highest one is the final value.
///
/// The priming load added one to each agent. That is taken off, except from
/// the floor's counters, which began at 0 again after every kill.
async fn final_values(
    target: &Arc<dyn Target>,
    plan: &Plan,
    variant: Variant,
    sent: &[Sent],
    completions: &[Done],
) -> anyhow::Result<BTreeMap<String, i64>> {
    let primed = if variant == Variant::Floor { 0 } else { 1 };
    let mut highest: BTreeMap<&str, i64> = BTreeMap::new();
    let agents: BTreeMap<&str, &str> = sent
        .iter()
        .map(|sent| (sent.marker.as_str(), sent.agent.as_str()))
        .collect();
    for done in completions {
        if let Some(agent) = agents.get(done.marker.as_str()) {
            let value = highest.entry(agent).or_insert(done.value);
            *value = done.value.max(*value);
        }
    }
    let mut values = BTreeMap::new();
    for agent in (0..plan.agents).map(|n| plan.agent(n)) {
        let value = target.value(&agent).await?;
        if let Some(value) = value.or_else(|| highest.get(agent.as_str()).copied()) {
            values.insert(agent, value - primed);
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
            "the final value of an agent is the highest counter in its outputs; commands sent \
             again had the same command id"
        }
        Variant::Naive => {
            "applied_twice is what the final values show beyond the answered requests: requests \
             carried out whose answer died with the service, and that were sent again"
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
    notes
}

#[cfg(test)]
mod tests {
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
        let harmless = Tally {
            commands: 9,
            llm_calls_repeated: 5,
            tool_requests_repeated: 5,
            ..Tally::default()
        };
        assert_eq!(defect(Variant::TrusoKafka, &harmless, 0, 1), None);
        let damage: [fn(&mut Tally); 3] = [
            |t| t.lost = 2,
            |t| t.applied_twice = 2,
            |t| t.side_effects_repeated = 2,
        ];
        for damage in damage {
            let mut tally = harmless;
            damage(&mut tally);
            for variant in [Variant::TrusoKafka, Variant::TrusoPostgres] {
                let line = defect(variant, &tally, 5, 42).unwrap_or_default();
                assert!(line.starts_with("DEFECT") && line.contains("seed=42"));
                assert!(line.contains(variant.name()) && line.contains("=2"));
                assert!(line.contains("failed_outputs=5"), "{line}");
            }
            assert_eq!(defect(Variant::Naive, &tally, 0, 1), None);
            assert_eq!(defect(Variant::Floor, &tally, 0, 1), None);
        }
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
