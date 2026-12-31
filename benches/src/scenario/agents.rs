//! Scenario 2, agents per node: what it takes to have 10 000, 100 000 and a
//! million agents in one node or service, and to step each of them once more.
//!
//! Each run sends a step to every agent, which creates it, and then a second
//! one, which is the one timed; both as fast as the in-flight cap allows.
//! Afterwards the memory of the process and the sizes of what was stored are
//! read, while it still runs.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, ensure};

use super::{
    Ctx, Schedule, effects_note, ensure_no_results, failure, priming_plan, raise_open_files,
    run_failed, run_id, utc_now,
};
use crate::load::{self, IN_FLIGHT, Outcome, Plan};
use crate::procs::{Stack, StackOpts};
use crate::result::{self, RunResult, SCHEMA, Variant};
use crate::sizes::{self, PgScope};
use crate::target::Kind;

const SCENARIO: &str = "agents";
/// From this many agents on a run is too long to make one more as a warm-up,
/// and to make five of them.
const HUGE: u64 = 1_000_000;

/// One cell: its number of agents and of runs.
struct Size {
    agents: u64,
    warmups: u32,
    runs: u32,
}

fn sizes_of(quick: bool) -> Vec<Size> {
    let agents: &[u64] = if quick {
        &[1000]
    } else {
        &[10_000, 100_000, HUGE]
    };
    let size = |&agents| Size {
        agents,
        warmups: u32::from(!quick && agents < HUGE),
        runs: match (quick, agents < HUGE) {
            (true, _) => 1,
            (false, true) => 5,
            (false, false) => 3,
        },
    };
    agents.iter().map(size).collect()
}

/// Every cell of the plan: its name and its measured runs.
pub(crate) fn planned(quick: bool) -> impl Iterator<Item = (String, u32)> {
    let cell = |size: Size| (format!("agents-{}", size.agents), size.runs);
    sizes_of(quick).into_iter().map(cell)
}

/// Runs every cell as [`step::run`](super::step::run) does its cells: warm-ups
/// first, the variants taking turns, a fresh [`Stack`] for each run, and a
/// variant whose run fails is left out of the rest of the cell.
///
/// # Errors
///
/// At once if the open-file limit is too low or `ctx.out` holds results of
/// this scenario already; at the end if any run failed.
pub async fn run(ctx: &Ctx) -> anyhow::Result<()> {
    raise_open_files()?;
    ensure_no_results(ctx, SCENARIO)?;
    let mut failed = 0;
    for size in sizes_of(ctx.quick) {
        let cell = format!("agents-{}", size.agents);
        let mut schedule = Schedule::new(&ctx.variants, size.warmups, size.runs)?;
        while let Some((run, variant)) = schedule.next() {
            if let Err(e) = one_run(ctx, &cell, &size, variant, run).await {
                failed += 1;
                schedule.drop_variant(variant);
                run_failed(ctx, SCENARIO, &cell, variant, run, &e);
            }
        }
    }
    ensure!(failed == 0, "{failed} runs of scenario {SCENARIO} failed");
    Ok(())
}

async fn one_run(
    ctx: &Ctx,
    cell: &str,
    size: &Size,
    variant: Variant,
    run: u32,
) -> anyhow::Result<()> {
    let opts = StackOpts {
        run_id: run_id()?,
        llm_delay: Duration::ZERO,
        work_dir: ctx.out.join("work"),
        state_dir: None,
        liveness_timeout: None,
        max_concurrent_effects: ctx.max_concurrent_effects,
    };
    let stack = Stack::start(variant, &ctx.servers, &opts).await?;
    let plan = Plan {
        kind: Kind::Step,
        agents: size.agents,
        commands: size.agents,
        rate: 0,
        in_flight: IN_FLIGHT,
        marker_prefix: "m".to_owned(),
    };
    // Pass 1 creates the agents, and is the priming load.
    let created = load::run(stack.target()?, &priming_plan(&plan)).await;
    let created = created.with_context(|| failure(&stack, variant, "creating the agents"))?;
    let started_utc = utc_now();
    let outcome = load::run(stack.target()?, &plan).await;
    let outcome = outcome.with_context(|| failure(&stack, variant, "running the load"))?;
    let rss_after = stack.subject().rss_bytes();

    let mut notes = vec![format!(
        "pass 1 sent {} commands, one to each agent, creating them on a fresh stack; it is \
         measured (create_commands_per_s) and is the only load before pass 2",
        created.completed
    )];
    if !ctx.quick && size.warmups == 0 {
        notes.push("no warm-up run at this size: it would take as long as a measured one".into());
    }
    let mut metrics = metrics(size, &created, &outcome);
    // The run is measured: it is kept without a size that cannot be read.
    // The largest sample may have missed what the last reading saw.
    let peak = rss_after.as_ref().copied().unwrap_or_default();
    let peak = peak.max(stack.subject().peak_rss());
    if peak > 0 {
        metrics.insert("peak_rss_bytes".to_owned(), peak as f64);
    } else {
        notes.push("peak_rss_bytes not measured: no sample".to_owned());
    }
    enter(&mut metrics, &mut notes, "rss_after_bytes", rss_after);
    if let Some(dir) = stack.state_dir() {
        let bytes = sizes::dir_bytes(dir);
        if enter(&mut metrics, &mut notes, "state_dir_bytes", bytes) {
            notes.push(
                "state_dir_bytes is the file lengths while the node ran; redb may not have \
                 flushed everything, and grows its files in steps, so free space counts too"
                    .to_owned(),
            );
        }
    }
    let server = server_bytes(ctx, &stack, variant).await;
    match server {
        Err(e) => notes.push(format!("server_bytes not measured: {e:#}")),
        Ok(Some((bytes, what))) => {
            let agents = size.agents as f64;
            for (name, value) in [
                ("server_bytes", bytes as f64),
                ("bytes_per_agent", bytes as f64 / agents),
                ("bytes_per_step", bytes as f64 / (2.0 * agents)),
            ] {
                metrics.insert(name.to_owned(), value);
            }
            notes.push(format!("server_bytes is {what}"));
        }
        Ok(None) if variant == Variant::TrusoKafka => notes.push(
            "server_bytes not measured: no Kafka container holding the topics is known".to_owned(),
        ),
        Ok(None) => {}
    }
    notes.extend(effects_note(variant, ctx.max_concurrent_effects));
    notes.extend(outcome.notes);

    let result = RunResult {
        schema: SCHEMA,
        scenario: SCENARIO.to_owned(),
        variant,
        cell: cell.to_owned(),
        run,
        warmup: run == 0,
        quick: ctx.quick,
        probe: false,
        started_utc,
        command_line: ctx.command_line.clone(),
        metrics,
        notes,
    };
    result::write(&ctx.out, &result)
        .with_context(|| format!("{}: writing the result", variant.name()))?;
    println!(
        "{SCENARIO} {cell} {} run {run}: create_commands_per_s={:.0} commands_per_s={:.0} \
         peak_rss_bytes={peak}",
        variant.name(),
        result.metrics["create_commands_per_s"],
        result.metrics["commands_per_s"],
    );
    Ok(())
}

/// Enters a size that was read, or a note that it was not. Returns whether it
/// was.
fn enter(
    metrics: &mut BTreeMap<String, f64>,
    notes: &mut Vec<String>,
    name: &str,
    size: anyhow::Result<u64>,
) -> bool {
    match &size {
        Ok(bytes) => {
            metrics.insert(name.to_owned(), *bytes as f64);
        }
        Err(e) => notes.push(format!("{name} not measured: {e:#}")),
    }
    size.is_ok()
}

/// The metrics of the two passes, each of which completed.
fn metrics(size: &Size, created: &Outcome, outcome: &Outcome) -> BTreeMap<String, f64> {
    let rate = |o: &Outcome| o.completed as f64 / o.elapsed.as_secs_f64();
    [
        ("agents", size.agents as f64),
        ("priming_commands", created.completed as f64),
        ("create_commands_per_s", rate(created)),
        ("commands_per_s", rate(outcome)),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .collect()
}

/// What the variant holds on its server and what that is; `None` if it has no
/// server or the size cannot be told.
async fn server_bytes(
    ctx: &Ctx,
    stack: &Stack,
    variant: Variant,
) -> anyhow::Result<Option<(u64, &'static str)>> {
    let url = &ctx.servers.postgres_url;
    Ok(match variant {
        Variant::TrusoKafka => {
            let container = ctx.kafka_container.as_deref().unwrap_or_default();
            let prefix = format!("truso.{}.", stack.agent_type());
            sizes::kafka_bytes(container, &prefix)?.map(|bytes| {
                let what = "the log segments of the agent type's topics, without their indexes";
                (bytes, what)
            })
        }
        Variant::TrusoPostgres => {
            let scope = PgScope::Schema(stack.relation());
            let what = "the tables of the schema with their indexes, without the write-ahead log";
            Some((sizes::postgres_bytes(url, scope).await?, what))
        }
        Variant::Naive => {
            let scope = PgScope::Table(stack.relation());
            let what = "the table with its index, without the write-ahead log";
            Some((sizes::postgres_bytes(url, scope).await?, what))
        }
        Variant::Floor => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sizes_are_those_of_the_plan() {
        let sizes = |quick| {
            let sizes = sizes_of(quick).into_iter();
            sizes
                .map(|s| (s.agents, s.warmups, s.runs))
                .collect::<Vec<_>>()
        };
        let full = [(10_000, 1, 5), (100_000, 1, 5), (1_000_000, 0, 3)];
        assert_eq!(sizes(false), full);
        assert_eq!(sizes(true), [(1000, 0, 1)]);
    }

    #[test]
    fn a_size_that_cannot_be_read_is_a_note_and_no_metric() {
        let (mut metrics, mut notes) = (BTreeMap::new(), Vec::new());
        assert!(enter(&mut metrics, &mut notes, "a_bytes", Ok(7)));
        let gone = sizes::dir_bytes(std::path::Path::new("/no such directory"));
        assert!(!enter(&mut metrics, &mut notes, "b_bytes", gone));
        assert_eq!(metrics, BTreeMap::from([("a_bytes".to_owned(), 7.0)]));
        assert_eq!(notes.len(), 1);
        assert!(notes[0].starts_with("b_bytes not measured: cannot read"));
    }
}
