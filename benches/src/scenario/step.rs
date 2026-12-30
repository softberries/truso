//! Scenario 1, the overhead per step: the latency of commands at a steady
//! rate and the throughput of as many as the variant takes, for a plain step
//! and for a step with one LLM call.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::time::Duration;

use anyhow::{Context, bail, ensure};

use super::{Ctx, Schedule, prime, raise_open_files, run_id, utc_now};
use crate::load::{self, Outcome, Plan};
use crate::procs::{Stack, StackOpts};
use crate::result::{self, RunResult, SCHEMA, Variant};
use crate::stats::percentile_ms;
use crate::target::Kind;

const SCENARIO: &str = "step";
/// Most sends unfinished at once.
const IN_FLIGHT: usize = 1000;

/// One parameter combination.
struct Cell {
    name: &'static str,
    kind: Kind,
    llm_delay_ms: u64,
    paced: bool,
}

const fn cell(name: &'static str, kind: Kind, llm_delay_ms: u64, paced: bool) -> Cell {
    Cell {
        name,
        kind,
        llm_delay_ms,
        paced,
    }
}

const CELLS: [Cell; 6] = [
    cell("step-paced", Kind::Step, 0, true),
    cell("step-peak", Kind::Step, 0, false),
    cell("ask100-paced", Kind::Ask, 100, true),
    cell("ask100-peak", Kind::Ask, 100, false),
    cell("ask0-paced", Kind::Ask, 0, true),
    cell("ask0-peak", Kind::Ask, 0, false),
];

/// The load and the number of runs of `cell`.
struct Size {
    agents: u64,
    commands: u64,
    rate: u64,
    warmups: u32,
    runs: u32,
}

fn size(cell: &Cell, quick: bool) -> Size {
    let rate = if cell.paced { 200 } else { 0 };
    let (agents, unpaced, seconds) = if quick {
        (200, 2000, 5)
    } else {
        (1000, 20_000, 30)
    };
    Size {
        agents,
        commands: if cell.paced { rate * seconds } else { unpaced },
        rate,
        warmups: u32::from(!quick),
        runs: match (quick, cell.paced) {
            (true, _) => 1,
            (false, true) => 3,
            (false, false) => 5,
        },
    }
}

/// Runs every cell: first a warm-up run of each variant, then the measured
/// runs, the variants taking turns; each run on a fresh [`Stack`], which is
/// primed with a command to each agent before the measured load. A run that
/// is done is written to `ctx.out`; the warm-up is run 0 and marked.
///
/// A variant whose run fails is reported on stderr and left out of the rest
/// of the cell; the others go on.
///
/// # Errors
///
/// At once if the open-file limit is too low or `ctx.out` holds results of
/// this scenario already; at the end if any run failed.
pub async fn run(ctx: &Ctx) -> anyhow::Result<()> {
    raise_open_files()?;
    ensure_no_results(ctx)?;
    let mut failed = 0;
    for cell in &CELLS {
        let size = size(cell, ctx.quick);
        let mut schedule = Schedule::new(&ctx.variants, size.warmups, size.runs);
        while let Some((run, variant)) = schedule.next() {
            if let Err(e) = one_run(ctx, cell, &size, variant, run).await {
                failed += 1;
                schedule.drop_variant(variant);
                // The messages of the stack name the variant too.
                eprintln!(
                    "{SCENARIO} {} {} run {run} failed: {e:#}",
                    cell.name,
                    variant.name()
                );
            }
        }
    }
    ensure!(failed == 0, "{failed} runs of scenario {SCENARIO} failed");
    Ok(())
}

/// Fails if `ctx.out` holds results of this scenario, which would not be
/// overwritten: better now than after the runs.
fn ensure_no_results(ctx: &Ctx) -> anyhow::Result<()> {
    let listing = || format!("cannot read {}", ctx.out.display());
    let entries = match fs::read_dir(&ctx.out) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        entries => entries.with_context(listing)?,
    };
    for entry in entries {
        let name = entry.with_context(listing)?.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(&format!("{SCENARIO}__")) && name.ends_with(".json") {
            bail!(
                "{} already holds results of scenario {SCENARIO}: use a new directory",
                ctx.out.display()
            );
        }
    }
    Ok(())
}

async fn one_run(
    ctx: &Ctx,
    cell: &Cell,
    size: &Size,
    variant: Variant,
    run: u32,
) -> anyhow::Result<()> {
    let opts = StackOpts {
        run_id: run_id()?,
        llm_delay: Duration::from_millis(cell.llm_delay_ms),
        work_dir: ctx.out.join("work"),
        state_dir: None,
    };
    let stack = Stack::start(variant, &ctx.servers, &opts).await?;
    let plan = Plan {
        kind: cell.kind,
        agents: size.agents,
        commands: size.commands,
        rate: size.rate,
        in_flight: IN_FLIGHT,
        marker_prefix: "m".to_owned(),
    };
    // What failed, and whether it was because the subject is gone.
    let phase = |what: &str| {
        let ended = match stack.subject().exited() {
            Ok(Some(status)) => format!(" (the node or service ended: {status})"),
            _ => String::new(),
        };
        format!("{}: {what}{ended}", variant.name())
    };
    let primed = prime(stack.target()?, &plan).await;
    let primed = primed.with_context(|| phase("priming"))?;
    let started_utc = utc_now();
    let outcome = load::run(stack.target()?, &plan).await;
    let outcome = outcome.with_context(|| phase("running the load"))?;
    let mut metrics = metrics(cell, size, &outcome);
    metrics.insert("priming_commands".to_owned(), primed as f64);
    let mut notes = vec![format!(
        "a priming load of {primed} commands preceded the measurement"
    )];
    notes.extend(outcome.notes);
    let result = RunResult {
        schema: SCHEMA,
        scenario: SCENARIO.to_owned(),
        variant,
        cell: cell.name.to_owned(),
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
    println!(
        "{SCENARIO} {} {} run {run}: completed={} p50_ms={:.3} p99_ms={:.3} late_sends={}",
        cell.name,
        variant.name(),
        outcome.completed,
        result.metrics["p50_ms"],
        result.metrics["p99_ms"],
        outcome.late_sends,
    );
    Ok(())
}

/// The metrics of a load that completed, which holds at least one command.
fn metrics(cell: &Cell, size: &Size, outcome: &Outcome) -> BTreeMap<String, f64> {
    let elapsed_s = outcome.elapsed.as_secs_f64();
    let p50_ms = percentile_ms(&outcome.latencies, 50);
    let p99_ms = percentile_ms(&outcome.latencies, 99);
    let delay_ms = cell.llm_delay_ms as f64;
    let mut metrics = vec![
        ("sent", outcome.sent as f64),
        ("completed", outcome.completed as f64),
        ("elapsed_s", elapsed_s),
        ("commands_per_s", outcome.completed as f64 / elapsed_s),
        ("p50_ms", p50_ms),
        ("p99_ms", p99_ms),
        ("max_ms", percentile_ms(&outcome.latencies, 100)),
        ("late_sends", outcome.late_sends as f64),
        ("send_lag_p50_ms", outcome.send_lag_p50_ms),
        ("send_lag_p99_ms", outcome.send_lag_p99_ms),
        ("rate", size.rate as f64),
        ("llm_delay_ms", delay_ms),
    ];
    if cell.kind == Kind::Ask {
        metrics.push(("p50_minus_delay_ms", p50_ms - delay_ms));
        metrics.push(("p99_minus_delay_ms", p99_ms - delay_ms));
    }
    let owned = |(name, value): (&str, f64)| (name.to_owned(), value);
    metrics.into_iter().map(owned).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sizes_are_those_of_the_plan() {
        let sizes = |quick| {
            CELLS.map(|c| {
                let s = size(&c, quick);
                (s.agents, s.commands, s.rate, s.warmups, s.runs)
            })
        };
        let (paced, peak) = ((1000, 6000, 200, 1, 3), (1000, 20_000, 0, 1, 5));
        assert_eq!(sizes(false), [paced, peak, paced, peak, paced, peak]);
        let (paced, peak) = ((200, 1000, 200, 0, 1), (200, 2000, 0, 0, 1));
        assert_eq!(sizes(true), [paced, peak, paced, peak, paced, peak]);
    }
}
