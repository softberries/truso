//! The report: Markdown made from the result files and the description of the
//! machine. A figure comes from the results or is named as absent; no number
//! is typed in here but those of the fixed method statements.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use anyhow::{Context, ensure};
use clap::ValueEnum;
use truso_postgres::PostgresConfig;
use truso_runtime::{BatchOptions, Passivation, SnapshotPolicy};

use crate::load::IN_FLIGHT;
use crate::machine::{Machine, NOT_READ};
use crate::naive;
use crate::procs::{PARTITIONS, STORE};
use crate::redact::{self, one_line};
use crate::result::{FAILURES_FILE, RunResult, Variant};
use crate::scenario::recovery::{
    CRASH_CELL, DAMAGE, QUICK_LIVENESS, QUIET, Restart, STOPPED_EARLY, cell_name, planned_kills,
    planned_times, records_per_agent,
};
use crate::scenario::{EFFECTS_NOTE, agents, step};

const BANNER: &str = "QUICK RUN: not a published result";
const PROBE_BANNER: &str = "PROBE RUN: kills without the wait between them, not a published result";
const INCOMPLETE: &str = "INCOMPLETE: these parts of the plan are missing or were cut short";
const NO_RESULT: &str = "no result (not measured)";
const NOT_APPLICABLE: &str = "not applicable";
const NOT_RECORDED: &str = "not recorded";
/// The broker settings `benches/compose.yml` sets to other than Kafka's
/// defaults: name, value, default.
const COMPOSE_OVERRIDES: [(&str, &str, &str); 4] = [
    ("group.initial.rebalance.delay.ms", "0", "3000"),
    ("offsets.topic.replication.factor", "1", "3"),
    ("transaction.state.log.replication.factor", "1", "3"),
    ("transaction.state.log.min.isr", "1", "2"),
];
const TRUSO: [Variant; 2] = [Variant::TrusoKafka, Variant::TrusoPostgres];
const MIB: f64 = (1 << 20) as f64;

/// After how many minutes without use Truso evicts an agent from memory by
/// default; `None` if it does not.
fn eviction_min() -> Option<f64> {
    let idle = Passivation::default().idle_after?;
    Some(idle.as_secs_f64() / 60.0)
}

fn is_truso(variant: Variant) -> bool {
    TRUSO.contains(&variant)
}

/// The measured runs: every result but the warm-ups.
struct Runs<'a>(Vec<&'a RunResult>);

impl<'a> Runs<'a> {
    fn of(&self, scenario: &str, cell: &str, variant: Variant) -> Vec<&'a RunResult> {
        let runs = self.0.iter().copied();
        runs.filter(|r| r.scenario == scenario && r.cell == cell && r.variant == variant)
            .collect()
    }

    fn scenario<'s>(&'s self, scenario: &'s str) -> impl Iterator<Item = &'a RunResult> + 's {
        let runs = self.0.iter().copied();
        runs.filter(move |r| r.scenario == scenario)
    }
}

/// `values`, not empty, sorted, and their median.
fn median(values: &mut [f64]) -> f64 {
    values.sort_unstable_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        f64::midpoint(values[mid - 1], values[mid])
    }
}

fn number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else if value.abs() < 100.0 {
        format!("{value:.2}")
    } else {
        format!("{value:.1}")
    }
}

/// Reasons why cells show no number, listed below their table.
#[derive(Default)]
struct Footnotes(Vec<String>);

impl Footnotes {
    fn mark(&mut self, text: String) -> usize {
        let at = self.0.iter().position(|known| *known == text);
        at.unwrap_or_else(|| {
            self.0.push(text);
            self.0.len() - 1
        }) + 1
    }

    fn write(&self, out: &mut String) {
        for (n, text) in self.0.iter().enumerate() {
            let _ = writeln!(out, "- [{}] {text}", n + 1);
        }
        if !self.0.is_empty() {
            out.push('\n');
        }
    }
}

/// A figure of a row.
struct Metric {
    name: &'static str,
    label: &'static str,
    /// The value shown is the metric divided by this.
    unit: f64,
}

const fn metric(name: &'static str, label: &'static str) -> Metric {
    Metric {
        name,
        label,
        unit: 1.0,
    }
}

const fn mib(name: &'static str, label: &'static str) -> Metric {
    Metric {
        name,
        label,
        unit: MIB,
    }
}

/// `median [min-max]` of `metric` over `runs`, of which `planned` were to be
/// made.
fn summary(
    runs: &[&RunResult],
    metric: &Metric,
    planned: Option<u32>,
    notes: &mut Footnotes,
) -> String {
    if runs.is_empty() {
        return NO_RESULT.to_owned();
    }
    let mut values: Vec<f64> = runs
        .iter()
        .filter_map(|r| r.metrics.get(metric.name))
        .map(|v| v / metric.unit)
        .collect();
    if values.is_empty() {
        // The sizes derived from that of the server are absent for its reason.
        let key = match metric.name {
            "bytes_per_agent" | "bytes_per_step" => "server_bytes",
            name => name,
        };
        let why = format!("{key} not measured");
        let reason = runs
            .iter()
            .flat_map(|r| &r.notes)
            .find(|note| note.starts_with(&why))
            .map_or_else(
                || "the results hold no such metric".to_owned(),
                |note| one_line(note),
            );
        return format!("not measured [{}]", notes.mark(reason));
    }
    let middle = median(&mut values);
    let (min, max) = (values[0], values[values.len() - 1]);
    let n = values.len();
    let count = match planned {
        Some(planned) if n < planned as usize => {
            format!("n={n} of {planned} runs: incomplete")
        }
        _ => format!("n={n}"),
    };
    format!(
        "{} [{}-{}] ({count})",
        number(middle),
        number(min),
        number(max)
    )
}

fn table_head(out: &mut String) {
    let names: Vec<_> = Variant::value_variants().iter().map(|v| v.name()).collect();
    let _ = writeln!(out, "| cell | figure | {} |", names.join(" | "));
    let _ = writeln!(out, "|---|---|{}", "---|".repeat(names.len()));
}

fn table_row(out: &mut String, cell: &str, label: &str, column: impl FnMut(&Variant) -> String) {
    let columns: Vec<_> = Variant::value_variants().iter().map(column).collect();
    let _ = writeln!(out, "| {cell} | {label} | {} |", columns.join(" | "));
}

/// The cells of the plan and, after them, those only the results have.
fn with_unplanned<T>(
    planned: Vec<(String, T)>,
    runs: &Runs<'_>,
    scenario: &str,
    unknown: impl Fn() -> T,
) -> Vec<(String, T)> {
    let known: BTreeSet<&str> = planned.iter().map(|(cell, _)| cell.as_str()).collect();
    let others: BTreeSet<String> = runs
        .scenario(scenario)
        .filter(|r| !known.contains(r.cell.as_str()))
        .map(|r| r.cell.clone())
        .collect();
    let mut cells = planned;
    cells.extend(others.into_iter().map(|cell| (cell, unknown())));
    cells
}

/// The distinct notes of the runs of `scenario`, each with the variants and
/// cells that have it.
fn write_notes(out: &mut String, runs: &Runs<'_>, scenario: &str, cell: Option<&str>) {
    type Holders<'a> = BTreeMap<&'a str, BTreeSet<&'a str>>;
    let mut notes: Vec<(String, Holders<'_>)> = Vec::new();
    for run in runs.scenario(scenario) {
        let wanted = match cell {
            Some(cell) => run.cell == cell,
            None => run.cell != CRASH_CELL,
        };
        // What these say, in either wording, is stated in the method and
        // under the table of scenario 2.
        let stated = |note: &&String| {
            note.starts_with("a priming load of ") || note.starts_with("that load was pass 1")
        };
        for note in run.notes.iter().filter(|note| wanted && !stated(note)) {
            let note = one_line(note);
            let at = notes.iter().position(|(known, _)| *known == note);
            let at = at.unwrap_or_else(|| {
                notes.push((note, Holders::new()));
                notes.len() - 1
            });
            let cells = notes[at].1.entry(run.variant.name()).or_default();
            cells.insert(run.cell.as_str());
        }
    }
    if notes.is_empty() {
        return;
    }
    out.push_str("Notes from the results:\n\n");
    for (note, holders) in notes {
        let holders: Vec<_> = holders
            .into_iter()
            .map(|(variant, cells)| {
                let cells: Vec<_> = cells.into_iter().collect();
                format!("{variant} ({})", cells.join(", "))
            })
            .collect();
        let _ = writeln!(out, "- {}: {note}", holders.join("; "));
    }
    out.push('\n');
}

/// The one value of `metric` in `runs`, or their range.
fn spread(runs: &[&RunResult], metric: &str) -> String {
    let mut values: Vec<f64> = runs
        .iter()
        .filter_map(|r| r.metrics.get(metric).copied())
        .collect();
    values.sort_unstable_by(f64::total_cmp);
    match (values.first(), values.last()) {
        (Some(&low), Some(&high)) if low < high => {
            format!("{} to {}", number(low), number(high))
        }
        (Some(&low), _) => number(low),
        _ => NOT_RECORDED.to_owned(),
    }
}

/// One of the things compared.
struct Side<'a> {
    name: String,
    truso: bool,
    runs: Vec<&'a RunResult>,
}

/// The four variants in one cell.
fn variant_sides<'a>(runs: &Runs<'a>, scenario: &str, cell: &str) -> Vec<Side<'a>> {
    let side = |&variant: &Variant| Side {
        name: variant.name().to_owned(),
        truso: is_truso(variant),
        runs: runs.of(scenario, cell, variant),
    };
    Variant::value_variants().iter().map(side).collect()
}

/// Which median a sentence names.
#[derive(Clone, Copy)]
enum Best {
    Lowest,
    Highest,
}

/// What [`comparison`] found.
struct Comparison {
    sentence: String,
    /// Whether the floor is among those the sentence names.
    floor_won: bool,
}

/// The sentence on which side has the lowest or highest median of `metric`,
/// and by what factor each Truso side differs from it. `None` unless every
/// side has `planned` values: a comparison with a part missing could name the
/// wrong one.
fn comparison(
    what: &str,
    sides: &[Side<'_>],
    metric: &Metric,
    planned: u32,
    best: Best,
    unit: &str,
) -> Option<Comparison> {
    let mut medians = Vec::new();
    for side in sides {
        let mut values: Vec<f64> = side
            .runs
            .iter()
            .filter_map(|r| r.metrics.get(metric.name))
            .map(|v| v / metric.unit)
            .collect();
        if values.is_empty() || values.len() < planned as usize {
            return None;
        }
        medians.push((side, median(&mut values)));
    }
    let values = medians.iter().map(|&(_, value)| value);
    let won = match best {
        Best::Lowest => values.min_by(f64::total_cmp),
        Best::Highest => values.max_by(f64::total_cmp),
    }?;
    let is_winner = |value: f64| value.total_cmp(&won).is_eq();
    let winners: Vec<_> = medians
        .iter()
        .filter(|&&(_, value)| is_winner(value))
        .map(|(side, _)| side.name.as_str())
        .collect();
    let factors: Vec<_> = medians
        .iter()
        .filter(|&&(side, value)| side.truso && !is_winner(value))
        .filter_map(|&(side, value)| {
            let (over, under) = match best {
                Best::Lowest => (value, won),
                Best::Highest => (won, value),
            };
            let factor = (under > 0.0).then(|| over / under)?;
            let factor = if factor < 10.0 {
                format!("{factor:.2}")
            } else {
                format!("{factor:.0}")
            };
            Some(match best {
                Best::Lowest => format!("{} {factor}", side.name),
                Best::Highest => format!("{factor} times {}'s", side.name),
            })
        })
        .collect();
    let mut sentence = format!("{what}: {} ({} {unit})", winners.join(" and "), number(won));
    if !factors.is_empty() {
        let lead = match best {
            Best::Lowest => ". Multiples of it: ",
            Best::Highest => ", ",
        };
        let _ = write!(sentence, "{lead}{}", factors.join(", "));
    }
    sentence.push('.');
    Some(Comparison {
        floor_won: winners.contains(&Variant::Floor.name()),
        sentence,
    })
}

fn write_comparisons(out: &mut String, sentences: &[String]) {
    if sentences.is_empty() {
        return;
    }
    out.push_str(
        "Lowest and highest medians, stated only where everything compared has its planned \
         runs:\n\n",
    );
    for sentence in sentences {
        let _ = writeln!(out, "- {sentence}");
    }
    out.push('\n');
}

fn step_section(out: &mut String, runs: &Runs<'_>, quick: bool) {
    out.push_str("## Scenario 1: overhead per step\n\n");
    let planned = step::planned(quick)
        .map(|(cell, paced, runs)| (cell.to_owned(), (paced, Some(runs))))
        .collect();
    let cells = with_unplanned(planned, runs, "step", || (true, None));
    out.push_str(
        "The load of each cell, as the results record it. A `step` cell is a plain step, an \
         `ask` cell a step with one LLM call. The number of agents is that of the priming \
         commands, one to each.\n\n\
         | cell | agents | commands sent | offered rate (commands/s) | provider delay (ms) |\n\
         |---|---|---|---|---|\n",
    );
    for (cell, _) in &cells {
        let all: Vec<_> = runs.scenario("step").filter(|r| r.cell == *cell).collect();
        if all.is_empty() {
            let _ = writeln!(out, "| {cell} | {NO_RESULT} | | | |");
            continue;
        }
        let rate = spread(&all, "rate");
        let rate = if rate == "0" {
            "unpaced".to_owned()
        } else {
            rate
        };
        let _ = writeln!(
            out,
            "| {cell} | {} | {} | {rate} | {} |",
            spread(&all, "priming_commands"),
            spread(&all, "sent"),
            spread(&all, "llm_delay_ms"),
        );
    }
    out.push('\n');
    table_head(out);
    let mut notes = Footnotes::default();
    let mut sentences = Vec::new();
    for (cell, (paced, planned)) in cells {
        let paced = paced && !cell.ends_with("-peak");
        let mut figures = Vec::new();
        if paced {
            figures.extend([
                metric("p50_ms", "p50 latency (ms)"),
                metric("p99_ms", "p99 latency (ms)"),
                metric("max_ms", "max latency (ms)"),
            ]);
            if cell.starts_with("ask") {
                figures.extend([
                    metric(
                        "p50_minus_delay_ms",
                        "p50 latency minus provider delay (ms)",
                    ),
                    metric(
                        "p99_minus_delay_ms",
                        "p99 latency minus provider delay (ms)",
                    ),
                ]);
            }
        }
        // That of a paced load is the offered rate and the tail of the load.
        if !paced {
            figures.push(metric("commands_per_s", "throughput (commands/s)"));
        }
        figures.push(metric("elapsed_s", "load duration (s)"));
        if paced {
            figures.extend([
                metric("late_sends", "sends started late (count)"),
                metric("send_lag_p99_ms", "driver send lag p99 (ms)"),
            ]);
        }
        if let Some(planned) = planned {
            let sides = variant_sides(runs, "step", &cell);
            let late: Vec<_> = sides
                .iter()
                .filter(|side| {
                    side.runs
                        .iter()
                        .any(|r| r.metrics.get("late_sends").is_some_and(|&n| n > 0.0))
                })
                .map(|side| side.name.as_str())
                .collect();
            let compared: &[_] = if paced {
                &[
                    ("p50_ms", "lowest p50 latency", Best::Lowest, "ms"),
                    ("p99_ms", "lowest p99 latency", Best::Lowest, "ms"),
                ]
            } else {
                &[(
                    "commands_per_s",
                    "highest throughput",
                    Best::Highest,
                    "commands/s",
                )]
            };
            for &(name, what, best, unit) in compared {
                let what = format!("{cell}, {what}");
                let figure = metric(name, "");
                if let Some(Comparison { mut sentence, .. }) =
                    comparison(&what, &sides, &figure, planned, best, unit)
                {
                    if paced && !late.is_empty() {
                        let _ = write!(sentence, " Late sends here: {}.", late.join(", "));
                    }
                    sentences.push(sentence);
                }
            }
        }
        for figure in figures {
            table_row(out, &cell, figure.label, |&variant| {
                let runs = runs.of("step", &cell, variant);
                let late = paced
                    && runs
                        .iter()
                        .any(|r| r.metrics.get("late_sends").is_some_and(|&n| n > 0.0));
                let mark = if late { " **late sends**" } else { "" };
                format!("{}{mark}", summary(&runs, &figure, planned, &mut notes))
            });
        }
    }
    out.push('\n');
    notes.write(out);
    out.push_str(
        "`-peak` cells are unpaced. No latency is shown for them: a send to Truso ends when \
         the command is stored, one to a baseline when it has been carried out, so what waits \
         where differs and only throughput is comparable. **late sends** marks a paced cell in \
         which a run started some sends more than 10 ms after they were due, so the offered \
         rate was not held; latency counts from the due time all the same.\n\n",
    );
    write_comparisons(out, &sentences);
    write_notes(out, runs, "step", None);
}

/// Whether a pass of the run took longer than Truso keeps an idle agent.
fn outlasted_eviction(run: &&RunResult) -> bool {
    let (Some(agents), Some(minutes)) = (run.metrics.get("agents"), eviction_min()) else {
        return false;
    };
    ["create_commands_per_s", "commands_per_s"]
        .iter()
        .filter_map(|rate| run.metrics.get(*rate))
        .any(|rate| agents / rate > minutes * 60.0)
}

fn agents_section(out: &mut String, runs: &Runs<'_>, quick: bool) {
    out.push_str("## Scenario 2: agents per node\n\n");
    let planned = agents::planned(quick)
        .map(|(cell, runs)| (cell, Some(runs)))
        .collect();
    let cells = with_unplanned(planned, runs, "agents", || None);
    out.push_str(
        "Load: two passes, each one plain step to every agent of the cell, unpaced. Pass 1 \
         creates the agents on a fresh stack and is measured, cold start included; pass 2 \
         follows it.\n\n",
    );
    let figures = [
        mib("peak_rss_bytes", "peak resident memory (MiB)"),
        mib("rss_after_bytes", "resident memory after the run (MiB)"),
        metric("create_commands_per_s", "pass 1, creating (commands/s)"),
        metric("commands_per_s", "pass 2 (commands/s)"),
        mib(
            "state_dir_bytes",
            "state file size (MiB; redb allocates in steps)",
        ),
        mib("server_bytes", "server data (MiB)"),
        metric("bytes_per_agent", "server data per agent (bytes)"),
        metric("bytes_per_step", "server data per step (bytes)"),
    ];
    table_head(out);
    let minutes = number(eviction_min().unwrap_or_default());
    let mut notes = Footnotes::default();
    let mut sentences = Vec::new();
    let mut unranked = Vec::new();
    for (cell, planned) in cells {
        let sides = variant_sides(runs, "agents", &cell);
        let evicted = sides
            .iter()
            .any(|side| side.truso && side.runs.iter().any(outlasted_eviction));
        if evicted {
            unranked.push(cell.clone());
        }
        // The memory of a node that evicted agents is not that of one that
        // holds them, nor is its throughput: it has agents to write out and
        // to read back.
        if let Some(planned) = planned.filter(|_| !evicted) {
            for (name, what, best, unit) in [
                (
                    "peak_rss_bytes",
                    "smallest peak resident memory",
                    Best::Lowest,
                    "MiB",
                ),
                (
                    "create_commands_per_s",
                    "fastest pass 1",
                    Best::Highest,
                    "commands/s",
                ),
                (
                    "commands_per_s",
                    "fastest pass 2",
                    Best::Highest,
                    "commands/s",
                ),
            ] {
                let figure = if name == "peak_rss_bytes" {
                    mib(name, "")
                } else {
                    metric(name, "")
                };
                let what = format!("{cell}, {what}");
                let found = comparison(&what, &sides, &figure, planned, best, unit);
                sentences.extend(found.map(|found| found.sentence));
            }
        }
        for figure in &figures {
            table_row(out, &cell, figure.label, |&variant| {
                let none = match figure.name {
                    "state_dir_bytes" => !is_truso(variant),
                    "server_bytes" | "bytes_per_agent" | "bytes_per_step" => {
                        variant == Variant::Floor
                    }
                    _ => false,
                };
                if none {
                    return NOT_APPLICABLE.to_owned();
                }
                let runs = runs.of("agents", &cell, variant);
                let marked = is_truso(variant)
                    && runs.iter().any(|run| run.metrics.contains_key(figure.name))
                    && (figure.name.contains("rss") || figure.name.ends_with("commands_per_s"))
                    && runs.iter().any(outlasted_eviction);
                let mark = if marked {
                    format!(" **a pass took over {minutes} min: idle agents were evicted**")
                } else {
                    String::new()
                };
                format!("{}{mark}", summary(&runs, figure, planned, &mut notes))
            });
        }
    }
    out.push('\n');
    notes.write(out);
    if !unranked.is_empty() {
        let _ = writeln!(
            out,
            "Not ranked by memory or by either pass: {}. A pass took longer than the {minutes} \
             minutes after which Truso evicts an idle agent, so its node did not hold all \
             agents in memory, and had agents to write out and to read back, unlike one in \
             which every agent stays resident. Its figures there are marked.\n",
            unranked.join(", ")
        );
    }
    let eviction = eviction_min().map_or_else(String::new, |minutes| {
        format!(
            " Truso evicts idle agents from memory after {} minutes by default, so its memory \
             figure is that of a node whose agents were all just touched only where no pass took \
             longer.",
            number(minutes)
        )
    });
    let _ = writeln!(
        out,
        "Memory is that of the Truso node or the baseline service only; what Kafka and \
         PostgreSQL use is not counted. The state file size is the length of redb's files, \
         which grow in steps, so no per-agent figure is derived from it. Server data is not \
         counted alike, and the variants are not ranked by it: for Truso on Kafka the log \
         segments of the agent type's topics without their indexes; for Truso on PostgreSQL \
         the tables of its schema with their indexes; for the naive service its table with its \
         index; write-ahead logs and Kafka's internal topics are in none of them.{eviction}\n"
    );
    write_comparisons(out, &sentences);
    write_notes(out, runs, "agents", None);
}

fn time_section(out: &mut String, runs: &Runs<'_>, quick: bool) {
    out.push_str("## Scenario 3: recovery time\n\n");
    let kill = metric("kill_to_first_output_ms", "kill to first output (ms)");
    let truso = [
        metric("wait_for_ownership_ms", "wait for ownership (ms)"),
        metric(
            "recovery_max_took_ms",
            "recovery took_ms, slowest partition",
        ),
        metric("from_snapshots", "agents from snapshots"),
        metric("replayed", "records replayed"),
    ];
    let mut planned = Vec::new();
    for (records, count) in planned_times(quick) {
        for restart in [None, Some(Restart::SameDir), Some(Restart::EmptyDir)] {
            planned.push((cell_name(records, restart), Some(count)));
        }
    }
    let cells = with_unplanned(planned, runs, "recovery", || None);
    table_head(out);
    let mut notes = Footnotes::default();
    let mut shares = Vec::new();
    for (cell, planned) in cells.iter().filter(|(cell, _)| cell != CRASH_CELL) {
        // Truso's cells say which state directory the new process got.
        let of_truso = cell.ends_with("-dir");
        for figure in std::iter::once(&kill).chain(truso.iter().filter(|_| of_truso)) {
            table_row(out, cell, figure.label, |&variant| {
                if is_truso(variant) != of_truso {
                    return NOT_APPLICABLE.to_owned();
                }
                let runs = runs.of("recovery", cell, variant);
                summary(&runs, figure, *planned, &mut notes)
            });
        }
        for variant in TRUSO {
            let mut share: Vec<f64> = runs
                .of("recovery", cell, variant)
                .iter()
                .filter_map(|r| {
                    let wait = r.metrics.get("wait_for_ownership_ms")?;
                    let all = r.metrics.get(kill.name).filter(|&&ms| ms > 0.0)?;
                    Some(100.0 * wait / all)
                })
                .collect();
            if !share.is_empty() {
                shares.push(median(&mut share));
            }
        }
    }
    out.push('\n');
    notes.write(out);
    let mut sentences = Vec::new();
    for (records, planned) in planned_times(quick) {
        let mut sides = Vec::new();
        for &variant in Variant::value_variants() {
            let restarts: &[_] = if is_truso(variant) {
                &[
                    (Some(Restart::SameDir), " (same state directory)"),
                    (Some(Restart::EmptyDir), " (empty state directory)"),
                ]
            } else {
                &[(None, "")]
            };
            for &(restart, which) in restarts {
                sides.push(Side {
                    name: format!("{}{which}", variant.name()),
                    truso: is_truso(variant),
                    runs: runs.of("recovery", &cell_name(records, restart), variant),
                });
            }
        }
        let what = format!("{records} records, shortest kill to first output");
        let Some(mut found) = comparison(&what, &sides, &kill, planned, Best::Lowest, "ms") else {
            continue;
        };
        if found.floor_won {
            sides.retain(|side| side.name != Variant::Floor.name());
            // No multiples: they stand in the sentence before.
            sides.iter_mut().for_each(|side| side.truso = false);
            let what = "The floor recovers nothing (it starts empty); shortest among the variants \
                        that keep state";
            if let Some(kept) = comparison(what, &sides, &kill, planned, Best::Lowest, "ms") {
                let _ = write!(found.sentence, " {}", kept.sentence);
            }
        }
        sentences.push(found.sentence);
    }
    write_comparisons(out, &sentences);
    if !shares.is_empty() {
        let cells = shares.len();
        shares.sort_unstable_by(f64::total_cmp);
        let (low, high) = (shares[0], shares[cells - 1]);
        let most = if low > 50.0 {
            "Most of Truso's time from the kill to the first output is the wait for ownership \
             (the start of the new process and its joining included): across"
        } else {
            "Across"
        };
        let _ = writeln!(
            out,
            "{most} the {cells} Truso cells measured, the wait for ownership was {low:.0} % to \
             {high:.0} % of that time (median of each cell's runs).\n"
        );
    }
    for (records, _) in planned_times(quick) {
        at_the_threshold(out, runs, records);
    }
    if quick {
        let _ = writeln!(
            out,
            "These quick runs set Truso's liveness timeout to {} s instead of the \
             default, so their times are not comparable with those of a full run.\n",
            QUICK_LIVENESS.as_secs()
        );
    }
    out.push_str(
        "No standby: the replacement is started right after the kill. A journal of N records \
         is built by N/3 steps, rounded down, of 3 records each (10 000 means 9 999); the \
         records are those of Truso's journal, and for a baseline the number only says how \
         many steps preceded the kill.\n\n",
    );
    write_notes(out, runs, "recovery", None);
}

/// Says so if some agents of a journal are just past Truso's first snapshot
/// and the others just before it, with how many were restored from one.
fn at_the_threshold(out: &mut String, runs: &Runs<'_>, records: u64) {
    let every = u64::from(SnapshotPolicy::default().every);
    let (low, high) = records_per_agent(records);
    if low >= every || high < every {
        return;
    }
    let mut restored = Vec::new();
    for variant in TRUSO {
        for restart in [Restart::SameDir, Restart::EmptyDir] {
            let cell = cell_name(records, Some(restart));
            let from = spread(&runs.of("recovery", &cell, variant), "from_snapshots");
            if from != NOT_RECORDED {
                restored.push(format!("{} {cell} {from}", variant.name()));
            }
        }
    }
    if !restored.is_empty() {
        let _ = writeln!(
            out,
            "At {records} records an agent has {low} or {high} of them, just below or just above \
             the {every} at which Truso takes its first snapshot of an agent by default. Agents \
             restored from a snapshot (`from_snapshots`): {}.\n",
            restored.join(", ")
        );
    }
}

/// The list a note of the crash part holds after `head`, up to a `;`.
fn listed(run: &RunResult, head: &str) -> Option<String> {
    let note = run.notes.iter().find(|note| note.starts_with(head))?;
    let (_, list) = note.split_once("): ")?;
    let list = list.split(';').next().unwrap_or_default();
    (!list.is_empty()).then(|| one_line(list))
}

/// Counts a baseline does not have.
const TRUSO_ONLY: [&str; 3] = [
    "state_regressions",
    "value_gaps",
    "acked_completed_only_after_resend",
];
const IN_FLIGHT_NOTE: &str = "commands in flight at each kill";
const CATCH_UP_NOTE: &str = "ms from then until the backlog was worked off";

/// Whether a crash run ended before its plan did.
fn stopped_early(run: &RunResult) -> bool {
    let kills = run.metrics.get("kills");
    kills.is_some_and(|&n| n < planned_kills(run.quick) as f64)
        || run.metrics.get(STOPPED_EARLY).is_some_and(|&n| n > 0.0)
}

fn crash_section(out: &mut String, runs: &Runs<'_>, quick: bool, probe: bool) {
    out.push_str("## Scenario 3: what a crash costs\n\n");
    let kills = planned_kills(quick);
    let crash = |variant| runs.of("recovery", CRASH_CELL, variant).first().copied();
    let value = |variant, name: &str| crash(variant).and_then(|r| r.metrics.get(name).copied());
    let early = |variant| crash(variant).is_some_and(stopped_early);

    let damaged: Vec<String> = TRUSO
        .iter()
        .flat_map(|&variant| {
            let found = DAMAGE.iter().filter_map(move |name| {
                let n = value(variant, name).filter(|&n| n > 0.0)?;
                Some(format!("{} {name}={}", variant.name(), number(n)))
            });
            found.collect::<Vec<_>>()
        })
        .collect();
    if !damaged.is_empty() {
        let _ = writeln!(
            out,
            "**DEFECT: Truso lost or repeated work ({}). These results are not to be \
             published.**\n",
            damaged.join(", ")
        );
    }

    let count = |name: &'static str| {
        move |&variant: &Variant| {
            let Some(run) = crash(variant) else {
                return NO_RESULT.to_owned();
            };
            if !is_truso(variant) && TRUSO_ONLY.contains(&name) {
                return NOT_APPLICABLE.to_owned();
            }
            let Some(&n) = run.metrics.get(name) else {
                return "not measured".to_owned();
            };
            let mark = if early(variant) {
                " (**stopped early**)"
            } else {
                ""
            };
            format!("{}{mark}", number(n))
        }
    };
    let list = |head: &'static str| {
        move |&variant: &Variant| match crash(variant) {
            None => NO_RESULT.to_owned(),
            Some(run) => listed(run, head).unwrap_or_else(|| "not measured".to_owned()),
        }
    };
    let all: Vec<_> = runs
        .scenario("recovery")
        .filter(|r| r.cell == CRASH_CELL)
        .collect();
    if !all.is_empty() {
        let _ = writeln!(
            out,
            "Load: flows offered at {} a second over {} agents, each flow an LLM call, a tool \
             call with a side effect and a second LLM call, the provider answering after {} ms; \
             {kills} kills planned.\n",
            spread(&all, "rate"),
            spread(&all, "priming_commands"),
            spread(&all, "llm_delay_ms"),
        );
    }
    table_head(out);
    table_row(out, CRASH_CELL, "kills", |&variant| {
        match value(variant, "kills") {
            None if crash(variant).is_none() => NO_RESULT.to_owned(),
            None => "not measured".to_owned(),
            Some(n) if early(variant) => {
                format!("{} of {kills} planned: **stopped early**", number(n))
            }
            Some(n) => number(n),
        }
    });
    for name in [
        "kills_with_nothing_in_flight",
        "seed",
        "commands",
        "lost",
        "applied_twice",
        "side_effects_repeated",
        "llm_calls_repeated",
    ] {
        table_row(out, CRASH_CELL, name, count(name));
    }
    table_row(out, CRASH_CELL, IN_FLIGHT_NOTE, list(IN_FLIGHT_NOTE));
    for name in [
        "tool_requests_repeated",
        "state_regressions",
        "value_gaps",
        "acked_completed_only_after_resend",
        "failed_outputs",
        "unreadable_outputs",
        "failed_sends",
        "commands_sent_again",
    ] {
        table_row(out, CRASH_CELL, name, count(name));
    }
    table_row(
        out,
        CRASH_CELL,
        "catch-up after each kill (ms)",
        list(CATCH_UP_NOTE),
    );
    out.push('\n');
    out.push_str(
        "Each figure is the total over the kills of one run per variant. A run marked \
         **stopped early** had fewer kills than planned or broke off after the last: its counts are not comparable with \
         those of a full run, and its note below says what they cover. The number \
         of commands can differ between variants, because the load goes on while a variant \
         is down.\n\n",
    );

    let _ = writeln!(
        out,
        "What `lost` means. A command whose send failed was sent again, which is what a client \
         does. For a baseline that is every request refused or broken off by an outage: it is \
         sent again and is not a loss. A command that Truso's storage had acknowledged was not \
         sent again, unless no command at all had completed for {} s on a node that was ready; \
         one that completed only after that is damage and is counted in \
         `acked_completed_only_after_resend`. So `lost` 0 says that every command completed in \
         the end, with failed sends repeated, and that no agent's final counter is short of the \
         commands that completed; for Truso, together with \
         `acked_completed_only_after_resend` 0, that every command its storage acknowledged \
         completed without being sent again. `commands_sent_again` counts every repeated \
         send.\n",
        QUIET.as_secs()
    );
    if TRUSO.iter().any(|&variant| crash(variant).is_some()) {
        out.push_str(
            "For Truso the in-flight counts include commands still queued in storage, so they \
             are not comparable with the baselines'.\n\n",
        );
    }
    side_effects(out, &value, &early, kills);
    if probe {
        out.push_str(
            "No kill waited for the backlog of the one before (`--no-settle`), so what one crash \
             costs cannot be read from these figures: they show what repeated crashes under a \
             sustained load do.\n\n",
        );
    } else {
        let limit = TRUSO
            .iter()
            .filter_map(|&variant| crash(variant))
            .flat_map(|run| &run.notes)
            .find(|note| note.contains(EFFECTS_NOTE))
            .map_or_else(|| "not recorded".to_owned(), |note| one_line(note));
        let _ = writeln!(
            out,
            "Every kill waits until the backlog of the one before is worked off (catch-up times \
             above), so this measures one crash at a time under a steady load. Not measured \
             here: in a development probe of a build without a limit on concurrent effects, \
             which is not part of these results, repeated crashes under sustained load without \
             that wait built a backlog that Truso sent again at once at each restart and did \
             not recover from. A Truso node now has such a limit unless it is turned off (in \
             these runs: {limit}); what it changes under repeated crashes is not measured by \
             this benchmark's normal run.\n",
        );
    }
    out.push_str("What the counting cannot see is said in the notes below.\n\n");
    write_notes(out, runs, "recovery", Some(CRASH_CELL));
}

/// What the figures say of repeated side effects, if Truso had none.
fn side_effects(
    out: &mut String,
    value: &dyn Fn(Variant, &str) -> Option<f64>,
    early: &dyn Fn(Variant) -> bool,
    kills: usize,
) {
    let measured: Vec<Variant> = TRUSO
        .into_iter()
        .filter(|&variant| value(variant, "side_effects_repeated").is_some())
        .collect();
    let none = measured
        .iter()
        .all(|&variant| value(variant, "side_effects_repeated") == Some(0.0));
    if measured.is_empty() || !none {
        return;
    }
    let names = |of: &[Variant]| {
        let names: Vec<_> = of.iter().map(|v| v.name()).collect();
        names.join(" and ")
    };
    let (resent, quiet): (Vec<Variant>, Vec<Variant>) = measured
        .iter()
        .partition(|&&variant| value(variant, "tool_requests_repeated").is_some_and(|n| n > 0.0));
    if !resent.is_empty() {
        let counts: Vec<_> = resent
            .iter()
            .map(|&variant| {
                let n = value(variant, "tool_requests_repeated").unwrap_or_default();
                format!("{} on {}", number(n), variant.name())
            })
            .collect();
        let _ = write!(
            out,
            "{} repeated 0 side effects although tool requests were sent again after a kill \
             (tool_requests_repeated: {}): Truso sends a stable `Idempotency-Key` with a tool \
             call and the tool here honours it. A tool that ignores the key is not protected: \
             each of those requests would be a second effect. ",
            names(&resent),
            counts.join(", ")
        );
    }
    if !quiet.is_empty() {
        let _ = write!(
            out,
            "{} repeated 0 side effects and no tool request, so this run does not show what the \
             `Idempotency-Key` protects there. ",
            names(&quiet)
        );
    }
    out.push_str(
        "A baseline that passed the client's request id as an idempotency key would match \
         Truso on side effects.",
    );
    for variant in measured.into_iter().filter(|&variant| early(variant)) {
        let done = value(variant, "kills").unwrap_or_default();
        let _ = write!(
            out,
            " {} stopped early: its counts cover {} of {kills} kills.",
            variant.name(),
            number(done)
        );
    }
    out.push_str("\n\n");
}

/// The range of the priming loads of the runs.
fn primed(runs: &Runs<'_>) -> String {
    // Not scenario 2: the load before its measured pass is measured itself.
    let primed: Vec<_> = runs
        .0
        .iter()
        .copied()
        .filter(|r| r.scenario == "step" || r.cell == CRASH_CELL)
        .collect();
    match spread(&primed, "priming_commands") {
        range if range == NOT_RECORDED => format!("size {range} in these results"),
        range => format!("{range} commands in these results"),
    }
}

/// What the settings read say about when a write reaches disk.
fn durability(machine: &Machine) -> String {
    let read = |settings: &'_ BTreeMap<String, String>, name: &str| {
        let value = settings.get(name).map(String::as_str);
        value.filter(|value| *value != NOT_READ).map(str::to_owned)
    };
    let messages = read(&machine.kafka_settings, "log.flush.interval.messages");
    let ms = read(&machine.kafka_settings, "log.flush.interval.ms");
    let per_write = messages.as_deref().and_then(|n| n.parse::<u64>().ok()) == Some(1);
    let kafka = match &messages {
        None => "The Kafka broker's flush settings were not read, so nothing is said here about \
                 when its writes reach disk."
            .to_owned(),
        Some(_) if per_write => "The Kafka broker flushes after every message \
                                 (`log.flush.interval.messages` is 1)."
            .to_owned(),
        Some(messages) => format!(
            "The Kafka broker does not fsync per write (`log.flush.interval.messages` \
             {messages}, `log.flush.interval.ms` {}).",
            ms.as_deref().unwrap_or(NOT_READ)
        ),
    };
    let fsync = read(&machine.postgres_settings, "fsync");
    let commit = read(&machine.postgres_settings, "synchronous_commit");
    let both_on = fsync.as_deref() == Some("on") && commit.as_deref() == Some("on");
    let postgres = match (&fsync, &commit) {
        (Some(_), Some(_)) if both_on => {
            "PostgreSQL does (`fsync` and `synchronous_commit` are on).".to_owned()
        }
        (Some(fsync), Some(commit)) => {
            format!("PostgreSQL ran with `fsync` {fsync} and `synchronous_commit` {commit}.")
        }
        _ => "PostgreSQL's `fsync` and `synchronous_commit` were not both read.".to_owned(),
    };
    let unequal = if messages.is_some() && !per_write && both_on {
        " The two are not equally durable against power loss."
    } else {
        ""
    };
    format!("{kafka} {postgres}{unequal}")
}

/// What `benches/compose.yml` sets away from the defaults, if the broker is
/// the one it describes, which is the only one that is inspected.
fn overrides(machine: &Machine) -> String {
    if machine.kafka_image == NOT_READ {
        return "The Kafka broker could not be inspected, so how its settings differ from the \
                defaults is not stated."
            .to_owned();
    }
    let set: Vec<_> = COMPOSE_OVERRIDES
        .iter()
        .map(|(name, value, default)| format!("`{name}` {value} (default {default})"))
        .collect();
    format!(
        "`benches/compose.yml` sets these settings of its single Kafka broker away from Kafka's \
         defaults: {}. It sets no PostgreSQL setting.",
        set.join(", ")
    )
}

/// Whether there are crash results of Truso and none of them repeated a side
/// effect.
fn truso_repeated_no_side_effect(runs: &Runs<'_>) -> bool {
    let mut repeated = runs
        .0
        .iter()
        .filter(|r| r.cell == CRASH_CELL && is_truso(r.variant))
        .filter_map(|r| r.metrics.get("side_effects_repeated"))
        .peekable();
    repeated.peek().is_some() && repeated.all(|&n| n == 0.0)
}

/// The method statements.
fn how_to_read(out: &mut String, runs: &Runs<'_>, machine: &Machine) {
    let primed = primed(runs);
    let (batch, snapshots) = (BatchOptions::default(), SnapshotPolicy::default());
    let (peak_agents, peak_commands) = step::full_peak();
    let truso_pool = PostgresConfig::new("").max_connections;
    let pool = if truso_pool == naive::POOL_SIZE {
        "as many as Truso's own PostgreSQL pool has by default".to_owned()
    } else {
        format!("Truso's own PostgreSQL pool has {truso_pool} by default")
    };
    let eviction = eviction_min().map_or_else(
        || "Truso does not evict idle agents from memory by default.".to_owned(),
        |minutes| {
            let minutes = number(minutes);
            format!("Truso evicts idle agents from memory after {minutes} minutes by default.")
        },
    );
    let statements = [
        "Each figure is `median [min-max]` over the measured runs, `n` their number. Warm-up \
         runs are in no figure. A missing run is flagged; nothing absent is shown as 0."
            .to_owned(),
        "The baselines are a naive service (one PostgreSQL row per agent) and an in-memory \
         floor, both without a journal, a command log, deduplication or an idempotency key. \
         They do less than Truso."
            .to_owned(),
        "Intake differs: Truso takes a command into its storage and the output is read from \
         the outputs stream; a baseline is one HTTP request and its response. So a Truso \
         latency ends when the driver reads the command's output from that stream: at a paced \
         rate it is end to end through an asynchronous pipeline (storage, node, storage, \
         reader). A baseline latency ends at the HTTP response."
            .to_owned(),
        format!(
            "Truso runs as one node with {PARTITIONS} partitions and the `{STORE}` state store in \
             a state directory, both chosen by the harness. Batching and snapshots are at \
             Truso's defaults: at most {} commands or {} ms a batch, a snapshot of an agent \
             every {} of its records, and `max_lag` {}.",
            batch.max_commands,
            batch.max_wait.as_millis(),
            snapshots.every,
            snapshots.max_lag,
        ),
        format!(
            "The naive service has a pool of {} connections, {pool}.",
            naive::POOL_SIZE
        ),
        format!(
            "Compared with the earlier measurement of Truso (milestone M2), only a full \
             `step-peak` cell has the same load: {peak_commands} plain steps over {peak_agents} \
             agents, unpaced, {PARTITIONS} partitions, at most {IN_FLIGHT} sends unfinished. \
             These differences remain: M2 kept its state in the `memory` store instead of \
             `{STORE}`; ran the `counter` agent instead of the bench agent, whose commands and \
             outputs carry a marker; sent no command ids, by which Truso drops repeats; had no \
             priming load; used the broker and database of that time, not those of \
             `benches/compose.yml`; and measured an older version of Truso."
        ),
        format!(
            "Every fresh stack of scenario 1 and of the crash part gets an unmeasured priming \
             load first ({primed}), so first-request and cold-start cost is not in those \
             figures. Scenario 2 has no such load: its pass 1 creates the agents on a fresh \
             stack and is measured. The recovery time part has none besides the journal it \
             builds, and its new process starts cold."
        ),
        format!(
            "The load driver holds at most {IN_FLIGHT} sends unfinished (the in-flight cap). A \
             send to Truso is finished when the command is stored, one to a baseline when it is \
             carried out, so in an unpaced run Truso can have more commands outstanding than a \
             baseline."
        ),
        "The naive service's pool is used with `test_before_acquire(false)`, which spares it a \
         check of the connection before each use that sqlx makes by default; this favours the \
         baseline."
            .to_owned(),
        "Precise pacing costs the driver CPU on the machine that also runs what is measured. \
         How much is not in these results."
            .to_owned(),
        durability(machine),
        overrides(machine),
        format!(
            "Liveness timeouts are at their defaults in a full run; quick runs set Truso's to \
             {} s in scenario 3. The values in effect are in the notes there.",
            QUICK_LIVENESS.as_secs()
        ),
        eviction,
        "Write-ahead logs and Kafka's internal topics are not in the byte counts.".to_owned(),
        "`--quick` results are marked and are never in one table with full ones, nor are those of \
         a probe (`--no-settle`) with others."
            .to_owned(),
        "The driver, the stub and the node or service run on one machine, as do the compose \
         servers. No real LLM provider and no other product is measured."
            .to_owned(),
        "\"Changed\" means that tracked files differed from the commit; untracked files do not \
         count. The checkout is as it was when the run began; the build is what the harness \
         and the binaries of its package were compiled from."
            .to_owned(),
    ];
    let keyed = truso_repeated_no_side_effect(runs).then_some(
        "A baseline that sent the client's request id as an idempotency key would match Truso \
         on side effects.",
    );
    out.push_str("## How to read this\n\n");
    for statement in statements.iter().map(String::as_str).chain(keyed) {
        let _ = writeln!(out, "- {statement}");
    }
    out.push('\n');
}

fn header(out: &mut String, results: &[RunResult], machine: &Machine) {
    let dates: BTreeSet<&str> = results.iter().map(|r| r.started_utc.as_str()).collect();
    let dates = match (dates.first(), dates.last()) {
        (Some(first), Some(last)) => format!("{first} to {last}"),
        _ => "no results".to_owned(),
    };
    let commit = |commit: &str, dirty: bool| match (commit, dirty) {
        (NOT_READ, _) => NOT_READ.to_owned(),
        (commit, true) => format!("{commit}, tracked files changed"),
        (commit, false) => format!("{commit}, no tracked file changed"),
    };
    let or_not_read = |known: bool, text: String| {
        if known { text } else { NOT_READ.to_owned() }
    };
    let gib = machine.memory_bytes as f64 / f64::from(1 << 30);
    let rows = [
        ("runs started", dates),
        (
            "commit built",
            commit(&machine.built_commit, machine.built_dirty),
        ),
        (
            "commit of the checkout",
            commit(&machine.commit, machine.dirty),
        ),
        ("build of the harness", machine.build.clone()),
        ("CPU", machine.cpu.clone()),
        (
            "cores",
            or_not_read(machine.cores > 0, machine.cores.to_string()),
        ),
        (
            "memory",
            or_not_read(machine.memory_bytes > 0, format!("{gib:.1} GiB")),
        ),
        ("OS", machine.os.clone()),
        ("Docker", machine.docker.clone()),
        ("Docker VM", machine.docker_vm.clone()),
        ("rustc", machine.rustc.clone()),
        ("Kafka image", machine.kafka_image.clone()),
        ("PostgreSQL", machine.postgres_version.clone()),
    ];
    out.push_str("## Run\n\n| | |\n|---|---|\n");
    for (name, value) in rows {
        let _ = writeln!(out, "| {name} | {} |", one_line(&value));
    }
    out.push_str(
        "\nServer settings, read from the running servers:\n\n| setting | value |\n|---|---|\n",
    );
    let settings = [
        ("PostgreSQL", &machine.postgres_settings),
        ("Kafka", &machine.kafka_settings),
    ];
    for (server, settings) in settings {
        for (name, value) in settings {
            let _ = writeln!(out, "| {server} `{name}` | {} |", one_line(value));
        }
    }
    if machine.load.is_empty() {
        out.push_str("\nThe load of the machine during the run was not recorded.\n");
    } else {
        let load = |load: Option<f64>| load.map_or_else(|| NOT_READ.to_owned(), number);
        out.push_str(
            "\nLoad of the machine (1-minute load average, what is measured included), at the \
             start and the end of each scenario:\n\n| scenario | start | end |\n|---|---|---|\n",
        );
        for l in &machine.load {
            let (start, end) = (load(l.start), load(l.end));
            let _ = writeln!(out, "| {} | {start} | {end} |", one_line(&l.scenario));
        }
    }
    let commands: BTreeSet<String> = results
        .iter()
        .map(|r| redact::command_line(&r.command_line).join(" "))
        .collect();
    out.push_str("\nCommand lines:\n\n```\n");
    for command in commands {
        let _ = writeln!(out, "{command}");
    }
    out.push_str("```\n\n");
}

/// Whether the result is of a run of the full plan: neither quick nor a probe.
fn is_full(run: &RunResult) -> bool {
    !run.quick && !run.probe
}

/// The cells of a full plan `results` do not hold, or not with every run, by
/// cell, and the crash runs that stopped early. That a run lacks a figure is
/// not among them; the tables say so.
fn incomplete(results: &[RunResult]) -> Vec<String> {
    let full = results.iter().filter(|r| is_full(r) && !r.warmup);
    let runs = Runs(full.collect());
    let mut missing = Vec::new();
    let mut check = |scenario: &str, cell: &str, variants: &[Variant], planned: u32| {
        let short: Vec<_> = variants
            .iter()
            .filter_map(|&variant| {
                let n = runs.of(scenario, cell, variant).len();
                (n < planned as usize).then(|| format!("{} {n} of {planned} runs", variant.name()))
            })
            .collect();
        if !short.is_empty() {
            missing.push(format!("{cell}: {}", short.join(", ")));
        }
    };
    let all = Variant::value_variants();
    let baselines = [Variant::Naive, Variant::Floor];
    for (cell, _, planned) in step::planned(false) {
        check("step", cell, all, planned);
    }
    for (cell, planned) in agents::planned(false) {
        check("agents", &cell, all, planned);
    }
    for (records, planned) in planned_times(false) {
        check("recovery", &cell_name(records, None), &baselines, planned);
        for restart in [Restart::SameDir, Restart::EmptyDir] {
            check(
                "recovery",
                &cell_name(records, Some(restart)),
                &TRUSO,
                planned,
            );
        }
    }
    check("recovery", CRASH_CELL, all, 1);
    for run in runs
        .0
        .iter()
        .filter(|r| r.cell == CRASH_CELL && stopped_early(r))
    {
        missing.push(format!(
            "{CRASH_CELL}: {} stopped early",
            run.variant.name()
        ));
    }
    missing
}

/// The runs that failed, as they were logged.
fn failed_section(out: &mut String, failures: &[String]) {
    out.push_str("## Runs that failed\n\n");
    if failures.is_empty() {
        let _ = writeln!(out, "None was recorded in `{FAILURES_FILE}`.\n");
        return;
    }
    out.push_str(
        "Each as it was recorded: when, the scenario, the cell, the variant, the run and the \
         error. After a failed run its variant has no further runs in the cell.\n\n",
    );
    for failure in failures {
        let _ = writeln!(out, "- {}", one_line(failure));
    }
    out.push('\n');
}

/// The report of `results` and of the `failures` logged beside them
/// ([`read_failures`](crate::result::read_failures)) in Markdown. Quick and
/// full results, if both are there, are in separate tables, and so are those of
/// a probe. Full results with
/// a part of the plan missing get a banner that names it.
pub fn render(results: &[RunResult], machine: &Machine, failures: &[String]) -> String {
    let mut out = String::from("# Truso benchmarks\n\n");
    if results.iter().any(|r| r.quick) {
        let _ = writeln!(out, "**{BANNER}**\n");
    }
    if results.iter().any(|r| r.probe) {
        let _ = writeln!(out, "**{PROBE_BANNER}**\n");
    }
    let missing = incomplete(results);
    if results.iter().any(is_full) && !missing.is_empty() {
        let _ = writeln!(out, "**{INCOMPLETE}**\n");
        for part in missing {
            let _ = writeln!(out, "- {part}");
        }
        out.push('\n');
    }
    header(&mut out, results, machine);
    let measured = |probe: bool, quick: bool| {
        let measured = results
            .iter()
            .filter(move |r| (r.probe, r.quick) == (probe, quick) && !r.warmup && r.run != 0);
        Runs(measured.collect())
    };
    how_to_read(
        &mut out,
        &Runs(results.iter().filter(|r| !r.warmup).collect()),
        machine,
    );
    // Whether they are of a probe, and whether they are quick.
    let mut kinds: BTreeSet<(bool, bool)> = results.iter().map(|r| (r.probe, r.quick)).collect();
    if kinds.is_empty() {
        kinds.insert((false, false));
    }
    let mixed = kinds.len() > 1;
    for (probe, quick) in kinds {
        if mixed {
            let which = match (probe, quick) {
                (false, false) => "Full runs".to_owned(),
                (false, true) => BANNER.to_owned(),
                (true, false) => PROBE_BANNER.to_owned(),
                (true, true) => format!("{PROBE_BANNER}; {BANNER}"),
            };
            let _ = writeln!(out, "# {which}\n");
        }
        let runs = measured(probe, quick);
        step_section(&mut out, &runs, quick);
        agents_section(&mut out, &runs, quick);
        time_section(&mut out, &runs, quick);
        crash_section(&mut out, &runs, quick, probe);
    }
    failed_section(&mut out, failures);
    let shown = ["step", "agents", "recovery"];
    let others: BTreeSet<&str> = results
        .iter()
        .map(|r| r.scenario.as_str())
        .filter(|scenario| !shown.contains(scenario))
        .collect();
    if !others.is_empty() {
        let others: Vec<_> = others.into_iter().collect();
        let _ = writeln!(
            out,
            "Results of these scenarios are not shown: {}.",
            others.join(", ")
        );
    }
    redact::scrubbed(&out)
}

/// Writes the report of `results` to `target`, if they may be published.
///
/// # Errors
///
/// If there are no results, one is quick or of a probe, the commit is unknown, the harness
/// was built from another commit, tracked files were changed at the build or
/// the run, it was not a release build, Truso lost or repeated something, a
/// part of the plan is missing or was cut short and `allow_incomplete` is not
/// set, or `target` cannot be written.
pub fn publish(
    results: &[RunResult],
    machine: &Machine,
    failures: &[String],
    target: &Path,
    allow_incomplete: bool,
) -> anyhow::Result<()> {
    ensure!(!results.is_empty(), "not published: there are no results");
    ensure!(
        !results.iter().any(|r| r.quick),
        "not published: there are quick results, which are not a measurement"
    );
    ensure!(
        !results.iter().any(|r| r.probe),
        "not published: there are results of a probe (recovery --no-settle), whose kills did not \
         wait for the backlog; its figures are not those of the scenario"
    );
    ensure!(
        machine.commit != NOT_READ,
        "not published: the commit is not known"
    );
    ensure!(
        !machine.dirty,
        "not published: tracked files differed from the commit"
    );
    ensure!(
        machine.built_commit == machine.commit,
        "not published: the harness was built from another commit than the checkout's"
    );
    ensure!(
        !machine.built_dirty,
        "not published: tracked files differed from the commit when the harness was built"
    );
    ensure!(
        machine.build == "release",
        "not published: the harness was not a release build"
    );
    let damaged = results.iter().any(|r| {
        is_truso(r.variant)
            && DAMAGE
                .iter()
                .any(|name| r.metrics.get(*name).is_some_and(|&n| n > 0.0))
    });
    ensure!(
        !damaged,
        "not published: Truso lost or repeated work, which is a defect"
    );
    let missing = incomplete(results);
    ensure!(
        allow_incomplete || missing.is_empty(),
        "not published: the results are incomplete ({}); --allow-incomplete publishes them with \
         a banner that says so",
        missing.join("; ")
    );
    fs::write(target, render(results, machine, failures))
        .with_context(|| format!("cannot write {}", target.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_broker_override_of_compose_is_stated() {
        let compose = include_str!("../compose.yml");
        let set = |name: &str| {
            let key = format!("KAFKA_{}: ", name.replace('.', "_").to_uppercase());
            let line = compose.lines().find_map(|l| l.trim().strip_prefix(&key));
            line.map(str::to_owned)
        };
        for (name, value, _) in COMPOSE_OVERRIDES {
            assert_eq!(set(name).as_deref(), Some(value), "{name}");
        }
        // The rest is who the node is and where it listens.
        let addressing = [
            "NODE_ID",
            "PROCESS_ROLES",
            "LISTENERS",
            "ADVERTISED_LISTENERS",
            "CONTROLLER_LISTENER_NAMES",
            "LISTENER_SECURITY_PROTOCOL_MAP",
            "CONTROLLER_QUORUM_VOTERS",
        ];
        let keys = compose.lines().filter_map(|l| {
            let (key, _) = l.trim().strip_prefix("KAFKA_")?.split_once(':')?;
            Some(key.to_owned())
        });
        let others: Vec<_> = keys
            .filter(|key| !addressing.contains(&key.as_str()))
            .collect();
        assert_eq!(others.len(), COMPOSE_OVERRIDES.len(), "{others:?}");
    }

    #[test]
    fn the_median_of_an_even_number_is_between_the_middle_two() {
        assert!((median(&mut [4.0, 1.0, 2.0, 9.0]) - 3.0).abs() < 1e-9);
    }
}
