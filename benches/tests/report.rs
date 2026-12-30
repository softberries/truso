//! The report, rendered from result sets built by hand.

use std::collections::BTreeMap;

use truso_bench::machine::{self, Machine, NOT_READ};
use truso_bench::report::{publish, render};
use truso_bench::result::{RunResult, SCHEMA, Variant};
use truso_bench::servers;

use Variant::{Floor, Naive, TrusoKafka};

fn result(
    scenario: &str,
    cell: &str,
    variant: Variant,
    run: u32,
    metrics: &[(&str, f64)],
) -> RunResult {
    RunResult {
        schema: SCHEMA,
        scenario: scenario.into(),
        variant,
        cell: cell.into(),
        run,
        warmup: run == 0,
        quick: false,
        started_utc: "2026-12-30T10:00:00Z".into(),
        command_line: vec!["truso-bench".into(), "all".into()],
        metrics: metrics.iter().map(|(k, v)| ((*k).into(), *v)).collect(),
        notes: Vec::new(),
    }
}

/// A run of a step cell with the given p50.
fn step(cell: &str, variant: Variant, run: u32, p50: f64) -> RunResult {
    let metrics = [
        ("p50_ms", p50),
        ("p99_ms", p50 * 10.0),
        ("max_ms", p50 * 20.0),
        ("commands_per_s", 200.0),
        ("late_sends", 0.0),
        ("send_lag_p99_ms", 0.5),
        ("priming_commands", 1000.0),
    ];
    result("step", cell, variant, run, &metrics)
}

fn clean() -> Machine {
    Machine {
        commit: "0123abcd".into(),
        dirty: false,
        build: "release".into(),
        ..Machine::default()
    }
}

/// The variants' columns of the first row of `cell` with the label `label`.
fn row(report: &str, cell: &str, label: &str) -> Vec<String> {
    let start = format!("| {cell} | {label} |");
    let line = report.lines().find(|line| line.starts_with(&start));
    let line = line.unwrap_or_else(|| panic!("no row {start} in\n{report}"));
    let columns = line[start.len()..].trim_end_matches('|');
    columns.split('|').map(|c| c.trim().to_owned()).collect()
}

const P50: &str = "p50 latency (ms)";

#[test]
fn a_cell_shows_the_median_and_the_range_of_the_measured_runs() {
    let results = [
        step("step-paced", Naive, 0, 999.0),
        step("step-paced", Naive, 1, 3.0),
        step("step-paced", Naive, 2, 1.0),
        step("step-paced", Naive, 3, 2.0),
    ];
    let report = render(&results, &clean());
    let columns = row(&report, "step-paced", P50);
    assert_eq!(columns[2], "2 [1-3] (n=3)", "the warm-up is left out");
    assert_eq!(columns[0], "no result (not measured)");
    assert_eq!(
        row(&report, "step-peak", "throughput (commands/s)")[2],
        columns[0]
    );
}

#[test]
fn a_cell_with_too_few_runs_is_flagged_and_warm_ups_alone_are_no_result() {
    let results = [
        step("step-paced", Naive, 1, 3.0),
        step("step-paced", Floor, 0, 3.0),
    ];
    let columns = row(&render(&results, &clean()), "step-paced", P50);
    assert_eq!(columns[2], "3 [3-3] (n=1 of 3 runs: incomplete)");
    assert_eq!(columns[3], "no result (not measured)");
}

#[test]
fn late_sends_mark_the_paced_cell() {
    let mut late = step("step-paced", Naive, 2, 1.0);
    late.metrics.insert("late_sends".into(), 4.0);
    let results = [step("step-paced", Naive, 1, 1.0), late];
    let report = render(&results, &clean());
    assert!(
        row(&report, "step-paced", P50)[2].ends_with("**late sends**"),
        "{report}"
    );
    assert!(!row(&report, "step-paced", P50)[3].contains("late"));
}

#[test]
fn peak_cells_compare_throughput_only() {
    let results = [step("step-peak", Naive, 1, 1.0)];
    let report = render(&results, &clean());
    assert!(
        !report.contains(&format!("| step-peak | {P50}")),
        "{report}"
    );
    assert!(report.contains("| step-peak | throughput (commands/s) |"));
    assert!(report.contains("only throughput is comparable"), "{report}");
}

#[test]
fn an_absent_metric_is_not_measured_with_the_reason() {
    let mut run = result(
        "agents",
        "agents-10000",
        TrusoKafka,
        1,
        &[("commands_per_s", 5.0)],
    );
    run.notes = vec!["server_bytes not measured: docker\nsaid no".into()];
    let report = render(&[run], &clean());
    let columns = row(&report, "agents-10000", "server data (MiB)");
    assert!(columns[0].starts_with("not measured ["), "{report}");
    assert!(
        report.contains("server_bytes not measured: docker said no"),
        "{report}"
    );
    assert_eq!(columns[3], "not applicable");
}

fn crash(variant: Variant, kills: f64) -> RunResult {
    let mut metrics = vec![
        ("commands", 100.0),
        ("lost", 0.0),
        ("applied_twice", 0.0),
        ("side_effects_repeated", 0.0),
        ("llm_calls_repeated", 7.0),
        ("tool_requests_repeated", 2.0),
        ("kills", kills),
    ];
    if variant == TrusoKafka {
        metrics.extend([("state_regressions", 0.0), ("value_gaps", 0.0)]);
    }
    let mut run = result("recovery", "crash-flow", variant, 1, &metrics);
    run.notes = vec![
        "commands in flight at each kill (sent, not completed): 9, 8".into(),
        "ms from then until the backlog was worked off (all that was sent completed within \
         2 s): 10, 20; only 2 s after that the load counts as settled"
            .into(),
    ];
    run
}

#[test]
fn the_crash_table_marks_a_run_that_stopped_early_and_what_does_not_apply() {
    let mut short = crash(Naive, 2.0);
    short
        .notes
        .push("stopped after 2 of 20 kills: the backlog stayed".into());
    let report = render(&[crash(TrusoKafka, 20.0), short], &clean());
    let kills = row(&report, "crash-flow", "kills");
    assert_eq!(kills[0], "20");
    assert_eq!(kills[2], "2 of 20 planned: **stopped early**");
    let lost = row(&report, "crash-flow", "lost");
    assert_eq!(lost[0], "0");
    assert_eq!(lost[2], "0 (**stopped early**)");
    assert_eq!(lost[3], "no result (not measured)");
    assert_eq!(
        row(&report, "crash-flow", "state_regressions")[2],
        "not applicable"
    );
    assert_eq!(
        row(&report, "crash-flow", "value_gaps")[2],
        "not applicable"
    );
    assert!(report.contains("stopped after 2 of 20 kills"), "{report}");
    // The repeated calls stand next to what was in flight.
    let at = |label: &str| {
        let start = format!("| crash-flow | {label} |");
        report.lines().position(|line| line.starts_with(&start))
    };
    let llm = at("llm_calls_repeated").map(|n| n + 1);
    assert_eq!(llm, at("commands in flight at each kill"), "{report}");
    assert_eq!(
        row(&report, "crash-flow", "commands in flight at each kill")[0],
        "9, 8"
    );
}

#[test]
fn damage_to_truso_is_called_a_defect_and_is_not_published() -> anyhow::Result<()> {
    let mut run = crash(TrusoKafka, 20.0);
    run.metrics.insert("lost".into(), 1.0);
    let report = render(std::slice::from_ref(&run), &clean());
    assert!(report.contains("**DEFECT"), "{report}");
    let tmp = tempfile::tempdir()?;
    let target = tmp.path().join("report.md");
    assert!(publish(&[run], &clean(), &target).is_err());
    assert!(!target.exists());
    Ok(())
}

#[test]
fn nothing_that_names_a_home_directory_or_a_server_is_in_the_report() {
    let mut run = step("step-paced", Naive, 1, 1.0);
    run.command_line = [
        "/Users/someone/truso/target/release/truso-bench",
        "--kafka-bootstrap",
        "host.example:9092",
        "--postgres-url=postgres://u:hunter2@db.example/x",
        "--out",
        "/home/someone/My Results",
        "all",
    ]
    .map(str::to_owned)
    .into();
    run.notes = vec!["cannot open /Users/someone/x: unix:///Users/someone/d.sock".into()];
    let report = render(&[run], &clean());
    for secret in [
        "someone",
        "host.example",
        "hunter2",
        "db.example",
        "My Results",
    ] {
        assert!(!report.contains(secret), "{secret} in\n{report}");
    }
    assert!(report.contains("cannot open <path>"), "{report}");
    assert!(
        report.contains("truso-bench --kafka-bootstrap <redacted>"),
        "{report}"
    );
}

#[test]
fn quick_results_have_a_banner_tables_of_their_own_and_are_not_published() -> anyhow::Result<()> {
    let full = step("step-paced", Naive, 1, 1.0);
    let mut quick = step("step-paced", Naive, 1, 500.0);
    quick.quick = true;
    let banner = "QUICK RUN: not a published result";
    assert!(!render(std::slice::from_ref(&full), &clean()).contains(banner));
    let report = render(&[full.clone(), quick.clone()], &clean());
    assert!(report.contains(banner), "{report}");
    let tables: Vec<_> = report
        .lines()
        .filter(|line| line.starts_with(&format!("| step-paced | {P50} |")))
        .collect();
    assert_eq!(tables.len(), 2, "{report}");
    assert!(tables[0].contains("1 [1-1] (n=1 of 3 runs") && !tables[0].contains("500"));
    assert!(tables[1].contains("500 [500-500] (n=1)"), "{report}");

    let tmp = tempfile::tempdir()?;
    let target = tmp.path().join("published.md");
    let refused = |results: &[RunResult], machine: &Machine| {
        let error = publish(results, machine, &target).err();
        error.map(|e| e.to_string()).unwrap_or_default()
    };
    assert!(refused(&[full.clone(), quick], &clean()).contains("quick"));
    let dirty = Machine {
        dirty: true,
        ..clean()
    };
    assert!(refused(std::slice::from_ref(&full), &dirty).contains("tracked files"));
    let debug = Machine {
        build: "debug".into(),
        ..clean()
    };
    assert!(refused(std::slice::from_ref(&full), &debug).contains("release"));
    assert!(refused(&[], &clean()).contains("no results"));
    assert!(!target.exists());
    publish(std::slice::from_ref(&full), &clean(), &target)?;
    assert_eq!(std::fs::read_to_string(&target)?, render(&[full], &clean()));
    Ok(())
}

#[tokio::test]
async fn servers_that_cannot_be_reached_are_not_read() {
    let servers = servers::from_args(
        Some("127.0.0.1:1".into()),
        Some("postgres://u:p@127.0.0.1:1/x".into()),
    );
    let machine = machine::collect(&servers).await;
    assert_eq!(machine.kafka_image, NOT_READ);
    assert_eq!(machine.postgres_version, NOT_READ);
    let settings = |s: &BTreeMap<String, String>| s.values().all(|v| v == NOT_READ);
    assert!(settings(&machine.kafka_settings) && machine.kafka_settings.len() == 4);
    assert!(settings(&machine.postgres_settings) && machine.postgres_settings.len() == 5);
}
