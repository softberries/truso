//! The report, rendered from result sets built by hand.

use std::collections::BTreeMap;
use std::path::Path;

use truso_bench::machine::{self, Machine, NOT_READ, ScenarioLoad};
use truso_bench::report;
use truso_bench::result::{RunResult, SCHEMA, Variant};
use truso_bench::servers;

use Variant::{Floor, Naive, TrusoKafka, TrusoPostgres};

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
        probe: false,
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

/// The report without failed runs.
fn render(results: &[RunResult], machine: &Machine) -> String {
    report::render(results, machine, &[])
}

/// Publishes results of which none has to be missing, or as they are.
fn publish(
    results: &[RunResult],
    machine: &Machine,
    target: &Path,
    allow_incomplete: bool,
) -> anyhow::Result<()> {
    report::publish(results, machine, &[], target, allow_incomplete)
}

/// Every run of a full plan.
fn complete() -> Vec<RunResult> {
    let cells = [
        ("step", "step-paced", 3),
        ("step", "step-peak", 5),
        ("step", "ask100-paced", 3),
        ("step", "ask100-peak", 5),
        ("step", "ask0-paced", 3),
        ("step", "ask0-peak", 5),
        ("agents", "agents-10000", 5),
        ("agents", "agents-100000", 5),
        ("agents", "agents-1000000", 3),
    ];
    let mut results = Vec::new();
    for variant in [TrusoKafka, TrusoPostgres, Naive, Floor] {
        for (scenario, cell, runs) in cells {
            results.extend((1..=runs).map(|run| result(scenario, cell, variant, run, &[])));
        }
        for (records, runs) in [(10_000, 5), (100_000, 5), (1_000_000, 3)] {
            let ways: &[&str] = match variant {
                TrusoKafka | TrusoPostgres => &["-same-dir", "-empty-dir"],
                Naive | Floor => &[""],
            };
            for way in ways {
                let cell = format!("recover-{records}{way}");
                results.extend((1..=runs).map(|n| result("recovery", &cell, variant, n, &[])));
            }
        }
        results.push(crash(variant, 20.0));
    }
    results
}

fn clean() -> Machine {
    Machine {
        commit: "0123abcd".into(),
        dirty: false,
        built_commit: "0123abcd".into(),
        built_dirty: false,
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
    let mut healed = crash(TrusoPostgres, 20.0);
    let metric = "acked_completed_only_after_resend";
    healed.metrics.insert(metric.into(), 1.0);
    let report = render(std::slice::from_ref(&healed), &clean());
    assert!(report.contains("**DEFECT"), "{report}");
    assert_eq!(row(&report, "crash-flow", metric)[1], "1");
    for run in [run, healed] {
        let error = publish(&[run], &clean(), &target, true).unwrap_err();
        assert!(error.to_string().contains("Truso"), "{error}");
    }
    assert!(!target.exists());
    Ok(())
}

#[test]
fn an_incomplete_result_set_is_published_only_if_told_and_with_a_banner() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let target = tmp.path().join("published.md");
    let banner = "**INCOMPLETE:";
    let mut results = complete();
    assert!(!render(&results, &clean()).contains(banner));
    publish(&results, &clean(), &target, false)?;
    std::fs::remove_file(&target)?;

    let stopped = |r: &RunResult| r.cell == "crash-flow" && r.variant == Naive;
    let missing = |r: &RunResult| {
        (r.cell == "step-peak" && r.variant == Floor && r.run == 5)
            || (r.cell == "agents-1000000" && r.variant == TrusoKafka)
    };
    results.retain(|r| !missing(r));
    for r in results.iter_mut().filter(|r| stopped(r)) {
        r.metrics.insert("kills".into(), 4.0);
        r.metrics.insert("stopped_early".into(), 1.0);
    }
    let error = publish(&results, &clean(), &target, false).unwrap_err();
    let parts = [
        "step-peak: floor 4 of 5 runs",
        "agents-1000000: truso-kafka 0 of 3 runs",
        "crash-flow: naive stopped early",
    ];
    for part in parts {
        assert!(error.to_string().contains(part), "{error}");
    }
    assert!(!target.exists());
    publish(&results, &clean(), &target, true)?;
    let report = std::fs::read_to_string(&target)?;
    let top = report.split("\n## ").next().unwrap_or_default();
    assert!(top.contains(banner), "{top}");
    for part in parts {
        assert!(top.contains(&format!("- {part}\n")), "{top}");
    }
    Ok(())
}

#[test]
fn failed_runs_and_the_load_of_the_machine_are_listed() {
    let results = [step("step-paced", Naive, 1, 1.0)];
    assert!(render(&results, &clean()).contains("None was recorded in `failures.log`"));
    let failures = ["T1 step step-paced floor run 2: gone".to_owned()];
    let machine = Machine {
        load: vec![ScenarioLoad {
            scenario: "step".into(),
            start: Some(1.25),
            end: None,
        }],
        ..clean()
    };
    let report = report::render(&results, &machine, &failures);
    assert!(report.contains("## Runs that failed\n"), "{report}");
    assert!(report.contains("- T1 step step-paced floor run 2: gone\n"));
    assert!(report.contains("| step | 1.25 | not read |"), "{report}");
}

/// What the spec asks the report to say, with the values of the code.
#[test]
fn how_to_read_names_the_settings_and_the_differences_from_m2() {
    let results = [step("step-paced", Naive, 1, 1.0)];
    let report = render(&results, &clean());
    for text in [
        "8 partitions and the `redb` state store in a state directory",
        "at most 64 commands or 5 ms a batch, a snapshot of an agent every 100 of its records",
        "a pool of 16 connections, as many as Truso's own PostgreSQL pool has by default",
        "20000 plain steps over 1000 agents, unpaced, 8 partitions, at most 1000 sends",
        "`memory` store instead of `redb`",
        "end to end through an asynchronous pipeline",
        "A baseline latency ends at the HTTP response",
    ] {
        assert!(report.contains(text), "{text} not in\n{report}");
    }
    // Figures that are not from these results.
    for typed in ["28 %", "32 000", "16 700"] {
        assert!(!report.contains(typed), "{typed}");
    }
}

#[test]
fn a_paced_cell_shows_no_throughput() {
    let report = render(&[step("step-paced", Naive, 1, 1.0)], &clean());
    assert!(!report.contains("| step-paced | throughput"), "{report}");
}

#[test]
fn agents_at_the_snapshot_threshold_are_told_from_the_results() {
    let cell = "recover-10000-empty-dir";
    let of = |cell, n| result("recovery", cell, TrusoKafka, 1, &[("from_snapshots", n)]);
    let report = render(&[of(cell, 34.0)], &clean());
    let text = "At 10000 records an agent has 99 or 102 of them";
    assert!(report.contains(text), "{report}");
    assert!(report.contains("truso-kafka recover-10000-empty-dir 34"));
    let larger = render(&[of("recover-100000-empty-dir", 100.0)], &clean());
    assert!(!larger.contains("just below or just above"));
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
        let error = publish(results, machine, &target, true).err();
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
    let other = Machine {
        built_commit: "4567def".into(),
        ..clean()
    };
    assert!(refused(std::slice::from_ref(&full), &other).contains("another commit"));
    let built_dirty = Machine {
        built_dirty: true,
        ..clean()
    };
    assert!(refused(std::slice::from_ref(&full), &built_dirty).contains("was built"));
    assert!(!target.exists());
    publish(std::slice::from_ref(&full), &clean(), &target, true)?;
    assert_eq!(std::fs::read_to_string(&target)?, render(&[full], &clean()));
    Ok(())
}

const PROBE_BANNER: &str = "PROBE RUN: kills without the wait between them, not a published result";

/// The crash result of a `--no-settle` run.
fn probe(variant: Variant) -> RunResult {
    RunResult {
        probe: true,
        ..crash(variant, 20.0)
    }
}

#[test]
fn a_probe_result_is_bannered() {
    let mut normal = crash(TrusoPostgres, 20.0);
    normal.metrics.insert("commands".into(), 111.0);
    let mut probe = probe(TrusoPostgres);
    probe.metrics.insert("commands".into(), 222.0);
    let waits = "Every kill waits until the backlog";
    let does_not = "No kill waited for the backlog";

    let report = render(std::slice::from_ref(&normal), &clean());
    assert!(!report.contains(PROBE_BANNER), "{report}");
    assert!(report.contains(waits) && !report.contains(does_not));

    let report = render(std::slice::from_ref(&probe), &clean());
    assert!(report.contains(PROBE_BANNER), "{report}");
    assert!(!report.contains(waits) && report.contains(does_not));
    // It is no part of the plan, so nothing of the plan is missing from it.
    assert!(!report.contains("INCOMPLETE"), "{report}");
    assert!(!report.contains("QUICK RUN"), "{report}");

    // Beside a normal result it has a table of its own.
    let report = render(&[normal, probe.clone()], &clean());
    assert!(report.contains(PROBE_BANNER), "{report}");
    let commands: Vec<_> = report
        .lines()
        .filter(|line| line.starts_with("| crash-flow | commands |"))
        .collect();
    assert_eq!(commands.len(), 2, "{report}");
    assert!(commands[0].contains("111") && !commands[0].contains("222"));
    assert!(commands[1].contains("222") && !commands[1].contains("111"));

    probe.quick = true;
    let report = render(&[probe], &clean());
    assert!(report.contains(PROBE_BANNER) && report.contains("QUICK RUN"));
}

#[test]
fn a_normal_report_says_of_which_build_the_overload_was_and_which_limit_it_ran_with() {
    let limit = "at most 256 effects at once on the node (the runtime's default)";
    let mut with_limit = crash(TrusoPostgres, 20.0);
    with_limit.notes.push(limit.into());
    let report = render(&[crash(Naive, 20.0), with_limit], &clean());
    let line = report
        .lines()
        .find(|line| line.starts_with("Every kill waits until the backlog"))
        .unwrap();
    assert!(
        line.contains("a development probe of a build without a limit on concurrent effects"),
        "{line}"
    );
    assert!(line.contains(&format!("in these runs: {limit}")), "{line}");
    assert!(
        line.contains("is not measured by this benchmark's normal run"),
        "{line}"
    );
    // A result that names no limit: nothing is made up.
    let report = render(&[crash(TrusoPostgres, 20.0)], &clean());
    assert!(report.contains("in these runs: not recorded"), "{report}");
}

#[test]
fn a_probe_that_broke_off_does_not_show_a_lost_that_was_not_counted() {
    let mut broken_off = probe(TrusoKafka);
    broken_off.metrics.insert("stopped_early".into(), 1.0);
    broken_off.metrics.remove("lost");
    broken_off.metrics.remove("side_effects_repeated");
    let report = render(&[broken_off], &clean());
    assert_eq!(row(&report, "crash-flow", "lost")[0], "not measured");
    let kills = "20 of 20 planned: **stopped early**";
    assert_eq!(row(&report, "crash-flow", "kills")[0], kills);
    assert!(report.contains("had fewer kills than planned or broke off after the last"));
    assert!(!report.contains("repeated 0 side effects"), "{report}");
}

#[test]
fn publish_refuses_a_probe_result() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let target = tmp.path().join("published.md");
    // A plan that is complete but for the crash run the probe is there for,
    // and one that is complete without the probe.
    let mut replaced = complete();
    replaced.retain(|r| !(r.cell == "crash-flow" && r.variant == TrusoKafka));
    replaced.push(probe(TrusoKafka));
    let mut added = complete();
    added.push(probe(TrusoKafka));
    for results in [replaced.clone(), added] {
        for allow_incomplete in [false, true] {
            let error = publish(&results, &clean(), &target, allow_incomplete).err();
            let error = error.map(|e| e.to_string()).unwrap_or_default();
            assert!(error.contains("--no-settle"), "{error}");
        }
    }
    assert!(!target.exists());
    // The probe does not stand for the crash run that is missing.
    assert!(says(&replaced, "crash-flow: truso-kafka 0 of 1 runs"));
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

const ALL: [Variant; 4] = [TrusoKafka, TrusoPostgres, Naive, Floor];

/// `runs` measured runs of each variant in a cell, `values` in the order of
/// [`ALL`].
fn cell_of(
    scenario: &str,
    cell: &str,
    runs: u32,
    metric: &str,
    values: [f64; 4],
) -> Vec<RunResult> {
    ALL.iter()
        .zip(values)
        .flat_map(|(&variant, value)| {
            (1..=runs).map(move |run| result(scenario, cell, variant, run, &[(metric, value)]))
        })
        .collect()
}

fn says(results: &[RunResult], text: &str) -> bool {
    render(results, &clean()).contains(text)
}

/// Checks that the sentence starting `head` is there with all planned runs,
/// and gone with one of them missing.
fn assert_sentence(mut results: Vec<RunResult>, head: &str, sentence: &str) {
    let report = render(&results, &clean());
    assert!(report.contains(sentence), "{sentence}\nnot in\n{report}");
    results.pop();
    assert!(!says(&results, head), "{head} with a run missing");
}

#[test]
fn the_lowest_latency_and_highest_throughput_are_named_whoever_has_them() {
    let p50 = |values| cell_of("step", "step-paced", 3, "p50_ms", values);
    assert_sentence(
        p50([40.0, 20.0, 2.0, 1.0]),
        "step-paced, lowest p50",
        "- step-paced, lowest p50 latency: floor (1 ms). Multiples of it: truso-kafka 40, \
         truso-postgres 20.\n",
    );
    assert_sentence(
        p50([1.0, 2.0, 4.0, 8.0]),
        "step-paced, lowest p50",
        "- step-paced, lowest p50 latency: truso-kafka (1 ms). Multiples of it: \
         truso-postgres 2.00.\n",
    );
    let p99 = cell_of("step", "step-paced", 3, "p99_ms", [3.0, 6.0, 1.5, 3.0]);
    assert_sentence(
        p99,
        "step-paced, lowest p99",
        "- step-paced, lowest p99 latency: naive (1.50 ms). Multiples of it: truso-kafka 2.00, \
         truso-postgres 4.00.\n",
    );
    let peak = |values| cell_of("step", "step-peak", 5, "commands_per_s", values);
    assert_sentence(
        peak([3000.0, 1500.0, 5000.0, 6000.0]),
        "step-peak, highest",
        "- step-peak, highest throughput: floor (6000 commands/s), 2.00 times truso-kafka's, \
         4.00 times truso-postgres's.\n",
    );
    assert_sentence(
        peak([8000.0, 2000.0, 5000.0, 6000.0]),
        "step-peak, highest",
        "- step-peak, highest throughput: truso-kafka (8000 commands/s), 4.00 times \
         truso-postgres's.\n",
    );
}

#[test]
fn memory_and_passes_of_scenario_2_are_compared_unless_agents_were_evicted() {
    let agents = |metric, values| cell_of("agents", "agents-10000", 5, metric, values);
    let mib = f64::from(1 << 20);
    assert_sentence(
        agents(
            "peak_rss_bytes",
            [40.0 * mib, 30.0 * mib, 60.0 * mib, 20.0 * mib],
        ),
        "agents-10000, smallest",
        "- agents-10000, smallest peak resident memory: floor (20 MiB). Multiples of it: \
         truso-kafka 2.00, truso-postgres 1.50.\n",
    );
    assert_sentence(
        agents(
            "peak_rss_bytes",
            [10.0 * mib, 30.0 * mib, 60.0 * mib, 20.0 * mib],
        ),
        "agents-10000, smallest",
        "- agents-10000, smallest peak resident memory: truso-kafka (10 MiB). Multiples of \
         it: truso-postgres 3.00.\n",
    );
    assert_sentence(
        agents("create_commands_per_s", [100.0, 200.0, 400.0, 300.0]),
        "agents-10000, fastest pass 1",
        "- agents-10000, fastest pass 1: naive (400 commands/s), 4.00 times truso-kafka's, \
         2.00 times truso-postgres's.\n",
    );
    assert_sentence(
        agents("commands_per_s", [100.0, 200.0, 150.0, 100.0]),
        "agents-10000, fastest pass 2",
        "- agents-10000, fastest pass 2: truso-postgres (200 commands/s), 2.00 times \
         truso-kafka's.\n",
    );

    let mut slow = agents("peak_rss_bytes", [mib; 4]);
    let mark = "idle agents were evicted**";
    assert!(!says(&slow, mark));
    for run in &mut slow {
        // 10 000 agents at 10 a second: longer than the 5 minutes.
        run.metrics.insert("agents".into(), 10_000.0);
        run.metrics.insert("commands_per_s".into(), 10.0);
    }
    assert!(says(&slow, mark));
    for sentence in ["smallest", "fastest pass 1", "fastest pass 2"] {
        assert!(!says(&slow, &format!("agents-10000, {sentence}")));
    }
    assert!(says(
        &slow,
        "Not ranked by memory or by either pass: agents-10000."
    ));
    let report = render(&slow, &clean());
    let marked = |line: &&str| line.starts_with("| agents-10000 |") && line.contains(mark);
    // The memory and the pass that was slow; Truso's columns only.
    let rows: Vec<_> = report.lines().filter(marked).collect();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows.iter().all(|row| row.matches(mark).count() == 2));
}

/// The time cells of a full run with 10 000 records; `ms` of naive, floor and
/// the four Truso ways, each with `wait` of it waiting.
fn times(ms: [f64; 6], wait: [f64; 4]) -> Vec<RunResult> {
    let ways = [
        (Naive, "recover-10000"),
        (Floor, "recover-10000"),
        (TrusoKafka, "recover-10000-same-dir"),
        (TrusoKafka, "recover-10000-empty-dir"),
        (TrusoPostgres, "recover-10000-same-dir"),
        (TrusoPostgres, "recover-10000-empty-dir"),
    ];
    let mut results = Vec::new();
    for (n, ((variant, cell), ms)) in ways.into_iter().zip(ms).enumerate() {
        for run in 1..=5 {
            let mut metrics = vec![("kill_to_first_output_ms", ms)];
            if n >= 2 {
                metrics.push(("wait_for_ownership_ms", wait[n - 2]));
            }
            results.push(result("recovery", cell, variant, run, &metrics));
        }
    }
    results
}

#[test]
fn the_shortest_recovery_is_named_and_the_wait_is_most_only_if_it_is() {
    let waiting = times(
        [80.0, 40.0, 1000.0, 2000.0, 400.0, 800.0],
        [900.0, 1800.0, 300.0, 600.0],
    );
    assert_sentence(
        waiting.clone(),
        "10000 records, shortest",
        "- 10000 records, shortest kill to first output: floor (40 ms). Multiples of it: \
         truso-kafka (same state directory) 25, truso-kafka (empty state directory) 50, \
         truso-postgres (same state directory) 10, truso-postgres (empty state directory) \
         20. The floor recovers nothing (it starts empty); shortest among the variants that \
         keep state: naive (80 ms).\n",
    );
    let truso_first = times([80.0, 40.0, 10.0, 20.0, 30.0, 50.0], [1.0; 4]);
    assert!(says(
        &truso_first,
        "shortest kill to first output: truso-kafka (same state directory) (10 ms). "
    ));

    let most = "Most of Truso's time from the kill to the first output is the wait for ownership";
    let across = "Across the 4 Truso cells measured, the wait for ownership was";
    assert!(says(&waiting, most));
    assert!(says(&waiting, "across the 4 Truso cells measured"));
    assert!(says(&waiting, "was 75 % to 90 % of that time"));
    // One cell below a half: no "most".
    let mixed = times(
        [80.0, 40.0, 1000.0, 2000.0, 400.0, 800.0],
        [900.0, 1800.0, 100.0, 600.0],
    );
    assert!(!says(&mixed, "Most of Truso's time") && says(&mixed, across));
    assert!(!says(
        &times([1.0; 6], [0.0; 4])[..10],
        "Truso cells measured"
    ));

    let quick_note = "These quick runs set Truso's liveness timeout to 6 s";
    assert!(!says(&waiting, quick_note));
    let mut quick = waiting;
    quick.iter_mut().for_each(|r| r.quick = true);
    assert!(says(&quick, quick_note));
}

/// Crash results of both Truso variants with `requests` tool requests
/// repeated.
fn crashes(requests: [f64; 2]) -> Vec<RunResult> {
    [TrusoKafka, TrusoPostgres]
        .into_iter()
        .zip(requests)
        .map(|(variant, n)| {
            let mut run = crash(variant, 20.0);
            run.metrics.insert("tool_requests_repeated".into(), n);
            run
        })
        .collect()
}

#[test]
fn what_is_said_of_repeated_side_effects_follows_the_counts() {
    let key = "A tool that ignores the key is not protected";
    let both = render(&crashes([3.0, 2.0]), &clean());
    assert!(both.contains(
        "truso-kafka and truso-postgres repeated 0 side effects although tool requests \
         were sent again after a kill (tool_requests_repeated: 3 on truso-kafka, 2 on \
         truso-postgres)"
    ));
    assert!(
        both.contains(key) && !both.contains("does not show what"),
        "{both}"
    );
    assert!(!both.contains("stopped early: its counts"));

    let one = render(&crashes([3.0, 0.0]), &clean());
    assert!(
        one.contains("truso-kafka repeated 0 side effects although"),
        "{one}"
    );
    assert!(one.contains("truso-postgres repeated 0 side effects and no tool request"));

    let none = render(&crashes([0.0, 0.0]), &clean());
    assert!(
        !none.contains(key) && !none.contains("requests were sent again"),
        "{none}"
    );
    assert!(none.contains("does not show what the `Idempotency-Key` protects"));

    let mut early = crashes([3.0, 2.0]);
    early[1].metrics.insert("kills".into(), 4.0);
    assert!(says(
        &early,
        "truso-postgres stopped early: its counts cover 4 of 20 kills."
    ));

    let mut damaged = crashes([3.0, 2.0]);
    assert!(!says(&damaged, "**DEFECT"));
    damaged[0]
        .metrics
        .insert("side_effects_repeated".into(), 1.0);
    assert!(says(&damaged, "**DEFECT"));
    assert!(!says(&damaged, "repeated 0 side effects"));
}

#[test]
fn no_cause_is_given_for_repeated_llm_calls() {
    let mut naive = crash(Naive, 20.0);
    naive.metrics.insert("llm_calls_repeated".into(), 1.0);
    naive.notes[0] = "commands in flight at each kill (sent, not completed): 1, 1".into();
    let report = render(&[crash(TrusoKafka, 20.0), naive], &clean());
    assert!(!report.contains("because more flows"), "{report}");
    assert!(!report.contains("as many LLM calls"), "{report}");
    let queued = "For Truso the in-flight counts include commands still queued in storage, so \
                  they are not comparable with the baselines'.";
    assert!(report.contains(queued), "{report}");
    assert!(!says(&[crash(Naive, 20.0)], queued));
}

#[test]
fn the_shortest_among_those_that_keep_state_is_added_only_when_the_floor_wins() {
    let floor = "The floor recovers nothing (it starts empty)";
    let truso_wins = times([80.0, 40.0, 10.0, 20.0, 30.0, 50.0], [1.0; 4]);
    assert!(!says(&truso_wins, floor));
    let floor_wins = times([80.0, 5.0, 10.0, 20.0, 30.0, 50.0], [1.0; 4]);
    assert!(says(
        &floor_wins,
        "The floor recovers nothing (it starts empty); shortest among the variants that keep \
         state: truso-kafka (same state directory) (10 ms).\n"
    ));
}

#[test]
fn a_paced_comparison_says_which_variants_had_late_sends() {
    let mut runs = cell_of("step", "step-paced", 3, "p50_ms", [4.0, 3.0, 2.0, 1.0]);
    let suffix = "Late sends here:";
    assert!(says(&runs, "step-paced, lowest p50") && !says(&runs, suffix));
    for run in &mut runs {
        let late = matches!(run.variant, TrusoKafka | Naive) && run.run == 2;
        let count = if late { 3.0 } else { 0.0 };
        run.metrics.insert("late_sends".into(), count);
    }
    assert!(says(
        &runs,
        "truso-postgres 3.00. Late sends here: truso-kafka, naive.\n"
    ));
}

#[test]
fn a_keyed_baseline_is_said_to_match_only_if_truso_repeated_no_side_effect() {
    let keyed = "would match Truso on side effects";
    assert!(says(&crashes([3.0, 2.0]), keyed));
    let mut damaged = crashes([3.0, 2.0]);
    damaged[1]
        .metrics
        .insert("side_effects_repeated".into(), 1.0);
    assert!(!says(&damaged, keyed));
    assert!(!says(&[crash(Naive, 20.0)], keyed));
}

#[test]
fn the_durability_statements_say_only_what_was_read() {
    let run = [step("step-paced", Naive, 1, 1.0)];
    let settings = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect()
    };
    let read = Machine {
        kafka_image: "apache/kafka:4.4.0".into(),
        kafka_settings: settings(&[
            ("log.flush.interval.messages", "9223372036854775807"),
            ("log.flush.interval.ms", "null"),
        ]),
        postgres_settings: settings(&[("fsync", "on"), ("synchronous_commit", "on")]),
        ..clean()
    };
    let unequal = "not equally durable";
    let report = render(&run, &read);
    assert!(report.contains("does not fsync per write") && report.contains(unequal));
    assert!(report.contains("`group.initial.rebalance.delay.ms` 0 (default 3000)"));

    let unread = render(&run, &clean());
    assert!(unread.contains("flush settings were not read"), "{unread}");
    assert!(unread.contains("were not both read") && unread.contains("could not be inspected"));
    assert!(!unread.contains("does not fsync per write") && !unread.contains(unequal));
    assert!(!unread.contains("rebalance.delay.ms` 0"));

    let off = Machine {
        postgres_settings: settings(&[("fsync", "off"), ("synchronous_commit", "on")]),
        ..read.clone()
    };
    let report = render(&run, &off);
    assert!(report.contains("ran with `fsync` off") && !report.contains(unequal));

    let each = Machine {
        kafka_settings: settings(&[("log.flush.interval.messages", "1")]),
        ..read
    };
    let report = render(&run, &each);
    assert!(report.contains("flushes after every message") && !report.contains(unequal));
}

#[test]
fn the_load_is_stated_from_the_results() {
    let load = [
        ("priming_commands", 200.0),
        ("sent", 1000.0),
        ("rate", 200.0),
        ("llm_delay_ms", 100.0),
        ("elapsed_s", 5.0),
    ];
    let paced = result("step", "ask100-paced", Naive, 1, &load);
    let peak = result(
        "step",
        "step-peak",
        Naive,
        1,
        &[("rate", 0.0), ("sent", 2000.0)],
    );
    let mut flows = crash(Naive, 3.0);
    flows.quick = false;
    for (name, value) in [
        ("rate", 50.0),
        ("priming_commands", 123.0),
        ("llm_delay_ms", 100.0),
    ] {
        flows.metrics.insert(name.into(), value);
    }
    let report = render(&[paced, peak, flows], &clean());
    for line in [
        "| ask100-paced | 200 | 1000 | 200 | 100 |",
        "| step-peak | not recorded | 2000 | unpaced | not recorded |",
        "Load: flows offered at 50 a second over 123 agents",
        "answering after 100 ms; 20 kills planned",
        "priming load first (123 to 200 commands in these results)",
    ] {
        assert!(report.contains(line), "{line}\nnot in\n{report}");
    }
    assert_eq!(
        row(&report, "ask100-paced", "load duration (s)")[2],
        "5 [5-5] (n=1 of 3 runs: incomplete)"
    );

    let one = result(
        "step",
        "step-paced",
        Naive,
        1,
        &[("priming_commands", 200.0)],
    );
    let report = render(&[one], &clean());
    assert!(report.contains("priming load first (200 commands in these results)"));

    // The load before the measured pass of scenario 2 is measured itself.
    let agents = result(
        "agents",
        "agents-10000",
        Naive,
        1,
        &[("priming_commands", 7.0)],
    );
    let report = render(&[agents], &clean());
    assert!(
        report.contains("size not recorded in these results"),
        "{report}"
    );
    assert!(report.contains("Scenario 2 has no such load"));
}

#[test]
fn notes_keep_their_cells_and_unknown_scenarios_are_named() {
    let noted = |cell| {
        let mut run = step(cell, Naive, 1, 1.0);
        run.notes = vec!["3 sends failed".into()];
        run
    };
    let other = result("other", "x", Naive, 1, &[]);
    let results = [noted("step-paced"), noted("ask0-paced")];
    assert!(says(
        &results,
        "- naive (ask0-paced, step-paced): 3 sends failed"
    ));
    let not_shown = "Results of these scenarios are not shown";
    assert!(!says(&results, not_shown));
    assert!(says(&[other], &format!("{not_shown}: other.")));
}
