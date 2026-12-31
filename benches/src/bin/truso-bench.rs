//! `truso-bench`: the benchmark harness.
//!
//! `truso-bench up` starts the Kafka broker and PostgreSQL server of
//! `benches/compose.yml`, `truso-bench down` removes them with their data.
//! `truso-bench step` measures the overhead per step against them,
//! `truso-bench agents` the agents per node, `truso-bench recovery` the time
//! to recover and what a crash costs; `truso-bench all` runs the three into
//! one directory and writes its report, which `truso-bench report` does from
//! any such directory. `recovery` and `all` exit with code 3 if Truso lost or
//! repeated something.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{Context, ensure};
use clap::{Parser, Subcommand};
use time::OffsetDateTime;
use truso_bench::machine::{self, Machine};
use truso_bench::report;
use truso_bench::result::{self, MACHINE_FILE, Variant};
use truso_bench::scenario::recovery::DefectFound;
use truso_bench::scenario::{self, Ctx};
use truso_bench::servers::{self, Servers};

/// Runs the Truso benchmarks.
#[derive(Parser)]
#[command(name = "truso-bench")]
struct Cli {
    /// Kafka bootstrap servers [default: the compose broker].
    #[arg(long, global = true)]
    kafka_bootstrap: Option<String>,
    /// PostgreSQL URL [default: the compose server]. The variable keeps its
    /// password out of the process list.
    #[arg(
        long,
        global = true,
        env = "BENCH_POSTGRES_URL",
        hide_env_values = true
    )]
    postgres_url: Option<String>,
    /// Directory for result files [default: benches/results/scratch/<UTC time>].
    #[arg(long, global = true)]
    out: Option<PathBuf>,
    /// Small sizes, to try the harness out; results are marked as quick.
    #[arg(long, global = true)]
    quick: bool,
    /// Most effects (LLM and tool calls) a Truso node runs at once; 0 is no
    /// limit [default: the runtime's]. The results name the limit.
    #[arg(long, global = true, value_name = "N")]
    max_concurrent_effects: Option<usize>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the servers and wait until they are healthy.
    Up,
    /// Remove the servers and their data.
    Down,
    /// The three scenarios into one directory, and its report.
    All {
        /// What to measure.
        #[arg(
            long,
            value_delimiter = ',',
            default_value = "truso-kafka,truso-postgres,naive,floor"
        )]
        variants: Vec<Variant>,
        /// Seed of the moments of the kills [default: from the clock].
        #[arg(long)]
        seed: Option<u64>,
        /// Docker container of the Kafka broker, to read the sizes of its
        /// topics in [default: the compose broker's].
        #[arg(long)]
        kafka_container: Option<String>,
    },
    /// Writes `report.md` into a directory of results and prints it.
    Report {
        /// The directory of the results.
        dir: PathBuf,
        /// Also write the report here; refused for quick results, probes and others
        /// that are not fit to be published.
        #[arg(long)]
        publish: Option<PathBuf>,
        /// Publish also if a part of the plan is missing or a crash run
        /// stopped early; a banner then names what is.
        #[arg(long, requires = "publish")]
        allow_incomplete: bool,
    },
    /// Scenario 1: the overhead per step.
    Step {
        /// What to measure.
        #[arg(
            long,
            value_delimiter = ',',
            default_value = "truso-kafka,truso-postgres,naive,floor"
        )]
        variants: Vec<Variant>,
    },
    /// Scenario 2: agents per node.
    Agents {
        /// What to measure.
        #[arg(
            long,
            value_delimiter = ',',
            default_value = "truso-kafka,truso-postgres,naive,floor"
        )]
        variants: Vec<Variant>,
        /// Docker container of the Kafka broker, to read the sizes of its
        /// topics in [default: the compose broker's].
        #[arg(long)]
        kafka_container: Option<String>,
    },
    /// Scenario 3: recovery time, and what a crash costs.
    Recovery {
        /// What to measure.
        #[arg(
            long,
            value_delimiter = ',',
            default_value = "truso-kafka,truso-postgres,naive,floor"
        )]
        variants: Vec<Variant>,
        /// Seed of the moments of the kills [default: from the clock].
        #[arg(long)]
        seed: Option<u64>,
        /// A probe: only the crash part, and each kill comes 5 s after the
        /// replacement of the one before is ready, whatever backlog there is
        /// (`--seed` changes nothing then). The results are marked as a probe
        /// and cannot be published.
        #[arg(long)]
        no_settle: bool,
    },
}

/// Exit code if Truso lost or repeated something.
const DEFECT: u8 = 3;

/// The scratch directory for a run started now; git ignores it.
fn scratch_dir() -> PathBuf {
    let now = OffsetDateTime::now_utc();
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("results/scratch")
        .join(format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            now.year(),
            u8::from(now.month()),
            now.day(),
            now.hour(),
            now.minute(),
            now.second()
        ))
}

/// `variants` without repeats, which would write the same result twice.
fn unique(variants: Vec<Variant>) -> Vec<Variant> {
    let mut unique = Vec::new();
    for variant in variants {
        if !unique.contains(&variant) {
            unique.push(variant);
        }
    }
    unique
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e:?}");
            exit_code(&e)
        }
    }
}

fn exit_code(error: &anyhow::Error) -> ExitCode {
    if error.is::<DefectFound>() {
        ExitCode::from(DEFECT)
    } else {
        ExitCode::FAILURE
    }
}

/// The command line of this process, the program by its name: its path holds
/// the name of a user. `result::write` leaves the database URL out.
fn command_line() -> Vec<String> {
    let mut args = std::env::args_os().map(|arg| arg.to_string_lossy().into_owned());
    let program = args.next().map(|program| {
        let name = Path::new(&program).file_name().unwrap_or_default();
        name.to_string_lossy().into_owned()
    });
    program.into_iter().chain(args).collect()
}

/// Writes `report.md` of the results in `dir` into it and returns it; also
/// into the file to publish, if there is one, which may be incomplete if so
/// said.
fn write_report(dir: &Path, publish: Option<(&Path, bool)>) -> anyhow::Result<String> {
    let results = result::read_dir(dir)?;
    let failures = result::read_failures(dir)?;
    // Without a description everything about the machine is "not read".
    let machine = machine::load(dir)?.unwrap_or_else(Machine::default);
    let markdown = report::render(&results, &machine, &failures);
    let path = dir.join("report.md");
    fs::write(&path, &markdown).with_context(|| format!("cannot write {}", path.display()))?;
    if let Some((target, allow_incomplete)) = publish {
        report::publish(&results, &machine, &failures, target, allow_incomplete)?;
    }
    Ok(markdown)
}

/// Fails if `dir` holds results, or the description of an earlier run.
fn ensure_unused(dir: &Path) -> anyhow::Result<()> {
    ensure!(
        !dir.join(MACHINE_FILE).exists() && (!dir.exists() || result::read_dir(dir)?.is_empty()),
        "{} already holds results: use a new directory",
        dir.display()
    );
    Ok(())
}

/// How `all` ended: by the parts that failed. A defect stays one.
fn outcome(parts: Vec<(&str, anyhow::Result<()>)>) -> anyhow::Result<()> {
    let mut failed = Vec::new();
    let mut defect = false;
    for (name, ended) in parts {
        if let Err(e) = ended {
            defect |= e.is::<DefectFound>();
            failed.push(format!("{name}: {e:#}"));
        }
    }
    if failed.is_empty() {
        return Ok(());
    }
    let failed = format!("failed: {}", failed.join("; "));
    Err(if defect {
        anyhow::Error::new(DefectFound).context(failed)
    } else {
        anyhow::anyhow!(failed)
    })
}

/// Writes `machine.json` for a run about to start. The limit the scenario
/// needs is raised first: a run that cannot start writes nothing.
async fn describe(ctx: &Ctx) -> anyhow::Result<()> {
    scenario::raise_open_files()?;
    machine::record(&ctx.out, &ctx.servers).await
}

/// Runs `scenario` between two readings of the machine's load, and logs its
/// failure beside those of its runs. A load that cannot be entered does not
/// stop the measurement.
async fn measured(
    ctx: &Ctx,
    scenario: &str,
    run: impl Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let entered = |entered: anyhow::Result<()>| {
        if let Err(e) = entered {
            eprintln!("the load of the machine is not recorded: {e:#}");
        }
    };
    entered(machine::scenario_started(&ctx.out, scenario));
    let ended = run.await;
    entered(machine::scenario_ended(&ctx.out, scenario));
    if let Err(e) = &ended {
        scenario::report_failure(ctx, &format!("scenario {scenario}"), e);
    }
    ended
}

/// The three scenarios, each whether or not the earlier ones failed, and the
/// report of what they measured.
async fn all(ctx: &Ctx, seed: Option<u64>) -> anyhow::Result<()> {
    ensure_unused(&ctx.out)?;
    describe(ctx).await?;
    let mut parts = Vec::new();
    let step = measured(ctx, "step", scenario::step::run(ctx));
    parts.push(("step", step.await));
    let agents = measured(ctx, "agents", scenario::agents::run(ctx));
    parts.push(("agents", agents.await));
    let recovery = measured(ctx, "recovery", scenario::recovery::run(ctx, seed));
    parts.push(("recovery", recovery.await));
    parts.push(("report", report_run(ctx)));
    outcome(parts)
}

/// Writes the report of the run that has just ended.
fn report_run(ctx: &Ctx) -> anyhow::Result<()> {
    write_report(&ctx.out, None)?;
    println!("report: {}", ctx.out.join("report.md").display());
    Ok(())
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    let Cli {
        kafka_bootstrap,
        postgres_url,
        out,
        quick,
        max_concurrent_effects,
        command,
    } = cli;
    let servers: Servers = servers::from_args(kafka_bootstrap, postgres_url);
    let ctx = |variants, kafka_container| Ctx {
        servers: servers.clone(),
        out: out.clone().unwrap_or_else(scratch_dir),
        quick,
        no_settle: false,
        max_concurrent_effects,
        variants: unique(variants),
        command_line: command_line(),
        kafka_container,
    };
    match command {
        Command::Up => {
            let started = servers::up()?;
            println!("servers are up; kafka={}", started.kafka_bootstrap);
        }
        Command::Down => servers::down()?,
        Command::Report {
            dir,
            publish,
            allow_incomplete,
        } => {
            let publish = publish.as_deref().map(|target| (target, allow_incomplete));
            print!("{}", write_report(&dir, publish)?);
        }
        Command::All {
            variants,
            seed,
            kafka_container,
        } => {
            let kafka_container = kafka_container.or_else(servers::kafka_container);
            let ctx = ctx(variants, kafka_container);
            println!("results go to {}", ctx.out.display());
            all(&ctx, seed).await?;
        }
        Command::Step { variants } => {
            let ctx = ctx(variants, None);
            println!("results go to {}", ctx.out.display());
            describe(&ctx).await?;
            measured(&ctx, "step", scenario::step::run(&ctx)).await?;
        }
        Command::Agents {
            variants,
            kafka_container,
        } => {
            let kafka_container = kafka_container.or_else(servers::kafka_container);
            let ctx = ctx(variants, kafka_container);
            println!("results go to {}", ctx.out.display());
            describe(&ctx).await?;
            measured(&ctx, "agents", scenario::agents::run(&ctx)).await?;
        }
        Command::Recovery {
            variants,
            seed,
            no_settle,
        } => {
            let ctx = Ctx {
                no_settle,
                ..ctx(variants, None)
            };
            println!("results go to {}", ctx.out.display());
            describe(&ctx).await?;
            let ended = measured(&ctx, "recovery", scenario::recovery::run(&ctx, seed)).await;
            if no_settle {
                // Also of a probe that failed: that is what it is there to show.
                outcome(vec![("recovery", ended), ("report", report_run(&ctx))])?;
            } else {
                ended?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_reports_every_failed_part_and_keeps_a_defect() {
        let failed = || Err(anyhow::anyhow!("boom"));
        assert!(outcome(vec![("step", Ok(()))]).is_ok());
        let error = outcome(vec![
            ("step", failed()),
            ("agents", Ok(())),
            ("report", failed()),
        ]);
        let error = error.err().map(|e| (exit_code(&e), format!("{e:#}")));
        let (code, text) = error.unwrap_or((ExitCode::SUCCESS, String::new()));
        assert_eq!(code, ExitCode::from(1));
        assert!(
            text.contains("step: boom") && text.contains("report: boom"),
            "{text}"
        );
        let defect = outcome(vec![
            ("step", failed()),
            ("recovery", Err(DefectFound.into())),
        ]);
        let defect = defect.err().map(|e| (exit_code(&e), format!("{e:#}")));
        let (code, text) = defect.unwrap_or((ExitCode::SUCCESS, String::new()));
        assert_eq!(code, ExitCode::from(3));
        assert!(text.contains("step: boom"), "{text}");
    }

    #[test]
    fn the_probe_and_the_effect_limit_are_options() {
        let parsed = |args: &[&str]| Cli::try_parse_from([&["truso-bench"], args].concat()).ok();
        let limit = "--max-concurrent-effects";
        let cli = parsed(&["recovery", "--no-settle", limit, "0"]);
        assert!(cli.is_some_and(|cli| {
            let probe = matches!(cli.command, Command::Recovery { no_settle, .. } if no_settle);
            probe && cli.max_concurrent_effects == Some(0)
        }));
        let cli = parsed(&["recovery"]);
        assert!(cli.is_some_and(|cli| {
            let probe = matches!(cli.command, Command::Recovery { no_settle, .. } if no_settle);
            !probe && cli.max_concurrent_effects.is_none()
        }));
        // Every scenario has the limit, only the crash part the probe.
        assert!(parsed(&["step", limit, "8"]).is_some());
        assert!(parsed(&["all", "--no-settle"]).is_none());
    }

    #[test]
    fn a_defect_has_an_exit_code_of_its_own() {
        assert_eq!(exit_code(&DefectFound.into()), ExitCode::from(3));
        assert_eq!(exit_code(&anyhow::anyhow!("failed")), ExitCode::from(1));
    }
}
