//! `truso-bench`: the benchmark harness.
//!
//! `truso-bench up` starts the Kafka broker and PostgreSQL server of
//! `benches/compose.yml`, `truso-bench down` removes them with their data.
//! `truso-bench step` measures the overhead per step against them,
//! `truso-bench agents` the agents per node.

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use time::OffsetDateTime;
use truso_bench::result::Variant;
use truso_bench::scenario::{self, Ctx};
use truso_bench::servers;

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
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the servers and wait until they are healthy.
    Up,
    /// Remove the servers and their data.
    Down,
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
}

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
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let ctx = |variants, kafka_container| Ctx {
        servers: servers::from_args(cli.kafka_bootstrap, cli.postgres_url),
        out: cli.out.unwrap_or_else(scratch_dir),
        quick: cli.quick,
        variants: unique(variants),
        // `result::write` leaves the database URL out of it.
        command_line: std::env::args_os()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect(),
        kafka_container,
    };
    match cli.command {
        Command::Up => {
            let started = servers::up()?;
            println!("servers are up; kafka={}", started.kafka_bootstrap);
        }
        Command::Down => servers::down()?,
        Command::Step { variants } => {
            let ctx = ctx(variants, None);
            println!("results go to {}", ctx.out.display());
            scenario::step::run(&ctx).await?;
        }
        Command::Agents {
            variants,
            kafka_container,
        } => {
            let kafka_container = kafka_container.or_else(servers::kafka_container);
            let ctx = ctx(variants, kafka_container);
            println!("results go to {}", ctx.out.display());
            scenario::agents::run(&ctx).await?;
        }
    }
    Ok(())
}
