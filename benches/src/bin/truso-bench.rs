//! `truso-bench`: the benchmark harness.
//!
//! `truso-bench up` starts the Kafka broker and PostgreSQL server of
//! `benches/compose.yml`, `truso-bench down` removes them with their data.

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use time::OffsetDateTime;
use truso_bench::servers;

/// Runs the Truso benchmarks.
#[derive(Parser)]
#[command(name = "truso-bench")]
struct Cli {
    /// Kafka bootstrap servers [default: the compose broker].
    #[arg(long, global = true)]
    kafka_bootstrap: Option<String>,
    /// PostgreSQL URL [default: the compose server].
    #[arg(long, global = true)]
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

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::Up => {
            servers::up()?;
            let used = servers::from_args(cli.kafka_bootstrap, cli.postgres_url);
            let out = cli.out.unwrap_or_else(scratch_dir);
            println!(
                "servers are up; kafka={} out={} quick={}",
                used.kafka_bootstrap,
                out.display(),
                cli.quick
            );
        }
        Command::Down => servers::down()?,
    }
    Ok(())
}
