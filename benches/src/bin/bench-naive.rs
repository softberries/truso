//! `bench-naive`: the baseline service of the benchmarks (see
//! [`truso_bench::naive`]). It prints `listening <addr>` once it is bound;
//! requests that arrive before the state is open wait for it.

use std::net::SocketAddr;

use anyhow::Context;
use clap::{Parser, ValueEnum};
use tokio::net::TcpListener;
use truso_bench::naive::{self, State};

/// The baseline service of the Truso benchmarks.
#[derive(Parser)]
struct Args {
    /// Address to listen on; port 0 takes a free one.
    #[arg(long)]
    listen: SocketAddr,
    /// Where the counters are kept.
    #[arg(long)]
    state: Kind,
    /// PostgreSQL connection URL; the variable keeps its password out of the
    /// process list.
    #[arg(
        long,
        env = "BENCH_POSTGRES_URL",
        hide_env_values = true,
        required_if_eq("state", "postgres")
    )]
    postgres_url: Option<String>,
    /// Table of the counters, created if absent.
    #[arg(long, required_if_eq("state", "postgres"))]
    table: Option<String>,
    /// Root URL of the stub; without it `ask` and `flow` fail.
    #[arg(long)]
    stub_url: Option<String>,
}

#[derive(Clone, Copy, ValueEnum)]
enum Kind {
    Postgres,
    Memory,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    truso_bench::procs::exit_with_parent();
    let args = Args::parse();
    let state = match args.state {
        Kind::Memory => State::Memory,
        Kind::Postgres => State::Postgres {
            url: args.postgres_url.context("--postgres-url is required")?,
            table: args.table.context("--table is required")?,
        },
    };
    let listener = TcpListener::bind(args.listen)
        .await
        .context("cannot listen")?;
    println!("listening {}", listener.local_addr()?);
    naive::serve(listener, state, args.stub_url).await
}
