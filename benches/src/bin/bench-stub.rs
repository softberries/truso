//! `bench-stub`: the LLM and tool stand-in of the benchmarks (see
//! [`truso_bench::stub`]). It prints `listening <addr>` once it is bound.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use tokio::net::TcpListener;

/// The LLM and tool stand-in of the Truso benchmarks.
#[derive(Parser)]
struct Args {
    /// Address to listen on; port 0 takes a free one.
    #[arg(long)]
    listen: SocketAddr,
    /// How long each LLM answer takes, in milliseconds.
    #[arg(long)]
    llm_delay_ms: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    truso_bench::procs::exit_with_parent();
    let args = Args::parse();
    let listener = TcpListener::bind(args.listen)
        .await
        .context("cannot listen")?;
    println!("listening {}", listener.local_addr()?);
    truso_bench::stub::serve(listener, Duration::from_millis(args.llm_delay_ms)).await
}
