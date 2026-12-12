//! `truso-load`: a load generator for a counter agent type.
//!
//! `truso-load <name> --agents N --commands M --rate R [--bootstrap host:port]`
//! sends `M` `Add { amount: 1 }` commands to the counter agent type `<name>`,
//! spread round-robin over agents `load-0..N`, at `R` commands per second
//! (`0`: as fast as the producer accepts them), and follows the outputs
//! until one has arrived per command. It prints one line:
//! `sent=… received=… elapsed_s=… commands_per_s=… p50_ms=… p99_ms=…`.
//!
//! - `elapsed_s`: from the first send to the last output.
//! - `commands_per_s`: outputs received per second of `elapsed_s`.
//! - `p50_ms`, `p99_ms`: latency from sending an agent's k-th command to
//!   receiving its k-th output. Commands of one agent may be sent
//!   concurrently, so the k-th output need not be the k-th command's; with
//!   every amount 1 it marks the moment k of the agent's commands are done.
//!
//! The agent type's topics must exist (start the node first), and its
//! outputs topic must be empty: use a fresh `<name>` for every run.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use clap::Parser;
use counter::Cmd;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use truso_journal::{CommandProducer, KafkaConfig, OutputTail, partition_count};

/// Most sends awaiting their delivery report at once.
const IN_FLIGHT: usize = 1_000;
/// Longest wait for the next output before giving up.
const OUTPUT_TIMEOUT: Duration = Duration::from_secs(120);

/// Sends counter commands at a fixed rate and measures throughput and latency.
#[derive(Parser)]
#[command(name = "truso-load")]
struct Args {
    /// Agent type name: topics `truso.<name>.*`.
    name: String,
    /// Number of agents the commands are spread over.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    agents: u64,
    /// Number of commands to send.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    commands: u64,
    /// Commands per second; 0 sends as fast as possible.
    #[arg(long)]
    rate: u64,
    /// Kafka bootstrap servers, `host:port[,host:port...]`.
    #[arg(long, env = "TRUSO_KAFKA_BOOTSTRAP", value_name = "HOST:PORT")]
    bootstrap: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let cfg = KafkaConfig {
        bootstrap_servers: args.bootstrap.clone(),
        overrides: Vec::new(),
    };
    partition_count(&cfg, &args.name)
        .await
        .with_context(|| format!("agent type {} (start the node first)", args.name))?;
    let mut tail = OutputTail::new(&cfg, &args.name).await?;
    let producer = Arc::new(CommandProducer::new(&cfg, &args.name)?);

    // Send times of each agent's commands, in send order.
    let sent_at: SendTimes = Arc::default();
    let started = Instant::now();
    let mut sender = tokio::spawn(send_all(
        args.commands,
        args.agents,
        args.rate,
        started,
        producer,
        Arc::clone(&sent_at),
    ));

    // Outputs are read while commands are sent, so each is timed on arrival.
    let total = usize::try_from(args.commands)?;
    let mut sender_done = false;
    let mut received_by: HashMap<String, usize> = HashMap::new();
    let mut latencies = Vec::with_capacity(total);
    let mut last = started;
    while latencies.len() < total {
        let out = tokio::select! {
            sent = &mut sender, if !sender_done => {
                sent??;
                sender_done = true;
                continue;
            }
            out = tokio::time::timeout(OUTPUT_TIMEOUT, tail.next()) => out.with_context(|| {
                format!(
                    "no output within {OUTPUT_TIMEOUT:?}; {} of {total} received",
                    latencies.len()
                )
            })??,
        };
        last = Instant::now();
        let k = received_by.entry(out.agent_id.clone()).or_default();
        let sent_time = sent_at
            .lock()
            .map_err(|_| anyhow::anyhow!("sender panicked"))?
            .get(&out.agent_id)
            .and_then(|t| t.get(*k).copied());
        let Some(sent_time) = sent_time else {
            bail!(
                "output of {} that this run did not cause: use a fresh agent type name",
                out.agent_id
            );
        };
        latencies.push(last - sent_time);
        *k += 1;
    }
    if !sender_done {
        sender.await??;
    }
    let sent = total;

    let elapsed = (last - started).as_secs_f64();
    latencies.sort_unstable();
    println!(
        "sent={sent} received={} elapsed_s={elapsed:.3} commands_per_s={:.1} p50_ms={:.1} p99_ms={:.1}",
        latencies.len(),
        latencies.len() as f64 / elapsed,
        percentile_ms(&latencies, 50),
        percentile_ms(&latencies, 99),
    );
    Ok(())
}

/// Send times of each agent's commands, in send order.
type SendTimes = Arc<Mutex<HashMap<String, Vec<Instant>>>>;

/// Sends `commands` commands round-robin to `agents` agents at `rate` per
/// second (0: unpaced) from `started`, recording each send time in `sent_at`
/// before the send. Returns once every send is acknowledged.
async fn send_all(
    commands: u64,
    agents: u64,
    rate: u64,
    started: Instant,
    producer: Arc<CommandProducer>,
    sent_at: SendTimes,
) -> anyhow::Result<()> {
    let payload: Arc<[u8]> = serde_json::to_vec(&Cmd::Add { amount: 1 })?.into();
    let slots = Arc::new(Semaphore::new(IN_FLIGHT));
    let mut sends = JoinSet::new();
    for n in 0..commands {
        if rate > 0 {
            let due = started + Duration::from_secs_f64(n as f64 / rate as f64);
            tokio::time::sleep_until(due.into()).await;
        }
        let agent = format!("load-{}", n % agents);
        let slot = Arc::clone(&slots).acquire_owned().await?;
        sent_at
            .lock()
            .map_err(|_| anyhow::anyhow!("reader panicked"))?
            .entry(agent.clone())
            .or_default()
            .push(Instant::now());
        let (producer, payload) = (Arc::clone(&producer), Arc::clone(&payload));
        sends.spawn(async move {
            let sent = producer.send(&agent, &payload, &[]).await;
            drop(slot);
            sent
        });
        // Collects finished sends as it goes, so a failure stops the run early.
        while let Some(done) = sends.try_join_next() {
            done??;
        }
    }
    while let Some(done) = sends.join_next().await {
        done??;
    }
    Ok(())
}

/// The `p`-th percentile of `sorted` (nearest rank), in milliseconds.
fn percentile_ms(sorted: &[Duration], p: usize) -> f64 {
    let rank = (sorted.len() * p).div_ceil(100).max(1);
    sorted[rank - 1].as_secs_f64() * 1_000.0
}
