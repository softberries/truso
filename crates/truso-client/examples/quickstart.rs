//! Sends commands to a counter agent and follows what it puts out.
//!
//! `TRUSO_TOKEN` holds a token with the `send` and `read` roles. `TRUSO_URL`
//! (default `http://127.0.0.1:18080`) is the gateway, and `TRUSO_TYPE` (default
//! `counter`) the name of its counter agent type.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use serde_json::json;
use truso_client::{Client, FollowOptions, Json, SendOptions, SendOutcome, Wait};

#[tokio::main]
async fn main() -> Result<()> {
    let token = std::env::var("TRUSO_TOKEN").context("set TRUSO_TOKEN")?;
    let url = std::env::var("TRUSO_URL").unwrap_or_else(|_| "http://127.0.0.1:18080".to_owned());
    let agent_type = std::env::var("TRUSO_TYPE").unwrap_or_else(|_| "counter".to_owned());
    let client = Client::new(&url, Some(&token))?;
    // A new agent on every run.
    let agent = client.agent(&agent_type, &uuid::Uuid::new_v4().to_string());
    // A follow waits for new outputs, and reconnects, for as long as it is let.
    tokio::time::timeout(Duration::from_secs(60), run(&agent))
        .await
        .context("not done within 60 s")?
}

async fn run(agent: &truso_client::Agent) -> Result<()> {
    let add = json!({"Add": {"amount": 1}});

    let options = SendOptions::default().wait(Wait::Output);
    let outcome = agent.send(add.clone(), options).await?;
    println!("{outcome:?}");
    let SendOutcome::Accepted(accepted) = outcome else {
        bail!("no output within the wait: is a node running the type?");
    };
    let output = accepted.output.context("accepted without an output")?;
    println!("{}", output.payload.as_ref().map_or("", Json::as_str));

    for _ in 0..2 {
        println!(
            "{:?}",
            agent.send(add.clone(), SendOptions::default()).await?
        );
    }

    // What is stored already, then what is new. Dropping it closes the stream.
    let mut outputs = agent.follow(FollowOptions::default()).take(3);
    while let Some(output) = outputs.next().await {
        let output = output?;
        let payload = output.payload.as_ref().map_or("", Json::as_str);
        println!("{} {payload}", output.seq);
    }
    Ok(())
}
