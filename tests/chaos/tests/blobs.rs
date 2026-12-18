//! The M2b done-when test: payloads of 5 MiB, from a tool and from an LLM,
//! survive a node killed with SIGKILL around storing them as blobs
//! (decision 038), and a node with no local state replays them.
//!
//! The scenario, its fake tool and LLM servers and the chaos node's digest
//! agent are described in `digest_scenario`.
//!
//! No random choices: every scenario is fixed, so there is no seed.

use std::time::Instant;

use digest_scenario::{FAIL_POINTS, kill_at};

mod common;
mod digest_scenario;

/// The M2b done-when test.
#[tokio::test(flavor = "multi_thread")]
async fn five_mb_payloads_survive_kill9() {
    let started = Instant::now();
    for (fail_point, hit) in FAIL_POINTS {
        kill_at(fail_point, hit, false).await;
    }
    eprintln!(
        "five_mb_payloads_survive_kill9: {} scenarios, {:.1} s",
        FAIL_POINTS.len(),
        started.elapsed().as_secs_f64()
    );
}
