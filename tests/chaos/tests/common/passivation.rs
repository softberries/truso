//! A limit on the agents each node holds in memory, for four of the chaos
//! suites (`cluster.rs`, `conversation.rs`, `messages.rs`, `waits.rs`), and
//! what the nodes' logs say it did.
//!
//! `TRUSO_MAX_RESIDENT` sets the limit, per partition and agent type; the
//! nodes inherit it from the test. Without it the tests run as they do
//! otherwise. With `TRUSO_IDLE_AFTER_MS` too, agents not used for that long
//! are evicted as well, and the checks of a run under a limit require it.
//! Only the counters of the runner's debug lines are read.

use std::path::Path;

use crate::common::field;
use crate::env_usize::env_usize;

/// The variable that sets the limit.
const LIMIT: &str = "TRUSO_MAX_RESIDENT";
/// The variable that sets how long an agent may be unused.
const IDLE_AFTER: &str = "TRUSO_IDLE_AFTER_MS";
/// Message of the runner's debug line for a pass that evicted agents.
const PASSIVATED: &str = " agents passivated ";
/// Message of the runner's debug line for agents read back from the store.
const ACTIVATED: &str = " agents activated ";
/// A run has at least this many agents for each one the limit allows, so
/// that most of them are out of memory at any time.
const AGENTS_PER_RESIDENT: usize = 10;

/// The most agents a node holds in memory per partition and agent type,
/// `TRUSO_MAX_RESIDENT`; `None` if unset.
pub fn max_resident() -> Option<usize> {
    std::env::var_os(LIMIT).map(|_| env_usize(LIMIT, 0))
}

/// Whether `TRUSO_IDLE_AFTER_MS` has the nodes evict agents soon after their
/// last use, rather than after the library's 5 minutes.
pub fn evicts_idle() -> bool {
    std::env::var_os(IDLE_AFTER).is_some()
}

/// The limit of a run with `agents` agents on state store `store`
/// ([`max_resident`]), called before the run starts.
///
/// # Panics
///
/// If there is a limit and the run could not show anything about it:
/// passivation is inactive with the memory store, and the limit must be far
/// below the number of agents.
pub fn limit_for(store: &str, agents: usize) -> Option<usize> {
    let limit = max_resident()?;
    assert!(
        store != "memory",
        "{LIMIT} is set, but passivation is inactive with the memory store"
    );
    assert!(
        limit.saturating_mul(AGENTS_PER_RESIDENT) <= agents,
        "{LIMIT}={limit} is not far below the {agents} agents of the run: at most a \
         {AGENTS_PER_RESIDENT}th of them"
    );
    Some(limit)
}

/// What a log says about the agents of one type.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Seen {
    /// Agents evicted from memory, for any reason.
    pub passivated: u64,
    /// Those of them evicted because they were not used.
    pub idle: u64,
    /// Agents read back from the local store.
    pub activated: u64,
    /// The most agents of a partition left in memory by a pass that evicted
    /// some. Between passes there may be more: a unit of work first loads
    /// every agent it needs.
    pub most_resident: u64,
}

/// Sums the lines of `log` about agent type `name`.
///
/// # Panics
///
/// If such a line lacks a counter.
pub fn seen(log: &str, name: &str) -> Seen {
    let mut seen = Seen::default();
    for line in log.lines() {
        let passivated = line.contains(PASSIVATED);
        if !(passivated || line.contains(ACTIVATED)) || field(line, "agent_type") != Some(name) {
            continue;
        }
        if passivated {
            let idle = counter(line, "idle");
            seen.idle += idle;
            seen.passivated += idle + counter(line, "count") + counter(line, "bytes");
            seen.most_resident = seen.most_resident.max(counter(line, "resident"));
        } else {
            seen.activated += counter(line, "activated");
        }
    }
    seen
}

/// The counter in field `key` of a log line.
///
/// # Panics
///
/// If the line lacks it.
pub fn counter(line: &str, key: &str) -> u64 {
    field(line, key)
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("no number {key} in {line:?}"))
}

/// The log of every node a cluster started, killed ones included, read from
/// its log directory `dir`, each with whether the node started after a
/// kill: all but the first `initial` nodes replace a killed one.
pub fn node_logs(dir: &Path, initial: usize) -> Vec<(String, bool)> {
    let mut logs = Vec::new();
    loop {
        let path = dir.join(format!("node-{}.log", logs.len()));
        if !path.exists() {
            return logs;
        }
        let bytes = std::fs::read(&path).expect("read node log");
        let log = String::from_utf8_lossy(&bytes).into_owned();
        logs.push((log, logs.len() >= initial));
    }
}

/// Asserts that the nodes whose `logs` these are (each with whether its node
/// started after a kill) ran agent type `name` under a limit of `limit`
/// agents per partition with `agents` agents: they evicted agents and read
/// some back, a node started after a kill among them, and no pass left more
/// than the limit in memory. If the run evicts idle agents
/// ([`evicts_idle`]), some were evicted as idle. Prints the figures.
///
/// # Panics
///
/// If that is not so, with the run's `seed`.
pub fn assert_passivation_happened(
    logs: &[(String, bool)],
    name: &str,
    limit: usize,
    agents: usize,
    seed: u64,
) {
    check(logs, name, limit, agents, seed, evicts_idle());
}

/// [`assert_passivation_happened`], `idle` saying whether the run evicts
/// idle agents.
fn check(logs: &[(String, bool)], name: &str, limit: usize, agents: usize, seed: u64, idle: bool) {
    let (mut all, mut after_kill) = (Seen::default(), 0);
    for (log, started_after_kill) in logs {
        let node = seen(log, name);
        all.passivated += node.passivated;
        all.idle += node.idle;
        all.activated += node.activated;
        all.most_resident = all.most_resident.max(node.most_resident);
        if *started_after_kill {
            after_kill += node.activated;
        }
    }
    let figures = format!(
        "{name}: {agents} agents, at most {limit} resident per partition: {} passivated ({} \
         as idle), {} activated ({after_kill} by nodes started after a kill), at most {} resident after a \
         pass, {} nodes; TRUSO_CHAOS_SEED={seed}",
        all.passivated,
        all.idle,
        all.activated,
        all.most_resident,
        logs.len()
    );
    eprintln!("passivation: {figures}");
    assert!(
        all.most_resident <= limit as u64,
        "a pass left more agents in memory than the limit: {figures}"
    );
    assert!(
        all.passivated > 0 && all.activated > 0,
        "unproven: no agent was evicted, or none read back: {figures}"
    );
    assert!(
        after_kill > 0,
        "unproven: no node started after a kill read an agent back: {figures}"
    );
    assert!(
        !idle || all.idle > 0,
        "unproven: {IDLE_AFTER} is set and no agent was evicted as idle: {figures}"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The runner's line for a pass that evicted agents of type `name`.
    fn passivated(name: &str, [idle, count, bytes]: [u64; 3], resident: u64) -> String {
        format!(
            "2026-12-22T10:04:05.123456Z DEBUG truso_runtime::runner: agents passivated \
             node_id=\"n-1\" agent_type=\"{name}\" partition=3 idle={idle} count={count} \
             bytes={bytes} resident={resident} resident_bytes=9999\n"
        )
    }

    /// The runner's line for agents of type `name` read back.
    fn activated(name: &str, n: u64, resident: u64) -> String {
        format!(
            "2026-12-22T10:04:05.123456Z DEBUG truso_runtime::runner: agents activated \
             node_id=\"n-1\" agent_type=\"{name}\" partition=3 activated={n} \
             resident={resident}\n"
        )
    }

    /// The message of the panic `check` ends with.
    fn panic_of(check: impl FnOnce() + std::panic::UnwindSafe) -> String {
        let panic = std::panic::catch_unwind(check).expect_err("no panic");
        *panic.downcast::<String>().expect("a formatted message")
    }

    #[test]
    fn seen_sums_the_lines_of_one_type() {
        let log = [
            passivated("a", [1, 20, 300], 7),
            passivated("a-2", [1000, 0, 0], 50),
            activated("a", 4, 90),
            "2026-12-22T10:04:05.123456Z  INFO truso_runtime::runner: partitions assigned \
             agent_type=\"a\" partitions=[1, 2]\n"
                .to_owned(),
            passivated("a", [0, 5, 0], 3),
            activated("a-2", 1000, 60),
            activated("a", 2, 80),
        ]
        .concat();
        let expected = Seen {
            passivated: 326,
            idle: 1,
            activated: 6,
            most_resident: 7,
        };
        assert_eq!(seen(&log, "a"), expected);
        assert_eq!(seen(&log, "b"), Seen::default());
    }

    #[test]
    fn resident_above_the_limit_is_reported() {
        let log = |resident| passivated("a", [0, 1, 0], resident) + &activated("a", 1, 500);
        let run = |resident| {
            let logs = [(log(20), false), (log(resident), true)];
            check(&logs, "a", 20, 1000, 42, false);
        };
        run(20);
        let message = panic_of(|| run(21));
        assert!(
            message.contains("more agents in memory than the limit")
                && message.contains("at most 21 resident")
                && message.contains("TRUSO_CHAOS_SEED=42"),
            "{message}"
        );
    }

    #[test]
    fn missing_evidence_is_reported() {
        let worked = || passivated("a", [0, 1, 0], 20) + &activated("a", 1, 21);
        let failure =
            |logs: Vec<(String, bool)>| panic_of(move || check(&logs, "a", 20, 1000, 42, false));
        // Evictions without activations, and the other way around.
        for log in [passivated("a", [0, 1, 0], 20), activated("a", 1, 21)] {
            let message = failure(vec![(log, true)]);
            assert!(message.contains("no agent was evicted"), "{message}");
        }
        // Only a node that was there before the first kill, or a later one
        // that activated nothing.
        for logs in [
            vec![(worked(), false)],
            vec![(worked(), false), (passivated("a", [0, 1, 0], 20), true)],
        ] {
            let message = failure(logs);
            assert!(
                message.contains("no node started after a kill")
                    && message.contains("TRUSO_CHAOS_SEED=42"),
                "{message}"
            );
        }
    }

    #[test]
    fn missing_idle_evictions_are_reported() {
        let run = |idle_evicted, required| {
            let log = passivated("a", [idle_evicted, 1, 0], 20) + &activated("a", 1, 21);
            check(&[(log, true)], "a", 20, 1000, 42, required);
        };
        run(0, false);
        run(1, true);
        let message = panic_of(|| run(0, true));
        assert!(
            message.contains("no agent was evicted as idle")
                && message.contains("TRUSO_CHAOS_SEED=42"),
            "{message}"
        );
    }
}
