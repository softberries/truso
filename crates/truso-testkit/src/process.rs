//! Node processes for crash tests.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use truso_journal::KafkaConfig;

/// Counter making each [`ProcessCluster`]'s log directory unique within the process.
static NEXT_CLUSTER: AtomicU64 = AtomicU64::new(0);
/// How often [`ProcessCluster::wait_exit`] checks the process.
const EXIT_POLL: Duration = Duration::from_millis(20);

/// Node processes started from one binary, killed and reaped by the test.
///
/// Each node gets `TRUSO_KAFKA_BOOTSTRAP` from the cluster's [`KafkaConfig`]
/// (its overrides are not passed on) plus the environment given to
/// [`ProcessCluster::spawn`]. Its stdout and stderr go to
/// `node-<n>.log` in [`ProcessCluster::log_dir`].
///
/// Dropping the cluster kills (SIGKILL) and reaps every node still running, so
/// a failing test leaves no stray processes, and removes the log directory
/// unless a panic is in progress.
pub struct ProcessCluster {
    binary: PathBuf,
    bootstrap_servers: String,
    log_dir: PathBuf,
    nodes: BTreeMap<u64, Child>,
    next_node: u64,
}

/// A node started by [`ProcessCluster::spawn`].
#[derive(Debug, PartialEq, Eq)]
pub struct NodeHandle {
    id: u64,
}

impl NodeHandle {
    /// The node's number within its cluster; its log is `node-<id>.log`.
    pub fn id(&self) -> u64 {
        self.id
    }
}

impl ProcessCluster {
    /// A cluster running `binary` against the Kafka cluster `cfg`, with no nodes yet.
    ///
    /// # Panics
    ///
    /// If the log directory cannot be created.
    pub fn new(binary: &Path, cfg: &KafkaConfig) -> Self {
        let log_dir = std::env::temp_dir().join(format!(
            "truso-cluster-{}-{}",
            std::process::id(),
            NEXT_CLUSTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&log_dir).expect("create node log directory");
        ProcessCluster {
            binary: binary.to_owned(),
            bootstrap_servers: cfg.bootstrap_servers.clone(),
            log_dir,
            nodes: BTreeMap::new(),
            next_node: 0,
        }
    }

    /// Directory holding the nodes' logs. Dropping the cluster removes it,
    /// unless the thread is panicking (a failing test): then it is kept and
    /// its path printed.
    pub fn log_dir(&self) -> &Path {
        &self.log_dir
    }

    /// Starts a node with `env` added to the inherited environment.
    ///
    /// # Panics
    ///
    /// If the log file cannot be created or the process cannot be started.
    pub fn spawn(&mut self, env: &[(&str, &str)]) -> NodeHandle {
        let id = self.next_node;
        self.next_node += 1;
        let log = File::create(self.log_dir.join(format!("node-{id}.log")))
            .expect("create node log file");
        let child = Command::new(&self.binary)
            .env("TRUSO_KAFKA_BOOTSTRAP", &self.bootstrap_servers)
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(log.try_clone().expect("clone node log file"))
            .stderr(log)
            .spawn()
            .unwrap_or_else(|e| panic!("start {}: {e}", self.binary.display()));
        self.nodes.insert(id, child);
        NodeHandle { id }
    }

    /// Kills the node with SIGKILL and waits until it is gone.
    ///
    /// # Panics
    ///
    /// If the process cannot be waited for.
    pub fn kill9(&mut self, node: NodeHandle) {
        let mut child = self.take(&node);
        // Fails only if the process already exited; it is reaped below either way.
        let _ = child.kill();
        child.wait().expect("wait for killed node");
    }

    /// Waits up to `timeout` for the node to exit by itself and returns how it ended.
    ///
    /// # Panics
    ///
    /// If the node is still running after `timeout` (it is then killed), or
    /// the process cannot be waited for.
    pub fn wait_exit(&mut self, node: NodeHandle, timeout: Duration) -> ExitStatus {
        let deadline = Instant::now() + timeout;
        let child = self.nodes.get_mut(&node.id).expect("node of this cluster");
        loop {
            if let Some(status) = child.try_wait().expect("check node status") {
                self.nodes.remove(&node.id);
                return status;
            }
            if Instant::now() >= deadline {
                self.kill9(node);
                panic!("node did not exit within {timeout:?}");
            }
            std::thread::sleep(EXIT_POLL);
        }
    }

    fn take(&mut self, node: &NodeHandle) -> Child {
        self.nodes.remove(&node.id).expect("node of this cluster")
    }
}

impl Drop for ProcessCluster {
    fn drop(&mut self) {
        for child in self.nodes.values_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if std::thread::panicking() {
            eprintln!("node logs kept in {}", self.log_dir.display());
        } else if let Err(e) = std::fs::remove_dir_all(&self.log_dir) {
            eprintln!("cannot remove node logs {}: {e}", self.log_dir.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::ExitStatusExt;

    /// A cluster whose "node" is a shell script: it prints two variables,
    /// then exits with `$CODE`, aborts, or sleeps, as `$MODE` says.
    fn script_cluster() -> ProcessCluster {
        let cfg = KafkaConfig {
            bootstrap_servers: "127.0.0.1:9".into(),
            overrides: Vec::new(),
        };
        let mut c = ProcessCluster::new(Path::new("unset"), &cfg);
        let script = c.log_dir().join("node.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\necho \"TRUSO_KAFKA_BOOTSTRAP=$TRUSO_KAFKA_BOOTSTRAP\"\necho \"TRUSO_TEST_MARKER=$TRUSO_TEST_MARKER\"\ncase \"$MODE\" in\n  abort) kill -ABRT $$ ;;\n  sleep) exec sleep 600 ;;\n  *) exit \"$CODE\" ;;\nesac\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        c.binary = script;
        c
    }

    /// Drops the cluster and checks that its log directory went with it.
    fn remove(c: ProcessCluster) {
        let dir = c.log_dir().to_owned();
        drop(c);
        assert!(!dir.exists(), "{} was not removed", dir.display());
    }

    /// Whether process `pid` exists (a reaped process does not).
    fn exists(pid: u32) -> bool {
        Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    }

    #[test]
    fn spawn_passes_bootstrap_and_env_and_logs_output() {
        let mut c = script_cluster();
        let node = c.spawn(&[("CODE", "0"), ("TRUSO_TEST_MARKER", "42")]);
        let id = node.id();
        assert!(c.wait_exit(node, Duration::from_secs(10)).success());
        let log = std::fs::read_to_string(c.log_dir().join(format!("node-{id}.log"))).unwrap();
        assert!(log.contains("TRUSO_KAFKA_BOOTSTRAP=127.0.0.1:9"), "{log}");
        assert!(log.contains("TRUSO_TEST_MARKER=42"), "{log}");
        remove(c);
    }

    #[test]
    fn wait_exit_reports_exit_code_and_signal() {
        let mut c = script_cluster();
        let node = c.spawn(&[("CODE", "3")]);
        assert_eq!(c.wait_exit(node, Duration::from_secs(10)).code(), Some(3));
        let node = c.spawn(&[("MODE", "abort")]);
        assert_eq!(c.wait_exit(node, Duration::from_secs(10)).signal(), Some(6));
        assert!(c.nodes.is_empty());
        remove(c);
    }

    #[test]
    fn kill9_kills_and_reaps() {
        let mut c = script_cluster();
        let node = c.spawn(&[("MODE", "sleep")]);
        let pid = c.nodes[&node.id].id();
        c.kill9(node);
        assert!(!exists(pid));
        assert!(c.nodes.is_empty());
        remove(c);
    }

    #[test]
    fn wait_exit_kills_a_node_that_does_not_exit() {
        let mut c = script_cluster();
        let node = c.spawn(&[("MODE", "sleep")]);
        let pid = c.nodes[&node.id].id();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            c.wait_exit(node, Duration::from_millis(100))
        }));
        assert!(res.is_err());
        assert!(!exists(pid));
        remove(c);
    }

    #[test]
    fn log_dir_is_kept_when_dropped_during_a_panic() {
        let c = script_cluster();
        let dir = c.log_dir().to_owned();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _c = c;
            panic!("test failure");
        }));
        assert!(res.is_err());
        assert!(dir.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn drop_kills_and_reaps_running_nodes() {
        let mut c = script_cluster();
        let a = c.spawn(&[("MODE", "sleep")]);
        let b = c.spawn(&[("MODE", "sleep")]);
        let pids = [c.nodes[&a.id].id(), c.nodes[&b.id].id()];
        remove(c);
        assert!(pids.iter().all(|p| !exists(*p)));
    }
}
