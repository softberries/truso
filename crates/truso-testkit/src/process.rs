//! Node processes for crash tests.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::StorageFixture;

/// Counter making each [`ProcessCluster`]'s log directory unique within the process.
static NEXT_CLUSTER: AtomicU64 = AtomicU64::new(0);
/// How often [`ProcessCluster::wait_exit`] checks the process.
const EXIT_POLL: Duration = Duration::from_millis(20);

/// Node processes started from one binary, killed and reaped by the test.
///
/// Each node gets the fixture's [`StorageFixture::node_env`] (`TRUSO_STORAGE`
/// and the backend's address) plus the environment given to
/// [`ProcessCluster::spawn`]. Its stdout and stderr go to
/// `node-<n>.log` in [`ProcessCluster::log_dir`].
///
/// Dropping the cluster kills (SIGKILL) and reaps every node still running, so
/// a failing test leaves no stray processes, and removes the log directory
/// unless a panic is in progress.
pub struct ProcessCluster {
    binary: PathBuf,
    /// Passed to every node before the environment given to `spawn`.
    node_env: Vec<(String, String)>,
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
    /// A cluster running `binary` against the fixture's storage, with no nodes yet.
    ///
    /// # Panics
    ///
    /// If the log directory cannot be created.
    pub fn new(binary: &Path, fixture: &StorageFixture) -> Self {
        Self::with_node_env(binary, fixture.node_env())
    }

    /// A cluster running `binary` with `node_env` given to every node.
    fn with_node_env(binary: &Path, node_env: Vec<(String, String)>) -> Self {
        let log_dir = std::env::temp_dir().join(format!(
            "truso-cluster-{}-{}",
            std::process::id(),
            NEXT_CLUSTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&log_dir).expect("create node log directory");
        ProcessCluster {
            binary: binary.to_owned(),
            node_env,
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

    /// A directory for a node's local state, inside [`ProcessCluster::log_dir`]
    /// (so it goes with the cluster), not created here. Give nodes that run
    /// at the same time different `label`s, and the successive runs of one
    /// logical node the same, so that a restart finds what its last run left.
    pub fn state_dir(&self, label: &str) -> PathBuf {
        self.log_dir.join(format!("state-{label}"))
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
            .envs(self.node_env.iter().map(|(k, v)| (k, v)))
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

    /// Stops the node with SIGSTOP: it keeps its sockets but runs no code, so
    /// it sends no heartbeats, until [`ProcessCluster::resume`].
    ///
    /// # Panics
    ///
    /// If the signal cannot be sent.
    pub fn pause(&self, node: &NodeHandle) {
        self.signal(node, "STOP");
    }

    /// Continues a node stopped by [`ProcessCluster::pause`] with SIGCONT.
    ///
    /// # Panics
    ///
    /// If the signal cannot be sent.
    pub fn resume(&self, node: &NodeHandle) {
        self.signal(node, "CONT");
    }

    /// Asks the node to stop gracefully with SIGINT (as Ctrl-C does); see
    /// [`ProcessCluster::wait_exit`] to wait for it.
    ///
    /// # Panics
    ///
    /// If the signal cannot be sent.
    pub fn interrupt(&self, node: &NodeHandle) {
        self.signal(node, "INT");
    }

    /// Asks the node to stop gracefully with SIGTERM (as a supervisor or
    /// container runtime does); see [`ProcessCluster::wait_exit`] to wait
    /// for it.
    ///
    /// # Panics
    ///
    /// If the signal cannot be sent.
    pub fn terminate(&self, node: &NodeHandle) {
        self.signal(node, "TERM");
    }

    /// Whether the node is still running (stopped counts as running).
    ///
    /// # Panics
    ///
    /// If the process cannot be checked.
    pub fn is_running(&mut self, node: &NodeHandle) -> bool {
        self.exit_status(node).is_none()
    }

    /// How the node ended, if it has exited; `None` while it runs (stopped
    /// counts as running). Unlike [`ProcessCluster::wait_exit`], this does
    /// not wait and leaves the node in the cluster.
    ///
    /// # Panics
    ///
    /// If the process cannot be checked.
    pub fn exit_status(&mut self, node: &NodeHandle) -> Option<ExitStatus> {
        let child = self.nodes.get_mut(&node.id).expect("node of this cluster");
        child.try_wait().expect("check node status")
    }

    /// The node's output so far: the contents of its log file.
    ///
    /// # Panics
    ///
    /// If the log file cannot be read.
    pub fn log(&self, node: &NodeHandle) -> String {
        let bytes = std::fs::read(self.log_dir.join(format!("node-{}.log", node.id)))
            .expect("read node log file");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    /// Sends signal `name` (as `kill -<name>` spells it) to the node. The
    /// standard library sends only SIGKILL, and `unsafe` is forbidden, so
    /// this runs `kill`.
    fn signal(&self, node: &NodeHandle, name: &str) {
        let pid = self.nodes.get(&node.id).expect("node of this cluster").id();
        let status = Command::new("kill")
            .args([format!("-{name}"), pid.to_string()])
            .status()
            .expect("run kill");
        assert!(status.success(), "kill -{name} {pid} failed: {status}");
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
    /// then exits with `$CODE`, aborts, sleeps, or prints `tick` every 20 ms,
    /// as `$MODE` says.
    fn script_cluster() -> ProcessCluster {
        let env = crate::fixture::kafka_node_env("127.0.0.1:9");
        let mut c = ProcessCluster::with_node_env(Path::new("unset"), env);
        let script = c.log_dir().join("node.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\necho \"TRUSO_KAFKA_BOOTSTRAP=$TRUSO_KAFKA_BOOTSTRAP\"\necho \"TRUSO_TEST_MARKER=$TRUSO_TEST_MARKER\"\ncase \"$MODE\" in\n  abort) kill -ABRT $$ ;;\n  sleep) exec sleep 600 ;;\n  tick) while :; do echo tick; sleep 0.02; done ;;\n  *) exit \"$CODE\" ;;\nesac\n",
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
    fn pause_stops_a_node_until_resume() {
        let ticks = |c: &ProcessCluster, n: &NodeHandle| c.log(n).matches("tick").count();
        // Waits up to 10 s until the node has printed more than `n` ticks.
        let wait_ticks = |c: &ProcessCluster, n: &NodeHandle, more_than: usize| {
            let deadline = Instant::now() + Duration::from_secs(10);
            while ticks(c, n) <= more_than {
                assert!(Instant::now() < deadline, "no new tick: {}", c.log(n));
                std::thread::sleep(EXIT_POLL);
            }
        };
        let mut c = script_cluster();
        let node = c.spawn(&[("MODE", "tick")]);
        wait_ticks(&c, &node, 0);
        c.pause(&node);
        // Let output already written land, then expect none.
        std::thread::sleep(Duration::from_millis(100));
        let paused = ticks(&c, &node);
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(ticks(&c, &node), paused, "a paused node wrote output");
        assert!(c.is_running(&node));
        c.resume(&node);
        wait_ticks(&c, &node, paused);
        assert!(c.is_running(&node));
        c.kill9(node);
        remove(c);
    }

    #[test]
    fn is_running_turns_false_when_the_node_exits() {
        let mut c = script_cluster();
        let node = c.spawn(&[("CODE", "0")]);
        let deadline = Instant::now() + Duration::from_secs(10);
        while c.is_running(&node) {
            assert!(Instant::now() < deadline, "node did not exit");
            std::thread::sleep(EXIT_POLL);
        }
        assert!(c.log(&node).contains("TRUSO_TEST_MARKER="));
        remove(c);
    }

    #[test]
    fn exit_status_is_none_while_running_then_how_the_node_ended() {
        let mut c = script_cluster();
        let sleeper = c.spawn(&[("MODE", "sleep")]);
        assert_eq!(c.exit_status(&sleeper), None);
        let node = c.spawn(&[("CODE", "3")]);
        let deadline = Instant::now() + Duration::from_secs(10);
        let status = loop {
            if let Some(status) = c.exit_status(&node) {
                break status;
            }
            assert!(Instant::now() < deadline, "node did not exit");
            std::thread::sleep(EXIT_POLL);
        };
        assert_eq!(status.code(), Some(3));
        // Asking again gives the same answer; the node stays in the cluster.
        assert_eq!(c.exit_status(&node).and_then(|s| s.code()), Some(3));
        assert!(!c.is_running(&node));
        c.kill9(sleeper);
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
