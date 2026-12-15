//! A process killed (SIGKILL) while it creates redb stores leaves every
//! store directory openable: a kill inside the first creation must not leave
//! a file the next open refuses.
//!
//! The test runs itself as a child process that creates stores in fresh
//! directories without end, kills it at a random moment, and opens every
//! directory the child touched. The runtime's fail points cannot reach this
//! crate (it is a dependency of the runtime), and the hazard lies inside
//! redb's own file initialisation, which only a kill at an arbitrary instant
//! interrupts.

#![cfg(feature = "redb")]

use std::hash::{BuildHasher, RandomState};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use truso_state::RedbStore;

/// Set in the child: the directory to create stores under.
const CHILD_ENV: &str = "TRUSO_STATE_TEST_CREATE_LOOP_DIR";
/// This test's name, for the child to run only it.
const TEST: &str = "kill_during_first_creation_leaves_an_openable_store";
/// Kills; each kills a fresh child.
const ROUNDS: u64 = 30;
/// The kill comes up to this long after the child's first store directory
/// appears.
const MAX_DELAY_MS: u64 = 40;
/// The signal `Child::kill` sends on Unix.
const SIGKILL: i32 = 9;
/// Name of the database file inside a store directory.
const FILE: &str = "state.redb";
/// Name of the file a first creation builds the database in.
const TEMP_FILE: &str = "state.redb.tmp";

#[test]
fn kill_during_first_creation_leaves_an_openable_store() {
    if let Some(root) = std::env::var_os(CHILD_ENV) {
        create_forever(Path::new(&root));
    }
    let base = tempfile::tempdir().unwrap();
    let random = RandomState::new();
    // Kills that found a first creation under way: its temp file was left.
    let mut mid_creation = 0;
    for round in 0..ROUNDS {
        let root = base.path().join(round.to_string());
        std::fs::create_dir_all(&root).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
            .env(CHILD_ENV, &root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        wait_for_first_dir(&root);
        let delay = random.hash_one(round) % (MAX_DELAY_MS + 1);
        std::thread::sleep(Duration::from_millis(delay));
        child.kill().unwrap();
        let status = child.wait().unwrap();
        assert_eq!(
            status.signal(),
            Some(SIGKILL),
            "round {round}: the child did not die of the kill: {status}"
        );

        for dir in store_dirs(&root) {
            if dir.join(TEMP_FILE).exists() {
                mid_creation += 1;
            }
            if let Err(e) = RedbStore::open(&dir) {
                panic!(
                    "round {round}: {} does not open after the kill: {e}",
                    dir.display()
                );
            }
            assert!(
                !dir.join(TEMP_FILE).exists(),
                "round {round}: open left the temp file in {}",
                dir.display()
            );
            assert!(dir.join(FILE).exists());
        }
    }
    eprintln!("{ROUNDS} kills, {mid_creation} during a first creation");
    assert!(
        mid_creation > 0,
        "no kill landed during a first creation; the test proved nothing"
    );
}

/// The child: creates a store in `root/0`, `root/1`, ... until killed.
fn create_forever(root: &Path) -> ! {
    let mut i: u64 = 0;
    loop {
        drop(RedbStore::open(&root.join(i.to_string())).unwrap());
        i += 1;
    }
}

/// Waits until the child created its first store directory.
fn wait_for_first_dir(root: &Path) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while store_dirs(root).is_empty() {
        assert!(
            Instant::now() < deadline,
            "the child created no store in {}",
            root.display()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The store directories under `root`.
fn store_dirs(root: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect()
}
