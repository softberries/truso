//! The chaos node of the previous release, for the mixed-version tests: the
//! `chaos_node` binary of `main` at [`PREVIOUS`], a node without M3c (no
//! conversation records, snapshot format 1).
//!
//! `TRUSO_PREV_NODE` names a prebuilt one. Otherwise it is built once per
//! machine and reused while the binary exists: the commit's tree is
//! extracted with `git archive <commit> | tar -x -C <CARGO_TARGET_TMPDIR>/prev-src`
//! (no worktree), then built with
//! `cargo build --manifest-path <prev-src>/tests/chaos/Cargo.toml --bin chaos_node`
//! and `CARGO_TARGET_DIR=<CARGO_TARGET_TMPDIR>/prev-target`, a target
//! directory of its own (about 2 GiB). Delete `prev-target` to build it
//! again, `prev-src` with it if the commit changes.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

/// The commit of the previous release: `main` before M3c.
pub const PREVIOUS: &str = "daa01f1";

/// The previous release's chaos node, built on first use.
///
/// # Panics
///
/// If `TRUSO_PREV_NODE` names no file, or a step of the build fails (the
/// message names the command).
pub fn path() -> PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        if let Ok(path) = std::env::var("TRUSO_PREV_NODE") {
            let path = PathBuf::from(path);
            assert!(
                path.is_file(),
                "TRUSO_PREV_NODE={} is not a file",
                path.display()
            );
            return path;
        }
        build(Path::new(env!("CARGO_TARGET_TMPDIR")))
    })
    .clone()
}

/// Builds the previous node under `tmp`, unless its binary is there.
fn build(tmp: &Path) -> PathBuf {
    let src = tmp.join("prev-src");
    let target = tmp.join("prev-target");
    let binary = target.join("debug").join("chaos_node");
    if binary.is_file() {
        return binary;
    }
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    if !src.join("tests/chaos/Cargo.toml").is_file() {
        std::fs::create_dir_all(&src).unwrap_or_else(|e| panic!("create {}: {e}", src.display()));
        // `git archive <commit> | tar -x -C <src>`, in two steps so that
        // each one's failure is seen.
        let tar = tmp.join("prev-src.tar");
        run(
            Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(["archive", "-o"])
                .arg(&tar)
                .arg(PREVIOUS),
            &format!(
                "git -C {} archive -o {} {PREVIOUS}",
                repo.display(),
                tar.display()
            ),
        );
        run(
            Command::new("tar").arg("-xf").arg(&tar).arg("-C").arg(&src),
            &format!("tar -xf {} -C {}", tar.display(), src.display()),
        );
        std::fs::remove_file(&tar).unwrap_or_else(|e| panic!("remove {}: {e}", tar.display()));
    }
    let manifest = src.join("tests/chaos/Cargo.toml");
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
    let shown = format!(
        "CARGO_TARGET_DIR={} {cargo} build --manifest-path {} --bin chaos_node",
        target.display(),
        manifest.display()
    );
    run(
        Command::new(&cargo)
            .args(["build", "--bin", "chaos_node", "--manifest-path"])
            .arg(&manifest)
            .env("CARGO_TARGET_DIR", &target),
        &shown,
    );
    assert!(
        binary.is_file(),
        "`{shown}` succeeded but left no {}",
        binary.display()
    );
    binary
}

/// Runs `command`, shown as `shown`.
///
/// # Panics
///
/// If it cannot be started or fails.
fn run(command: &mut Command, shown: &str) {
    let status = command
        .status()
        .unwrap_or_else(|e| panic!("`{shown}` did not start: {e}"));
    assert!(status.success(), "`{shown}` failed: {status}");
}
