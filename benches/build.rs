//! Embeds the commit the package is built from, and whether tracked files
//! differed from it, so that a result can say which code was measured: the
//! checkout may have moved on since.

use std::path::Path;
use std::process::Command;

/// What git prints, trimmed; `None` if it fails.
fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        // Without the lock `status` does not write the index, which would
        // start this script again at every build.
        .arg("--no-optional-locks")
        .args(args)
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    output.status.success().then_some(text)
}

/// Starts the script again when `path` changes. One that is not there would
/// start it at every build.
fn watch(path: &str) {
    if Path::new(path).exists() {
        println!("cargo::rerun-if-changed={path}");
    }
}

fn main() {
    let commit = git(&["rev-parse", "HEAD"]).unwrap_or_default();
    // What cannot be told counts as changed.
    let changed = git(&["status", "--porcelain", "--untracked-files=no"]);
    let dirty = changed.is_none_or(|files| !files.is_empty());
    println!("cargo::rustc-env=BENCH_BUILD_COMMIT={commit}");
    println!("cargo::rustc-env=BENCH_BUILD_DIRTY={dirty}");

    // A commit or a checkout moves one of these.
    let branch = git(&["symbolic-ref", "-q", "HEAD"]);
    for name in ["HEAD", "index", "packed-refs"]
        .into_iter()
        .chain(branch.as_deref())
    {
        if let Some(path) = git(&["rev-parse", "--git-path", name]) {
            watch(&path);
        }
    }
    // An edit moves none of them: what the binaries are built from.
    for path in [
        "build.rs",
        "Cargo.toml",
        "src",
        "../Cargo.toml",
        "../Cargo.lock",
        "../rust-toolchain.toml",
        "../crates",
        "../examples/counter",
        "../proto",
    ] {
        watch(path);
    }
}
