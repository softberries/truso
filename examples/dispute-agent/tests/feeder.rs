//! What the `feeder` does when it cannot work: no storage or Docker needed.

use std::io::Read;
use std::net::TcpListener;
use std::process::Stdio;
use std::thread;
use std::time::Duration;

use serde_json::Value;
use tokio::process::Command;
use tokio::time::timeout;

/// The deadline of one run.
const T: Duration = Duration::from_secs(120);
/// An address nothing listens on.
const NOBODY: &str = "http://127.0.0.1:1";

/// Runs the feeder with the token `secret-token` in `DEMO_TOKEN`; returns
/// whether it succeeded, its stdout and its stderr.
async fn feeder(args: &[&str]) -> (bool, String, String) {
    let done = Command::new(env!("CARGO_BIN_EXE_feeder"))
        .env("DEMO_TOKEN", "secret-token")
        .env("NO_PROXY", "*")
        .args(args)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let done = timeout(T, done).await.expect("does not end").expect("run");
    (
        done.status.success(),
        String::from_utf8_lossy(&done.stdout).into_owned(),
        String::from_utf8_lossy(&done.stderr).into_owned(),
    )
}

fn lines(stdout: &str) -> Vec<Value> {
    stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("a JSON line"))
        .collect()
}

/// A token given where its variable's name belongs is not printed.
#[tokio::test]
async fn a_token_given_as_token_env_is_not_printed() {
    let real = format!("truso_{}", "0123456789abcdef".repeat(4));
    for value in [real.as_str(), "not a name-secret", "UNSET_secret"] {
        let (ok, stdout, stderr) = feeder(&["--gateway", NOBODY, "--token-env", value]).await;
        assert!(!ok);
        let printed = format!("{stdout}{stderr}");
        assert!(!printed.contains(value), "{printed}");
        assert!(printed.contains("--token-env"), "{printed}");
    }
}

#[tokio::test]
async fn a_count_of_zero_is_refused() {
    let args = ["--gateway", NOBODY, "--token-env", "DEMO_TOKEN"];
    let (ok, stdout, stderr) = feeder(&[&args[..], &["--count", "0"]].concat()).await;
    assert!(!ok, "{stdout}{stderr}");
    assert!(stderr.contains("--count"), "{stderr}");
}

/// An unreachable gateway: nothing was stored, and the run gives up after
/// five errors in a row instead of trying every event.
#[tokio::test]
async fn a_run_gives_up_after_five_errors_in_a_row() {
    let args = ["--gateway", NOBODY, "--token-env", "DEMO_TOKEN"];
    let (ok, stdout, stderr) = feeder(&[&args[..], &["--count", "40"]].concat()).await;
    assert!(!ok);
    let lines = lines(&stdout);
    assert_eq!(lines.len(), 5, "{stdout}{stderr}");
    for line in &lines {
        assert_eq!(line["outcome"], "error", "{line}");
        assert_eq!(line["maybe_stored"], false, "{line}");
    }
    let last = stderr.lines().last().unwrap_or_default();
    assert!(
        last.contains("5 sends in a row") && last.contains("35 of 40"),
        "{stderr}"
    );
}

/// A gateway that reads a request and hangs up: the command may have been
/// stored, and the line says so.
#[tokio::test]
async fn an_error_line_says_the_command_may_be_stored() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let _ = stream.read(&mut [0; 4096]);
        }
    });
    let args = [
        "--gateway",
        &url,
        "--token-env",
        "DEMO_TOKEN",
        "--count",
        "1",
    ];
    let (ok, stdout, stderr) = feeder(&args).await;
    assert!(!ok);
    let lines = lines(&stdout);
    assert_eq!(lines.len(), 1, "{stdout}{stderr}");
    assert_eq!(lines[0]["maybe_stored"], true, "{stdout}");
}
