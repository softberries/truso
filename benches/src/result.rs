//! Result files: one JSON file for each run of a variant in a scenario cell.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};

use crate::redact;

/// Version of the [`RunResult`] format.
pub const SCHEMA: u32 = 1;

/// What was measured.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Variant {
    /// Truso on Kafka.
    TrusoKafka,
    /// Truso on PostgreSQL.
    TrusoPostgres,
    /// The hand-written baseline service.
    Naive,
    /// The floor the other variants are compared with.
    Floor,
}

impl Variant {
    /// The name used in result files.
    pub fn name(self) -> &'static str {
        match self {
            Self::TrusoKafka => "truso-kafka",
            Self::TrusoPostgres => "truso-postgres",
            Self::Naive => "naive",
            Self::Floor => "floor",
        }
    }
}

/// The outcome of one run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunResult {
    /// Format version, [`SCHEMA`].
    pub schema: u32,
    /// Scenario name.
    pub scenario: String,
    /// What was measured.
    pub variant: Variant,
    /// The parameter combination within the scenario.
    pub cell: String,
    /// Run number within the cell.
    pub run: u32,
    /// Whether the run is a warm-up, to be left out of summaries.
    pub warmup: bool,
    /// Whether the run used the reduced `--quick` sizes.
    pub quick: bool,
    /// Whether the run was a probe (`recovery --no-settle`), whose figures are
    /// not those of the scenario. Results from before there were any say
    /// nothing.
    #[serde(default)]
    pub probe: bool,
    /// Start of the run, UTC.
    pub started_utc: String,
    /// The command line of the harness.
    pub command_line: Vec<String>,
    /// Measured values by name. All are finite.
    pub metrics: BTreeMap<String, f64>,
    /// Remarks about the run.
    pub notes: Vec<String>,
}

/// What every schema of a result has.
#[derive(Deserialize)]
struct Version {
    schema: u32,
}

/// Writes `r` into `dir` (created if missing) as
/// `<scenario>__<cell>__<variant>__<run>.json` and returns the path. Server
/// addresses in the command line, and paths of the machine in it and in the
/// notes, are not written; a note is written on one line.
///
/// Fails if that file exists, or if a metric is not finite (JSON cannot
/// hold it).
pub fn write(dir: &Path, r: &RunResult) -> anyhow::Result<PathBuf> {
    ensure!(
        r.metrics.values().all(|v| v.is_finite()),
        "a metric of the result is not a finite number"
    );
    let mut r = r.clone();
    r.command_line = redact::command_line(&r.command_line);
    for note in &mut r.notes {
        *note = redact::published_text(note);
    }
    let json = serde_json::to_vec_pretty(&r)?;
    fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    let path = dir.join(format!(
        "{}__{}__{}__{}.json",
        r.scenario,
        r.cell,
        r.variant.name(),
        r.run
    ));
    write_new(&path, |file| file.write_all(&json))
        .with_context(|| format!("cannot write {}", path.display()))?;
    Ok(path)
}

/// Creates the file `path`, which must not exist, with what `fill` writes. It
/// appears complete or not at all: it is written beside `path` under a name
/// [`read_dir`] ignores, and then linked into place.
fn write_new(path: &Path, fill: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<()> {
    let mut partial = path.as_os_str().to_owned();
    partial.push(format!(".partial-{}", std::process::id()));
    let partial = PathBuf::from(partial);
    let written = File::create(&partial)
        .and_then(|mut file| fill(&mut file))
        // Unlike a rename, a link does not replace an existing file.
        .and_then(|()| fs::hard_link(&partial, path));
    // What was written is at `path` now, or is of no use.
    let _ = fs::remove_file(&partial);
    written
}

/// The file of a results directory that describes the machine; it is not a
/// result.
pub const MACHINE_FILE: &str = "machine.json";

/// The file of a results directory that lists the runs that failed, one on
/// each line. It is there once one has.
pub const FAILURES_FILE: &str = "failures.log";

/// Appends to [`FAILURES_FILE`] of `dir` (created if missing) that `what`
/// failed at `utc`, without paths of the machine and database URLs.
///
/// # Errors
///
/// If the file cannot be written.
pub fn log_failure(dir: &Path, utc: &str, what: &str, error: &anyhow::Error) -> anyhow::Result<()> {
    let path = dir.join(FAILURES_FILE);
    let line = redact::published_text(&format!("{utc} {what}: {error:#}"));
    let append = || {
        fs::create_dir_all(dir)?;
        let mut file = File::options().create(true).append(true).open(&path)?;
        file.write_all(format!("{line}\n").as_bytes())
    };
    append().with_context(|| format!("cannot write {}", path.display()))
}

/// The lines of [`FAILURES_FILE`] of `dir`; none if it is not there.
///
/// # Errors
///
/// If the file is there and cannot be read.
pub fn read_failures(dir: &Path) -> anyhow::Result<Vec<String>> {
    let path = dir.join(FAILURES_FILE);
    match fs::read_to_string(&path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        text => {
            let text = text.with_context(|| format!("cannot read {}", path.display()))?;
            Ok(text.lines().map(str::to_owned).collect())
        }
    }
}

/// Reads every `.json` file of `dir` but [`MACHINE_FILE`], in file name order.
///
/// # Errors
///
/// If `dir` or a file cannot be read, or a file is not a result of schema
/// [`SCHEMA`]; the message names the file.
pub fn read_dir(dir: &Path) -> anyhow::Result<Vec<RunResult>> {
    let listing = || format!("cannot read {}", dir.display());
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir).with_context(listing)? {
        let path = entry.with_context(listing)?.path();
        let machine = path.file_name().is_some_and(|name| name == MACHINE_FILE);
        if path.extension().is_some_and(|e| e == "json") && !machine {
            paths.push(path);
        }
    }
    paths.sort_unstable();
    paths
        .iter()
        .map(|path| {
            let read = || format!("cannot read the result {}", path.display());
            let json = fs::read(path).with_context(read)?;
            // Looked at first: another schema may not even parse.
            let Version { schema } = serde_json::from_slice(&json).with_context(read)?;
            ensure!(
                schema == SCHEMA,
                "{}: the result has schema {schema}; this harness reads schema {SCHEMA}",
                path.display()
            );
            serde_json::from_slice(&json).with_context(read)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(run: u32) -> RunResult {
        RunResult {
            schema: SCHEMA,
            scenario: "latency".into(),
            variant: Variant::TrusoKafka,
            cell: "paced-100ms".into(),
            run,
            warmup: run == 0,
            quick: true,
            probe: false,
            started_utc: "2026-12-30T10:00:00Z".into(),
            command_line: vec!["truso-bench".into(), "--quick".into()],
            metrics: BTreeMap::from([("p50_ms".into(), 1.25)]),
            notes: vec!["a note".into()],
        }
    }

    #[test]
    fn written_results_are_read_back() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path().join("not/yet/there");
        let second = sample(2);
        let first = sample(1);
        write(&dir, &second)?;
        let path = write(&dir, &first)?;
        assert_eq!(path, dir.join("latency__paced-100ms__truso-kafka__1.json"));
        assert_eq!(read_dir(&dir)?, vec![first, second]);
        Ok(())
    }

    #[test]
    fn variants_have_fixed_names() -> anyhow::Result<()> {
        for (variant, name) in [
            (Variant::TrusoKafka, "truso-kafka"),
            (Variant::TrusoPostgres, "truso-postgres"),
            (Variant::Naive, "naive"),
            (Variant::Floor, "floor"),
        ] {
            assert_eq!(serde_json::to_string(&variant)?, format!("\"{name}\""));
            assert_eq!(variant.name(), name);
        }
        Ok(())
    }

    #[test]
    fn a_result_of_another_schema_is_refused_by_name() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        fs::write(tmp.path().join("old.json"), r#"{"schema":2,"other":true}"#)?;
        let error = read_dir(tmp.path()).err().map(|e| format!("{e:#}"));
        let error = error.unwrap_or_default();
        assert!(error.contains("old.json"), "{error}");
        assert!(error.contains("schema 2"), "{error}");
        Ok(())
    }

    #[test]
    fn a_probe_is_marked_and_older_results_are_none() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut probe = sample(1);
        probe.probe = true;
        let json = fs::read_to_string(write(tmp.path(), &probe)?)?;
        assert!(json.contains("\"probe\": true"), "{json}");
        assert_eq!(read_dir(tmp.path())?, vec![probe]);
        // Written before the field was there.
        let old = json.replace("  \"probe\": true,\n", "");
        assert_ne!(old, json);
        assert!(!serde_json::from_str::<RunResult>(&old)?.probe);
        Ok(())
    }

    #[test]
    fn the_machine_file_is_not_a_result() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        fs::write(tmp.path().join(MACHINE_FILE), "{}")?;
        assert_eq!(read_dir(tmp.path())?, vec![]);
        Ok(())
    }

    #[test]
    fn an_existing_result_is_not_overwritten() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let first = sample(1);
        write(tmp.path(), &first)?;
        let mut again = sample(1);
        again.notes.clear();
        assert!(write(tmp.path(), &again).is_err());
        assert_eq!(read_dir(tmp.path())?, vec![first]);
        Ok(())
    }

    #[test]
    fn a_write_that_fails_leaves_no_file() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("r.json");
        let failed = write_new(&path, |file| {
            file.write_all(b"{\"schema\":")?;
            Err(io::Error::other("disk full"))
        });
        assert!(failed.is_err());
        assert_eq!(fs::read_dir(tmp.path())?.count(), 0);
        // Nor does a write that works leave anything but the file.
        write(tmp.path(), &sample(1))?;
        assert_eq!(fs::read_dir(tmp.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn the_database_url_is_not_written() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let url = "postgres://u:hunter2@h/db";
        let line = |args: &[&str]| args.iter().map(|a| (*a).to_owned()).collect::<Vec<_>>();
        let mut r = sample(1);
        let equals = format!("--postgres-url={url}");
        r.command_line = line(&["b", "--postgres-url", url, "step", &equals, "--quick"]);
        let json = fs::read_to_string(write(tmp.path(), &r)?)?;
        assert!(!json.contains("hunter2"), "{json}");
        assert_eq!(
            read_dir(tmp.path())?[0].command_line,
            line(&[
                "b",
                "--postgres-url",
                "<redacted>",
                "step",
                "--postgres-url=<redacted>",
                "--quick",
            ])
        );
        Ok(())
    }

    #[test]
    fn no_path_of_the_machine_is_written() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut r = sample(1);
        let out = "/Users/someone/x y/z";
        r.command_line = ["b", "--out", out, "all"].map(str::to_owned).into();
        r.notes = vec![format!(
            "server_bytes not measured: failed: cannot connect\nto unix://{out}\nretry"
        )];
        let json = fs::read_to_string(write(tmp.path(), &r)?)?;
        for private in ["/Users/", "someone", "x y", "y/z"] {
            assert!(!json.contains(private), "{private} in {json}");
        }
        let read = &read_dir(tmp.path())?[0];
        assert_eq!(read.command_line[2], "<path>");
        assert_eq!(
            read.notes,
            ["server_bytes not measured: failed: cannot connect to unix://<path> retry"]
        );
        Ok(())
    }

    #[test]
    fn failures_are_appended_and_read_back_without_paths() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        assert_eq!(read_failures(tmp.path())?, Vec::<String>::new());
        let dir = tmp.path().join("not/yet/there");
        let error = anyhow::anyhow!("no\nserver").context("open /Users/someone/x y/z");
        log_failure(&dir, "T1", "step step-paced naive run 2", &error)?;
        log_failure(&dir, "T2", "agents", &anyhow::anyhow!("gone"))?;
        let expected = [
            "T1 step step-paced naive run 2: open <path>: no server",
            "T2 agents: gone",
        ];
        assert_eq!(read_failures(&dir)?, expected);
        // It is not taken for a result.
        assert_eq!(read_dir(&dir)?, vec![]);
        Ok(())
    }

    #[test]
    fn a_metric_that_is_not_a_number_is_not_written() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut r = sample(1);
        r.metrics.insert("p99_ms".into(), f64::NAN);
        assert!(write(tmp.path(), &r).is_err());
        assert_eq!(read_dir(tmp.path())?, vec![]);
        Ok(())
    }
}
