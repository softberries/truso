//! Result files: one JSON file for each run of a variant in a scenario cell.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};

/// Version of the [`RunResult`] format.
pub const SCHEMA: u32 = 1;

/// What was measured.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
    /// Start of the run, UTC.
    pub started_utc: String,
    /// The command line of the harness.
    pub command_line: Vec<String>,
    /// Measured values by name. All are finite.
    pub metrics: BTreeMap<String, f64>,
    /// Remarks about the run.
    pub notes: Vec<String>,
}

/// Writes `r` into `dir` (created if missing) as
/// `<scenario>__<cell>__<variant>__<run>.json` and returns the path.
///
/// Fails if that file exists, or if a metric is not finite (JSON cannot
/// hold it).
pub fn write(dir: &Path, r: &RunResult) -> anyhow::Result<PathBuf> {
    ensure!(
        r.metrics.values().all(|v| v.is_finite()),
        "a metric of the result is not a finite number"
    );
    let json = serde_json::to_vec_pretty(r)?;
    fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    let path = dir.join(format!(
        "{}__{}__{}__{}.json",
        r.scenario,
        r.cell,
        r.variant.name(),
        r.run
    ));
    File::create_new(&path)
        .and_then(|mut file| file.write_all(&json))
        .with_context(|| format!("cannot write {}", path.display()))?;
    Ok(path)
}

/// Reads every `.json` file of `dir`, in file name order.
pub fn read_dir(dir: &Path) -> anyhow::Result<Vec<RunResult>> {
    let listing = || format!("cannot read {}", dir.display());
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir).with_context(listing)? {
        let path = entry.with_context(listing)?.path();
        if path.extension().is_some_and(|e| e == "json") {
            paths.push(path);
        }
    }
    paths.sort_unstable();
    paths
        .iter()
        .map(|path| {
            let read = || format!("cannot read the result {}", path.display());
            let json = fs::read(path).with_context(read)?;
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
    fn a_metric_that_is_not_a_number_is_not_written() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut r = sample(1);
        r.metrics.insert("p99_ms".into(), f64::NAN);
        assert!(write(tmp.path(), &r).is_err());
        assert_eq!(read_dir(tmp.path())?, vec![]);
        Ok(())
    }
}
