//! A PostgreSQL server for integration tests.

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use truso_postgres::{PostgresConfig, PostgresStorage};

/// Environment variable selecting the `postgres` image tag.
const TAG_ENV: &str = "TRUSO_TEST_POSTGRES_TAG";
/// Image tag used when `TRUSO_TEST_POSTGRES_TAG` is unset.
const DEFAULT_TAG: &str = "17";
/// The server's port inside its container.
const PORT: u16 = 5432;
/// How long the server is given to accept connections once its container
/// reports it ready (the image restarts the server after initialising).
const READY_TIMEOUT: Duration = Duration::from_secs(60);
/// Pause between connection attempts while the server is not ready.
const READY_RETRY: Duration = Duration::from_millis(200);

/// Counter making [`PostgresFixture::unique_name`] unique within the process.
static NEXT_NAME: AtomicU64 = AtomicU64::new(0);

/// A running PostgreSQL server (official `postgres` image), with the image's
/// default database, user and password.
///
/// Starting one is slow: share one per test binary (for example in a
/// `tokio::sync::OnceCell`) and isolate tests with
/// [`PostgresFixture::unique_name`]. The container is removed when the
/// fixture is dropped or, for a fixture held in a `static`, shortly after
/// the test process exits.
pub struct PostgresFixture {
    /// The server's container; kept to keep it running.
    container: ContainerAsync<Postgres>,
    url: String,
    run_id: u128,
}

impl PostgresFixture {
    /// Starts a container with image tag `TRUSO_TEST_POSTGRES_TAG` (default
    /// `17`) and waits until it accepts connections.
    ///
    /// # Panics
    ///
    /// If Docker is unavailable or the server does not start.
    pub async fn start() -> PostgresFixture {
        let run_id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        let tag = std::env::var(TAG_ENV).unwrap_or_else(|_| DEFAULT_TAG.to_owned());
        let container = Postgres::default()
            .with_tag(tag.as_str())
            .start()
            .await
            .unwrap_or_else(|e| panic!("start PostgreSQL container (tag {tag}) failed: {e:?}"));
        crate::kafka::remove_after_exit(container.id());
        let port = container
            .get_host_port_ipv4(PORT)
            .await
            .expect("PostgreSQL host port");
        let fixture = PostgresFixture {
            container,
            url: format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"),
            run_id,
        };
        fixture.wait_ready().await;
        fixture
    }

    /// Connects until a connection succeeds or [`READY_TIMEOUT`] passes.
    async fn wait_ready(&self) {
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            match PostgresStorage::connect(self.config()).await {
                Ok(_) => return,
                Err(e) if Instant::now() >= deadline => {
                    panic!("PostgreSQL did not accept connections: {e}")
                }
                Err(_) => tokio::time::sleep(READY_RETRY).await,
            }
        }
    }

    /// The database URL, with the container's credentials. Do not print it.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Connection settings for the server, every other setting at its default.
    pub fn config(&self) -> PostgresConfig {
        PostgresConfig::new(self.url.clone())
    }

    /// Runs `sql` with the server's own `psql`, inside the container, as the
    /// image's superuser, and returns what it printed, unaligned and
    /// without headers (`psql -tA`), trimmed. Each `(name, value)` of `vars`
    /// is a `psql` variable, used in `sql` as `:'name'` (a quoted literal):
    /// values are never formatted into the statement. Blocks until `psql`
    /// exits. For tests that look at the backend's tables from a process
    /// that has no database client.
    ///
    /// # Panics
    ///
    /// If `docker exec` cannot run or `psql` fails.
    pub fn psql(&self, sql: &str, vars: &[(&str, &str)]) -> String {
        let mut cmd = Command::new("docker");
        cmd.args(["exec", "-i", self.container.id(), "psql", "-U", "postgres"]);
        cmd.args(["-tA", "-v", "ON_ERROR_STOP=1"]);
        for (name, value) in vars {
            cmd.arg("-v").arg(format!("{name}={value}"));
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("run docker exec psql");
        child
            .stdin
            .take()
            .expect("psql stdin")
            .write_all(sql.as_bytes())
            .expect("write to psql");
        let out = child.wait_with_output().expect("wait for psql");
        assert!(
            out.status.success(),
            "psql failed: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    /// Freezes the server's processes (`docker pause`): its connections
    /// stay open, but nothing it is sent is answered until the returned
    /// guard resumes it ([`Paused::resume`]) or is dropped, so that a test
    /// that fails meanwhile does not leave the server frozen. Every client
    /// of the server is affected, so a test that pauses it needs a fixture
    /// of its own, in a test binary of its own.
    ///
    /// # Panics
    ///
    /// If `docker pause` cannot run or fails.
    pub fn pause(&self) -> Paused<'_> {
        if let Err(e) = self.docker("pause") {
            panic!("{e}");
        }
        Paused {
            fixture: self,
            resumed: false,
        }
    }

    /// Takes the database away as a server shutdown does, without
    /// stopping the container (a restarted container gets another host
    /// port): database `postgres`, the one the tests use, stops accepting
    /// connections (`ALLOW_CONNECTIONS false`), and every other session on
    /// it is ended (`pg_terminate_backend`, SQLSTATE `57P01` to its client).
    /// A new connection is refused until the returned guard restores it
    /// ([`Refused::restore`]) or is dropped. Every client of the server is
    /// affected, so a test that does this needs a fixture of its own, in a
    /// test binary of its own.
    ///
    /// # Panics
    ///
    /// If `docker exec psql` cannot run or fails.
    pub fn refuse_connections(&self) -> Refused<'_> {
        if let Err(e) = self.admin(
            "ALTER DATABASE postgres ALLOW_CONNECTIONS false; \
             SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
             WHERE datname = 'postgres' AND pid <> pg_backend_pid();",
        ) {
            panic!("{e}");
        }
        Refused {
            fixture: self,
            restored: false,
        }
    }

    /// Runs `sql` with `psql` inside the container, connected to database
    /// `template1` (which stays open while `postgres` refuses
    /// connections); the error says what failed.
    fn admin(&self, sql: &str) -> Result<(), String> {
        let out = Command::new("docker")
            .args(["exec", self.container.id(), "psql", "-U", "postgres"])
            .args(["-d", "template1", "-tA", "-v", "ON_ERROR_STOP=1", "-c", sql])
            .stdin(Stdio::null())
            .output()
            .map_err(|e| format!("run docker exec psql: {e}"))?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "psql failed: {}",
                String::from_utf8_lossy(&out.stderr)
            ))
        }
    }

    /// Runs `docker <command> <container>`; the error says what failed.
    fn docker(&self, command: &str) -> Result<(), String> {
        let container = self.container.id();
        let out = Command::new("docker")
            .args([command, container])
            .stdin(Stdio::null())
            .output()
            .map_err(|e| format!("run docker {command}: {e}"))?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "docker {command} {container} failed: {}",
                String::from_utf8_lossy(&out.stderr)
            ))
        }
    }

    /// A name no other call on this fixture returns, for an agent type or a
    /// schema: `<prefix>_<run>_<n>`.
    pub fn unique_name(&self, prefix: &str) -> String {
        let n = NEXT_NAME.fetch_add(1, Ordering::Relaxed);
        format!("{prefix}_{:x}_{n}", self.run_id)
    }
}

/// A server frozen by [`PostgresFixture::pause`]; resumed by
/// [`Paused::resume`] or, failing that, when dropped.
#[must_use = "dropping the guard resumes the server at once"]
pub struct Paused<'a> {
    fixture: &'a PostgresFixture,
    resumed: bool,
}

impl Paused<'_> {
    /// Resumes the server (`docker unpause`).
    ///
    /// # Panics
    ///
    /// If `docker unpause` cannot run or fails; the guard then tries again
    /// when it is dropped, as the panic unwinds.
    pub fn resume(mut self) {
        if let Err(e) = self.fixture.docker("unpause") {
            panic!("{e}");
        }
        self.resumed = true;
    }
}

impl Drop for Paused<'_> {
    /// Resumes the server unless [`Paused::resume`] succeeded. A failure is
    /// written to standard error, not raised: this runs while a failed
    /// test unwinds.
    fn drop(&mut self) {
        if !self.resumed
            && let Err(e) = self.fixture.docker("unpause")
        {
            let _ = writeln!(std::io::stderr().lock(), "{e}");
        }
    }
}

/// A database refusing connections ([`PostgresFixture::refuse_connections`]);
/// accepting them again after [`Refused::restore`] or, failing that, when
/// dropped.
#[must_use = "dropping the guard restores the database at once"]
pub struct Refused<'a> {
    fixture: &'a PostgresFixture,
    restored: bool,
}

/// Lets database `postgres` accept connections again.
const ALLOW_CONNECTIONS: &str = "ALTER DATABASE postgres ALLOW_CONNECTIONS true";

impl Refused<'_> {
    /// Lets the database accept connections again.
    ///
    /// # Panics
    ///
    /// If `docker exec psql` cannot run or fails; the guard then tries
    /// again when it is dropped, as the panic unwinds.
    pub fn restore(mut self) {
        if let Err(e) = self.fixture.admin(ALLOW_CONNECTIONS) {
            panic!("{e}");
        }
        self.restored = true;
    }
}

impl Drop for Refused<'_> {
    /// Restores the database unless [`Refused::restore`] succeeded. A failure is
    /// written to standard error, not raised: this runs while a failed
    /// test unwinds.
    fn drop(&mut self) {
        if !self.restored
            && let Err(e) = self.fixture.admin(ALLOW_CONNECTIONS)
        {
            let _ = writeln!(std::io::stderr().lock(), "{e}");
        }
    }
}
