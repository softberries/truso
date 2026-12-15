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

    /// A name no other call on this fixture returns, for an agent type or a
    /// schema: `<prefix>_<run>_<n>`.
    pub fn unique_name(&self, prefix: &str) -> String {
        let n = NEXT_NAME.fetch_add(1, Ordering::Relaxed);
        format!("{prefix}_{:x}_{n}", self.run_id)
    }
}
