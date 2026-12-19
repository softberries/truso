//! The storage conformance suite against [`PostgresStorage`] on a real server.

use std::sync::Arc;

use tokio::sync::OnceCell;
use truso_postgres::PostgresStorage;
use truso_storage::{Storage, StorageFactory};
use truso_testkit::PostgresFixture;

static PG: OnceCell<PostgresFixture> = OnceCell::const_new();

/// Connections of each instance's pool: the cases run at once against one
/// server (`max_connections` 100), and none depends on more; concurrency
/// between writers or senders comes from separate instances.
const POOL_CONNECTIONS: u32 = 2;

/// A factory of [`PostgresStorage`] instances on the shared server, each
/// with a connection pool of its own of [`POOL_CONNECTIONS`], and a fresh
/// agent-type name.
async fn postgres_storage() -> (StorageFactory, String) {
    let pg = PG.get_or_init(PostgresFixture::start).await;
    let mut cfg = pg.config();
    cfg.max_connections = POOL_CONNECTIONS;
    let make: StorageFactory = Arc::new(move || {
        let cfg = cfg.clone();
        Box::pin(async move {
            Arc::new(
                PostgresStorage::connect(cfg)
                    .await
                    .expect("connect to PostgreSQL"),
            ) as Arc<dyn Storage>
        })
    });
    (make, pg.unique_name("conformance"))
}

truso_storage::conformance_tests!(postgres_storage());
truso_storage::key_conformance_tests!(postgres_storage(), erases_commands = true);
truso_storage::snapshot_conformance_tests!(postgres_storage());
