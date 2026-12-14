//! The storage conformance suite against [`PostgresStorage`] on a real server.

use std::sync::Arc;

use tokio::sync::OnceCell;
use truso_postgres::PostgresStorage;
use truso_storage::{Storage, StorageFactory};
use truso_testkit::PostgresFixture;

static PG: OnceCell<PostgresFixture> = OnceCell::const_new();

/// A factory of [`PostgresStorage`] instances on the shared server, each
/// with a connection pool of its own, and a fresh agent-type name.
async fn postgres_storage() -> (StorageFactory, String) {
    let pg = PG.get_or_init(PostgresFixture::start).await;
    let cfg = pg.config();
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
