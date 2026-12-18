//! The storage conformance suite against [`KafkaStorage`] on a real broker.

use std::sync::Arc;

use tokio::sync::OnceCell;
use truso_kafka::KafkaStorage;
use truso_storage::{Storage, StorageFactory};
use truso_testkit::KafkaFixture;

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();

/// A factory of [`KafkaStorage`] instances on the shared broker, each with
/// clients of its own, and a fresh agent-type name.
async fn kafka_storage() -> (StorageFactory, String) {
    let k = KAFKA.get_or_init(KafkaFixture::start).await;
    let cfg = k.config();
    let make: StorageFactory = Arc::new(move || {
        let cfg = cfg.clone();
        Box::pin(async move { Arc::new(KafkaStorage::new(cfg)) as Arc<dyn Storage> })
    });
    (make, k.unique_name("conformance"))
}

truso_storage::conformance_tests!(kafka_storage());
truso_storage::key_conformance_tests!(kafka_storage(), erases_commands = false);
truso_storage::snapshot_conformance_tests!(kafka_storage());
