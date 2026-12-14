//! The storage conformance suite against [`KafkaStorage`] on a real broker.

use std::sync::Arc;

use tokio::sync::OnceCell;
use truso_kafka::KafkaStorage;
use truso_storage::Storage;
use truso_testkit::KafkaFixture;

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();

/// A [`KafkaStorage`] on the shared broker, and a fresh agent-type name.
async fn kafka_storage() -> (Arc<dyn Storage>, String) {
    let k = KAFKA.get_or_init(KafkaFixture::start).await;
    let storage: Arc<dyn Storage> = Arc::new(KafkaStorage::new(k.config()));
    (storage, k.unique_name("conformance"))
}

truso_storage::conformance_tests!(kafka_storage());
