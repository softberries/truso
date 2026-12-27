//! Kafka storage for Truso: [`KafkaStorage`], the implementation of the
//! `truso-storage` traits, over the clients it is built from: topics,
//! transactional writer, command consumer, journal reader, command producer,
//! outputs tail, partition followers, dead-letter records, the key store and the cluster map of
//! partition owners.
//!
//! This is the only crate in the workspace that depends on `rdkafka`; no
//! `rdkafka` type appears in its public API. The record types and the error
//! it uses are those of `truso-storage`, which it does not re-export.

mod closing;
mod cluster;
mod config;
mod consumer;
mod dead;
mod error;
mod follow;
mod keys;
mod outputs;
mod producer;
mod reader;
mod snapshots;
mod storage;
mod topics;
mod writer;

pub use cluster::CLUSTER_TOPIC;
pub use config::KafkaConfig;
pub use consumer::CommandConsumer;
pub use keys::KafkaKeys;
pub use outputs::OutputTail;
pub use producer::CommandProducer;
pub use reader::JournalReader;
pub use snapshots::KafkaSnapshots;
pub use storage::KafkaStorage;
pub use topics::{KEYS_CONFIG, TopicSet, ensure_topics, partition_count};
pub use writer::TxnWriter;
