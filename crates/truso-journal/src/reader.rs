//! Replay: reading the committed records of one journal partition.

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::{Message, Offset, TopicPartitionList};
use truso_core::Envelope;

use crate::JournalError;
use crate::config::KafkaConfig;
use crate::error::kafka;
use crate::topics::TopicSet;

/// Reads journal partitions for replay.
pub struct JournalReader;

impl JournalReader {
    /// Reads committed records of one journal partition from `from_offset` to the end, then stops.
    ///
    /// Uses `read_committed`, so the end is the last stable offset: create the
    /// partition's [`crate::TxnWriter`] first, which aborts any transaction a
    /// previous owner left open.
    pub async fn read_partition(
        cfg: &KafkaConfig,
        name: &str,
        partition: i32,
        from_offset: i64,
    ) -> Result<Vec<(i64, Envelope)>, JournalError> {
        let mut c = cfg.client_config();
        // librdkafka needs a group id to assign partitions; this one never joins
        // a group and never commits offsets.
        c.set("group.id", format!("truso.{name}.replay"))
            .set("isolation.level", "read_committed")
            .set("enable.partition.eof", "true")
            .set("enable.auto.commit", "false");
        let consumer: StreamConsumer = c.create().map_err(kafka)?;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(
            &TopicSet::new(name).journal,
            partition,
            Offset::Offset(from_offset),
        )
        .map_err(kafka)?;
        consumer.assign(&tpl).map_err(kafka)?;

        let mut records = Vec::new();
        loop {
            match consumer.recv().await {
                Ok(m) => {
                    let env =
                        Envelope::decode_from(m.payload().unwrap_or_default()).map_err(|e| {
                            JournalError::Fatal(format!("journal {partition}/{}: {e}", m.offset()))
                        })?;
                    records.push((m.offset(), env));
                }
                Err(KafkaError::PartitionEOF(_)) => return Ok(records),
                Err(e) => return Err(kafka(e)),
            }
        }
    }
}
