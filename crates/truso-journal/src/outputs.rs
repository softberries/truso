//! Following the committed outputs of an agent type.

use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::BorrowedMessage;
use rdkafka::{Message, Offset, TopicPartitionList};

use crate::JournalError;
use crate::config::KafkaConfig;
use crate::consumer::{header_value, record_key};
use crate::error::kafka;
use crate::headers::{CODEC as HEADER_CODEC, SEQ as HEADER_SEQ};
use crate::topics::{TopicSet, topic_partitions};

/// One committed output record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputMessage {
    /// Agent that emitted it (the record key).
    pub agent_id: String,
    /// Seq of the matching `OutputEmitted` journal record (`truso-seq` header).
    pub seq: u64,
    /// Raw payload.
    pub payload: Vec<u8>,
    /// Payload codec (`truso-codec` header).
    pub codec: String,
    /// Partition of the outputs topic.
    pub partition: i32,
    /// Offset in that partition.
    pub offset: i64,
}

/// Reader of all partitions of an outputs topic.
pub struct OutputTail {
    consumer: StreamConsumer,
}

impl OutputTail {
    /// Follows the outputs topic from the beginning (committed records only), with no consumer group.
    pub async fn new(cfg: &KafkaConfig, name: &str) -> Result<Self, JournalError> {
        let topic = TopicSet::new(name).outputs;
        let partitions = topic_partitions(cfg, &topic)
            .await?
            .ok_or_else(|| JournalError::Config(format!("topic {topic} does not exist")))?;
        let mut c = cfg.client_config();
        // librdkafka needs a group id to assign partitions; this one never joins
        // a group and never commits offsets.
        c.set("group.id", format!("truso.{name}.outputs-tail"))
            .set("isolation.level", "read_committed")
            .set("enable.auto.commit", "false");
        let consumer: StreamConsumer = c.create().map_err(kafka)?;
        let mut tpl = TopicPartitionList::new();
        for p in 0..partitions {
            tpl.add_partition_offset(&topic, p, Offset::Beginning)
                .map_err(kafka)?;
        }
        consumer.assign(&tpl).map_err(kafka)?;
        Ok(OutputTail { consumer })
    }

    /// Waits for the next committed output.
    pub async fn next(&mut self) -> Result<OutputMessage, JournalError> {
        output_message(&self.consumer.recv().await.map_err(kafka)?)
    }
}

/// Decodes an outputs-topic record.
pub(crate) fn output_message(m: &BorrowedMessage<'_>) -> Result<OutputMessage, JournalError> {
    let seq = header_value(m, HEADER_SEQ)?
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            JournalError::Fatal(format!(
                "{} {}/{}: missing or invalid {HEADER_SEQ}",
                m.topic(),
                m.partition(),
                m.offset()
            ))
        })?;
    Ok(OutputMessage {
        agent_id: record_key(m)?,
        seq,
        payload: m.payload().unwrap_or_default().to_vec(),
        codec: header_value(m, HEADER_CODEC)?.unwrap_or_else(|| "json".into()),
        partition: m.partition(),
        offset: m.offset(),
    })
}
