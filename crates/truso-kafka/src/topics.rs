//! Topic names, creation and partition counts.

use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::types::RDKafkaRespErr;
use truso_storage::StorageError;

use crate::cluster::CLUSTER_TOPIC;
use crate::config::KafkaConfig;
use crate::error::{blocking, kafka};

/// Timeout of one metadata or admin request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long `ensure_topics` waits for newly created topics to appear in metadata.
const CREATE_PROPAGATION: Duration = Duration::from_secs(10);

/// The seven co-partitioned topics of one agent type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicSet {
    /// `truso.<name>.commands`: inputs, keyed by agent id.
    pub commands: String,
    /// `truso.<name>.journal`: the source of truth, kept forever.
    pub journal: String,
    /// `truso.<name>.snapshots`: compacted state snapshots and the partition
    /// watermark, created with [`KEYS_CONFIG`].
    pub snapshots: String,
    /// `truso.<name>.outputs`: committed outputs.
    pub outputs: String,
    /// `truso.<name>.timers`: compacted timers.
    pub timers: String,
    /// `truso.<name>.dead`: commands records that cannot be processed, kept forever.
    pub dead: String,
    /// `truso.<name>.keys`: compacted agent keys, keyed by agent id.
    pub keys: String,
}

impl TopicSet {
    /// Topic names for agent type `name`.
    pub fn new(name: &str) -> Self {
        let t = |suffix: &str| format!("truso.{name}.{suffix}");
        TopicSet {
            commands: truso_storage::commands_store(name),
            journal: t("journal"),
            snapshots: t("snapshots"),
            outputs: t("outputs"),
            timers: t("timers"),
            dead: t("dead"),
            keys: t("keys"),
        }
    }

    /// Each topic with the configuration it is created with, in declaration order.
    fn specs(&self) -> Vec<TopicSpec<'_>> {
        vec![
            (&self.commands, COMMANDS_CONFIG),
            (&self.journal, JOURNAL_CONFIG),
            (&self.snapshots, KEYS_CONFIG),
            (&self.outputs, OUTPUTS_CONFIG),
            (&self.timers, COMPACTED_CONFIG),
            (&self.dead, DEAD_CONFIG),
            (&self.keys, KEYS_CONFIG),
        ]
    }
}

/// A topic with the configuration it is created with.
type TopicSpec<'a> = (&'a str, &'static [(&'static str, &'static str)]);

/// Configuration of the cluster topic: compacted, so it keeps the last owner of each partition.
const CLUSTER_CONFIG: &[(&str, &str)] = &[("cleanup.policy", "compact")];

/// Configuration of the commands topic.
const COMMANDS_CONFIG: &[(&str, &str)] = &[
    ("cleanup.policy", "delete"),
    ("message.timestamp.type", "LogAppendTime"),
];
/// Configuration of the journal topic: the source of truth, kept forever.
const JOURNAL_CONFIG: &[(&str, &str)] = &[
    ("cleanup.policy", "delete"),
    ("retention.ms", "-1"),
    ("retention.bytes", "-1"),
];
/// Configuration of the timers topic.
const COMPACTED_CONFIG: &[(&str, &str)] = &[("cleanup.policy", "compact")];
/// Configuration of the outputs topic.
const OUTPUTS_CONFIG: &[(&str, &str)] = &[("cleanup.policy", "delete")];
/// Configuration of the dead-letter topic: kept forever.
const DEAD_CONFIG: &[(&str, &str)] = &[
    ("cleanup.policy", "delete"),
    ("retention.ms", "-1"),
    ("retention.bytes", "-1"),
];
/// Configuration of the keys topic `truso.<name>.keys` and of the snapshots
/// topic `truso.<name>.snapshots`, which [`ensure_topics`] creates them with.
///
/// Compacted, so it keeps the last record of each agent, and tuned to bound
/// how long a deleted key's bytes stay in the log after the delete's commit
/// (Apache Kafka topic configuration reference and design notes on the log
/// cleaner, 4.4):
///
/// - `segment.ms` 1 h: the active segment, which is never compacted, is
///   rolled once it is an hour old. The broker rolls a segment only when a
///   record is appended to the partition: the bytes of a key deleted by the
///   last key write of a partition stay until another key write reaches
///   that partition an hour or more later.
/// - `min.cleanable.dirty.ratio` 0.01: a partition is cleaned once its
///   uncleaned part is 1% of its whole log, which one delete in a large
///   partition may not reach.
/// - `max.compaction.lag.ms` 12 h: a rolled record is eligible for
///   compaction no later than 12 h after it was written, whatever the dirty
///   ratio.
/// - `delete.retention.ms` 24 h: how long a delete's tombstone is kept
///   after the compaction that removed the key's record; the tombstone
///   holds no key bytes.
///
/// So a deleted key's bytes are gone at the first cleaner pass after the
/// segment holding the delete has rolled and either the dirty ratio is
/// reached or the delete is 12 h old: about max(roll, delete + 12 h) plus
/// the cleaner's scheduling, which Kafka does not guarantee.
///
/// Only `cleanup.policy` is verified on an existing topic.
pub const KEYS_CONFIG: &[(&str, &str)] = &[
    ("cleanup.policy", "compact"),
    ("max.compaction.lag.ms", "43200000"),
    ("segment.ms", "3600000"),
    ("min.cleanable.dirty.ratio", "0.01"),
    ("delete.retention.ms", "86400000"),
];
/// Configuration keys compared on every existing topic.
const VERIFIED_KEYS: &[&str] = &["cleanup.policy"];
/// Configuration keys compared on an existing journal topic, besides [`VERIFIED_KEYS`].
const VERIFIED_JOURNAL_KEYS: &[&str] = &["retention.ms", "retention.bytes"];

/// Creates the agent type's seven topics with `partitions` partitions each, or
/// accepts those that exist if they are set up as they would be created.
///
/// Fails with [`StorageError::LayoutMismatch`] if any topic has a different
/// partition count, or if a topic that already existed has a different
/// `cleanup.policy`, or (the journal topic) `retention.ms` or `retention.bytes`.
pub async fn ensure_topics(
    cfg: &KafkaConfig,
    name: &str,
    partitions: i32,
) -> Result<TopicSet, StorageError> {
    if partitions < 1 {
        return Err(StorageError::Config(format!(
            "partition count must be positive, got {partitions}"
        )));
    }
    let topics = TopicSet::new(name);
    ensure_specs(cfg, &topics.specs(), partitions, Some(&topics.journal)).await?;
    Ok(topics)
}

/// Creates the cluster topic `truso.cluster` (compacted, one partition), or
/// accepts it if it exists with the same partition count and `cleanup.policy`.
///
/// Fails with [`StorageError::LayoutMismatch`] otherwise.
pub(crate) async fn ensure_cluster_topic(cfg: &KafkaConfig) -> Result<(), StorageError> {
    ensure_specs(cfg, &[(CLUSTER_TOPIC, CLUSTER_CONFIG)], 1, None).await
}

/// Creates `specs` with `partitions` partitions each and verifies the topics
/// that already existed; `journal` names the one whose retention is verified too.
async fn ensure_specs(
    cfg: &KafkaConfig,
    specs: &[TopicSpec<'_>],
    partitions: i32,
    journal: Option<&str>,
) -> Result<(), StorageError> {
    let admin: AdminClient<DefaultClientContext> = cfg.client_config().create().map_err(kafka)?;

    let brokers = {
        let c = cfg.clone();
        blocking(move || {
            let admin: AdminClient<DefaultClientContext> =
                c.client_config().create().map_err(kafka)?;
            let md = admin
                .inner()
                .fetch_metadata(None, REQUEST_TIMEOUT)
                .map_err(kafka)?;
            Ok(md.brokers().len())
        })
        .await?
    };
    let replication = if brokers == 1 { 1 } else { 3 };

    let requests: Vec<NewTopic<'_>> = specs
        .iter()
        .map(|(topic, configs)| {
            configs.iter().fold(
                NewTopic::new(topic, partitions, TopicReplication::Fixed(replication)),
                |t, (k, v)| t.set(k, v),
            )
        })
        .collect();
    let opts = AdminOptions::new().operation_timeout(Some(REQUEST_TIMEOUT));
    let mut existing = Vec::new();
    for result in admin.create_topics(&requests, &opts).await.map_err(kafka)? {
        match result {
            Ok(_) => {}
            Err((topic, RDKafkaErrorCode::TopicAlreadyExists)) => existing.push(topic),
            Err((topic, code)) => {
                return Err(StorageError::Fatal(format!("create topic {topic}: {code}")));
            }
        }
    }

    let deadline = Instant::now() + CREATE_PROPAGATION;
    for &(topic, _) in specs {
        let actual = loop {
            match topic_partitions(cfg, topic).await? {
                Some(n) => break n,
                None if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                None => {
                    return Err(StorageError::Fatal(format!(
                        "topic {topic} not visible after creation"
                    )));
                }
            }
        };
        if actual != partitions {
            return Err(StorageError::LayoutMismatch {
                object: topic.to_owned(),
                setting: "partitions".to_owned(),
                expected: partitions.to_string(),
                found: actual.to_string(),
            });
        }
    }

    let existing: Vec<_> = specs
        .iter()
        .filter(|(topic, _)| existing.iter().any(|e| e == topic))
        .collect();
    if existing.is_empty() {
        // The client refuses a describe request with no resources.
        return Ok(());
    }
    let resources: Vec<_> = existing
        .iter()
        .map(|(topic, _)| ResourceSpecifier::Topic(topic))
        .collect();
    let described = admin
        .describe_configs(&resources, &opts)
        .await
        .map_err(kafka)?;
    for (&&(topic, configs), result) in existing.iter().zip(described) {
        let resource = result
            .map_err(|code| StorageError::Fatal(format!("describe topic {topic}: {code}")))?;
        let keys = if journal == Some(topic) {
            [VERIFIED_KEYS, VERIFIED_JOURNAL_KEYS].concat()
        } else {
            VERIFIED_KEYS.to_vec()
        };
        for key in keys {
            let expected = configs
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| *v)
                .ok_or_else(|| StorageError::Fatal(format!("no {key} for topic {topic}")))?;
            let found = resource
                .get(key)
                .and_then(|e| e.value.as_deref())
                .unwrap_or_default();
            if found != expected {
                return Err(StorageError::LayoutMismatch {
                    object: topic.to_owned(),
                    setting: key.to_owned(),
                    expected: expected.to_owned(),
                    found: found.to_owned(),
                });
            }
        }
    }
    Ok(())
}

/// Partition count of an existing agent type's topics (read from its
/// commands topic). Fails with [`StorageError::Config`] if the topic does not exist.
pub async fn partition_count(cfg: &KafkaConfig, name: &str) -> Result<i32, StorageError> {
    find_partitions(cfg, name).await?.ok_or_else(|| {
        let topic = TopicSet::new(name).commands;
        StorageError::Config(format!("topic {topic} does not exist"))
    })
}

/// As [`partition_count`], but `None` if the commands topic does not exist.
pub(crate) async fn find_partitions(
    cfg: &KafkaConfig,
    name: &str,
) -> Result<Option<i32>, StorageError> {
    topic_partitions(cfg, &TopicSet::new(name).commands).await
}

/// Partition count of `topic`, or `None` if the cluster does not know it.
pub(crate) async fn topic_partitions(
    cfg: &KafkaConfig,
    topic: &str,
) -> Result<Option<i32>, StorageError> {
    let (cfg, topic) = (cfg.clone(), topic.to_owned());
    blocking(move || {
        let mut c = cfg.client_config();
        c.set("allow.auto.create.topics", "false");
        let admin: AdminClient<DefaultClientContext> = c.create().map_err(kafka)?;
        let md = admin
            .inner()
            .fetch_metadata(Some(&topic), REQUEST_TIMEOUT)
            .map_err(kafka)?;
        let Some(t) = md.topics().iter().find(|t| t.name() == topic) else {
            return Ok(None);
        };
        match t.error() {
            None => {
                let n = i32::try_from(t.partitions().len()).map_err(|_| {
                    StorageError::Fatal(format!("topic {topic}: too many partitions"))
                })?;
                Ok(Some(n))
            }
            Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART) => Ok(None),
            Some(e) => Err(StorageError::Fatal(format!(
                "metadata for {topic}: {}",
                RDKafkaErrorCode::from(e)
            ))),
        }
    })
    .await
}
