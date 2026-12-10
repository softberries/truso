//! Topic names, creation and partition counts.

use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::types::RDKafkaRespErr;

use crate::JournalError;
use crate::config::KafkaConfig;
use crate::error::{blocking, kafka};

/// Timeout of one metadata or admin request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long `ensure_topics` waits for newly created topics to appear in metadata.
const CREATE_PROPAGATION: Duration = Duration::from_secs(10);

/// The five co-partitioned topics of one agent type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicSet {
    /// `truso.<name>.commands`: inputs, keyed by agent id.
    pub commands: String,
    /// `truso.<name>.journal`: the source of truth, kept forever.
    pub journal: String,
    /// `truso.<name>.snapshots`: compacted state snapshots.
    pub snapshots: String,
    /// `truso.<name>.outputs`: committed outputs.
    pub outputs: String,
    /// `truso.<name>.timers`: compacted timers.
    pub timers: String,
}

impl TopicSet {
    /// Topic names for agent type `name`.
    pub fn new(name: &str) -> Self {
        let t = |suffix: &str| format!("truso.{name}.{suffix}");
        TopicSet {
            commands: t("commands"),
            journal: t("journal"),
            snapshots: t("snapshots"),
            outputs: t("outputs"),
            timers: t("timers"),
        }
    }

    /// All five names, in declaration order.
    fn all(&self) -> [&str; 5] {
        [
            &self.commands,
            &self.journal,
            &self.snapshots,
            &self.outputs,
            &self.timers,
        ]
    }
}

/// Creates the agent type's five topics with `partitions` partitions each, or
/// accepts them if they exist. Fails with [`JournalError::PartitionMismatch`]
/// if any of them has a different partition count.
pub async fn ensure_topics(
    cfg: &KafkaConfig,
    name: &str,
    partitions: i32,
) -> Result<TopicSet, JournalError> {
    if partitions < 1 {
        return Err(JournalError::Config(format!(
            "partition count must be positive, got {partitions}"
        )));
    }
    let topics = TopicSet::new(name);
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

    let new = |topic, configs: &[(&'static str, &'static str)]| {
        configs.iter().fold(
            NewTopic::new(topic, partitions, TopicReplication::Fixed(replication)),
            |t, (k, v)| t.set(k, v),
        )
    };
    let compact = [("cleanup.policy", "compact")];
    let requests = [
        new(
            &topics.commands,
            &[("message.timestamp.type", "LogAppendTime")],
        ),
        new(
            &topics.journal,
            &[
                ("retention.ms", "-1"),
                ("retention.bytes", "-1"),
                ("cleanup.policy", "delete"),
            ],
        ),
        new(&topics.snapshots, &compact),
        new(&topics.outputs, &[]),
        new(&topics.timers, &compact),
    ];
    let opts = AdminOptions::new().operation_timeout(Some(REQUEST_TIMEOUT));
    for result in admin.create_topics(&requests, &opts).await.map_err(kafka)? {
        match result {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((topic, code)) => {
                return Err(JournalError::Fatal(format!("create topic {topic}: {code}")));
            }
        }
    }

    let deadline = Instant::now() + CREATE_PROPAGATION;
    for topic in topics.all() {
        let actual = loop {
            match topic_partitions(cfg, topic).await? {
                Some(n) => break n,
                None if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                None => {
                    return Err(JournalError::Fatal(format!(
                        "topic {topic} not visible after creation"
                    )));
                }
            }
        };
        if actual != partitions {
            return Err(JournalError::PartitionMismatch {
                topic: topic.to_owned(),
                expected: partitions,
                actual,
            });
        }
    }
    Ok(topics)
}

/// Partition count of an existing agent type's topics (read from its
/// commands topic). Fails with [`JournalError::Config`] if the topic does not exist.
pub async fn partition_count(cfg: &KafkaConfig, name: &str) -> Result<i32, JournalError> {
    let topic = TopicSet::new(name).commands;
    topic_partitions(cfg, &topic)
        .await?
        .ok_or_else(|| JournalError::Config(format!("topic {topic} does not exist")))
}

/// Partition count of `topic`, or `None` if the cluster does not know it.
pub(crate) async fn topic_partitions(
    cfg: &KafkaConfig,
    topic: &str,
) -> Result<Option<i32>, JournalError> {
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
                    JournalError::Fatal(format!("topic {topic}: too many partitions"))
                })?;
                Ok(Some(n))
            }
            Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART) => Ok(None),
            Some(e) => Err(JournalError::Fatal(format!(
                "metadata for {topic}: {}",
                RDKafkaErrorCode::from(e)
            ))),
        }
    })
    .await
}
