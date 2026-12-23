//! A client sending commands to an agent type and reading its outputs.

use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use truso_core::WaitId;
use truso_storage::{CommandSink, Storage, StorageError, headers};

/// Sends commands to an agent type and reads its committed outputs.
pub struct CommandClient {
    storage: Arc<dyn Storage>,
    name: String,
    sink: Arc<dyn CommandSink>,
}

impl CommandClient {
    /// A client for agent type `name` on `storage`.
    ///
    /// # Panics
    ///
    /// If the command sink cannot be created.
    pub fn new(storage: Arc<dyn Storage>, name: &str) -> CommandClient {
        let sink = storage.command_sink(name).expect("create command sink");
        CommandClient {
            storage,
            name: name.to_owned(),
            sink,
        }
    }

    /// Sends `command`, encoded as JSON, to `agent_id`.
    ///
    /// # Panics
    ///
    /// If the command cannot be encoded or sent.
    pub async fn send_json(&self, agent_id: &str, command: &impl Serialize) {
        let payload = serde_json::to_vec(command).expect("encode command");
        self.send_raw(agent_id, &payload).await;
    }

    /// Sends `payload` unchanged to `agent_id`, with default headers.
    ///
    /// # Panics
    ///
    /// If the command cannot be sent.
    pub async fn send_raw(&self, agent_id: &str, payload: &[u8]) {
        self.sink
            .send(agent_id, payload, &[])
            .await
            .expect("send command");
    }

    /// Sends `json` unchanged to `agent_id` with the header
    /// `truso-command-id: <command_id>`: a second command with an id the
    /// agent remembers is journaled as rejected. Returns the partition and
    /// offset of the command.
    pub async fn send_with_id(
        &self,
        agent_id: &str,
        json: &[u8],
        command_id: &str,
    ) -> Result<(i32, i64), StorageError> {
        let id = [(headers::COMMAND_ID, command_id)];
        self.sink.send(agent_id, json, &id).await
    }

    /// Orders the erasure of `agent_id`: sends it an empty command with the
    /// header `truso-control: erase`. Returns the partition and offset of
    /// the command.
    pub async fn erase(&self, agent_id: &str) -> Result<(i32, i64), StorageError> {
        let control = [(headers::CONTROL, headers::CONTROL_ERASE)];
        self.sink.send(agent_id, &[], &control).await
    }

    /// Orders the rebuild of `agent_id`'s context view: sends it an empty
    /// command with the header `truso-control: regenerate` and, if
    /// `generator` is given, `truso-generator: <generator>` (else the
    /// conversation policy's own summariser is used). Returns the partition
    /// and offset of the command.
    pub async fn regenerate(
        &self,
        agent_id: &str,
        generator: Option<&str>,
    ) -> Result<(i32, i64), StorageError> {
        let mut control = vec![(headers::CONTROL, headers::CONTROL_REGENERATE)];
        control.extend(generator.map(|name| (headers::GENERATOR, name)));
        self.sink.send(agent_id, &[], &control).await
    }

    /// Sends a human's reply to the wait `wait` of `agent_id`: `json` is the
    /// reply, as JSON, sent unchanged with the headers `truso-kind:
    /// human_input` and `truso-wait-id: <wait>`. The agent gets it if the
    /// wait is open and `json` is JSON; otherwise it is journaled as
    /// rejected. Returns the partition and offset of the command.
    pub async fn reply(
        &self,
        agent_id: &str,
        wait: &WaitId,
        json: &[u8],
    ) -> Result<(i32, i64), StorageError> {
        let reply = [
            (headers::KIND, headers::KIND_HUMAN_INPUT),
            (headers::WAIT_ID, wait.0.as_str()),
        ];
        self.sink.send(agent_id, json, &reply).await
    }

    /// Reads committed outputs from the first, decoded from JSON, as
    /// `(agent id, seq, output)` in the order read. Returns once `expected`
    /// outputs are read or `timeout` has elapsed, whichever comes first, so
    /// it may return fewer: the caller asserts the count.
    ///
    /// # Panics
    ///
    /// If the agent type's outputs cannot be read, or hold an output that
    /// does not decode as `T`.
    pub async fn outputs<T: DeserializeOwned>(
        &self,
        expected: usize,
        timeout: Duration,
    ) -> Vec<(String, u64, T)> {
        let mut tail = self
            .storage
            .outputs(&self.name)
            .await
            .expect("open outputs tail");
        let deadline = tokio::time::Instant::now() + timeout;
        let mut outputs = Vec::new();
        while outputs.len() < expected {
            match tokio::time::timeout_at(deadline, tail.next()).await {
                Ok(m) => {
                    let m = m.expect("read output");
                    let value = serde_json::from_slice(&m.payload).expect("decode output");
                    outputs.push((m.agent_id, m.seq, value));
                }
                Err(_) => break,
            }
        }
        outputs
    }
}
