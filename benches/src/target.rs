//! What the load driver sends commands to: a Truso agent type, or the
//! baseline service.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::{Context, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use truso_storage::{BoxFuture, CommandSink, OutputSource, Storage, headers};

use crate::agent::{Cmd, FailedOutput, Output};

/// Completions buffered between a target and who follows it.
const BUFFER: usize = 1024;
/// How long one request to the baseline may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
/// How long to wait for the previous follower to let go of the outputs.
const TAIL_TIMEOUT: Duration = Duration::from_secs(10);

/// The work a command asks for; see [`crate::agent`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A plain step.
    Step,
    /// A step with one LLM call.
    Ask,
    /// An LLM call, the tool and an LLM call.
    Flow,
}

/// A command that completed.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Done {
    /// The command's marker.
    pub marker: String,
    /// The agent's counter after it.
    pub value: i64,
}

/// Something that carries out commands.
pub trait Target: Send + Sync {
    /// Sends the command `marker` to `agent`. An `Err` does not mean that
    /// the command was not carried out.
    fn send(&self, agent: &str, kind: Kind, marker: &str) -> BoxFuture<'_, anyhow::Result<()>>;

    /// The completions from here on. One receiver at a time: a call after
    /// the previous receiver was dropped goes on where that one stopped.
    /// The channel closes if following fails; see [`Target::notes`].
    fn completions(&self) -> BoxFuture<'_, anyhow::Result<mpsc::Receiver<Done>>>;

    /// The agent's counter, or `None` if the target has no such query.
    fn value(&self, agent: &str) -> BoxFuture<'_, anyhow::Result<Option<i64>>>;

    /// Whether a send succeeds only once its command has completed; the
    /// completion may then still be on its way through the channel.
    fn completes_on_send(&self) -> bool {
        false
    }

    /// Commands that ended as a [`FailedOutput`] since the target was made.
    /// Neither a completion nor proof that a call had no effect.
    fn failed_outputs(&self) -> u64 {
        0
    }

    /// Outputs that could not be read since the target was made; one of them
    /// may have been a completion.
    fn unreadable_outputs(&self) -> u64 {
        0
    }

    /// What went wrong other than a send, since the target was made.
    fn notes(&self) -> Vec<String> {
        Vec::new()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What the outputs held that is not a completion.
#[derive(Default)]
struct Trouble {
    failed: u64,
    unreadable: u64,
    ended: Option<String>,
}

type Tail = Option<Box<dyn OutputSource>>;

/// A Truso agent type running the [bench agent](crate::agent).
pub struct TrusoTarget {
    storage: Arc<dyn Storage>,
    name: String,
    sink: Arc<dyn CommandSink>,
    /// Held by the task that follows the outputs; kept from one follower to
    /// the next, which would otherwise start at the first output again.
    tail: Arc<tokio::sync::Mutex<Tail>>,
    trouble: Arc<Mutex<Trouble>>,
}

impl TrusoTarget {
    /// The agent type `name` on `storage`.
    ///
    /// # Errors
    ///
    /// If the storage refuses the name.
    pub fn new(storage: Arc<dyn Storage>, name: &str) -> anyhow::Result<TrusoTarget> {
        Ok(TrusoTarget {
            sink: storage.command_sink(name)?,
            storage,
            name: name.to_owned(),
            tail: Arc::default(),
            trouble: Arc::default(),
        })
    }
}

/// Passes completions from `tail` to `tx` until the receiver is dropped or
/// the outputs cannot be read.
async fn follow(tail: &mut Tail, tx: &mpsc::Sender<Done>, trouble: &Mutex<Trouble>) {
    let Some(source) = tail else { return };
    // The place in the channel first, so that no output is taken from the
    // source for a receiver that is gone.
    while let Ok(place) = tx.reserve().await {
        let next = tokio::select! {
            () = tx.closed() => return,
            next = source.next() => next,
        };
        let payload = match next {
            Ok(output) => output.payload,
            Err(e) => {
                lock(trouble).ended = Some(format!("cannot follow the outputs: {e}"));
                *tail = None;
                return;
            }
        };
        // An `Output` is also a `FailedOutput`, so it is tried first.
        if let Ok(Output { marker, value }) = serde_json::from_slice(&payload) {
            place.send(Done { marker, value });
        } else if serde_json::from_slice::<FailedOutput>(&payload).is_ok() {
            lock(trouble).failed += 1;
        } else {
            lock(trouble).unreadable += 1;
        }
    }
}

impl Target for TrusoTarget {
    fn send(&self, agent: &str, kind: Kind, marker: &str) -> BoxFuture<'_, anyhow::Result<()>> {
        let (agent, marker) = (agent.to_owned(), marker.to_owned());
        Box::pin(async move {
            let id = marker.clone();
            let command = match kind {
                Kind::Step => Cmd::Step { marker },
                Kind::Ask => Cmd::Ask { marker },
                Kind::Flow => Cmd::Flow { marker },
            };
            let payload = serde_json::to_vec(&command)?;
            self.sink
                .send(&agent, &payload, &[(headers::COMMAND_ID, &id)])
                .await
                .context("cannot send a command")?;
            Ok(())
        })
    }

    fn completions(&self) -> BoxFuture<'_, anyhow::Result<mpsc::Receiver<Done>>> {
        Box::pin(async move {
            let tail = Arc::clone(&self.tail).lock_owned();
            let mut tail = tokio::time::timeout(TAIL_TIMEOUT, tail)
                .await
                .context("the completions are already followed")?;
            if tail.is_none() {
                *tail = Some(self.storage.outputs(&self.name).await?);
            }
            let (tx, rx) = mpsc::channel(BUFFER);
            let trouble = Arc::clone(&self.trouble);
            tokio::spawn(async move { follow(&mut tail, &tx, &trouble).await });
            Ok(rx)
        })
    }

    fn value(&self, _agent: &str) -> BoxFuture<'_, anyhow::Result<Option<i64>>> {
        Box::pin(async { Ok(None) })
    }

    fn failed_outputs(&self) -> u64 {
        lock(&self.trouble).failed
    }

    fn unreadable_outputs(&self) -> u64 {
        lock(&self.trouble).unreadable
    }

    fn notes(&self) -> Vec<String> {
        let trouble = lock(&self.trouble);
        let count = |n: u64, what: &str| (n > 0).then(|| format!("{n} {what}"));
        [
            count(
                trouble.failed,
                "commands failed: a call ended without a result",
            ),
            count(trouble.unreadable, "outputs could not be read"),
            trouble.ended.clone(),
        ]
        .into_iter()
        .flatten()
        .collect()
    }
}

/// The [baseline service](crate::naive). A command completes when its
/// request is answered, so a send lasts as long as the command.
pub struct HttpTarget {
    client: reqwest::Client,
    /// `<host>:<port>`; another one after the service was restarted.
    address: Mutex<String>,
    completions: Mutex<Option<mpsc::Sender<Done>>>,
}

impl HttpTarget {
    /// The service at `address`, `<host>:<port>`.
    ///
    /// # Errors
    ///
    /// If the HTTP client cannot be built.
    pub fn new(address: String) -> anyhow::Result<HttpTarget> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("cannot build the HTTP client")?;
        Ok(HttpTarget {
            client,
            address: Mutex::new(address),
            completions: Mutex::default(),
        })
    }

    /// Sends what follows to the service at `address`.
    pub fn set_address(&self, address: String) {
        *lock(&self.address) = address;
    }

    /// The answer to `request`. An error names neither the URL, which holds
    /// the agent id, nor the body.
    async fn answer(&self, request: reqwest::RequestBuilder) -> anyhow::Result<Vec<u8>> {
        let response = request
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("no answer from the service")?;
        let status = response.status();
        ensure!(status.is_success(), "the service answered {status}");
        let body = response
            .bytes()
            .await
            .map_err(reqwest::Error::without_url)
            .context("the answer of the service broke off")?;
        Ok(body.to_vec())
    }

    fn agent_url(&self, agent: &str) -> String {
        format!("http://{}/agents/{agent}", lock(&self.address))
    }
}

impl Target for HttpTarget {
    fn send(&self, agent: &str, kind: Kind, marker: &str) -> BoxFuture<'_, anyhow::Result<()>> {
        let work = match kind {
            Kind::Step => "step",
            Kind::Ask => "ask",
            Kind::Flow => "flow",
        };
        let request = self
            .client
            .post(format!("{}/{work}", self.agent_url(agent)))
            .body(json!({ "marker": marker }).to_string());
        Box::pin(async move {
            let answer = self.answer(request).await?;
            let done: Done = serde_json::from_slice(&answer).context("unreadable answer")?;
            let completions = lock(&self.completions).clone();
            if let Some(tx) = completions {
                // Fails only if nobody follows the completions any more.
                let _ = tx.send(done).await;
            }
            Ok(())
        })
    }

    fn completions(&self) -> BoxFuture<'_, anyhow::Result<mpsc::Receiver<Done>>> {
        let (tx, rx) = mpsc::channel(BUFFER);
        *lock(&self.completions) = Some(tx);
        Box::pin(async move { Ok(rx) })
    }

    fn completes_on_send(&self) -> bool {
        true
    }

    fn value(&self, agent: &str) -> BoxFuture<'_, anyhow::Result<Option<i64>>> {
        let request = self.client.get(self.agent_url(agent));
        Box::pin(async move {
            let answer: Value = serde_json::from_slice(&self.answer(request).await?)
                .context("unreadable answer")?;
            let value = answer["value"].as_i64().context("unreadable answer")?;
            Ok(Some(value))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use truso_storage::{OutputMessage, StorageError};

    use super::*;

    /// Yields the payloads, then fails.
    struct Payloads(VecDeque<&'static str>);

    impl OutputSource for Payloads {
        fn next(&mut self) -> BoxFuture<'_, Result<OutputMessage, StorageError>> {
            let next = self.0.pop_front().map(|payload| OutputMessage {
                agent_id: "a".to_owned(),
                seq: 1,
                payload: payload.into(),
                codec: "json".to_owned(),
                partition: 0,
                offset: 0,
            });
            Box::pin(async move { next.ok_or_else(|| StorageError::Fatal("gone".to_owned())) })
        }
    }

    #[tokio::test]
    async fn only_an_output_with_a_value_is_a_completion_and_a_new_follower_goes_on() {
        let payloads = [
            r#"{"marker":"failed"}"#,
            r#"{"marker":"x","value":1}"#,
            r#"{"marker":"y","value":2}"#,
            "?",
        ];
        let mut tail: Tail = Some(Box::new(Payloads(payloads.into())));
        let trouble = Mutex::default();
        let done = |marker: &str, value| {
            let marker = marker.to_owned();
            Some(Done { marker, value })
        };

        // The channel holds one, so the first follower takes no more.
        let (tx, mut rx) = mpsc::channel(1);
        tokio::select! {
            () = follow(&mut tail, &tx, &trouble) => panic!("ended"),
            first = async { let first = rx.recv().await; drop(rx); first } => {
                assert_eq!(first, done("x", 1));
            }
        }
        assert_eq!(lock(&trouble).failed, 1);

        let (tx, mut rx) = mpsc::channel(4);
        follow(&mut tail, &tx, &trouble).await;
        drop(tx);
        assert_eq!(rx.recv().await, done("y", 2));
        assert_eq!(rx.recv().await, None);
        assert!(tail.is_none());
        let trouble = lock(&trouble);
        assert_eq!((trouble.failed, trouble.unreadable), (1, 1));
        assert!(trouble.ended.as_ref().is_some_and(|e| e.contains("gone")));
    }
}
