//! Executing the effects of committed steps, outside the Kafka transaction.
//!
//! An LLM call runs in its own task, so the processing loop never waits for
//! it. Its response goes back to the agent as an `llm_result` command on the
//! agent type's commands topic, in the partition the call's intent was
//! journaled in, where `step` journals it. Since misplaced commands are
//! dead-lettered (decision 023) that is the partition the agent id hashes to;
//! only a journal written before could hold an intent elsewhere, and a result
//! sent there is dead-lettered as misplaced. A call that fails for good (a permanent error, or transient
//! errors on every attempt) goes back the same way as an `llm_failed` command
//! carrying the error as its `truso-reason`. A call is executed at least once:
//! a call still pending when a partition is recovered is run again, and `step`
//! ignores any result or failure after the first.

use std::collections::HashSet;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::task::JoinSet;
use tracing::Instrument;
use truso_core::{AgentId, CallId, EffectRequest, LlmRequest, TEXT_CODEC};
use truso_effects::{LlmError, LlmProvider, LlmResponse};
use truso_journal::{CommandProducer, JournalError, KafkaConfig, headers};

use crate::RuntimeError;

/// Attempts at one LLM call while it fails with a transient error.
const MAX_LLM_ATTEMPTS: u32 = 5;
/// Pause after the first transient failure; doubled after each further one.
const LLM_RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// Runs the effects of one agent type.
pub(crate) struct Dispatcher {
    /// Agent type name, for logs.
    agent_type: String,
    /// The provider and the producer its results go out on; `None` if the
    /// node has no LLM provider.
    llm: Option<LlmExecutor>,
    /// Calls running in this process.
    in_flight: InFlight,
    /// Running calls. Dropping the dispatcher aborts them; their calls stay
    /// pending in the journal and are run again at the next recovery.
    tasks: JoinSet<()>,
    /// Whether the missing provider has been reported.
    reported_no_provider: bool,
}

/// What an LLM call task needs.
#[derive(Clone)]
struct LlmExecutor {
    provider: Arc<dyn LlmProvider>,
    producer: Arc<CommandProducer>,
}

impl Dispatcher {
    /// A dispatcher for agent type `agent_type`, sending results to its
    /// commands topic.
    pub fn new(
        kafka: &KafkaConfig,
        agent_type: &str,
        provider: Option<Arc<dyn LlmProvider>>,
    ) -> Result<Self, RuntimeError> {
        let llm = match provider {
            Some(provider) => Some(LlmExecutor {
                provider,
                producer: Arc::new(CommandProducer::new(kafka, agent_type)?),
            }),
            None => None,
        };
        Ok(Dispatcher {
            agent_type: agent_type.to_owned(),
            llm,
            in_flight: InFlight::default(),
            tasks: JoinSet::new(),
            reported_no_provider: false,
        })
    }

    /// Starts executing `effect` for `agent_id`, whose intent is journaled in
    /// `partition`, and returns without waiting for it. The result is sent to
    /// that partition. A call already running in this process is not started again.
    pub fn dispatch(&mut self, agent_id: &AgentId, partition: i32, effect: EffectRequest) {
        self.reap();
        let EffectRequest::Llm { call_id, request } = effect;
        let Some(llm) = self.llm.clone() else {
            if !self.reported_no_provider {
                self.reported_no_provider = true;
                tracing::error!(
                    agent_type = self.agent_type,
                    agent = %agent_id,
                    %call_id,
                    "no LLM provider configured; LLM calls stay pending"
                );
            }
            return;
        };
        let Some(guard) = self.in_flight.claim(&call_id) else {
            tracing::debug!(
                agent_type = self.agent_type,
                agent = %agent_id,
                %call_id,
                "LLM call already running; not starting it again"
            );
            return;
        };
        let span = tracing::info_span!(
            "llm_call",
            agent_type = self.agent_type,
            agent = %agent_id,
            %call_id
        );
        let agent_id = agent_id.clone();
        self.tasks.spawn(
            async move {
                let _guard = guard;
                run_llm_call(&llm, &agent_id, partition, &call_id, &request).await;
            }
            .instrument(span),
        );
    }

    /// Collects finished call tasks, so the set does not grow without bound.
    fn reap(&mut self) {
        while let Some(joined) = self.tasks.try_join_next() {
            if let Err(e) = joined {
                tracing::error!(agent_type = self.agent_type, error = %e, "LLM call task failed");
            }
        }
    }
}

/// Where the outcome of an LLM call goes: the agent type's commands topic.
trait OutcomeSink: Send + Sync {
    /// Sends one record keyed by `agent_id` to commands partition `partition`.
    fn send(
        &self,
        partition: i32,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> impl Future<Output = Result<(), JournalError>> + Send;
}

impl OutcomeSink for CommandProducer {
    async fn send(
        &self,
        partition: i32,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(), JournalError> {
        self.send_to_partition(partition, agent_id, payload, headers)
            .await
            .map(|_| ())
    }
}

/// Runs one LLM call and sends its outcome to the agent, in commands
/// partition `partition`: an `llm_result` with the response text, or an
/// `llm_failed` with the error once the call has failed for good. If the
/// send fails, the call stays pending and is run again at the next recovery.
async fn run_llm_call(
    llm: &LlmExecutor,
    agent_id: &AgentId,
    partition: i32,
    call_id: &CallId,
    req: &LlmRequest,
) {
    let outcome = complete_with_retry(llm.provider.as_ref(), req, LLM_RETRY_BACKOFF).await;
    send_outcome(llm.producer.as_ref(), agent_id, partition, call_id, outcome).await;
}

/// Sends the outcome of call `call_id` to `sink`.
async fn send_outcome(
    sink: &impl OutcomeSink,
    agent_id: &AgentId,
    partition: i32,
    call_id: &CallId,
    outcome: Result<LlmResponse, LlmError>,
) {
    let (kind, payload, reason) = match outcome {
        Ok(response) => (headers::KIND_LLM_RESULT, response.text.into_bytes(), None),
        Err(e) => {
            tracing::warn!(error = %e, "LLM call failed; sending the failure to the agent");
            (headers::KIND_LLM_FAILED, Vec::new(), Some(e.to_string()))
        }
    };
    let mut record_headers = vec![
        (headers::KIND, kind),
        (headers::CALL_ID, call_id.as_str()),
        (headers::CODEC, TEXT_CODEC),
    ];
    if let Some(reason) = &reason {
        record_headers.push((headers::REASON, reason));
    }
    let sent = sink
        .send(partition, agent_id.as_str(), &payload, &record_headers)
        .await;
    if let Err(e) = sent {
        tracing::warn!(error = %e, kind, "sending the LLM call outcome failed; the call stays pending");
    }
}

/// Calls `provider`, retrying transient errors with exponential backoff
/// starting at `backoff`, for at most [`MAX_LLM_ATTEMPTS`] attempts. Returns
/// the last error if a permanent error occurs or every attempt fails.
async fn complete_with_retry(
    provider: &dyn LlmProvider,
    req: &LlmRequest,
    backoff: Duration,
) -> Result<LlmResponse, LlmError> {
    let mut attempt = 1;
    let mut pause = backoff;
    loop {
        match provider.complete(req).await {
            Err(LlmError::Transient(reason)) if attempt < MAX_LLM_ATTEMPTS => {
                tracing::warn!(attempt, %reason, "transient LLM error; retrying");
                tokio::time::sleep(pause).await;
                pause *= 2;
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// The ids of the calls running in this process.
#[derive(Clone, Default)]
struct InFlight(Arc<Mutex<HashSet<CallId>>>);

impl InFlight {
    /// Marks `call_id` as running until the returned guard is dropped, or
    /// returns `None` if it is already running.
    fn claim(&self, call_id: &CallId) -> Option<InFlightGuard> {
        let mut ids = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        ids.insert(call_id.clone()).then(|| InFlightGuard {
            set: self.clone(),
            call_id: call_id.clone(),
        })
    }
}

/// Keeps a call marked as running; dropping it clears the mark.
struct InFlightGuard {
    set: InFlight,
    call_id: CallId,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut ids = self.set.0.lock().unwrap_or_else(PoisonError::into_inner);
        ids.remove(&self.call_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// A provider returning scripted results, then transient errors.
    #[derive(Default)]
    struct Scripted {
        results: Mutex<VecDeque<Result<LlmResponse, LlmError>>>,
        calls: AtomicU32,
    }

    impl Scripted {
        fn new(results: impl IntoIterator<Item = Result<LlmResponse, LlmError>>) -> Self {
            Scripted {
                results: Mutex::new(results.into_iter().collect()),
                calls: AtomicU32::new(0),
            }
        }
    }

    impl LlmProvider for Scripted {
        fn complete<'a>(
            &'a self,
            _req: &'a LlmRequest,
        ) -> Pin<Box<dyn Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let next = self.results.lock().unwrap().pop_front();
            Box::pin(async move { next.unwrap_or(Err(LlmError::Transient("down".into()))) })
        }
    }

    fn req() -> LlmRequest {
        LlmRequest {
            model: "m".into(),
            prompt: "p".into(),
        }
    }

    fn ok(text: &str) -> Result<LlmResponse, LlmError> {
        Ok(LlmResponse { text: text.into() })
    }

    fn transient() -> Result<LlmResponse, LlmError> {
        Err(LlmError::Transient("busy".into()))
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_are_retried_until_success() {
        let p = Scripted::new([transient(), transient(), ok("yes")]);
        let started = tokio::time::Instant::now();
        let r = complete_with_retry(&p, &req(), LLM_RETRY_BACKOFF).await;
        assert_eq!(r, ok("yes"));
        assert_eq!(p.calls.load(Ordering::SeqCst), 3);
        // 100 ms, then 200 ms.
        assert_eq!(started.elapsed(), Duration::from_millis(300));
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_error_is_not_retried() {
        let p = Scripted::new([Err(LlmError::Permanent("bad".into())), ok("never")]);
        let r = complete_with_retry(&p, &req(), LLM_RETRY_BACKOFF).await;
        assert_eq!(r, Err(LlmError::Permanent("bad".into())));
        assert_eq!(p.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_give_up_after_five_attempts() {
        let p = Scripted::default();
        let r = complete_with_retry(&p, &req(), LLM_RETRY_BACKOFF).await;
        assert!(matches!(r, Err(LlmError::Transient(_))), "{r:?}");
        assert_eq!(p.calls.load(Ordering::SeqCst), MAX_LLM_ATTEMPTS);
    }

    /// A record sent to a [`Recorded`] sink: partition, key, payload, headers.
    type SentRecord = (i32, String, Vec<u8>, Vec<(String, String)>);

    /// A sink that keeps what it is sent.
    #[derive(Default)]
    struct Recorded(Mutex<Vec<SentRecord>>);

    impl OutcomeSink for Recorded {
        async fn send(
            &self,
            partition: i32,
            agent_id: &str,
            payload: &[u8],
            headers: &[(&str, &str)],
        ) -> Result<(), JournalError> {
            let headers = headers
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            self.0.lock().unwrap().push((
                partition,
                agent_id.to_owned(),
                payload.to_vec(),
                headers,
            ));
            Ok(())
        }
    }

    /// Runs one call against `provider` and returns what was sent.
    async fn outcome_of(provider: &Scripted) -> Vec<SentRecord> {
        let sink = Recorded::default();
        let outcome = complete_with_retry(provider, &req(), LLM_RETRY_BACKOFF).await;
        send_outcome(&sink, &AgentId::from("a"), 4, &CallId::from("a:2"), outcome).await;
        sink.0.into_inner().unwrap()
    }

    fn header<'a>(record: &'a SentRecord, name: &str) -> Option<&'a str> {
        record
            .3
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_call_sends_llm_failed() {
        let p = Scripted::default();
        let sent = outcome_of(&p).await;
        assert_eq!(p.calls.load(Ordering::SeqCst), MAX_LLM_ATTEMPTS);
        assert_eq!(sent.len(), 1);
        let record = &sent[0];
        assert_eq!((record.0, record.1.as_str()), (4, "a"));
        assert!(record.2.is_empty());
        assert_eq!(
            header(record, headers::KIND),
            Some(headers::KIND_LLM_FAILED)
        );
        assert_eq!(header(record, headers::CALL_ID), Some("a:2"));
        assert_eq!(
            header(record, headers::REASON),
            Some("transient LLM error: down")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_error_sends_llm_failed_at_once() {
        let p = Scripted::new([Err(LlmError::Permanent("bad".into())), ok("never")]);
        let sent = outcome_of(&p).await;
        assert_eq!(p.calls.load(Ordering::SeqCst), 1);
        assert_eq!(sent.len(), 1);
        assert_eq!(
            header(&sent[0], headers::KIND),
            Some(headers::KIND_LLM_FAILED)
        );
        assert_eq!(
            header(&sent[0], headers::REASON),
            Some("permanent LLM error: bad")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn successful_call_sends_llm_result() {
        let p = Scripted::new([transient(), ok("yes")]);
        let sent = outcome_of(&p).await;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].2, b"yes");
        assert_eq!(
            header(&sent[0], headers::KIND),
            Some(headers::KIND_LLM_RESULT)
        );
        assert_eq!(header(&sent[0], headers::REASON), None);
    }

    #[test]
    fn a_running_call_cannot_be_claimed_again_until_it_ends() {
        let in_flight = InFlight::default();
        let (a, b) = (CallId::from("a:2"), CallId::from("b:2"));
        let guard = in_flight.claim(&a).expect("first claim");
        assert!(in_flight.claim(&a).is_none());
        assert!(in_flight.claim(&b).is_some());
        drop(guard);
        assert!(in_flight.claim(&a).is_some());
    }
}
