//! Executing the effects of committed steps, outside the Kafka transaction.
//!
//! An LLM call runs in its own task, so the processing loop never waits for
//! it. Its response goes back to the agent as an `llm_result` command on the
//! agent type's commands topic, in the partition the call's intent was
//! journaled in (not the partition the agent id hashes to, which differs if
//! the agent's commands were produced with another partitioner), where `step`
//! journals it. A call is executed
//! at least once: a call still pending when a partition is recovered is run
//! again, and `step` ignores any result after the first.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::task::JoinSet;
use tracing::Instrument;
use truso_core::{AgentId, CallId, EffectRequest, LlmRequest, TEXT_CODEC};
use truso_effects::{LlmError, LlmProvider, LlmResponse};
use truso_journal::{CommandProducer, KafkaConfig, headers};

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

/// Runs one LLM call and sends its response to the agent, in commands
/// partition `partition`. On failure the call is left pending: it is run
/// again at the next recovery.
async fn run_llm_call(
    llm: &LlmExecutor,
    agent_id: &AgentId,
    partition: i32,
    call_id: &CallId,
    req: &LlmRequest,
) {
    let response = match complete_with_retry(llm.provider.as_ref(), req, LLM_RETRY_BACKOFF).await {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(error = %e, "LLM call failed; it stays pending");
            return;
        }
    };
    let sent = llm
        .producer
        .send_to_partition(
            partition,
            agent_id.as_str(),
            response.text.as_bytes(),
            &[
                (headers::KIND, headers::KIND_LLM_RESULT),
                (headers::CALL_ID, call_id.as_str()),
                (headers::CODEC, TEXT_CODEC),
            ],
        )
        .await;
    if let Err(e) = sent {
        tracing::warn!(error = %e, "sending the LLM result failed; the call stays pending");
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
    use std::future::Future;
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
