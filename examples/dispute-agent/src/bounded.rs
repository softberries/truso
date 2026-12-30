//! A bound on how long an LLM call may take, retries included.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::{Instant, sleep, timeout_at};
use truso_core::{LlmOutput, LlmRequest};
use truso_effects::{LlmError, LlmProvider};

/// Most attempts at one call.
const ATTEMPTS: u32 = 5;

/// Pause after the first failed attempt; doubled after each further one.
const BACKOFF: Duration = Duration::from_millis(200);

/// Gives up on a call after a total time, for an app that would rather hand
/// a case to a person than wait.
///
/// A provider's own timeout bounds one attempt only: the runtime makes
/// several, and before each waits as long as the provider asked it to. This
/// provider makes the attempts itself, and reports a call that failed or ran
/// out of time as [`LlmError::Permanent`], which the runtime does not retry.
/// A call run again after a crash starts with the whole time.
///
/// It logs each retry with its number and the wait before it, and never the
/// reason: a provider's error text may quote the request.
pub struct Bounded {
    inner: Arc<dyn LlmProvider>,
    total: Duration,
}

impl Bounded {
    /// Calls `inner`, for at most `total` per call.
    pub fn new(inner: Arc<dyn LlmProvider>, total: Duration) -> Bounded {
        Bounded { inner, total }
    }

    async fn call(&self, req: &LlmRequest) -> Result<LlmOutput, LlmError> {
        let deadline = Instant::now() + self.total;
        let gave_up =
            |last: &str| LlmError::Permanent(format!("no answer within {:?}; {last}", self.total));
        let mut pause = BACKOFF;
        let mut last = "the first attempt was still running".to_owned();
        for attempt in 1.. {
            let Ok(result) = timeout_at(deadline, self.inner.complete(req)).await else {
                return Err(gave_up(&last));
            };
            let (reason, retry_after) = match result {
                Err(LlmError::Transient {
                    reason,
                    retry_after,
                }) => (reason, retry_after),
                other => return other,
            };
            if attempt == ATTEMPTS {
                return Err(LlmError::Permanent(format!(
                    "failed {ATTEMPTS} times; last: {reason}"
                )));
            }
            last = format!("last failure: {reason}");
            let wait = pause.max(retry_after.unwrap_or_default());
            // Waiting for an attempt that cannot be made helps nobody.
            if wait >= deadline.saturating_duration_since(Instant::now()) {
                return Err(gave_up(&last));
            }
            tracing::warn!(attempt, ?wait, "LLM call failed in passing; retrying");
            sleep(wait).await;
            pause *= 2;
        }
        unreachable!("the last attempt returns")
    }
}

impl LlmProvider for Bounded {
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        Box::pin(self.call(req))
    }

    /// Over the total time, so that the runtime never cuts a call off, which
    /// it would retry.
    fn timeout(&self) -> Duration {
        self.total + Duration::from_secs(5)
    }
}
