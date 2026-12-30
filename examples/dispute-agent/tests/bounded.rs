//! [`Bounded`]: whatever a provider does, a call ends in time and the
//! runtime is not told to retry it.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dispute_agent::Bounded;
use serde_json::Map;
use truso_core::{Block, LlmOutput, LlmRequest, Message, Role, StopReason, Usage};
use truso_effects::{LlmError, LlmProvider};

/// Fails its first `failures` calls, asking for `retry_after`, then answers;
/// or never answers.
struct Flaky {
    failures: u32,
    retry_after: Option<Duration>,
    hangs: bool,
    calls: AtomicU32,
}

impl LlmProvider for Flaky {
    fn complete<'a>(
        &'a self,
        _: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if self.hangs {
                std::future::pending::<()>().await;
            }
            if call < self.failures {
                return Err(LlmError::Transient {
                    reason: "429 busy".to_owned(),
                    retry_after: self.retry_after,
                });
            }
            Ok(LlmOutput {
                message: Message {
                    role: Role::Assistant,
                    content: vec![Block::Text {
                        text: "fine".to_owned(),
                    }],
                },
                stop: StopReason::EndTurn,
                usage: Usage::default(),
                model: "m".to_owned(),
                latency_ms: 0,
            })
        })
    }
}

/// The result of one call within `total`, the attempts made, and the time.
async fn call(
    failures: u32,
    retry_after: Option<Duration>,
    hangs: bool,
    total: Duration,
) -> (Result<LlmOutput, LlmError>, u32, Duration) {
    let inner = Arc::new(Flaky {
        failures,
        retry_after,
        hangs,
        calls: AtomicU32::new(0),
    });
    let bounded = Bounded::new(inner.clone(), total);
    assert!(bounded.timeout() > total);
    let request = LlmRequest {
        model: "m".to_owned(),
        system: None,
        messages: vec![Message::user("?")],
        tools: Vec::new(),
        max_tokens: 1,
        params: Map::new(),
    };
    let started = Instant::now();
    let result = bounded.complete(&request).await;
    (
        result,
        inner.calls.load(Ordering::SeqCst),
        started.elapsed(),
    )
}

fn why(result: Result<LlmOutput, LlmError>) -> String {
    match result {
        Err(LlmError::Permanent(why)) => why,
        other => panic!("not a permanent failure: {other:?}"),
    }
}

#[tokio::test]
async fn a_failure_in_passing_is_retried() {
    let (result, calls, _) = call(2, None, false, Duration::from_secs(20)).await;
    assert_eq!(
        (result.unwrap().message.text().as_str(), calls),
        ("fine", 3)
    );
}

/// The lines a subscriber wrote.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Runs on one thread, which the subscriber is set for.
#[tokio::test]
async fn a_retry_is_logged_without_its_reason() {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    let (result, calls, _) = call(2, None, false, Duration::from_secs(20)).await;
    drop(guard);
    assert!(result.is_ok());
    assert_eq!(calls, 3);
    let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert_eq!(log.lines().count(), 2, "{log}");
    assert!(log.contains("attempt=1 wait=200ms"), "{log}");
    assert!(log.contains("attempt=2 wait=400ms"), "{log}");
    assert!(!log.contains("busy") && !log.contains("429"), "{log}");
}

#[tokio::test]
async fn a_call_without_an_answer_ends_in_time() {
    let (result, calls, took) = call(0, None, true, Duration::from_millis(300)).await;
    assert!(why(result).contains("no answer within 300ms"));
    assert_eq!(calls, 1);
    assert!(took < Duration::from_secs(5), "{took:?}");
}

/// A delay the provider asks for is not waited out if it leaves no time.
#[tokio::test]
async fn a_rate_limit_longer_than_the_time_left_ends_the_call_at_once() {
    let minute = Some(Duration::from_secs(60));
    let (result, calls, took) = call(9, minute, false, Duration::from_secs(20)).await;
    assert!(why(result).contains("429 busy"));
    assert_eq!(calls, 1);
    assert!(took < Duration::from_secs(5), "{took:?}");
}

#[tokio::test]
async fn the_last_attempt_is_final() {
    let (result, calls, _) = call(9, None, false, Duration::from_secs(60)).await;
    assert!(why(result).contains("failed 5 times"));
    assert_eq!(calls, 5);
}
