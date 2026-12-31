//! A deterministic LLM provider for tests and examples.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use truso_core::{Block, LlmOutput, LlmRequest, Message, Role, StopReason, Usage};

use crate::llm::{LlmError, LlmProvider};

/// An LLM that answers one text block `"echo: <text>"`, where `<text>` is
/// the text of the request's last user message, ends its turn, reports no
/// token usage and names the model requested. Counts the calls it receives.
/// It answers at once, or after a set delay ([`FakeLlm::with_delay`]).
#[derive(Debug, Default)]
pub struct FakeLlm {
    calls: AtomicU64,
    /// Time each call takes; zero answers at once.
    delay: Duration,
}

impl FakeLlm {
    /// A fake LLM that has received no calls.
    pub fn new() -> Self {
        FakeLlm::default()
    }

    /// A fake LLM that has received no calls and answers each one `delay`
    /// after it was made, as a real model takes time to answer. A zero
    /// `delay` is [`FakeLlm::new`]. With a non-zero one, calls need a Tokio
    /// runtime with its timer enabled.
    pub fn with_delay(delay: Duration) -> Self {
        FakeLlm {
            delay,
            ..FakeLlm::default()
        }
    }

    /// Number of calls received so far.
    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }
}

impl LlmProvider for FakeLlm {
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let asked = req
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::User)
            .map(Message::text)
            .unwrap_or_default();
        let output = LlmOutput {
            message: Message {
                role: Role::Assistant,
                content: vec![Block::Text {
                    text: format!("echo: {asked}"),
                }],
            },
            stop: StopReason::EndTurn,
            usage: Usage::default(),
            model: req.model.clone(),
            latency_ms: 0,
        };
        let delay = self.delay;
        Box::pin(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            Ok(output)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{Instant, timeout};

    #[tokio::test]
    async fn fake_llm_echoes_and_counts() {
        let llm = FakeLlm::new();
        let output = llm
            .complete(&LlmRequest::prompt("fake", "hi", 16))
            .await
            .unwrap();
        assert_eq!(
            output,
            LlmOutput {
                message: Message {
                    role: Role::Assistant,
                    content: vec![Block::Text {
                        text: "echo: hi".into()
                    }],
                },
                stop: StopReason::EndTurn,
                usage: Usage::default(),
                model: "fake".into(),
                latency_ms: 0,
            }
        );
        assert_eq!(llm.calls(), 1);
    }

    #[tokio::test]
    async fn fake_llm_echoes_the_last_user_message() {
        let llm = FakeLlm::new();
        let mut req = LlmRequest::prompt("fake", "first", 16);
        req.messages.push(Message {
            role: Role::Assistant,
            content: vec![Block::Text {
                text: "reply".into(),
            }],
        });
        req.messages.push(Message::user("second"));
        let output = llm.complete(&req).await.unwrap();
        assert_eq!(output.message.text(), "echo: second");
    }

    #[tokio::test(start_paused = true)]
    async fn fake_llm_with_delay_answers_after_the_delay() {
        let delay = Duration::from_secs(3);
        let just_before = delay - Duration::from_millis(1);
        let llm = FakeLlm::with_delay(delay);
        let req = LlmRequest::prompt("fake", "hi", 16);
        let start = Instant::now();
        let mut answer = llm.complete(&req);
        assert!(
            timeout(just_before, &mut answer).await.is_err(),
            "answered before the delay"
        );
        assert_eq!(start.elapsed(), just_before);
        let output = answer.await.unwrap();
        assert_eq!(start.elapsed(), delay);
        assert_eq!(output.message.text(), "echo: hi");
        assert_eq!(llm.calls(), 1);
    }
}
