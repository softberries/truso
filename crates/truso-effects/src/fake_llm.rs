//! A deterministic LLM provider for tests and examples.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};

use truso_core::LlmRequest;

use crate::llm::{LlmError, LlmProvider, LlmResponse};

/// An LLM that answers `"echo: <prompt>"` and counts the calls it receives.
#[derive(Debug, Default)]
pub struct FakeLlm {
    calls: AtomicU64,
}

impl FakeLlm {
    /// A fake LLM that has received no calls.
    pub fn new() -> Self {
        FakeLlm::default()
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
    ) -> Pin<Box<dyn Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let text = format!("echo: {}", req.prompt);
        Box::pin(async move { Ok(LlmResponse { text }) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(prompt: &str) -> LlmRequest {
        LlmRequest {
            model: "fake".into(),
            prompt: prompt.into(),
        }
    }

    #[tokio::test]
    async fn fake_llm_echoes_and_counts() {
        let llm = FakeLlm::new();
        assert_eq!(llm.complete(&req("hi")).await.unwrap().text, "echo: hi");
        assert_eq!(llm.calls(), 1);
    }
}
