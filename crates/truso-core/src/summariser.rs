//! How an agent type's conversation is summarised: the [`Summariser`] that
//! writes and reads the summary, and the [`ConversationPolicy`] that says
//! when to compact.

use crate::agent::{LlmOutput, LlmRequest, Message};
use std::fmt;
use std::sync::Arc;

/// Writes and reads the summary of a conversation's older turns. Runs inside `step`: pure and deterministic.
///
/// Every method is called with panics caught; a panic never rejects the
/// agent's input, but its message may be printed by the process's panic
/// hook, so never panic with text derived from the turns or the summary.
pub trait Summariser: Send + Sync + 'static {
    /// The summariser's name, recorded as the view's `generator`.
    fn name(&self) -> &str;
    /// The LLM request that summarises `turns`, folding in the `previous`
    /// summary if there is one.
    fn request(&self, previous: Option<&str>, turns: &[Message]) -> LlmRequest;
    /// The summary in the output of a summary call; `None` if the output is
    /// unusable.
    fn summary(&self, output: &LlmOutput) -> Option<String>;
    /// How `summary` appears in the system text of a conversation call.
    fn render(&self, summary: &str) -> String;
}

/// The summary as it appears in the system text without a policy: "Summary of the earlier conversation:\n{summary}".
pub fn render_summary(summary: &str) -> String {
    format!("Summary of the earlier conversation:\n{summary}")
}

/// The default of [`ConversationPolicy::keep_recent`].
pub const DEFAULT_KEEP_RECENT: usize = 8;

/// When and how an agent type's conversation is compacted. With both limits `None` nothing is compacted.
/// Debug (hand-written) prints the limits and the summariser's name.
#[derive(Clone)]
pub struct ConversationPolicy {
    /// Compact when the last conversation call read at least this many
    /// input tokens.
    pub max_input_tokens: Option<u64>,
    /// Compact when a conversation call would send more than this many
    /// turns.
    pub max_turns: Option<usize>,
    /// How many of the latest turns a compaction keeps verbatim.
    pub keep_recent: usize,
    /// Writes and renders the summary.
    pub summariser: Arc<dyn Summariser>,
}

impl ConversationPolicy {
    /// A policy with no limits (nothing is compacted) and
    /// [`DEFAULT_KEEP_RECENT`], rendering an existing summary with
    /// `summariser`.
    pub fn new(summariser: Arc<dyn Summariser>) -> Self {
        ConversationPolicy {
            max_input_tokens: None,
            max_turns: None,
            keep_recent: DEFAULT_KEEP_RECENT,
            summariser,
        }
    }
}

impl fmt::Debug for ConversationPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConversationPolicy")
            .field("max_input_tokens", &self.max_input_tokens)
            .field("max_turns", &self.max_turns)
            .field("keep_recent", &self.keep_recent)
            .field("summariser", &self.summariser.name())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Scripted, policy};

    #[test]
    fn render_summary_is_pinned() {
        assert_eq!(
            render_summary("x"),
            "Summary of the earlier conversation:\nx"
        );
    }

    #[test]
    fn policy_debug_names_the_summariser_only() {
        let printed = format!("{:?}", policy(17, 3));
        for part in ["scripted", "17", "3", "max_input_tokens: None"] {
            assert!(printed.contains(part), "{printed} lacks {part}");
        }
        let default = ConversationPolicy::new(Arc::new(Scripted));
        assert_eq!(
            (
                default.max_input_tokens,
                default.max_turns,
                default.keep_recent
            ),
            (None, None, DEFAULT_KEEP_RECENT)
        );
    }
}
