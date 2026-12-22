//! How an agent type's conversation is summarised: the [`Summariser`] that
//! writes and reads the summary, and the [`ConversationPolicy`] that says
//! when to compact.

use crate::agent::{Block, LlmOutput, LlmRequest, Message, Role, StopReason};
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
    /// A view is rendered by the summariser that wrote it (its `generator`)
    /// if the policy registers it, otherwise by the policy's own.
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
    /// turns. Must be above `keep_recent`: a compaction leaves about
    /// `keep_recent` turns, so the distance between the two is how many
    /// turns pass between compactions (a round of a plain chat adds two,
    /// the user's turn and the reply). At or below `keep_recent` every
    /// conversation call would compact again.
    pub max_turns: Option<usize>,
    /// How many of the latest turns a compaction keeps verbatim; at least
    /// 1, and below `max_turns` if that is set (see there: the distance
    /// between them is how many turns pass between compactions).
    pub keep_recent: usize,
    /// Writes and renders the summary.
    pub summariser: Arc<dyn Summariser>,
    /// Extra summarisers a regeneration may name; live compaction always
    /// uses `summariser`. Empty by default.
    pub others: Vec<Arc<dyn Summariser>>,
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
            others: Vec::new(),
        }
    }

    /// The policy with `summariser` added to [`ConversationPolicy::others`].
    pub fn with(mut self, summariser: Arc<dyn Summariser>) -> Self {
        self.others.push(summariser);
        self
    }

    /// The summariser named `name`: the policy's own summariser first, then
    /// [`ConversationPolicy::others`] in order. Calls [`Summariser::name`],
    /// which may panic: call it with panics caught.
    pub fn named(&self, name: &str) -> Option<&Arc<dyn Summariser>> {
        std::iter::once(&self.summariser)
            .chain(&self.others)
            .find(|summariser| summariser.name() == name)
    }
}

impl fmt::Debug for ConversationPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConversationPolicy")
            .field("max_input_tokens", &self.max_input_tokens)
            .field("max_turns", &self.max_turns)
            .field("keep_recent", &self.keep_recent)
            .field("summariser", &self.summariser.name())
            .field(
                "others",
                &self.others.iter().map(|s| s.name()).collect::<Vec<_>>(),
            )
            .finish()
    }
}

/// The system text of a [`RollingSummariser`] request.
const ROLLING_SYSTEM: &str = "You keep a running summary of a conversation between a user and \
an assistant. Write the updated summary: keep every fact, decision, commitment and open \
question needed to continue the conversation. Reply with the summary only.";

/// The built-in summariser, named `"rolling"`: asks `model` for the updated
/// running summary of the previous summary and the dropped turns, sent as a
/// plain-text transcript (one `"user: "` or `"assistant: "` line group per
/// turn; tool calls and results in brackets; opaque blocks left out). A
/// reply that was refused, cut off at `max_tokens` or is blank is unusable.
/// Renders the summary with [`render_summary`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollingSummariser {
    /// Model of the summary call.
    pub model: String,
    /// Most tokens the summary call may generate.
    pub max_tokens: u32,
}

impl Summariser for RollingSummariser {
    fn name(&self) -> &str {
        "rolling"
    }

    fn request(&self, previous: Option<&str>, turns: &[Message]) -> LlmRequest {
        let transcript: Vec<String> = turns.iter().map(transcript_turn).collect();
        let body = format!(
            "Previous summary:\n{}\n\nNew turns:\n{}",
            previous.unwrap_or("(none)"),
            transcript.join("\n")
        );
        LlmRequest {
            model: self.model.clone(),
            system: Some(ROLLING_SYSTEM.to_owned()),
            messages: vec![Message::user(body)],
            tools: Vec::new(),
            max_tokens: self.max_tokens,
            params: serde_json::Map::new(),
        }
    }

    fn summary(&self, output: &LlmOutput) -> Option<String> {
        if matches!(output.stop, StopReason::Refusal | StopReason::MaxTokens) {
            return None;
        }
        let text = output.message.text();
        let text = text.trim();
        (!text.is_empty()).then(|| text.to_owned())
    }

    fn render(&self, summary: &str) -> String {
        render_summary(summary)
    }
}

/// One turn of a [`RollingSummariser`] transcript: its role, then its
/// blocks joined by `"\n"`.
fn transcript_turn(message: &Message) -> String {
    let role = match message.role {
        Role::User => "user",
        Role::Assistant => "assistant",
    };
    let blocks: Vec<String> = message
        .content
        .iter()
        .filter_map(|block| match block {
            Block::Text { text } => Some(text.clone()),
            Block::ToolUse { name, input, .. } => Some(format!("[tool call {name} {input}]")),
            Block::ToolResult {
                tool_use_id,
                content,
                is_error,
            } => {
                let error = if *is_error { " (error)" } else { "" };
                Some(format!("[tool result {tool_use_id}{error}: {content}]"))
            }
            Block::Opaque { .. } => None,
        })
        .collect();
    format!("{role}: {}", blocks.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::Usage;
    use crate::test_support::{Scripted, policy, policy2};

    fn rolling() -> RollingSummariser {
        RollingSummariser {
            model: "sum-model".into(),
            max_tokens: 500,
        }
    }

    fn assistant(content: Vec<Block>) -> Message {
        Message {
            role: Role::Assistant,
            content,
        }
    }

    #[test]
    fn rolling_request_is_pinned() {
        let turns = vec![
            Message::user("hello"),
            assistant(vec![Block::ToolUse {
                id: "tu_1".into(),
                name: "lookup".into(),
                input: serde_json::json!({"id": 7}),
            }]),
            Message {
                role: Role::User,
                content: vec![Block::ToolResult {
                    tool_use_id: "tu_1".into(),
                    content: "done".into(),
                    is_error: true,
                }],
            },
            assistant(vec![
                Block::Opaque {
                    provider: "anthropic".into(),
                    data: serde_json::json!("OPAQUE-DATA"),
                },
                Block::Text {
                    text: "fine".into(),
                },
            ]),
        ];
        let request = rolling().request(Some("p"), &turns);
        assert_eq!(request.model, "sum-model");
        assert_eq!(request.max_tokens, 500);
        assert!(request.tools.is_empty() && request.params.is_empty());
        assert_eq!(
            request.system.as_deref(),
            Some(
                "You keep a running summary of a conversation between a user and an \
                 assistant. Write the updated summary: keep every fact, decision, commitment \
                 and open question needed to continue the conversation. Reply with the \
                 summary only."
            )
        );
        assert_eq!(request.messages.len(), 1);
        assert_eq!(request.messages[0].role, Role::User);
        let body = request.messages[0].text();
        assert_eq!(
            body,
            "Previous summary:\np\n\nNew turns:\nuser: hello\n\
             assistant: [tool call lookup {\"id\":7}]\n\
             user: [tool result tu_1 (error): done]\n\
             assistant: fine"
        );
        assert!(!body.contains("OPAQUE-DATA"), "{body}");

        let first = rolling().request(None, &[Message::user("a"), assistant(vec![])]);
        assert_eq!(
            first.messages[0].text(),
            "Previous summary:\n(none)\n\nNew turns:\nuser: a\nassistant: "
        );
        let ok = Message {
            role: Role::User,
            content: vec![Block::ToolResult {
                tool_use_id: "tu_2".into(),
                content: "x".into(),
                is_error: false,
            }],
        };
        let text = rolling().request(None, &[ok]).messages[0].text();
        assert!(text.ends_with("user: [tool result tu_2: x]"), "{text}");
    }

    #[test]
    fn rolling_summary_refuses_refusals_cut_offs_and_blanks() {
        let out = |text: &str, stop: StopReason| LlmOutput {
            message: assistant(vec![Block::Text { text: text.into() }]),
            stop,
            usage: Usage::default(),
            model: "sum-model".into(),
            latency_ms: 1,
        };
        let r = rolling();
        assert_eq!(r.summary(&out("s", StopReason::Refusal)), None);
        assert_eq!(r.summary(&out("s", StopReason::MaxTokens)), None);
        assert_eq!(r.summary(&out("  ", StopReason::EndTurn)), None);
        assert_eq!(
            r.summary(&out(" s ", StopReason::EndTurn)),
            Some("s".to_owned())
        );
        assert_eq!(r.name(), "rolling");
        assert_eq!(r.render("x"), render_summary("x"));
    }

    #[test]
    fn render_summary_is_pinned() {
        assert_eq!(
            render_summary("x"),
            "Summary of the earlier conversation:\nx"
        );
    }

    #[test]
    fn named_finds_the_own_summariser_then_the_others() {
        let p = policy2(4, 2);
        assert_eq!(p.named("scripted").map(|s| s.name()), Some("scripted"));
        assert_eq!(p.named("other").map(|s| s.name()), Some("other"));
        assert!(p.named("rolling").is_none());
        assert!(policy(4, 2).named("other").is_none());
        // The own summariser wins over an extra one of the same name.
        let shadowed = policy(4, 2).with(Arc::new(Scripted::PanicSummary));
        let found = shadowed.named("scripted").unwrap();
        assert!(Arc::ptr_eq(found, &shadowed.summariser));
        assert!(format!("{p:?}").contains(r#"others: ["other"]"#), "{p:?}");
    }

    #[test]
    fn policy_debug_names_the_summariser_only() {
        let printed = format!("{:?}", policy(17, 3));
        for part in ["scripted", "17", "3", "max_input_tokens: None"] {
            assert!(printed.contains(part), "{printed} lacks {part}");
        }
        let default = ConversationPolicy::new(Arc::new(Scripted::Plain));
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
