//! The conversation an agent keeps in its cell, and the payloads of the
//! records that change it (kinds `ConversationChanged`, `CompactionStarted`
//! and `ContextViewUpdated`).
//!
//! Turns and summary text never appear in `Debug` output: the types that
//! hold them print seqs, ids, versions, counts and byte lengths only.

use crate::agent::{Block, ConverseRequest, Message, Role};
use crate::ids::CallId;
use serde::{Deserialize, Serialize};
use std::fmt;

/// One turn kept verbatim, with the seq of the `ConversationChanged` record
/// that appended it.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Turn {
    /// Seq of the record that appended it.
    pub seq: u64,
    /// The message.
    pub message: Message,
}

/// The current context view: a summary of the turns up to `covers_up_to`,
/// which replaces them in the conversation. Lossy; the journal keeps every
/// turn.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextView {
    /// Version of the view: 1 for the first, each accepted view adds 1.
    pub version: u64,
    /// Name of the summariser that wrote it.
    pub generator: String,
    /// Seq of the last `ConversationChanged` record the summary covers.
    pub covers_up_to: u64,
    /// The summary text.
    pub summary: String,
}

/// The conversation call that is outstanding.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ConversationCall {
    /// Its call id.
    pub call_id: CallId,
    /// Seq of the last turn its request includes.
    pub upto_seq: u64,
}

/// A conversation call delayed by a compaction: its request is fixed, and
/// it is sent when the compaction ends.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct DeferredCall {
    /// Its call id.
    pub call_id: CallId,
    /// Seq of the last turn its request includes.
    pub upto_seq: u64,
    /// The request, without its messages.
    pub request: ConverseRequest,
}

/// The cell's compaction in progress; also the payload of a
/// `CompactionStarted` record.
///
/// A record without `deferred` starts a regeneration: the existing view is
/// rebuilt by `generator`, and `summary_call` is the regeneration's call.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Compaction {
    /// Call id of the summary call, or of the regeneration.
    pub summary_call: CallId,
    /// Seq of the last turn the summary is to cover.
    pub cut_seq: u64,
    /// Name of the summariser.
    pub generator: String,
    /// The conversation call the compaction delays; `None` for a
    /// regeneration, which delays no call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred: Option<DeferredCall>,
}

/// A regeneration in progress: the existing view, covering up to
/// `cut_seq`, is being rebuilt by the summariser named `generator`. Held as
/// the pending call of its `CompactionStarted` record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Regeneration {
    /// Seq of the last turn the new summary covers: the view's
    /// `covers_up_to` when the regeneration started.
    pub cut_seq: u64,
    /// Name of the summariser that writes the new summary.
    pub generator: String,
}

/// The conversation of an agent, as folded from its journal. Empty for an
/// agent that never uses it.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Conversation {
    /// The current context view, if any.
    pub view: Option<ContextView>,
    /// The turns the view does not cover, oldest first.
    pub turns: Vec<Turn>,
    /// `usage.input_tokens` of the last conversation call's result.
    pub last_input_tokens: u64,
    /// The conversation call that is outstanding, if any.
    pub call: Option<ConversationCall>,
    /// The compaction in progress, if any.
    pub compacting: Option<Compaction>,
}

impl Conversation {
    /// Whether it is the empty conversation (equal to the default).
    pub fn is_empty(&self) -> bool {
        *self == Conversation::default()
    }
}

/// Payload of a `ConversationChanged` record.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConversationChange {
    /// A turn was appended.
    Append(Message),
    /// The last turns were removed, this many (fewer if there are fewer).
    Retract(u64),
    /// `usage.input_tokens` of a conversation call's result.
    Usage(u64),
    /// The call is the conversation call.
    Call(ConversationCall),
}

/// Payload of a `ContextViewUpdated` record.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ViewUpdate {
    /// Version of the new view.
    pub version: u64,
    /// Name of the summariser that wrote it.
    pub generator: String,
    /// Seq of the last `ConversationChanged` record the summary covers.
    pub covers_up_to: u64,
    /// The summary text.
    pub summary: String,
    /// Call id of the summary call that produced it.
    pub call_id: CallId,
}

/// How many of the oldest `turns` a compaction drops, keeping at least the
/// newest `keep_recent` (at least 1): the first kept turn must start
/// cleanly ([`starts_cleanly`]), so the cut moves earlier until it does.
/// `None` if nothing would be dropped.
pub(crate) fn choose_cut(turns: &[Turn], keep_recent: usize) -> Option<usize> {
    let keep = keep_recent.max(1).min(turns.len());
    // Index of the first kept turn.
    let mut k = turns.len() - keep;
    while k > 0 && !starts_cleanly(&turns[k].message) {
        k -= 1;
    }
    (k > 0).then_some(k)
}

/// Whether a conversation may start with `message`: a user turn holding no
/// tool result, so no kept tool result loses its tool call.
pub(crate) fn starts_cleanly(message: &Message) -> bool {
    message.role == Role::User
        && !message
            .content
            .iter()
            .any(|block| matches!(block, Block::ToolResult { .. }))
}

/// The shape of a message, for `Debug`: its role, block count and text
/// length, never its content.
struct Shape<'a>(&'a Message);

impl fmt::Debug for Shape<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Message")
            .field("role", &self.0.role)
            .field("blocks", &self.0.content.len())
            .field("text_len", &self.0.text().len())
            .finish()
    }
}

impl fmt::Debug for Turn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Turn")
            .field("seq", &self.seq)
            .field("message", &Shape(&self.message))
            .finish()
    }
}

impl fmt::Debug for ContextView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContextView")
            .field("version", &self.version)
            .field("generator_len", &self.generator.len())
            .field("covers_up_to", &self.covers_up_to)
            .field("summary_len", &self.summary.len())
            .finish()
    }
}

impl fmt::Debug for DeferredCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let request = &self.request;
        f.debug_struct("DeferredCall")
            .field("call_id", &self.call_id)
            .field("upto_seq", &self.upto_seq)
            .field("model_len", &request.model.len())
            .field("system_len", &request.system.as_ref().map(String::len))
            .field("tools", &request.tools.len())
            .field("max_tokens", &request.max_tokens)
            .field("params", &request.params.len())
            .finish()
    }
}

impl fmt::Debug for Compaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Compaction")
            .field("summary_call", &self.summary_call)
            .field("cut_seq", &self.cut_seq)
            .field("generator_len", &self.generator.len())
            .field("deferred", &self.deferred)
            .finish()
    }
}

impl fmt::Debug for Conversation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Conversation")
            .field("view", &self.view)
            .field("turns", &self.turns)
            .field("last_input_tokens", &self.last_input_tokens)
            .field("call", &self.call)
            .field("compacting", &self.compacting)
            .finish()
    }
}

impl fmt::Debug for ConversationChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConversationChange::Append(message) => {
                f.debug_tuple("Append").field(&Shape(message)).finish()
            }
            ConversationChange::Retract(count) => f.debug_tuple("Retract").field(count).finish(),
            ConversationChange::Usage(tokens) => f.debug_tuple("Usage").field(tokens).finish(),
            ConversationChange::Call(call) => f.debug_tuple("Call").field(call).finish(),
        }
    }
}

impl fmt::Debug for ViewUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ViewUpdate")
            .field("version", &self.version)
            .field("generator_len", &self.generator.len())
            .field("covers_up_to", &self.covers_up_to)
            .field("summary_len", &self.summary.len())
            .field("call_id", &self.call_id)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::ToolSpec;
    use crate::step::AgentCell;
    use crate::test_support::{Talk, compaction, view_update};
    use proptest::prelude::*;

    fn turn(seq: u64, role: Role, content: Vec<Block>) -> Turn {
        Turn {
            seq,
            message: Message { role, content },
        }
    }

    fn text(text: &str) -> Block {
        Block::Text { text: text.into() }
    }

    fn tool_use(id: &str) -> Block {
        Block::ToolUse {
            id: id.into(),
            name: "lookup".into(),
            input: serde_json::json!({}),
        }
    }

    fn tool_result(id: &str) -> Block {
        Block::ToolResult {
            tool_use_id: id.into(),
            content: "ok".into(),
            is_error: false,
        }
    }

    /// Turns of the given roles and blocks, with seqs 1, 2, ...
    fn turns(spec: Vec<(Role, Vec<Block>)>) -> Vec<Turn> {
        (1..)
            .zip(spec)
            .map(|(seq, (role, content))| turn(seq, role, content))
            .collect()
    }

    #[test]
    fn cut_keeps_recent_and_starts_at_a_plain_user_turn() {
        let conv = turns(vec![
            (Role::User, vec![text("u1")]),
            (Role::Assistant, vec![text("a1"), tool_use("t1")]),
            (Role::User, vec![tool_result("t1")]),
            (Role::Assistant, vec![text("a2")]),
            (Role::User, vec![text("u3")]),
            (Role::Assistant, vec![text("a3")]),
        ]);
        assert_eq!(choose_cut(&conv, 2), Some(4));
        assert_eq!(conv[4].message.text(), "u3");
        // keep 3: the first kept turn is a2, then u2 (a tool result), then
        // a1, then u1 at index 0: nothing is dropped.
        assert_eq!(choose_cut(&conv, 3), None);
        // keep 0 keeps 1: a3 moves to u3.
        assert_eq!(choose_cut(&conv, 0), Some(4));
    }

    #[test]
    fn cut_is_none_when_nothing_would_be_dropped() {
        let conv = turns(vec![
            (Role::User, vec![text("u1")]),
            (Role::Assistant, vec![text("a1")]),
        ]);
        assert_eq!(choose_cut(&conv, 2), None);
        assert_eq!(choose_cut(&conv, 8), None);
        assert_eq!(choose_cut(&[], 2), None);
    }

    #[test]
    fn cut_without_a_plain_user_turn_is_none() {
        let mut spec = vec![(Role::User, vec![text("u1")])];
        for i in 0..39 {
            let id = format!("t{}", i / 2);
            spec.push(if i % 2 == 0 {
                (Role::Assistant, vec![tool_use(&id)])
            } else {
                (Role::User, vec![tool_result(&id)])
            });
        }
        let conv = turns(spec);
        assert_eq!(conv.len(), 40);
        assert_eq!(choose_cut(&conv, 2), None);
    }

    /// A well-formed conversation of `rounds` rounds: a user text turn,
    /// 0-3 tool rounds (an assistant turn with 1-3 tool uses of fresh ids,
    /// then one user turn with their results), then an assistant text turn.
    fn well_formed_conversation(
        rounds: std::ops::Range<usize>,
    ) -> impl Strategy<Value = Vec<Turn>> {
        proptest::collection::vec(proptest::collection::vec(1usize..=3, 0..=3), rounds).prop_map(
            |rounds| {
                let mut spec = Vec::new();
                let mut next_id = 0;
                for tool_rounds in rounds {
                    spec.push((Role::User, vec![text("q")]));
                    for uses in tool_rounds {
                        let ids: Vec<String> =
                            (next_id..next_id + uses).map(|n| format!("t{n}")).collect();
                        next_id += uses;
                        spec.push((Role::Assistant, ids.iter().map(|id| tool_use(id)).collect()));
                        spec.push((Role::User, ids.iter().map(|id| tool_result(id)).collect()));
                    }
                    spec.push((Role::Assistant, vec![text("a")]));
                }
                turns(spec)
            },
        )
    }

    fn tool_use_ids(turns: &[Turn]) -> Vec<String> {
        let blocks = turns.iter().flat_map(|turn| &turn.message.content);
        blocks
            .filter_map(|block| match block {
                Block::ToolUse { id, .. } => Some(id.clone()),
                _ => None,
            })
            .collect()
    }

    fn tool_result_ids(turns: &[Turn]) -> Vec<String> {
        let blocks = turns.iter().flat_map(|turn| &turn.message.content);
        blocks
            .filter_map(|block| match block {
                Block::ToolResult { tool_use_id, .. } => Some(tool_use_id.clone()),
                _ => None,
            })
            .collect()
    }

    proptest! {
        #[test]
        fn cut_never_orphans_a_tool_result(conv in well_formed_conversation(1..12), keep in 1usize..7) {
            if let Some(k) = choose_cut(&conv, keep) {
                let kept = &conv[k..];
                prop_assert!(k > 0 && starts_cleanly(&kept[0].message));
                prop_assert!(kept.len() >= keep);
                for id in tool_result_ids(kept) { prop_assert!(tool_use_ids(kept).contains(&id)); }
            }
        }
    }

    fn to_json<T: serde::Serialize>(value: &T) -> String {
        serde_json::to_string(value).unwrap()
    }

    #[test]
    fn payload_wire_shapes_are_pinned() {
        assert_eq!(to_json(&ConversationChange::Retract(2)), r#"{"retract":2}"#);
        assert_eq!(
            to_json(&ConversationChange::Usage(1234)),
            r#"{"usage":1234}"#
        );
        assert_eq!(
            to_json(&ConversationChange::Append(Message::user("hi"))),
            r#"{"append":{"role":"user","content":[{"type":"text","text":"hi"}]}}"#
        );
        assert_eq!(
            to_json(&ConversationChange::Call(ConversationCall {
                call_id: "a:4".into(),
                upto_seq: 3
            })),
            r#"{"call":{"call_id":"a:4","upto_seq":3}}"#
        );
        assert_eq!(
            to_json(&compaction()),
            r#"{"summary_call":"a:9","cut_seq":5,"generator":"rolling","deferred":{"call_id":"a:8","upto_seq":7,"request":{"model":"m","max_tokens":64}}}"#
        );
        assert_eq!(
            to_json(&view_update()),
            r#"{"version":1,"generator":"rolling","covers_up_to":5,"summary":"s","call_id":"a:9"}"#
        );
        for change in [
            ConversationChange::Retract(2),
            ConversationChange::Usage(1234),
            ConversationChange::Append(Message::user("hi")),
        ] {
            let back: ConversationChange = serde_json::from_str(&to_json(&change)).unwrap();
            assert_eq!(back, change);
        }
        let back: Compaction = serde_json::from_str(&to_json(&compaction())).unwrap();
        assert_eq!(back, compaction());
        let back: ViewUpdate = serde_json::from_str(&to_json(&view_update())).unwrap();
        assert_eq!(back, view_update());
    }

    #[test]
    fn compaction_without_deferred_wire() {
        let regeneration = Compaction {
            deferred: None,
            ..compaction()
        };
        let wire = r#"{"summary_call":"a:9","cut_seq":5,"generator":"rolling"}"#;
        assert_eq!(to_json(&regeneration), wire);
        let back: Compaction = serde_json::from_str(wire).unwrap();
        assert_eq!(back, regeneration);
    }

    #[test]
    fn conversation_without_fields_decodes_empty() {
        let empty: Conversation = serde_json::from_str("{}").unwrap();
        assert_eq!(empty, Conversation::default());
        assert!(empty.is_empty());
        let busy = Conversation {
            last_input_tokens: 1,
            ..Conversation::default()
        };
        assert!(!busy.is_empty());
    }

    #[test]
    fn debug_of_conversation_types_holds_no_text() {
        const MARK: &str = "SECRET-MARKER";
        let turn = Turn {
            seq: 41,
            message: Message::user(MARK),
        };
        let view = ContextView {
            version: 42,
            generator: MARK.into(),
            covers_up_to: 43,
            summary: MARK.into(),
        };
        let compacting = Compaction {
            summary_call: "a:50".into(),
            cut_seq: 51,
            generator: MARK.into(),
            deferred: Some(DeferredCall {
                call_id: "a:52".into(),
                upto_seq: 53,
                request: ConverseRequest {
                    model: "m".into(),
                    system: Some(MARK.into()),
                    tools: vec![ToolSpec {
                        name: MARK.into(),
                        description: MARK.into(),
                        input_schema: serde_json::json!({ "title": MARK }),
                    }],
                    max_tokens: 54,
                    params: serde_json::Map::from_iter([(MARK.into(), MARK.into())]),
                },
            }),
        };
        let conversation = Conversation {
            view: Some(view.clone()),
            turns: vec![turn.clone()],
            last_input_tokens: 44,
            call: Some(ConversationCall {
                call_id: "a:52".into(),
                upto_seq: 53,
            }),
            compacting: Some(compacting.clone()),
        };
        // A cell with no pending call: `AgentCell`'s `Debug` prints the
        // requests of pending calls (a known, separate exposure).
        let cell = AgentCell::<Talk> {
            conversation: conversation.clone(),
            ..AgentCell::default()
        };
        assert!(cell.pending_calls.is_empty());
        let update = ViewUpdate {
            version: 45,
            generator: MARK.into(),
            covers_up_to: 46,
            summary: MARK.into(),
            call_id: "a:47".into(),
        };
        let printed = [
            (format!("{turn:?}"), vec!["41"]),
            (format!("{view:?}"), vec!["42", "43"]),
            (
                format!("{compacting:?}"),
                vec!["a:50", "51", "a:52", "53", "54"],
            ),
            (
                format!("{:?}", compacting.deferred.as_ref().unwrap()),
                vec!["a:52", "53", "54"],
            ),
            (
                format!("{conversation:?}"),
                vec!["41", "42", "43", "44", "a:50", "51", "a:52", "53", "54"],
            ),
            (format!("{cell:?}"), vec!["41", "a:50", "a:52", "54"]),
            (format!("{update:?}"), vec!["45", "46", "a:47"]),
            (
                format!("{:?}", ConversationChange::Append(Message::user(MARK))),
                vec!["Append"],
            ),
            (format!("{:?}", ConversationChange::Retract(48)), vec!["48"]),
            (format!("{:?}", ConversationChange::Usage(49)), vec!["49"]),
        ];
        for (text, numbers) in printed {
            assert!(!text.contains(MARK), "{text}");
            for number in numbers {
                assert!(text.contains(number), "{text} lacks {number}");
            }
        }
    }

    #[test]
    fn converse_request_fill_appends_the_rendered_summary() {
        let request = ConverseRequest {
            model: "m".into(),
            system: Some("Be brief.".into()),
            tools: vec![],
            max_tokens: 64,
            params: serde_json::Map::new(),
        };
        let messages = vec![Message::user("hi")];
        let filled = request.fill(Some("[S] x"), messages.clone());
        assert_eq!(filled.system.as_deref(), Some("Be brief.\n\n[S] x"));
        assert_eq!(filled.messages, messages);
        assert_eq!(
            (filled.model.as_str(), filled.max_tokens),
            (request.model.as_str(), request.max_tokens)
        );
        assert_eq!(
            request.fill(None, vec![]).system.as_deref(),
            Some("Be brief.")
        );
        let bare = ConverseRequest {
            system: None,
            ..request
        };
        assert_eq!(
            bare.fill(Some("[S] x"), vec![]).system.as_deref(),
            Some("[S] x")
        );
        assert_eq!(bare.fill(None, vec![]).system, None);
    }
}
