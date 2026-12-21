//! The conversation an agent keeps in its cell, and the payloads of the
//! records that change it (kinds `ConversationChanged`, `CompactionStarted`
//! and `ContextViewUpdated`).
//!
//! Turns and summary text never appear in `Debug` output: the types that
//! hold them print seqs, ids, versions, counts and byte lengths only.

use crate::agent::{ConverseRequest, Message};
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Compaction {
    /// Call id of the summary call.
    pub summary_call: CallId,
    /// Seq of the last turn the summary is to cover.
    pub cut_seq: u64,
    /// Name of the summariser.
    pub generator: String,
    /// The conversation call the compaction delays.
    pub deferred: DeferredCall,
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
    use crate::test_support::{compaction, view_update};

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
        let conversation = Conversation {
            view: Some(view.clone()),
            turns: vec![turn.clone()],
            last_input_tokens: 44,
            call: None,
            compacting: None,
        };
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
            (format!("{conversation:?}"), vec!["41", "42", "43", "44"]),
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
