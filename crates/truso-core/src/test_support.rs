//! Helpers shared by the unit tests of this crate.

use std::panic;
use std::sync::Arc;

/// The text of the panic that test agents raise on purpose.
pub(crate) const BOOM: &str = "tally boom";

/// Runs `f` with a panic hook that silences the `BOOM` panic and passes every
/// other panic to the previous hook, which is restored afterwards. Calls
/// are serialized: the hook is global to the test process.
pub(crate) fn with_boom_silenced<R>(f: impl FnOnce() -> R) -> R {
    static HOOK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _serial = HOOK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let previous = Arc::new(panic::take_hook());
    let delegate = previous.clone();
    panic::set_hook(Box::new(move |info| {
        if info.payload().downcast_ref::<String>().map(String::as_str) != Some(BOOM) {
            delegate(info);
        }
    }));
    let result = f();
    let _ = panic::take_hook();
    match Arc::try_unwrap(previous) {
        Ok(hook) => panic::set_hook(hook),
        Err(_) => unreachable!("silencing hook was dropped above"),
    }
    result
}

/// The `Compaction` payload the conversation tests share: summary call
/// `a:9` cutting at seq 5, deferring call `a:8` (up to seq 7).
pub(crate) fn compaction() -> crate::conversation::Compaction {
    use crate::conversation::{Compaction, DeferredCall};
    Compaction {
        summary_call: "a:9".into(),
        cut_seq: 5,
        generator: "rolling".into(),
        deferred: Some(DeferredCall {
            call_id: "a:8".into(),
            upto_seq: 7,
            request: crate::agent::ConverseRequest {
                model: "m".into(),
                system: None,
                tools: Vec::new(),
                max_tokens: 64,
                params: serde_json::Map::new(),
            },
        }),
    }
}

/// The `ViewUpdate` payload the conversation tests share: version 1 of
/// `rolling`, covering up to seq 5, from call `a:9`.
pub(crate) fn view_update() -> crate::conversation::ViewUpdate {
    crate::conversation::ViewUpdate {
        version: 1,
        generator: "rolling".into(),
        covers_up_to: 5,
        summary: "s".into(),
        call_id: "a:9".into(),
    }
}

/// The request every `Talk` conversation call makes.
pub(crate) fn req() -> crate::agent::ConverseRequest {
    crate::agent::ConverseRequest {
        model: "m".into(),
        system: Some("Be brief.".into()),
        tools: vec![],
        max_tokens: 64,
        params: serde_json::Map::new(),
    }
}

/// Test agent that talks through the runtime-kept conversation.
pub(crate) struct Talk;

/// State of [`Talk`]: how many replies it appended.
#[derive(serde::Serialize, serde::Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct TalkState {
    pub(crate) replies: u32,
}

/// Commands of [`Talk`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum TalkCmd {
    /// `append(user(text))`, then `converse(req())`.
    Say(String),
    /// `append(user(text))` only.
    Note(String),
    /// `append(user(text))`, then `converse` twice.
    SayTwice(String),
    /// `retract(n)`.
    Undo(usize),
    /// `append(user(text))`, `converse`, then `retract(n)`.
    SayThenUndo(String, usize),
}

/// Events of [`Talk`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum TalkEvent {
    /// A reply was appended.
    Replied,
}

impl crate::Agent for Talk {
    const TYPE: &'static str = "talk";
    type State = TalkState;
    type Command = TalkCmd;
    type Event = TalkEvent;

    fn handle(
        _state: &TalkState,
        input: crate::Input<TalkCmd>,
        ctx: &mut crate::Ctx,
    ) -> crate::Decision<TalkEvent> {
        use crate::agent::Message;
        match input {
            crate::Input::Command(TalkCmd::Say(text)) => {
                ctx.append(Message::user(text));
                ctx.converse(req());
            }
            crate::Input::Command(TalkCmd::Note(text)) => ctx.append(Message::user(text)),
            crate::Input::Command(TalkCmd::SayTwice(text)) => {
                ctx.append(Message::user(text));
                ctx.converse(req());
                ctx.converse(req());
            }
            crate::Input::Command(TalkCmd::Undo(n)) => ctx.retract(n),
            crate::Input::Command(TalkCmd::SayThenUndo(text, n)) => {
                ctx.append(Message::user(text));
                ctx.converse(req());
                ctx.retract(n);
            }
            crate::Input::LlmResult(result) => {
                ctx.append(result.output.message);
                return crate::Decision::Accept(vec![TalkEvent::Replied]);
            }
            _ => return crate::Decision::Reject("talk takes no tool outcome".into()),
        }
        crate::Decision::Accept(vec![])
    }

    fn on_llm_failed(
        _state: &TalkState,
        _failure: crate::LlmFailure,
        ctx: &mut crate::Ctx,
    ) -> crate::Decision<TalkEvent> {
        ctx.retract(1);
        crate::Decision::Accept(vec![])
    }

    fn apply(state: &mut TalkState, event: &TalkEvent) {
        match event {
            TalkEvent::Replied => state.replies += 1,
        }
    }
}

/// Test summariser: deterministic, renders a summary as `"[S] {summary}"`.
/// Every variant but [`Scripted::Plain`] panics with [`BOOM`] in the method
/// it names. Each method call adds one to [`scripted_calls`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum Scripted {
    /// Panics nowhere.
    Plain,
    /// Panics in `request`.
    PanicRequest,
    /// Panics in `summary`.
    PanicSummary,
    /// Panics in `render`.
    PanicRender,
}

thread_local! {
    /// Calls of [`Scripted`] methods on this thread (a test runs on one).
    static SCRIPTED_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many [`Scripted`] method calls this thread made.
pub(crate) fn scripted_calls() -> usize {
    SCRIPTED_CALLS.with(std::cell::Cell::get)
}

impl Scripted {
    /// Counts the call and panics if `self` is `panicking`.
    fn enter(self, panicking: Scripted) {
        SCRIPTED_CALLS.with(|calls| calls.set(calls.get() + 1));
        if std::mem::discriminant(&self) == std::mem::discriminant(&panicking) {
            panic!("{BOOM}");
        }
    }
}

impl crate::summariser::Summariser for Scripted {
    fn name(&self) -> &str {
        "scripted"
    }

    fn request(
        &self,
        previous: Option<&str>,
        turns: &[crate::agent::Message],
    ) -> crate::LlmRequest {
        self.enter(Scripted::PanicRequest);
        let texts: Vec<String> = turns.iter().map(crate::agent::Message::text).collect();
        crate::LlmRequest::prompt("sum", format!("{previous:?}|{}", texts.join("|")), 32)
    }

    fn summary(&self, output: &crate::LlmOutput) -> Option<String> {
        self.enter(Scripted::PanicSummary);
        let text = output.message.text();
        (output.stop == crate::StopReason::EndTurn && !text.is_empty()).then_some(text)
    }

    fn render(&self, summary: &str) -> String {
        self.enter(Scripted::PanicRender);
        format!("[S] {summary}")
    }
}

/// A policy compacting past `turns` turns, keeping `keep`, with [`Scripted`].
pub(crate) fn policy(turns: usize, keep: usize) -> crate::summariser::ConversationPolicy {
    policy_with(turns, keep, Scripted::Plain)
}

/// [`policy`] with the given [`Scripted`] variant.
pub(crate) fn policy_with(
    turns: usize,
    keep: usize,
    scripted: Scripted,
) -> crate::summariser::ConversationPolicy {
    crate::summariser::ConversationPolicy {
        max_input_tokens: None,
        max_turns: Some(turns),
        keep_recent: keep,
        summariser: Arc::new(scripted),
        others: Vec::new(),
    }
}

/// Test summariser identical to [`Scripted::Plain`] apart from its name,
/// `"other"`, and its rendering, `"[O] {summary}"`.
pub(crate) struct Other;

impl crate::summariser::Summariser for Other {
    fn name(&self) -> &str {
        "other"
    }

    fn request(
        &self,
        previous: Option<&str>,
        turns: &[crate::agent::Message],
    ) -> crate::LlmRequest {
        Scripted::Plain.request(previous, turns)
    }

    fn summary(&self, output: &crate::LlmOutput) -> Option<String> {
        Scripted::Plain.summary(output)
    }

    fn render(&self, summary: &str) -> String {
        format!("[O] {summary}")
    }
}

/// [`policy`] with [`Other`] registered as an extra summariser.
pub(crate) fn policy2(turns: usize, keep: usize) -> crate::summariser::ConversationPolicy {
    policy(turns, keep).with(Arc::new(Other))
}

/// Test agent that schedules and cancels timers.
pub(crate) struct Alarm;

/// State of [`Alarm`]: firings per timer id, the `(id, due)` of every
/// firing in order, and the call ids it got.
#[derive(serde::Serialize, serde::Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct AlarmState {
    pub(crate) fired: std::collections::BTreeMap<String, u32>,
    pub(crate) dues: Vec<(String, i64)>,
    pub(crate) calls: Vec<String>,
}

/// Commands of [`Alarm`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum AlarmCmd {
    /// `schedule(id, after_ms)`.
    Set { id: String, after_ms: u64 },
    /// `schedule(id, Duration::MAX)`.
    SetForever { id: String },
    /// `cancel(id)`.
    Unset { id: String },
    /// `schedule(id, 1 s)`, then `cancel(id)`.
    SetThenUnset { id: String },
    /// `schedule("never", 1 s)`, then rejects.
    Refuse,
}

/// Events of [`Alarm`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum AlarmEvent {
    /// The timer `id` fired with due time `due`.
    Fired { id: String, due: i64 },
    /// A call was made with this id.
    Called(String),
}

impl crate::Agent for Alarm {
    const TYPE: &'static str = "alarm";
    type State = AlarmState;
    type Command = AlarmCmd;
    type Event = AlarmEvent;

    fn handle(
        _state: &AlarmState,
        input: crate::Input<AlarmCmd>,
        ctx: &mut crate::Ctx,
    ) -> crate::Decision<AlarmEvent> {
        use std::time::Duration;
        match input {
            crate::Input::Command(AlarmCmd::Set { id, after_ms }) => {
                ctx.schedule(&id, Duration::from_millis(after_ms));
            }
            crate::Input::Command(AlarmCmd::SetForever { id }) => {
                ctx.schedule(&id, Duration::MAX);
            }
            crate::Input::Command(AlarmCmd::Unset { id }) => ctx.cancel(&id),
            crate::Input::Command(AlarmCmd::SetThenUnset { id }) => {
                ctx.schedule(&id, Duration::from_secs(1));
                ctx.cancel(&id);
            }
            crate::Input::Command(AlarmCmd::Refuse) => {
                ctx.schedule("never", Duration::from_secs(1));
                return crate::Decision::Reject("refused by alarm".into());
            }
            crate::Input::TimerFired(fired) if fired.id == "refuse" => {
                return crate::Decision::Reject("firing refused by alarm".into());
            }
            crate::Input::TimerFired(fired) => {
                let mut events = Vec::new();
                if fired.id == "ask" {
                    let call_id = ctx.call_llm(crate::LlmRequest::prompt("m", "q", 8));
                    events.push(AlarmEvent::Called(call_id.as_str().to_owned()));
                }
                events.push(AlarmEvent::Fired {
                    id: fired.id,
                    due: fired.due.as_millis(),
                });
                return crate::Decision::Accept(events);
            }
            _ => return crate::Decision::Reject("alarm takes no call outcome".into()),
        }
        crate::Decision::Accept(vec![])
    }

    fn apply(state: &mut AlarmState, event: &AlarmEvent) {
        match event {
            AlarmEvent::Fired { id, due } => {
                *state.fired.entry(id.clone()).or_default() += 1;
                state.dues.push((id.clone(), *due));
            }
            AlarmEvent::Called(call_id) => state.calls.push(call_id.clone()),
        }
    }
}
