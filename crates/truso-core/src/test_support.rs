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
    /// `schedule("t<n>", 10 ms)` for each `n` in `from..to`.
    SetMany { from: u32, to: u32 },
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
            crate::Input::Command(AlarmCmd::SetMany { from, to }) => {
                for n in from..to {
                    ctx.schedule(&format!("t{n}"), Duration::from_millis(10));
                }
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

/// Test agent that asks a human and handles replies and timeouts.
pub(crate) struct Asker;

/// State of [`Asker`]: the waits it opened, those whose timeout it
/// refuses, and the replies and timeouts each wait got.
#[derive(serde::Serialize, serde::Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct AskerState {
    pub(crate) asked: Vec<String>,
    pub(crate) refusing: std::collections::BTreeSet<String>,
    pub(crate) answers: std::collections::BTreeMap<String, Vec<serde_json::Value>>,
    pub(crate) timeouts: std::collections::BTreeMap<String, Vec<i64>>,
}

/// Commands of [`Asker`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum AskerCmd {
    /// `await_human({"q": question}, timeout_ms)`. A question `"refuse"`
    /// makes the agent reject the wait's timeout.
    Ask {
        question: String,
        timeout_ms: Option<u64>,
    },
    /// Two `await_human` calls.
    AskTwice,
    /// `count` `await_human` calls.
    AskMany { count: u32 },
    /// `close_wait(wait)`.
    Close { wait: String },
    /// `schedule("t", 1 s)`, `await_human`, `cancel("t")`, `close_wait` of
    /// the wait just opened, `await_human` with a timeout of 2 s.
    Interleave,
    /// `await_human`, then rejects.
    AskThenRefuse,
    /// `await_human` with a request that cannot be encoded.
    AskUnencodable,
    /// `await_human` with a timeout of `Duration::MAX`.
    AskForever,
}

/// Events of [`Asker`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum AskerEvent {
    /// The wait `wait` was opened.
    Asked { wait: String, refuse: bool },
    /// The wait `wait` got `reply`.
    Answered {
        wait: String,
        reply: serde_json::Value,
    },
    /// The wait `wait` timed out at `due`.
    TimedOut { wait: String, due: i64 },
}

/// A request whose encoding always fails.
pub(crate) struct Unencodable;

impl serde::Serialize for Unencodable {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("REQUEST-SECRET never encodes"))
    }
}

impl crate::Agent for Asker {
    const TYPE: &'static str = "asker";
    type State = AskerState;
    type Command = AskerCmd;
    type Event = AskerEvent;

    fn handle(
        state: &AskerState,
        input: crate::Input<AskerCmd>,
        ctx: &mut crate::Ctx,
    ) -> crate::Decision<AskerEvent> {
        use std::time::Duration;
        let asked = |wait: &crate::WaitId, refuse: bool| AskerEvent::Asked {
            wait: wait.to_string(),
            refuse,
        };
        let events = match input {
            crate::Input::Command(AskerCmd::Ask {
                question,
                timeout_ms,
            }) => {
                let timeout = timeout_ms.map(Duration::from_millis);
                let wait = ctx.await_human(&serde_json::json!({ "q": question }), timeout);
                vec![asked(&wait, question == "refuse")]
            }
            crate::Input::Command(AskerCmd::AskTwice) => {
                let first = ctx.await_human(&"one", None);
                let second = ctx.await_human(&"two", None);
                vec![asked(&first, false), asked(&second, false)]
            }
            crate::Input::Command(AskerCmd::AskMany { count }) => (0..count)
                .map(|n| asked(&ctx.await_human(&n, None), false))
                .collect(),
            crate::Input::Command(AskerCmd::Close { wait }) => {
                ctx.close_wait(&crate::WaitId(wait));
                vec![]
            }
            crate::Input::Command(AskerCmd::Interleave) => {
                ctx.schedule("t", Duration::from_secs(1));
                let first = ctx.await_human(&"one", None);
                ctx.cancel("t");
                ctx.close_wait(&first);
                let second = ctx.await_human(&"two", Some(Duration::from_secs(2)));
                vec![asked(&first, false), asked(&second, false)]
            }
            crate::Input::Command(AskerCmd::AskThenRefuse) => {
                ctx.await_human(&"never", None);
                return crate::Decision::Reject("refused by asker".into());
            }
            crate::Input::Command(AskerCmd::AskUnencodable) => {
                ctx.await_human(&Unencodable, None);
                vec![]
            }
            crate::Input::Command(AskerCmd::AskForever) => {
                ctx.await_human(&"forever", Some(Duration::MAX));
                vec![]
            }
            crate::Input::HumanInput(input) => {
                let wait = input.wait.to_string();
                if input.reply == serde_json::json!({ "ok": false }) {
                    return crate::Decision::Reject("reply refused by asker".into());
                }
                let mut events = Vec::new();
                if input.reply == serde_json::json!({ "close": true }) {
                    ctx.close_wait(&input.wait);
                }
                if input.reply == serde_json::json!({ "again": true }) {
                    events.push(asked(&ctx.await_human(&"again", None), false));
                }
                events.insert(
                    0,
                    AskerEvent::Answered {
                        wait,
                        reply: input.reply,
                    },
                );
                events
            }
            crate::Input::WaitTimedOut(timed_out) => {
                let wait = timed_out.wait.to_string();
                if state.refusing.contains(&wait) {
                    return crate::Decision::Reject("timeout refused by asker".into());
                }
                vec![AskerEvent::TimedOut {
                    wait,
                    due: timed_out.due.as_millis(),
                }]
            }
            _ => return crate::Decision::Reject("asker takes no call outcome".into()),
        };
        crate::Decision::Accept(events)
    }

    fn apply(state: &mut AskerState, event: &AskerEvent) {
        match event {
            AskerEvent::Asked { wait, refuse } => {
                state.asked.push(wait.clone());
                if *refuse {
                    state.refusing.insert(wait.clone());
                }
            }
            AskerEvent::Answered { wait, reply } => state
                .answers
                .entry(wait.clone())
                .or_default()
                .push(reply.clone()),
            AskerEvent::TimedOut { wait, due } => {
                state.timeouts.entry(wait.clone()).or_default().push(*due)
            }
        }
    }
}

/// Test agent that sends messages and keeps the notes it receives.
pub(crate) struct Courier;

/// State of [`Courier`]: the targets it sent to with `Send`, and the notes
/// it received, in order.
#[derive(serde::Serialize, serde::Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct CourierState {
    pub(crate) sent: Vec<crate::AgentRef>,
    pub(crate) notes: Vec<CourierNote>,
}

/// A note [`Courier`] received.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub(crate) struct CourierNote {
    /// The agent that sent it; `None` if it came as a command.
    pub(crate) from: Option<crate::AgentRef>,
    pub(crate) text: String,
    /// The message's `reply_to`.
    pub(crate) reply_to: Option<crate::ReplyTo>,
}

/// Commands of [`Courier`], also the bodies of the messages it takes.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum CourierCmd {
    /// `send(to_type, to_id, Note { text })`, recording an event.
    Send {
        to_type: String,
        to_id: String,
        text: String,
    },
    /// `n` sends to the agents `courier` `"0"`, `"1"`, ...
    SendMany { n: u32 },
    /// A send, then rejects.
    SendThenReject,
    /// A send whose body cannot be encoded.
    SendUnencodable,
    /// `send(1)`, `schedule("t", 1 s)`, `send(2)`, `emit`, `await_human`,
    /// `cancel("t")`, `send(3)`, `schedule("fire", 1 s)`.
    Interleave,
    /// Records the note with its sender.
    Note { text: String },
}

/// Events of [`Courier`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum CourierEvent {
    /// A message was sent to this agent.
    Sent(crate::AgentRef),
    /// A note was received.
    Noted(CourierNote),
}

impl crate::Agent for Courier {
    const TYPE: &'static str = "courier";
    type State = CourierState;
    type Command = CourierCmd;
    type Event = CourierEvent;

    fn handle(
        _: &CourierState,
        input: crate::Input<CourierCmd>,
        ctx: &mut crate::Ctx,
    ) -> crate::Decision<CourierEvent> {
        use std::time::Duration;
        let (command, from, reply_to) = match input {
            crate::Input::Command(command) => (command, None, None),
            crate::Input::Message(message) => (message.body, Some(message.from), message.reply_to),
            crate::Input::TimerFired(_) => {
                ctx.send("courier", "late", &"fired");
                return crate::Decision::Accept(vec![]);
            }
            _ => return crate::Decision::Reject("courier takes no call outcome".into()),
        };
        let events = match command {
            CourierCmd::Send {
                to_type,
                to_id,
                text,
            } => {
                ctx.send(&to_type, &to_id, &CourierCmd::Note { text });
                vec![CourierEvent::Sent(crate::AgentRef {
                    agent_type: to_type,
                    id: to_id,
                })]
            }
            CourierCmd::SendMany { n } => {
                for to in 0..n {
                    ctx.send("courier", &to.to_string(), &to);
                }
                vec![]
            }
            CourierCmd::SendThenReject => {
                ctx.send("courier", "never", &"never");
                return crate::Decision::Reject("refused by courier".into());
            }
            CourierCmd::SendUnencodable => {
                ctx.send("courier", "never", &Unencodable);
                vec![]
            }
            CourierCmd::Interleave => {
                ctx.send("courier", "b", &1);
                ctx.schedule("t", Duration::from_secs(1));
                ctx.send("courier", "a", &2);
                ctx.emit(&"out");
                ctx.await_human(&"ok?", None);
                ctx.cancel("t");
                ctx.send("courier", "b", &3);
                ctx.schedule("fire", Duration::from_secs(1));
                vec![]
            }
            CourierCmd::Note { text } => vec![CourierEvent::Noted(CourierNote {
                from,
                text,
                reply_to,
            })],
        };
        crate::Decision::Accept(events)
    }

    fn apply(state: &mut CourierState, event: &CourierEvent) {
        match event {
            CourierEvent::Sent(to) => state.sent.push(to.clone()),
            CourierEvent::Noted(note) => state.notes.push(note.clone()),
        }
    }
}

/// Test counter with its own dedupe limits: a window of `SECS` seconds and
/// at most `MAX` ids. A command is the amount to add.
pub(crate) struct Limited<const SECS: u64, const MAX: usize>;

/// Remembers 2 command ids for 10 s.
pub(crate) type Narrow = Limited<10, 2>;

/// Dedupe turned off.
pub(crate) type Off = Limited<10, 0>;

impl<const SECS: u64, const MAX: usize> crate::Agent for Limited<SECS, MAX> {
    const TYPE: &'static str = "limited";
    const DEDUPE_WINDOW: std::time::Duration = std::time::Duration::from_secs(SECS);
    const DEDUPE_MAX_IDS: usize = MAX;
    type State = i64;
    type Command = i64;
    type Event = i64;

    fn handle(_: &i64, input: crate::Input<i64>, _: &mut crate::Ctx) -> crate::Decision<i64> {
        match input {
            crate::Input::Command(n) => crate::Decision::Accept(vec![n]),
            _ => crate::Decision::Reject("limited takes commands only".into()),
        }
    }

    fn apply(state: &mut i64, event: &i64) {
        *state += event;
    }
}

/// Test agent that asks other agents and records what each ask got.
pub(crate) struct Questioner;

/// State of [`Questioner`]: the replies, rejections and timeouts each ask
/// got, in order.
#[derive(serde::Serialize, serde::Deserialize, Default, Clone, Debug, PartialEq)]
pub(crate) struct QuestionerState {
    pub(crate) answers: std::collections::BTreeMap<String, Vec<serde_json::Value>>,
    pub(crate) rejections: std::collections::BTreeMap<String, Vec<crate::AgentRef>>,
    pub(crate) timeouts: std::collections::BTreeMap<String, Vec<i64>>,
}

/// Commands of [`Questioner`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum QuestionerCmd {
    /// `ask(to_type, to_id, Answer { text }, timeout_ms)`.
    Ask {
        to_type: String,
        to_id: String,
        text: String,
        timeout_ms: u64,
    },
    /// An ask, closed in the same decision.
    AskAndClose,
    /// An ask whose body cannot be encoded.
    AskUnencodable,
    /// `humans` `await_human` calls, then `asks` asks.
    OpenMany { humans: u32, asks: u32 },
    /// `close_wait(wait)`.
    Close { wait: String },
}

/// Events of [`Questioner`], each naming its ask.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum QuestionerEvent {
    /// The ask got a reply.
    Answered(String, serde_json::Value),
    /// The ask was rejected by the agent.
    Rejected(String, crate::AgentRef),
    /// The ask timed out at the due time.
    TimedOut(String, i64),
}

impl Questioner {
    /// Asks the oracle `o-1` with a timeout of 1 s.
    fn ask_oracle(ctx: &mut crate::Ctx) -> crate::WaitId {
        let body = OracleCmd::Answer { text: "hi".into() };
        ctx.ask("oracle", "o-1", &body, std::time::Duration::from_secs(1))
    }
}

impl crate::Agent for Questioner {
    const TYPE: &'static str = "questioner";
    type State = QuestionerState;
    type Command = QuestionerCmd;
    type Event = QuestionerEvent;

    fn handle(
        _: &QuestionerState,
        input: crate::Input<QuestionerCmd>,
        ctx: &mut crate::Ctx,
    ) -> crate::Decision<QuestionerEvent> {
        use std::time::Duration;
        let events = match input {
            crate::Input::Command(QuestionerCmd::Ask {
                to_type,
                to_id,
                text,
                timeout_ms,
            }) => {
                let timeout = Duration::from_millis(timeout_ms);
                ctx.ask(&to_type, &to_id, &OracleCmd::Answer { text }, timeout);
                vec![]
            }
            crate::Input::Command(QuestionerCmd::AskAndClose) => {
                let ask = Questioner::ask_oracle(ctx);
                ctx.close_wait(&ask);
                vec![]
            }
            crate::Input::Command(QuestionerCmd::AskUnencodable) => {
                ctx.ask("oracle", "o-1", &Unencodable, Duration::from_secs(1));
                vec![]
            }
            crate::Input::Command(QuestionerCmd::OpenMany { humans, asks }) => {
                for n in 0..humans {
                    ctx.await_human(&n, None);
                }
                for _ in 0..asks {
                    Questioner::ask_oracle(ctx);
                }
                vec![]
            }
            crate::Input::Command(QuestionerCmd::Close { wait }) => {
                ctx.close_wait(&crate::WaitId(wait));
                vec![]
            }
            // A reply `{"ok":false}` is refused; `{"again":true}` closes
            // its own ask (no record) and asks again.
            crate::Input::Reply(reply) => match reply.outcome {
                crate::ReplyOutcome::Answered(value) => {
                    if value == serde_json::json!({ "ok": false }) {
                        return crate::Decision::Reject("reply refused by questioner".into());
                    }
                    if value == serde_json::json!({ "again": true }) {
                        ctx.close_wait(&reply.ask);
                        Questioner::ask_oracle(ctx);
                    }
                    vec![QuestionerEvent::Answered(reply.ask.to_string(), value)]
                }
                crate::ReplyOutcome::Rejected => {
                    vec![QuestionerEvent::Rejected(reply.ask.to_string(), reply.from)]
                }
            },
            crate::Input::AskTimedOut(out) => {
                vec![QuestionerEvent::TimedOut(
                    out.ask.to_string(),
                    out.due.as_millis(),
                )]
            }
            _ => return crate::Decision::Reject("questioner takes no such input".into()),
        };
        crate::Decision::Accept(events)
    }

    fn apply(state: &mut QuestionerState, event: &QuestionerEvent) {
        match event {
            QuestionerEvent::Answered(ask, value) => state
                .answers
                .entry(ask.clone())
                .or_default()
                .push(value.clone()),
            QuestionerEvent::Rejected(ask, from) => state
                .rejections
                .entry(ask.clone())
                .or_default()
                .push(from.clone()),
            QuestionerEvent::TimedOut(ask, due) => {
                state.timeouts.entry(ask.clone()).or_default().push(*due)
            }
        }
    }
}

/// Test agent that answers asks. Its state is the asks to answer later.
pub(crate) struct Oracle;

/// Commands of [`Oracle`], also the bodies of the messages it takes.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum OracleCmd {
    /// Replies `{"answer": text}` at once.
    Answer { text: String },
    /// Replies `1`, then `2`.
    AnswerTwice,
    /// Stores whom to reply to.
    Later,
    /// Replies `"late"` to every ask stored.
    Flush,
    /// Replies `"to"` to the `ReplyTo` given.
    To(crate::ReplyTo),
    /// Replies, then rejects.
    Refuse,
    /// Panics.
    Boom,
}

/// Events of [`Oracle`].
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum OracleEvent {
    /// An ask is to be answered later.
    Stored(crate::ReplyTo),
    /// The stored asks were answered.
    Flushed,
}

impl crate::Agent for Oracle {
    const TYPE: &'static str = "oracle";
    type State = Vec<crate::ReplyTo>;
    type Command = OracleCmd;
    type Event = OracleEvent;

    fn handle(
        state: &Vec<crate::ReplyTo>,
        input: crate::Input<OracleCmd>,
        ctx: &mut crate::Ctx,
    ) -> crate::Decision<OracleEvent> {
        let (command, asker) = match input {
            crate::Input::Command(command) => (command, None),
            crate::Input::Message(message) => (message.body, message.reply_to),
            _ => return crate::Decision::Reject("oracle takes no such input".into()),
        };
        let mut events = Vec::new();
        match (command, &asker) {
            (OracleCmd::Answer { text }, Some(to)) => {
                ctx.reply(to, &serde_json::json!({ "answer": text }));
            }
            (OracleCmd::AnswerTwice, Some(to)) => {
                ctx.reply(to, &1);
                ctx.reply(to, &2);
            }
            (OracleCmd::Later, Some(to)) => events.push(OracleEvent::Stored(to.clone())),
            (OracleCmd::Flush, _) => {
                for to in state {
                    ctx.reply(to, &"late");
                }
                events.push(OracleEvent::Flushed);
            }
            (OracleCmd::To(to), _) => ctx.reply(&to, &"to"),
            (OracleCmd::Refuse, asker) => {
                if let Some(to) = asker {
                    ctx.reply(to, &"never");
                }
                return crate::Decision::Reject("refused by oracle".into());
            }
            (OracleCmd::Boom, _) => panic!("oracle boom"),
            (OracleCmd::Answer { .. } | OracleCmd::AnswerTwice | OracleCmd::Later, None) => {}
        }
        crate::Decision::Accept(events)
    }

    fn apply(state: &mut Vec<crate::ReplyTo>, event: &OracleEvent) {
        match event {
            OracleEvent::Stored(to) => state.push(to.clone()),
            OracleEvent::Flushed => state.clear(),
        }
    }
}
