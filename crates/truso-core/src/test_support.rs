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
        deferred: DeferredCall {
            call_id: "a:8".into(),
            upto_seq: 7,
            request: crate::agent::ConverseRequest {
                model: "m".into(),
                system: None,
                tools: Vec::new(),
                max_tokens: 64,
                params: serde_json::Map::new(),
            },
        },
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
