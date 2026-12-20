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
