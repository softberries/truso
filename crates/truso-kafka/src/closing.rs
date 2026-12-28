//! Closing consumers off the async executor.

use std::ops::Deref;

/// A consumer, or another client, that is dropped on a blocking thread: the
/// close waits for the client in steps of 100 ms, which must not be spent on
/// an async thread. Whatever ends its owner is covered: a return, an error,
/// a dropped future. Outside a runtime it is dropped where it is.
pub(crate) struct CloseOffThread<T: Send + 'static>(Option<T>);

impl<T: Send + 'static> CloseOffThread<T> {
    /// Takes over the closing of `client`.
    pub(crate) fn new(client: T) -> CloseOffThread<T> {
        CloseOffThread(Some(client))
    }
}

impl<T: Send + 'static> Deref for CloseOffThread<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.as_ref().expect("held until dropped")
    }
}

impl<T: Send + 'static> Drop for CloseOffThread<T> {
    fn drop(&mut self) {
        let Some(client) = self.0.take() else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn_blocking(move || drop(client))),
            Err(_) => drop(client),
        }
    }
}
