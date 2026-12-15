//! The process stop signals a node stops gracefully on.

/// Resolves when the process is asked to stop: on SIGINT (Ctrl-C) and, on
/// Unix, on SIGTERM (what a supervisor, `systemd` or a container runtime
/// sends). Pass it to [`crate::Node::run`] so that either signal stops the
/// node gracefully: it finishes or aborts its open transaction and leaves
/// its membership before `run` returns.
///
/// The handlers are installed when the future is first polled; until then
/// each signal keeps its default action (ending the process). Once
/// installed, they stay installed for the life of the process (Tokio does
/// not restore the default), so a second signal does not end the process
/// either. If a handler cannot be installed, the error is logged and the
/// future resolves at once, so the node stops instead of running with no
/// way to stop it gracefully.
pub async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "cannot listen for SIGTERM; stopping");
                return;
            }
        };
        tokio::select! {
            r = tokio::signal::ctrl_c() => {
                if let Err(e) = r {
                    tracing::error!(error = %e, "cannot listen for SIGINT; stopping");
                }
            }
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    if let Err(e) = tokio::signal::ctrl_c().await {
        tracing::error!(error = %e, "cannot listen for Ctrl-C; stopping");
    }
}
