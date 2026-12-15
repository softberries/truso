//! Waking sources on notifications: one `LISTEN` connection per source.

use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::{PgListener, PgPoolOptions};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use truso_storage::StorageError;

use crate::Db;
use crate::error::sql;

/// Which notifications of a channel wake the source.
pub(crate) enum Filter {
    /// Every notification.
    All,
    /// Notifications whose payload is `<agent type>:<anything>` for this
    /// agent type (the send statement's payload).
    AgentType(String),
}

impl Filter {
    fn matches(&self, payload: &str) -> bool {
        match self {
            Filter::All => true,
            Filter::AgentType(name) => payload
                .rsplit_once(':')
                .is_some_and(|(agent_type, _)| agent_type == name),
        }
    }
}

/// A task listening on one channel, signalling [`Listener::wake`]; stopped
/// when dropped.
///
/// Notifications only wake a source early; the source also polls every
/// poll interval, so a notification lost while the listener reconnects
/// delays a record by at most that interval.
pub(crate) struct Listener {
    /// Signalled on each matching notification, and after each reconnection
    /// (notifications sent meanwhile are lost).
    pub(crate) wake: Arc<Notify>,
    task: JoinHandle<()>,
}

impl Listener {
    /// Listens on `channel` through a connection of its own: a pool of one
    /// connection with the shared pool's connect options, so the listener
    /// takes nothing from the shared pool and reconnects through it.
    pub(crate) async fn start(
        db: &Db,
        channel: &str,
        filter: Filter,
    ) -> Result<Listener, StorageError> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .max_lifetime(None)
            .idle_timeout(None)
            .acquire_timeout(db.pool.options().get_acquire_timeout())
            .connect_lazy_with((*db.pool.connect_options()).clone());
        let mut listener = PgListener::connect_with(&pool).await.map_err(sql)?;
        listener.listen(channel).await.map_err(sql)?;
        let wake = Arc::new(Notify::new());
        let task = tokio::spawn(listen(
            listener,
            filter,
            Arc::clone(&wake),
            db.poll_interval,
        ));
        Ok(Listener { wake, task })
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Signals `wake` on every matching notification and after every
/// reconnection (`try_recv` returns `None` once it has reconnected a lost
/// connection). After an error (reconnection failed), waits `retry` before
/// trying again. The first error after a working connection is logged as a
/// warning, the ones after it at debug level, so an outage does not log
/// every `retry`; the error text names neither the URL nor the password
/// ([`crate::error`]).
async fn listen(mut listener: PgListener, filter: Filter, wake: Arc<Notify>, retry: Duration) {
    let mut failing = false;
    loop {
        match listener.try_recv().await {
            Ok(Some(n)) => {
                failing = false;
                if filter.matches(n.payload()) {
                    wake.notify_one();
                }
            }
            Ok(None) => {
                failing = false;
                wake.notify_one();
            }
            Err(e) => {
                let error = sql(e);
                if failing {
                    tracing::debug!(%error, "listener still cannot reconnect");
                } else {
                    tracing::warn!(
                        %error,
                        "listener lost its connection and cannot reconnect; \
                         sources fall back to polling until it does"
                    );
                }
                failing = true;
                tokio::time::sleep(retry).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_type_filter_compares_the_whole_name() {
        let f = Filter::AgentType("a:b".into());
        assert!(f.matches("a:b:3"));
        assert!(!f.matches("a:3"));
        assert!(!f.matches("a:bc:3"));
        assert!(!f.matches("a:b"));
        assert!(Filter::All.matches("anything"));
    }
}
