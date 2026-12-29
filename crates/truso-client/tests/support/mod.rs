//! What the integration tests run against: the environment binary and a TCP
//! tap in front of its gateway.

use std::future::Future;
use std::time::Duration;

use tokio::time::timeout;
use uuid::Uuid;

pub mod env;
pub mod tap;

/// Upper bound on any wait of a test.
const T: Duration = Duration::from_secs(200);
/// Waits that must not time out, on a loaded machine neither.
pub const LONG: Duration = Duration::from_secs(120);

pub async fn bounded<F: Future>(future: F) -> F::Output {
    timeout(T, future).await.expect("not in time")
}

/// An agent id that no other test uses.
pub fn unique() -> String {
    Uuid::new_v4().simple().to_string()
}
