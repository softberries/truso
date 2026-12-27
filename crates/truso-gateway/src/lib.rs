//! Truso's HTTP gateway: token authentication and routes over a
//! [`truso_storage::Storage`] backend.
//!
//! The gateway holds no agent keys and no state of its own. It speaks plain
//! HTTP: anywhere but loopback it belongs behind a TLS proxy. [`serve`] runs
//! it; so far it answers `GET /healthz` and `GET /readyz`.

mod auth;
mod config;
mod error;
mod hub;
mod server;
#[cfg(test)]
mod testing;

pub use auth::{Role, new_token};
pub use config::{GatewayConfig, Tokens};
pub use error::GatewayError;
pub use server::serve;
