//! Truso's HTTP gateway: token authentication and routes over a
//! [`truso_storage::Storage`] backend.
//!
//! The gateway holds no agent keys and no state of its own. It speaks plain
//! HTTP: anywhere but loopback it belongs behind a TLS proxy. [`serve`] runs
//! it: `GET /healthz`, `GET /readyz` and, below `/v1/types/{type}`, the routes
//! that send an agent a command, a human's reply, an erase or a regenerate
//! order, and those that list or stream what agents put out and list an
//! agent's journal, the type's dead letters and its partitions' owners.
//! `GET /openapi.json` describes those below `/v1`; [`openapi_document`] is
//! that document without a running gateway.

mod auth;
mod config;
mod error;
mod hub;
mod json;
mod openapi;
mod routes;
mod server;
mod stall;
#[cfg(test)]
mod testing;

pub use auth::{Role, new_token};
pub use config::{GatewayConfig, Tokens};
pub use error::GatewayError;
pub use openapi::openapi_document;
pub use server::serve;
