//! The baseline Truso is compared with: the service one would write first
//! without it, an HTTP service that keeps one counter per agent in a
//! PostgreSQL row, or in a hash map.
//!
//! | Route | Behaviour |
//! |---|---|
//! | `POST /agents/{id}/step` | adds one to the counter |
//! | `POST /agents/{id}/ask` | one LLM call, then adds one |
//! | `POST /agents/{id}/flow` | an LLM call, the tool, a second LLM call, then adds one |
//! | `GET /agents/{id}` | `{"value": <n>}`, 0 for an agent never stepped |
//! | `GET /healthz` | `200` |
//!
//! A `POST` takes `{"marker": "<m>"}` and answers `{"marker": "<m>", "value": <n>}`.
//! A marker that is empty or holds whitespace, or an id holding a NUL, is
//! `400`. An outside call that fails is `502`, a failed statement `500`; neither
//! adds to the counter. The outside calls are made before the update, so no
//! transaction is open while they run. Nothing records them: a service killed
//! between a call and the update forgets the call, and a repeated request
//! makes it again (the tool is sent no `Idempotency-Key`). A failed statement is
//! logged on stderr by its kind and SQLSTATE; nothing else is.
//!
//! The outside calls go to the [stub](crate::stub).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, anyhow, ensure};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State as Shared};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::net::TcpListener;

use crate::agent::{MAX_TOKENS, MODEL, TOOL};
use crate::sizes;

/// Connections of the PostgreSQL pool.
pub(crate) const POOL_SIZE: u32 = 16;
/// How long one outside call may take.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest identifier PostgreSQL keeps; it cuts a longer one, so that two
/// names could mean one table.
const MAX_TABLE_NAME: usize = 63;

/// Where the counters are kept.
pub enum State {
    /// One row per agent.
    Postgres {
        /// Connection URL; holds the password, so it is not logged.
        url: String,
        /// The table, created if absent: lowercase letters, digits and `_`.
        table: String,
    },
    /// A hash map, gone with the process.
    Memory,
}

enum Store {
    Postgres {
        pool: PgPool,
        /// The statements, built once; the client prepares each one once per
        /// connection and keeps it.
        add: Arc<str>,
        read: Arc<str>,
    },
    Memory(Mutex<HashMap<String, i64>>),
}

impl Store {
    async fn open(state: State) -> anyhow::Result<Store> {
        let State::Postgres { url, table } = state else {
            return Ok(Store::Memory(Mutex::default()));
        };
        // The name goes into the SQL text: nothing else may.
        ensure!(
            (1..=MAX_TABLE_NAME).contains(&table.len())
                && table
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
            "the table name must be 1 to {MAX_TABLE_NAME} characters of [a-z0-9_]"
        );
        // The parse error is not passed on: the URL is never echoed.
        let options: PgConnectOptions = url
            .parse()
            .map_err(|_| anyhow!("the database URL is not valid"))?;
        let pool = PgPoolOptions::new()
            .max_connections(POOL_SIZE)
            // The default pings a connection before each use, one more round
            // trip for every statement.
            .test_before_acquire(false)
            .connect_with(options)
            .await
            .context("cannot connect to PostgreSQL")?;
        // Quoted, so that a name such as `1` or `user` is a name.
        let table = format!("\"{table}\"");
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TABLE IF NOT EXISTS {table} (id text primary key, n bigint not null)"
        )))
        .execute(&pool)
        .await
        .context("cannot create the table")?;
        let add = format!(
            "INSERT INTO {table} (id, n) VALUES ($1, 1) \
             ON CONFLICT (id) DO UPDATE SET n = {table}.n + 1 RETURNING n"
        );
        let read = format!("SELECT n FROM {table} WHERE id = $1");
        Ok(Store::Postgres {
            pool,
            add: add.into(),
            read: read.into(),
        })
    }

    /// Adds one to the counter of `id` and returns it.
    async fn add(&self, id: &str) -> Result<i64, Failure> {
        match self {
            Store::Postgres { pool, add, .. } => sqlx::query_scalar(AssertSqlSafe(add.clone()))
                .bind(id)
                .fetch_one(pool)
                .await
                .map_err(|e| failed_statement(&e)),
            Store::Memory(counters) => {
                let mut counters = counters.lock().unwrap_or_else(PoisonError::into_inner);
                let n = counters.entry(id.to_owned()).or_default();
                *n += 1;
                Ok(*n)
            }
        }
    }

    async fn read(&self, id: &str) -> Result<i64, Failure> {
        match self {
            Store::Postgres { pool, read, .. } => sqlx::query_scalar(AssertSqlSafe(read.clone()))
                .bind(id)
                .fetch_optional(pool)
                .await
                .map(Option::unwrap_or_default)
                .map_err(|e| failed_statement(&e)),
            Store::Memory(counters) => Ok(counters
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(id)
                .copied()
                .unwrap_or_default()),
        }
    }
}

/// The stub as the service reaches it.
struct Outside {
    client: reqwest::Client,
    chat: String,
    tool: String,
}

impl Outside {
    fn new(stub_url: &str) -> anyhow::Result<Outside> {
        let stub = stub_url.trim_end_matches('/');
        // Neither the URL nor the parse error is echoed.
        ensure!(
            reqwest::Url::parse(stub).is_ok_and(|url| url.scheme() == "http"),
            "the stub URL must be an absolute http URL"
        );
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(CALL_TIMEOUT)
            .build()
            .context("cannot build the HTTP client")?;
        Ok(Outside {
            client,
            chat: format!("{stub}/v1/chat/completions"),
            tool: format!("{stub}/tool/{TOOL}"),
        })
    }

    /// Posts `body` and reads the JSON answer of a `2xx`.
    async fn call(&self, url: &str, body: &Value) -> Result<Value, Failure> {
        let response = self
            .client
            .post(url)
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|_| Failure::Outside)?;
        let answer = response.bytes().await.map_err(|_| Failure::Outside)?;
        serde_json::from_slice(&answer).map_err(|_| Failure::Outside)
    }

    /// The LLM call number `position` of the command `marker`.
    async fn llm(&self, marker: &str, position: u32) -> Result<(), Failure> {
        let body = json!({
            "model": MODEL,
            "max_tokens": MAX_TOKENS,
            "messages": [{"role": "user", "content": format!("bench {marker} {position}")}],
        });
        let answer = self.call(&self.chat, &body).await?;
        match answer["choices"][0]["message"]["content"].as_str() {
            Some(_) => Ok(()),
            None => Err(Failure::Outside),
        }
    }

    async fn charge(&self, marker: &str) -> Result<(), Failure> {
        self.call(&self.tool, &json!({ "marker": marker })).await?;
        Ok(())
    }
}

struct Service {
    store: Store,
    /// Absent without a stub URL: `ask` and `flow` then answer `502`.
    outside: Option<Outside>,
}

/// Why a request was not carried out. It holds nothing of the request.
enum Failure {
    Request,
    Outside,
    Store,
}

/// Logs why a statement failed, in words that hold neither the URL nor the
/// agent id.
fn failed_statement(error: &sqlx::Error) -> Failure {
    eprintln!("a statement failed: {}", sizes::kind(error));
    Failure::Store
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let (status, error) = match self {
            Failure::Request => (StatusCode::BAD_REQUEST, "unreadable request"),
            Failure::Outside => (StatusCode::BAD_GATEWAY, "outside call failed"),
            Failure::Store => (StatusCode::INTERNAL_SERVER_ERROR, "state unavailable"),
        };
        (status, Json(json!({ "error": error }))).into_response()
    }
}

#[derive(Clone, Copy)]
enum Work {
    Step,
    Ask,
    Flow,
}

#[derive(Deserialize)]
struct Command {
    marker: String,
}

/// The agent id, if both stores can hold it: PostgreSQL text holds no NUL.
fn agent_id(id: &str) -> Result<&str, Failure> {
    if id.contains('\0') {
        return Err(Failure::Request);
    }
    Ok(id)
}

async fn run(service: &Service, work: Work, id: &str, body: &[u8]) -> Result<Response, Failure> {
    let id = agent_id(id)?;
    let Command { marker } = serde_json::from_slice(body).map_err(|_| Failure::Request)?;
    // The stub reads the marker back from a prompt, as a word of it.
    if marker.is_empty() || marker.contains(char::is_whitespace) {
        return Err(Failure::Request);
    }
    if !matches!(work, Work::Step) {
        let outside = service.outside.as_ref().ok_or(Failure::Outside)?;
        outside.llm(&marker, 1).await?;
        if matches!(work, Work::Flow) {
            outside.charge(&marker).await?;
            outside.llm(&marker, 2).await?;
        }
    }
    let value = service.store.add(id).await?;
    Ok(Json(json!({ "marker": marker, "value": value })).into_response())
}

/// The handler of one kind of work.
fn command(work: Work) -> axum::routing::MethodRouter<Arc<Service>> {
    post(
        move |Shared(service): Shared<Arc<Service>>, Path(id): Path<String>, body: Bytes| async move {
            run(&service, work, &id, &body).await
        },
    )
}

async fn value(
    Shared(service): Shared<Arc<Service>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, Failure> {
    let value = service.store.read(agent_id(&id)?).await?;
    Ok(Json(json!({ "value": value })))
}

/// Serves the service on `listener`, with its counters in `state` and its
/// outside calls made to the stub at `stub_url`. It runs until the future is
/// dropped.
///
/// # Errors
///
/// If the table name or a URL is refused, PostgreSQL cannot be reached or
/// the table created, or the server fails. No error names a URL.
pub async fn serve(
    listener: TcpListener,
    state: State,
    stub_url: Option<String>,
) -> anyhow::Result<()> {
    let outside = stub_url.as_deref().map(Outside::new).transpose()?;
    let service = Service {
        store: Store::open(state).await?,
        outside,
    };
    let router = Router::new()
        .route("/agents/{id}", get(value))
        .route("/agents/{id}/step", command(Work::Step))
        .route("/agents/{id}/ask", command(Work::Ask))
        .route("/agents/{id}/flow", command(Work::Flow))
        .route("/healthz", get(|| async { StatusCode::OK }))
        .with_state(Arc::new(service));
    Ok(axum::serve(listener, router).await?)
}
