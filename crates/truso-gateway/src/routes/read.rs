//! The routes that list what is stored: an agent's outputs and journal, and
//! for an operator a type's dead letters and the owners of its partitions.
//!
//! Each asks storage, not the followers: what it answers does not depend on
//! whether they are open. How many records a page reads is bounded, how many
//! bytes they have is not.

use std::sync::Arc;

use axum::extract::rejection::PathRejection;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use truso_storage::{StorageError, check_agent_id, cursor_position, partition_for};

use super::{bad_request, parameters, stream};
use crate::auth::{Role, authorize};
use crate::config::GatewayConfig;
use crate::error::{ApiError, Code};
use crate::json::{Dead, Output, OwnerEntry, Owners, Page, Record};
use crate::server::AppState;

/// Most journal records read at once. A listing stops as soon as its page is
/// full, so what is read beyond it is at most one of these.
const CHUNK: usize = 100;

pub(super) fn routes() -> Router<Arc<AppState>> {
    Router::new()
        .route("/v1/types/{type}/agents/{id}/outputs", get(outputs))
        .route("/v1/types/{type}/agents/{id}/journal", get(journal))
        .route("/v1/types/{type}/dead", get(dead))
        .route("/v1/types/{type}/owners", get(owners))
}

/// The query parameters of a listing.
#[derive(Debug, PartialEq)]
struct Params {
    limit: usize,
    /// Where an earlier page ended.
    cursor: Option<String>,
}

impl Params {
    /// Fails with `bad_request` on an unknown parameter, one given twice and
    /// a limit out of bounds.
    fn parse(uri: &Uri, config: &GatewayConfig) -> Result<Params, ApiError> {
        let (mut limit, mut cursor) = (None, None);
        for (name, value) in parameters(uri)? {
            let repeated = match name.as_str() {
                "limit" => {
                    let asked: usize = value.parse().map_err(bad_request)?;
                    if asked == 0 || asked > config.max_limit {
                        return Err(ApiError::new(Code::BadRequest));
                    }
                    limit.replace(asked).is_some()
                }
                "cursor" => cursor.replace(value).is_some(),
                _ => return Err(ApiError::new(Code::BadRequest)),
            };
            if repeated {
                return Err(ApiError::new(Code::BadRequest));
            }
        }
        Ok(Params {
            limit: limit.unwrap_or(config.default_limit.min(config.max_limit)),
            cursor,
        })
    }
}

fn failed(e: StorageError) -> ApiError {
    ApiError::of_storage(&e)
}

/// `GET …/agents/{id}/outputs`: a page, or the live outputs if the client
/// accepts events.
async fn outputs(
    State(state): State<Arc<AppState>>,
    path: Result<Path<(String, String)>, PathRejection>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Response, ApiError> {
    let Path((agent_type, agent_id)) = path.map_err(bad_request)?;
    authorize(&state, &headers, Role::Read, &agent_type)?;
    check_agent_id(&agent_id).map_err(bad_request)?;
    if stream::accepts_events(&headers) {
        return stream::of_agent(&state, &agent_type, &agent_id, &headers, &uri);
    }
    let Params { limit, cursor } = Params::parse(&uri, &state.config)?;
    let reader = state.storage.reader();
    let max_scan = state.config.max_scan_records;
    let page =
        reader.read_agent_outputs(&agent_type, &agent_id, cursor.as_deref(), limit, max_scan);
    let page = page.await.map_err(failed)?;
    let shown = Page {
        items: page.items.iter().map(Output::new).collect(),
        next: &page.next,
        more: page.more,
    };
    Ok(Json(shown).into_response())
}

/// `GET …/agents/{id}/journal`. The cursor is `j` and the offset in the
/// agent's partition to read on from.
async fn journal(
    State(state): State<Arc<AppState>>,
    path: Result<Path<(String, String)>, PathRejection>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Response, ApiError> {
    let Path((agent_type, agent_id)) = path.map_err(bad_request)?;
    authorize(&state, &headers, Role::Read, &agent_type)?;
    check_agent_id(&agent_id).map_err(bad_request)?;
    let Params { limit, cursor } = Params::parse(&uri, &state.config)?;
    let position = |cursor: String| match cursor.strip_prefix('j') {
        Some(offset) => cursor_position(offset).map_err(bad_request),
        None => Err(ApiError::new(Code::BadRequest)),
    };
    let from = cursor.map(position).transpose()?;

    let partitions = state.storage.partition_count(&agent_type).await;
    let partition = partition_for(&agent_id, partitions.map_err(failed)?);
    // Of this request alone: Kafka's keeps a consumer fetching between two
    // chunks, until the reader is dropped.
    let reader = state.storage.reader();
    let mut at = match from {
        Some(from) => from,
        None => {
            let bounds = reader.offsets(&agent_type, partition).await;
            bounds.map_err(failed)?.0
        }
    };
    let mut found = Vec::new();
    let mut may_read = state.config.max_scan_records;
    let more = loop {
        if found.len() == limit || may_read == 0 {
            break true;
        }
        let chunk = reader.read_chunk(&agent_type, partition, at, CHUNK.min(may_read));
        let chunk = chunk.await.map_err(failed)?;
        may_read -= chunk.records.len();
        let mut records = chunk.records.into_iter();
        while found.len() < limit
            && let Some((offset, env)) = records.next()
        {
            at = offset + 1;
            if env.agent_id == agent_id {
                found.push(env);
            }
        }
        if chunk.next.is_none() && records.len() == 0 {
            break false;
        }
    };
    let shown = Page {
        items: found.iter().map(Record::new).collect(),
        next: &format!("j{at}"),
        more,
    };
    Ok(Json(shown).into_response())
}

/// `GET …/dead`.
async fn dead(
    State(state): State<Arc<AppState>>,
    path: Result<Path<String>, PathRejection>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Response, ApiError> {
    let Path(agent_type) = path.map_err(bad_request)?;
    authorize(&state, &headers, Role::Admin, &agent_type)?;
    let Params { limit, cursor } = Params::parse(&uri, &state.config)?;
    let reader = state.storage.reader();
    let page = reader.read_dead_page(&agent_type, cursor.as_deref(), limit);
    let page = page.await.map_err(failed)?;
    let shown = Page {
        items: page.items.iter().map(Dead::new).collect(),
        next: &page.next,
        more: page.more,
    };
    Ok(Json(shown).into_response())
}

/// `GET …/owners`.
async fn owners(
    State(state): State<Arc<AppState>>,
    path: Result<Path<String>, PathRejection>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Response, ApiError> {
    let Path(agent_type) = path.map_err(bad_request)?;
    authorize(&state, &headers, Role::Admin, &agent_type)?;
    if !parameters(&uri)?.is_empty() {
        return Err(ApiError::new(Code::BadRequest));
    }
    let partitions = state.storage.partition_count(&agent_type).await;
    let partitions = partitions.map_err(failed)?;
    let map = state.storage.owners().load().await.map_err(failed)?;
    let of_type = map.iter().filter(|((name, _), _)| *name == agent_type);
    let mut owners: Vec<_> = of_type
        .map(|((_, partition), owner)| OwnerEntry::new(*partition, owner))
        .collect();
    owners.sort_by_key(OwnerEntry::partition);
    Ok(Json(Owners { partitions, owners }).into_response())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::body::{Body, to_bytes};
    use axum::extract::Request;
    use serde_json::Value;
    use tokio::time::timeout;
    use tower::ServiceExt;
    use truso_core::Kind;
    use truso_storage::dead_cursor;

    use super::*;
    use crate::hub::Hub;
    use crate::server::router;
    use crate::testing::{Scripted, record};

    const TYPE: &str = "counter";

    async fn gateway(storage: &Arc<Scripted>, config: GatewayConfig) -> Router {
        let config = GatewayConfig {
            types: vec![TYPE.to_owned()],
            ..config
        };
        let hub = Hub::start(Arc::clone(storage) as _, &config);
        let hub = hub.await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let state = AppState::new(Arc::clone(storage) as _, config, hub);
        router(Arc::new(state.unwrap()))
    }

    async fn ask(router: &Router, path: &str) -> (u16, Value) {
        let request = Request::get(format!("/v1/types/{TYPE}/{path}"));
        let request = request.body(Body::empty()).unwrap();
        let answer = router.clone().oneshot(request).await.unwrap();
        let status = answer.status().as_u16();
        let body = to_bytes(answer.into_body(), 1_000_000).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    fn seqs(page: &Value) -> Vec<u64> {
        let items = page["items"].as_array().unwrap().iter();
        items.map(|item| item["seq"].as_u64().unwrap()).collect()
    }

    /// Records of `a`, each after `others` of `b`. Offsets are even.
    fn fill(storage: &Scripted, records: u64, others: u64) {
        for seq in 1..=records {
            for _ in 0..others {
                storage.journal(TYPE, 0, record("b", 1, Kind::Event, (0, 0)));
            }
            storage.journal(TYPE, 0, record("a", seq, Kind::Event, (0, 0)));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn journal_page_stops_at_the_scan_cap_and_goes_on() {
        let storage = Scripted::new(1);
        fill(&storage, 2, 250);
        let config = GatewayConfig {
            max_scan_records: 120,
            ..GatewayConfig::default()
        };
        let router = gateway(&storage, config).await;
        let (mut path, mut found) = ("agents/a/journal".to_owned(), Vec::new());
        let mut asked = 0;
        loop {
            let before = storage.records_read();
            let (status, page) = ask(&router, &path).await;
            assert_eq!(status, 200);
            assert!(storage.records_read() - before <= 120);
            asked += 1;
            found.extend(seqs(&page));
            path = format!("agents/a/journal?cursor={}", page["next"].as_str().unwrap());
            if page["more"] == false {
                break;
            }
        }
        assert_eq!((asked, found), (5, vec![1, 2]));
        // Nothing is left: the cursor stays.
        let (_, page) = ask(&router, &path).await;
        assert!(path.ends_with(page["next"].as_str().unwrap()));
        assert_eq!((seqs(&page), &page["more"]), (vec![], &Value::Bool(false)));
    }

    #[tokio::test(start_paused = true)]
    async fn full_journal_page_ends_after_its_last_item() {
        let storage = Scripted::new(1);
        fill(&storage, 5, 1);
        let router = gateway(&storage, GatewayConfig::default()).await;
        let (_, page) = ask(&router, "agents/a/journal?limit=3").await;
        assert_eq!((seqs(&page), &page["more"]), (vec![1, 2, 3], &true.into()));
        assert_eq!(page["next"], "j11");
        let (_, page) = ask(&router, "agents/a/journal?limit=2&cursor=j11").await;
        assert_eq!((seqs(&page), &page["more"]), (vec![4, 5], &false.into()));
    }

    /// The reader goes with its request, answered or not, and with it the
    /// consumer Kafka's keeps.
    #[tokio::test(start_paused = true)]
    async fn journal_listing_drops_its_reader() {
        let storage = Scripted::new(1);
        fill(&storage, 300, 0);
        let router = gateway(&storage, GatewayConfig::default()).await;
        assert_eq!(ask(&router, "agents/a/journal?limit=5").await.0, 200);
        assert_eq!((storage.readers_made(), storage.readers_open()), (1, 0));
        storage.hold_reads(true);
        let asked = ask(&router, "agents/a/journal");
        let answer = timeout(Duration::from_secs(1), async {
            tokio::select! {
                answer = asked => panic!("{answer:?}"),
                () = async {
                    while storage.readers_open() == 0 {
                        tokio::task::yield_now().await;
                    }
                    std::future::pending().await
                } => {}
            }
        });
        assert!(answer.await.is_err());
        assert_eq!((storage.readers_made(), storage.readers_open()), (2, 0));
    }

    /// The cursor has a position per partition; it must fit into a URL.
    #[tokio::test(start_paused = true)]
    async fn dead_letter_cursor_of_many_partitions_is_taken() {
        let partitions = 1_000;
        let storage = Scripted::new(partitions);
        let router = gateway(&storage, GatewayConfig::default()).await;
        let cursor = dead_cursor(&vec![i64::MAX; partitions as usize]);
        assert_eq!(cursor.len(), 20_000);
        let (status, page) = ask(&router, &format!("dead?cursor={cursor}")).await;
        assert_eq!(
            (status, page["next"].as_str()),
            (200, Some(cursor.as_str()))
        );
    }
}
