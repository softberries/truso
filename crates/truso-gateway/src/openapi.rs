//! The OpenAPI document of the routes below `/v1`, written by hand. A test
//! compares its routes with [`crate::routes::route_table`], others its schemas
//! with what [`crate::json`] writes. Client SDKs name their types after its
//! components, so every body is one.

use serde_json::{Value, json};
use truso_core::MAX_COMMAND_ID_BYTES;

use crate::config::GatewayConfig;
use crate::error::{ApiError, Code};

const ABOUT: &str = "Sends commands to Truso agents and reads what they did.\n\n\
    Requests need a bearer token whose entry covers the agent type and has the role named with \
    the operation; a gateway started without authentication takes every request. A query \
    parameter an operation does not name, or one given twice, is 400 `bad_request`, and so is a \
    request header whose name starts with `truso-`. The message of an error is fixed for its \
    code. Until the gateway has followed every partition once, every operation answers 503 \
    `not_ready`.";

const COMMAND: &str = "Stores the body as a command to the agent. Role: `send`.\n\n\
    `wait=output` returns the first output after this command was accepted; with several \
    callers on one agent it may answer another caller's command.\n\n\
    With an `Idempotency-Key`, a repeated command the agent has already accepted is not \
    processed again: a retry that answers `duplicate` carries no output: read the agent's \
    outputs. A rejected command is not remembered: a retry of it is decided on again.";

const REPLY: &str = "Stores the body as a human's reply to an open wait of the agent. Role: \
    `reply`.\n\n\
    With `wait=processed` or `wait=output`, a reply to a wait that is not open, never was or is \
    another agent's is 409 `wait_not_open`. So is a repeated reply with the same \
    `Idempotency-Key`, not `duplicate`: the first one has closed the wait. A reply the agent \
    rejects leaves the wait open.";

const ERASE: &str = "Orders the agent's erasure: its key is deleted, and what it encrypted can \
    no longer be read. Role: `erase`.\n\n\
    It takes no body and no `Idempotency-Key`. An erased agent puts out nothing more, so \
    `wait=output` is accepted and treated as `processed`.";

const REGENERATE: &str = "Orders a new summary of the agent's conversation. Role: `admin`.\n\n\
    It takes no body and no `Idempotency-Key`. A regeneration causes no output, so \
    `wait=output` is accepted and treated as `processed`; it does not wait until the summary is \
    made.";

const JOURNAL: &str = "Lists the agent's journal records in sequence order. Role: `read`.\n\n\
    An encrypted record is listed without its payload. A payload in the blob store is listed by \
    its hash, size and media type.\n\n\
    The payloads of a page have at most 8 MiB together, unless it has a single record: a page \
    may be short of its `limit` for that. A `cursor` whose records are no longer stored reads on \
    from the first one that is.";

const DEAD: &str = "Lists the agent type's dead letters: commands that were set aside instead of \
    processed. Role: `admin`.";

const OWNERS: &str = "Lists the nodes that last announced to own the agent type's partitions. \
    Role: `admin`.";

const STORED: &str = "`stored`: the command is stored. `pending`: it is stored, and the wait \
    ended without a result: at its timeout, or because the gateway stopped or could not follow \
    the agent. With `seq` the command was accepted, and only an output after it is missing. \
    Without it, the command may still be processed, may have been, or may have been set aside as \
    a dead letter, for example because the agent was erased; then no outcome ever comes. \
    `GET /v1/types/{type}/dead` lists the dead letters.";

const UNSURE: &str = " The command may be stored all the same: retry with the same \
    `Idempotency-Key`.";
const UNSURE_CONTROL: &str = " The order may be stored all the same.";

/// `max_record_bytes` of the offline document: Kafka's default, which is the
/// smaller of the two backends' (PostgreSQL takes 16 MiB).
const OFFLINE_MAX_RECORD_BYTES: usize = 1_000_000;

/// The document of the HTTP API, the same on every machine: that of a gateway
/// with [`GatewayConfig::default`] on Kafka with its default record limit. A
/// running gateway serves its own, with the limits it has, at
/// `GET /openapi.json`.
pub fn openapi_document() -> Value {
    let config = GatewayConfig::default();
    let max_body = OFFLINE_MAX_RECORD_BYTES.saturating_sub(config.body_headroom_bytes);
    document(&config, max_body)
}

/// The document of a gateway with `config` that takes bodies of `max_body`
/// bytes.
pub(crate) fn document(config: &GatewayConfig, max_body: usize) -> Value {
    let page_too = |page: &str| page_parameters(config, page);
    let agent = || vec![agent_type(), agent_id()];
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Truso gateway",
            "version": env!("CARGO_PKG_VERSION"),
            "description": ABOUT,
        },
        "security": [{"bearer": []}],
        "paths": {
            "/v1/types/{type}/agents/{id}/commands": {"post": {
                "operationId": "sendCommand",
                "summary": "Send a command",
                "description": COMMAND,
                "parameters": joined([agent(), wait_parameters(config, true), vec![key()]]),
                "requestBody": {
                    "required": true,
                    "description": format!(
                        "{} JSON is stored as the agent's command; an octet stream is stored as \
                         it is, without a codec.",
                        body_limit(max_body),
                    ),
                    "content": {
                        "application/json": {"schema": true},
                        "application/octet-stream": {"schema": {}},
                    },
                },
                "responses": write_responses(
                    max_body,
                    "The agent accepted the command, or had already accepted one with its \
                     `Idempotency-Key`.",
                    "CommandDecided",
                    UNSURE,
                    None,
                ),
            }},
            "/v1/types/{type}/agents/{id}/waits/{wait_id}/reply": {"post": {
                "operationId": "reply",
                "summary": "Answer an open human wait",
                "description": REPLY,
                "parameters": joined([
                    agent(),
                    vec![path_parameter("wait_id", "The wait, as the agent named it.")],
                    wait_parameters(config, true),
                    vec![key()],
                ]),
                "requestBody": {
                    "required": true,
                    "description": body_limit(max_body),
                    "content": {"application/json": {"schema": true}},
                },
                "responses": write_responses(
                    max_body,
                    "The agent accepted the reply. `duplicate`: the wait is still open, and the \
                     agent had already accepted another input with this `Idempotency-Key`.",
                    "CommandDecided",
                    UNSURE,
                    Some("With a wait: the human wait is not open."),
                ),
            }},
            "/v1/types/{type}/agents/{id}/erase": {"post": {
                "operationId": "erase",
                "summary": "Erase an agent",
                "description": ERASE,
                "parameters": joined([agent(), wait_parameters(config, false)]),
                "responses": write_responses(
                    max_body, "The agent is erased.", "Accepted", UNSURE_CONTROL, None,
                ),
            }},
            "/v1/types/{type}/agents/{id}/regenerate": {"post": {
                "operationId": "regenerate",
                "summary": "Regenerate an agent's context view",
                "description": REGENERATE,
                "parameters": joined([
                    agent(),
                    wait_parameters(config, false),
                    vec![query(
                        "generator",
                        json!({"type": "string", "minLength": 1}),
                        "The summariser to use; the agent type's own if not given.",
                    )],
                ]),
                "responses": write_responses(
                    max_body, "The regeneration has begun.", "Accepted", UNSURE_CONTROL, None,
                ),
            }},
            "/v1/types/{type}/agents/{id}/outputs": {"get": {
                "operationId": "agentOutputs",
                "summary": "List or follow an agent's outputs",
                "description": format!(
                    "Lists the agent's outputs in sequence order, or, if `Accept` names \
                     `text/event-stream`, streams the new ones. Role: `read`.\n\n\
                     A stream takes no query parameters. {}\n\n\
                     With `Last-Event-ID` it resumes after that output. If the gateway no longer \
                     holds what came right after it, the first event is `gap`, with the \
                     data `{{}}` and no `id`: outputs may be missing, and are found in the list. \
                     `Last-Event-ID: 0` always gets `gap` first, whether or not the agent has \
                     outputs, and the stream is live from before the `gap` is sent.",
                    stream_text(config, "Its `id` is the output's `seq`."),
                ),
                "parameters": joined([agent(), page_too("of a list"), vec![last_event_id()]]),
                "responses": read_responses(
                    json!({
                        "description": "A page, or the stream.",
                        "content": {
                            "application/json": {"schema": schema("OutputPage")},
                            "text/event-stream": {
                                "schema": {"type": "string"},
                                "x-sse-events": {"output": schema("Output"), "gap": schema("Gap")},
                            },
                        },
                    }),
                    &[Code::Overloaded, Code::NotReady, Code::StorageUnavailable],
                ),
            }},
            "/v1/types/{type}/agents/{id}/journal": {"get": {
                "operationId": "agentJournal",
                "summary": "List an agent's journal",
                "description": JOURNAL,
                "parameters": joined([agent(), page_too("")]),
                "responses": read_responses(
                    ok("A page.", schema("RecordPage")),
                    &[Code::Overloaded, Code::NotReady, Code::StorageUnavailable],
                ),
            }},
            "/v1/types/{type}/outputs": {"get": {
                "operationId": "typeOutputs",
                "summary": "Follow the outputs of every agent of a type",
                "description": format!(
                    "Streams the new outputs of the type's agents, those of one agent in \
                     sequence order. Role: `read`.\n\n\
                     `Accept` must name `text/event-stream`. It takes no query parameters. {} \
                     The stream cannot be resumed: a request with `Last-Event-ID` is 400 \
                     `bad_request`.",
                    stream_text(config, "It has no `id`."),
                ),
                "parameters": [agent_type()],
                "responses": read_responses(
                    json!({
                        "description": "The stream.",
                        "content": {"text/event-stream": {
                            "schema": {"type": "string"},
                            "x-sse-events": {"output": schema("Output")},
                        }},
                    }),
                    &[Code::Overloaded, Code::NotReady],
                ),
            }},
            "/v1/types/{type}/dead": {"get": {
                "operationId": "deadLetters",
                "summary": "List dead letters",
                "description": DEAD,
                "parameters": joined([vec![agent_type()], page_too("")]),
                "responses": read_responses(
                    ok("A page.", schema("DeadLetterPage")),
                    &[Code::Overloaded, Code::NotReady, Code::StorageUnavailable],
                ),
            }},
            "/v1/types/{type}/owners": {"get": {
                "operationId": "owners",
                "summary": "List partition owners",
                "description": OWNERS,
                "parameters": [agent_type()],
                "responses": read_responses(
                    ok("The owners.", schema("Owners")),
                    &[Code::Overloaded, Code::NotReady, Code::StorageUnavailable],
                ),
            }},
        },
        "components": {
            "securitySchemes": {"bearer": {
                "type": "http",
                "scheme": "bearer",
                "description": "`Authorization: Bearer <token>`",
            }},
            "schemas": schemas(),
        },
    })
}

fn joined<const N: usize>(parts: [Vec<Value>; N]) -> Value {
    parts.concat().into()
}

/// What the streams have in common; `id` is about an event's id.
fn stream_text(config: &GatewayConfig, id: &str) -> String {
    format!(
        "Each output is an event `output` with an `Output` as JSON in its `data`. {id} A comment \
         is sent every {} ms without an event. The stream ends when the gateway stops, and when \
         the client reads too slowly.",
        config.sse_heartbeat.as_millis()
    )
}

fn schema(name: &str) -> Value {
    json!({"$ref": format!("#/components/schemas/{name}")})
}

fn ok(description: &str, schema: Value) -> Value {
    json!({
        "description": description,
        "content": {"application/json": {"schema": schema}},
    })
}

/// What a request body's description says of its size.
fn body_limit(max_body: usize) -> String {
    format!(
        "At most {max_body} bytes: the storage backend's record limit less the gateway's \
         headroom. `truso gateway openapi` prints the figure of the smaller default limit, \
         Kafka's."
    )
}

/// A page of `item`s.
fn page(item: &str) -> Value {
    json!({
        "type": "object",
        "required": ["items", "next", "more"],
        "properties": {
            "items": {"type": "array", "items": schema(item)},
            "next": {"type": "string", "description": "The `cursor` to read on from."},
            "more": {
                "type": "boolean",
                "description": "Whether there may be more to read now. A page may be short of \
                    its `limit`, or empty, and there still be more.",
            },
        },
    })
}

fn path_parameter(name: &str, description: &str) -> Value {
    json!({
        "name": name,
        "in": "path",
        "required": true,
        "description": description,
        "schema": {"type": "string"},
    })
}

fn agent_type() -> Value {
    path_parameter("type", "The agent type.")
}

fn agent_id() -> Value {
    path_parameter("id", "The agent, percent-encoded. It may not hold U+0000.")
}

fn query(name: &str, schema: Value, description: &str) -> Value {
    json!({"name": name, "in": "query", "description": description, "schema": schema})
}

/// `limit` and `cursor`; `which` pages they are parameters of.
fn page_parameters(config: &GatewayConfig, which: &str) -> Vec<Value> {
    let limit = json!({
        "type": "integer",
        "minimum": 1,
        "maximum": config.max_limit,
        "default": config.default_limit.min(config.max_limit),
    });
    let most = format!("Most items {which}").trim_end().to_owned();
    vec![
        query("limit", limit, &format!("{most}.")),
        query(
            "cursor",
            json!({"type": "string"}),
            "The `next` of an earlier page; from the start if not given.",
        ),
    ]
}

/// `wait` and `timeout_ms`; `output` is whether there can be one to wait for.
fn wait_parameters(config: &GatewayConfig, output: bool) -> Vec<Value> {
    let mut wait = schema("Wait");
    wait["default"] = "stored".into();
    let last = if output {
        "`output`: and the agent has put out something after it."
    } else {
        "`output`: treated as `processed`."
    };
    let wait_text = format!(
        "When to answer. `stored`: once the command is stored, with 202 whatever becomes of it. \
         `processed`: once the agent has \
         decided on it. {last}"
    );
    let timeout = json!({
        "type": "integer",
        "minimum": 1,
        "maximum": u64::try_from(config.max_wait_timeout.as_millis()).unwrap_or(u64::MAX),
        "default": u64::try_from(config.wait_timeout.as_millis()).unwrap_or(u64::MAX),
    });
    let timeout_text = format!(
        "How long to wait, in milliseconds, if `wait` is not `stored`. It does not cut short \
         reading the body or storing the command: if that is slow, the answer comes later. \
         Storing is given at most {} ms, whatever this is: after that the answer is 503 \
         `storage_unavailable`, and the command may still be stored.",
        config.request_timeout.as_millis()
    );
    vec![
        query("wait", wait, &wait_text),
        query("timeout_ms", timeout, &timeout_text),
    ]
}

fn key() -> Value {
    json!({
        "name": "Idempotency-Key",
        "in": "header",
        "description": format!(
            "The command's id, chosen by the client: 1 to {MAX_COMMAND_ID_BYTES} visible ASCII \
             characters or spaces. The agent remembers it for a time once it has accepted the \
             command."
        ),
        "schema": {"type": "string", "minLength": 1, "maxLength": MAX_COMMAND_ID_BYTES},
    })
}

fn last_event_id() -> Value {
    json!({
        "name": "Last-Event-ID",
        "in": "header",
        "description": "For a stream: the `id` of the last event the client got.",
        "schema": {"type": "integer", "minimum": 0},
    })
}

/// An error answer with one of `codes`, which have one status.
fn error(codes: &[Code], description: &str) -> Value {
    let example = |code: &Code| {
        let object = ApiError::new(*code).object();
        let name = object["code"].as_str().unwrap_or_default().to_owned();
        (name, json!({"value": {"error": object}}))
    };
    let examples: serde_json::Map<_, _> = codes.iter().map(example).collect();
    let mut answer = json!({
        "description": description,
        "content": {"application/json": {"schema": schema("Error"), "examples": examples}},
    });
    if codes.contains(&Code::Overloaded) {
        answer["headers"] = json!({"Retry-After": {
            "description": "With `overloaded`: seconds to wait before a retry.",
            "schema": {"type": "integer"},
        }});
    }
    if codes.contains(&Code::Unauthorized) {
        answer["headers"] = json!({"WWW-Authenticate": {
            "description": "The scheme to authenticate with.",
            "schema": {"type": "string", "const": "Bearer"},
        }});
    }
    answer
}

/// The errors of every route.
fn common_errors() -> Value {
    json!({
        "400": error(&[Code::BadRequest], "The request is not valid."),
        "401": error(&[Code::Unauthorized], "The token is missing or not known."),
        "403": error(&[Code::Forbidden], "The token lacks the agent type or the role."),
        "404": error(&[Code::NotFound], "The agent type is not served."),
    })
}

/// `unavailable` are the codes of 503. A route that asks storage, which can
/// be unavailable, has a 500 as well.
fn read_responses(ok: Value, unavailable: &[Code]) -> Value {
    let mut all = common_errors();
    all["200"] = ok;
    if unavailable.contains(&Code::StorageUnavailable) {
        all["500"] = error(&[Code::StorageError], "Storage failed.");
    }
    all["503"] = error(unavailable, "The request cannot be answered now.");
    all
}

/// `decided_by` is the component of a 200; `unsure` is about the command after
/// a 500 or 503, `conflict` about a 409.
fn write_responses(
    max_body: usize,
    decided: &str,
    decided_by: &str,
    unsure: &str,
    conflict: Option<&str>,
) -> Value {
    let mut all = common_errors();
    all["200"] = ok(decided, schema(decided_by));
    all["202"] = ok(STORED, schema("CommandStored"));
    if let Some(conflict) = conflict {
        all["409"] = ok(conflict, schema("Rejected"));
    }
    let too_large = format!("The body has more than {max_body} bytes, or the record is too large.");
    all["413"] = error(&[Code::PayloadTooLarge], &too_large);
    all["422"] = ok("With a wait: it was rejected.", schema("Rejected"));
    all["500"] = error(&[Code::StorageError], &format!("Storage failed.{unsure}"));
    all["503"] = error(
        &[Code::Overloaded, Code::NotReady, Code::StorageUnavailable],
        &format!("The request cannot be answered now. With `storage_unavailable`:{unsure}"),
    );
    all
}

/// An object with `properties`, of which those not `optional` are always
/// there.
fn object(properties: Value, optional: &[&str]) -> Value {
    let names = properties.as_object().into_iter().flatten();
    let required: Vec<_> = names
        .map(|(name, _)| name.as_str())
        .filter(|name| !optional.contains(name))
        .collect();
    json!({"type": "object", "required": required, "properties": properties})
}

/// An answer about a stored command, with the fields of `more`.
fn answer(status: &str, more: Value, optional: &[&str]) -> Value {
    let mut properties = json!({
        "status": {"type": "string", "const": status},
        "partition": {"type": "integer", "description": "Where the command is stored."},
        "offset": {"type": "integer"},
    });
    for (name, property) in more.as_object().into_iter().flatten() {
        properties[name] = property.clone();
    }
    object(properties, optional)
}

/// Any one of the components `names`.
fn one_of(names: &[&str]) -> Value {
    let schemas: Vec<_> = names.iter().map(|name| schema(name)).collect();
    json!({"oneOf": schemas})
}

/// The `code` of every error answer.
fn error_codes() -> Value {
    let codes = Code::ALL.iter();
    let names: Vec<_> = codes
        .map(|code| ApiError::new(*code).object()["code"].take())
        .collect();
    json!({"type": "string", "enum": names})
}

/// The components: every body, and every object in one.
fn schemas() -> Value {
    let integer = json!({"type": "integer"});
    let string = json!({"type": "string"});
    let time = json!({
        "type": ["string", "null"],
        "format": "date-time",
        "description": "Null for a time RFC 3339 cannot express.",
    });
    let seq = json!({
        "type": "integer",
        "description": "Of the command's first journal record.",
    });
    let payload = json!({"description": "A payload that is JSON, as it was stored."});
    let base64 = json!({
        "type": "string",
        "contentEncoding": "base64",
        "description": "In place of `payload`: the bytes of any other one.",
    });
    let either = ["payload", "payload_base64"];
    json!({
        "Error": object(json!({"error": schema("ErrorBody")}), &[]),
        "ErrorBody": object(json!({"code": schema("ErrorCode"), "message": string}), &[]),
        "ErrorCode": error_codes(),
        "Wait": {"type": "string", "enum": ["stored", "processed", "output"]},
        "CommandDecided": one_of(&["Accepted", "Duplicate"]),
        "CommandStored": one_of(&["Stored", "Pending"]),
        "Stored": answer("stored", json!({}), &[]),
        "Pending": answer("pending", json!({"seq": seq}), &["seq"]),
        "Accepted": answer("accepted", json!({
            "seq": seq,
            "output": {
                "$ref": "#/components/schemas/Output",
                "description": "With `wait=output`, where there can be one.",
            },
        }), &["output"]),
        "Duplicate": answer("duplicate", json!({}), &[]),
        "Rejected": answer("rejected", json!({
            "reason": {
                "type": "string",
                "description": "A code of the runtime; `agent` if the agent rejected it or \
                    failed on it. `sealed` if the journal holds the code encrypted, which the \
                    gateway cannot read, and `unknown` if it holds none.",
            },
            "error": schema("RejectionBody"),
        }), &[]),
        "RejectionCode": {"type": "string", "enum": ["rejected", "wait_not_open"]},
        "RejectionBody": object(json!({
            "code": schema("RejectionCode"),
            "message": string,
        }), &[]),
        "Output": object(json!({
            "agent_id": string,
            "seq": integer,
            "codec": string,
            "partition": integer,
            "offset": integer,
            "payload": payload,
            "payload_base64": base64,
        }), &either),
        "Record": object(json!({
            "seq": integer,
            "kind": string,
            "time": time,
            "cause": schema("Cause"),
            "call": string,
            "reason": string,
            "peer": schema("Peer"),
            "encrypted": {"type": "boolean"},
            "codec": string,
            "payload": payload,
            "payload_base64": base64,
            "blob": schema("Blob"),
        }), &["cause", "call", "reason", "peer", "payload", "payload_base64", "blob"]),
        "Cause": {
            "type": "object",
            "description": "Where the command that caused it is stored.",
            "required": ["partition", "offset"],
            "properties": {"partition": integer, "offset": integer},
        },
        "Peer": object(json!({
            "type": string,
            "id": string,
            "ask": string,
            "outcome": string,
        }), &["ask", "outcome"]),
        "Blob": object(json!({
            "hash": {"type": "string", "description": "Lowercase hex."},
            "size": integer,
            "media_type": string,
        }), &[]),
        "Gap": {
            "type": "object",
            "description": "The `data` of a stream's `gap` event.",
            "properties": {},
        },
        "DeadLetter": object(json!({
            "partition": integer,
            "offset": integer,
            "reason": string,
            "key_present": {"type": "boolean"},
            "payload_bytes": integer,
            "truncated": {
                "type": "integer",
                "description": "The payload's length, if the payload was dropped.",
            },
            "payload": payload,
            "payload_base64": base64,
        }), &["truncated", "payload", "payload_base64"]),
        "Owners": object(json!({
            "partitions": {"type": "integer", "description": "How many the agent type has."},
            "owners": {"type": "array", "items": schema("Owner")},
        }), &[]),
        "Owner": object(json!({
            "partition": integer,
            "node_id": string,
            "address": string,
            "since": time,
        }), &[]),
        "OutputPage": page("Output"),
        "RecordPage": page("Record"),
        "DeadLetterPage": page("DeadLetter"),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use serde::Serialize;
    use truso_core::envelope::BlobRef;
    use truso_core::{Cause, Envelope, Peer};
    use truso_storage::{DeadReason, DeadRecord, OutputMessage, Owner};

    use super::*;
    use crate::json::{Dead, Output, OwnerEntry, Owners, Page, Record};
    use crate::routes::route_table;

    fn parsed() -> Value {
        let text = document(&GatewayConfig::default(), 1_000).to_string();
        serde_json::from_str(&text).unwrap()
    }

    /// Every operation: its method in upper case, its path and itself.
    fn operations(document: &Value) -> Vec<(String, &str, &Value)> {
        let paths = document["paths"].as_object().unwrap().iter();
        let operations = paths.flat_map(|(path, item)| {
            let item = item.as_object().unwrap().iter();
            item.map(move |(method, operation)| (method.to_uppercase(), path.as_str(), operation))
        });
        operations.collect()
    }

    fn names<'a>(values: &'a Value, field: &str) -> BTreeSet<&'a str> {
        let values = values.as_array().unwrap().iter();
        values.map(|value| value[field].as_str().unwrap()).collect()
    }

    #[test]
    fn openapi_document_parses_and_lists_every_route() {
        let document = parsed();
        assert_eq!(document["openapi"], "3.1.0");
        let operations = operations(&document);
        let listed: BTreeSet<_> = operations
            .iter()
            .map(|(method, path, _)| (method.as_str(), *path))
            .collect();
        assert_eq!(listed, route_table().iter().copied().collect());
        let ids: BTreeSet<_> = operations
            .iter()
            .map(|(.., operation)| operation["operationId"].as_str().unwrap())
            .collect();
        assert_eq!(ids.len(), operations.len());
    }

    #[test]
    fn every_operation_has_its_parameters_and_statuses() {
        let document = parsed();
        for (method, path, operation) in operations(&document) {
            let parameters = operation["parameters"].as_array().unwrap();
            let of_kind = |kind: &str| -> BTreeSet<&str> {
                let found = parameters.iter().filter(|p| p["in"] == kind);
                found.map(|p| p["name"].as_str().unwrap()).collect()
            };
            let in_path = path.split('/').filter_map(|part| part.strip_prefix('{'));
            let in_path = in_path.map(|part| part.strip_suffix('}').unwrap());
            assert_eq!(of_kind("path"), in_path.collect(), "{path}");
            let route = path.rsplit('/').next().unwrap();
            let (query, header): (&[&str], &[&str]) = match route {
                "commands" | "reply" => (&["wait", "timeout_ms"], &["Idempotency-Key"]),
                "erase" => (&["wait", "timeout_ms"], &[]),
                "regenerate" => (&["wait", "timeout_ms", "generator"], &[]),
                "outputs" if path.contains("{id}") => (&["limit", "cursor"], &["Last-Event-ID"]),
                "journal" | "dead" => (&["limit", "cursor"], &[]),
                _ => (&[], &[]),
            };
            assert_eq!(of_kind("query"), query.iter().copied().collect(), "{path}");
            assert_eq!(
                of_kind("header"),
                header.iter().copied().collect(),
                "{path}"
            );

            let mut expected = BTreeSet::from(["200", "400", "401", "403", "404", "503"]);
            // The type's stream asks the followers only, never storage.
            if path != "/v1/types/{type}/outputs" {
                expected.insert("500");
            }
            if method == "POST" {
                expected.extend(["202", "413", "422"]);
            }
            if route == "reply" {
                expected.insert("409");
            }
            let statuses = operation["responses"].as_object().unwrap();
            let statuses: BTreeSet<_> = statuses.keys().map(String::as_str).collect();
            assert_eq!(statuses, expected, "{path}");
            let body = matches!(route, "commands" | "reply");
            assert_eq!(operation["requestBody"].is_object(), body, "{path}");

            // Each has a limit on how many are answered at once.
            let unavailable = &operation["responses"]["503"];
            let codes = &unavailable["content"]["application/json"]["examples"];
            assert!(codes["overloaded"].is_object(), "{path}");
            assert!(unavailable["headers"]["Retry-After"].is_object(), "{path}");
            let scheme = &operation["responses"]["401"]["headers"]["WWW-Authenticate"];
            assert!(scheme.is_object(), "{path}");
        }
    }

    #[test]
    fn control_routes_document_that_an_output_wait_is_a_processed_one() {
        let document = parsed();
        for route in ["erase", "regenerate"] {
            let path = format!("/v1/types/{{type}}/agents/{{id}}/{route}");
            let text = document["paths"][path]["post"]["description"].as_str();
            let expected = "`wait=output` is accepted and treated as `processed`";
            assert!(text.unwrap().contains(expected), "{route}");
        }
    }

    /// Asserts that the text at `pointer` holds each of `parts`.
    fn assert_says(document: &Value, pointer: &str, parts: &[&str]) {
        let text = document.pointer(pointer).and_then(Value::as_str);
        let text = text.unwrap_or_else(|| panic!("no text at {pointer}"));
        for part in parts {
            assert!(text.contains(part), "no {part:?} in {text:?}");
        }
    }

    /// A dead-lettered command ends its wait as `pending`, too.
    #[test]
    fn pending_is_documented_as_possibly_a_dead_letter() {
        let document = parsed();
        for route in ["commands", "waits~1{wait_id}~1reply", "erase", "regenerate"] {
            let path = format!("~1v1~1types~1{{type}}~1agents~1{{id}}~1{route}");
            let pointer = format!("/paths/{path}/post/responses/202/description");
            let parts = [
                "may still be processed, may have been",
                "set aside as a dead letter, for example because the agent was erased",
                "no outcome ever comes",
                "`GET /v1/types/{type}/dead`",
            ];
            assert_says(&document, &pointer, &parts);
        }
    }

    #[test]
    fn timeout_reasons_and_gap_event_are_documented() {
        let document = parsed();
        let agent = "/paths/~1v1~1types~1{type}~1agents~1{id}~1";
        let timeout = format!("{agent}commands/post/parameters/3");
        assert_eq!(document.pointer(&timeout).unwrap()["name"], "timeout_ms");
        assert_says(
            &document,
            &format!("{timeout}/description"),
            &[
                "does not cut short reading the body or storing the command",
                "Storing is given at most 30000 ms",
                "503 `storage_unavailable`, and the command may still be stored",
            ],
        );
        let reason = "/components/schemas/Rejected/properties/reason/description";
        assert_says(&document, reason, &["`agent`", "`sealed`", "`unknown`"]);
        let outputs = format!("{agent}outputs/get/description");
        assert_says(
            &document,
            &outputs,
            &[
                "`gap`, with the data `{}` and no `id`",
                "`Last-Event-ID: 0` always gets `gap` first",
                "live from before the `gap` is sent",
            ],
        );
    }

    /// Every `$ref` below `value`.
    fn references<'a>(value: &'a Value, found: &mut Vec<&'a str>) {
        match value {
            Value::Object(fields) => {
                found.extend(fields.get("$ref").and_then(Value::as_str));
                fields.values().for_each(|value| references(value, found));
            }
            Value::Array(values) => values.iter().for_each(|value| references(value, found)),
            _ => {}
        }
    }

    #[test]
    fn every_reference_has_its_schema_and_every_schema_is_referred_to() {
        let document = parsed();
        let mut found = Vec::new();
        references(&document, &mut found);
        let found = found
            .iter()
            .map(|path| path.strip_prefix("#/components/schemas/").unwrap());
        let schemas = document["components"]["schemas"].as_object().unwrap();
        let schemas: BTreeSet<_> = schemas.keys().map(String::as_str).collect();
        assert_eq!(found.collect::<BTreeSet<_>>(), schemas);
    }

    #[test]
    fn limits_are_those_of_the_configuration() {
        let config = GatewayConfig {
            max_limit: 7,
            default_limit: 9,
            max_wait_timeout: std::time::Duration::from_secs(3),
            ..GatewayConfig::default()
        };
        let document = document(&config, 4_321);
        let paths = &document["paths"];
        let journal = &paths["/v1/types/{type}/agents/{id}/journal"]["get"]["parameters"];
        let limit = &journal[2];
        assert!(names(journal, "name").contains("limit"));
        assert_eq!(
            (&limit["schema"]["maximum"], &limit["schema"]["default"]),
            (&json!(7), &json!(7))
        );
        let command = &paths["/v1/types/{type}/agents/{id}/commands"]["post"];
        assert_eq!(command["parameters"][3]["schema"]["maximum"], 3_000);
        let body = command["requestBody"]["description"].as_str().unwrap();
        assert!(body.contains("4321 bytes"), "{body}");
    }

    /// Asserts that `schema` names each field of `value` and requires none it
    /// lacks, and so on inwards.
    fn check(document: &Value, schema: &Value, value: &Value, at: &str) {
        if let Some(path) = schema["$ref"].as_str() {
            let schema = document.pointer(path.strip_prefix('#').unwrap()).unwrap();
            return check(document, schema, value, at);
        }
        if let (Some(items), Some(values)) = (schema.get("items"), value.as_array()) {
            assert!(!values.is_empty(), "{at}");
            return values.iter().for_each(|v| check(document, items, v, at));
        }
        let Some(properties) = schema["properties"].as_object() else {
            return;
        };
        let fields = value.as_object().unwrap_or_else(|| panic!("{at}"));
        for (name, value) in fields {
            let property = properties.get(name);
            let property = property.unwrap_or_else(|| panic!("{at}.{name} is not described"));
            check(document, property, value, &format!("{at}.{name}"));
        }
        for name in schema["required"].as_array().unwrap() {
            let name = name.as_str().unwrap();
            assert!(fields.contains_key(name), "{at}.{name} is not there");
        }
    }

    #[test]
    fn schemas_describe_what_is_answered() {
        fn json(value: impl Serialize) -> Value {
            serde_json::to_value(value).unwrap()
        }
        let document = parsed();
        let page_of = |item: Value| {
            json(Page {
                items: vec![item],
                next: "c",
                more: false,
            })
        };
        let out = |codec: &str| OutputMessage {
            agent_id: "a".to_owned(),
            seq: 1,
            payload: b"1".to_vec(),
            codec: codec.to_owned(),
            partition: 0,
            offset: 0,
        };
        for codec in ["json", "other"] {
            let shown = page_of(json(Output::new(&out(codec))));
            check(&document, &schema("OutputPage"), &shown, "outputs");
        }
        let bare = Envelope::default();
        let peer = Peer {
            ask: Some("ask".to_owned()),
            outcome: Some("answered".to_owned()),
            ..Peer::default()
        };
        let full = Envelope {
            cause: Some(Cause::default()),
            call_id: Some("call".to_owned()),
            reason: Some("why".to_owned()),
            peer: Some(peer),
            blob: Some(BlobRef::default()),
            ..Envelope::default()
        };
        for env in [&bare, &full] {
            let shown = page_of(json(Record::new(env)));
            check(&document, &schema("RecordPage"), &shown, "journal");
        }
        let dead = DeadRecord {
            partition: 0,
            offset: 0,
            key: None,
            payload: b"1".to_vec(),
            headers: Vec::new(),
            reason: DeadReason::NoKey,
            truncated: None,
        };
        for record in [dead.clone(), dead.without_payload()] {
            let shown = page_of(json(Dead::new(&record)));
            check(&document, &schema("DeadLetterPage"), &shown, "dead");
        }
        let owner = Owner {
            node_id: "n".to_owned(),
            address: "h:1".to_owned(),
            since_ms: 0,
        };
        let owners = Owners {
            partitions: 1,
            owners: vec![OwnerEntry::new(0, &owner)],
        };
        check(&document, &schema("Owners"), &json(owners), "owners");
        let error = json!({"error": ApiError::new(Code::BadRequest).object()});
        check(&document, &schema("Error"), &error, "error");
    }

    #[test]
    fn every_body_schema_is_a_named_component() {
        let document = parsed();
        let is_named = |schema: &Value| {
            let fields = schema.as_object();
            fields.is_some_and(|f| f.len() == 1 && f.contains_key("$ref"))
        };
        // `true` and `{}`: a request body that is the agent's own.
        let is_own = |schema: &Value| schema == &json!(true) || schema == &json!({});
        for (method, path, operation) in operations(&document) {
            if let Some(content) = operation["requestBody"]["content"].as_object() {
                for (media, body) in content {
                    let schema = &body["schema"];
                    let fits = is_named(schema) || is_own(schema);
                    assert!(fits, "{method} {path} {media}: {schema}");
                }
            }
            for (status, response) in operation["responses"].as_object().unwrap() {
                let Some(body) = response["content"].get("application/json") else {
                    continue;
                };
                let schema = &body["schema"];
                assert!(is_named(schema), "{method} {path} {status}: {schema}");
            }
        }
    }

    /// Asserts that no schema below `value` has properties.
    fn assert_no_inline_object(value: &Value, at: &str) {
        match value {
            Value::Object(fields) => {
                assert!(!fields.contains_key("properties"), "{at}");
                for (name, value) in fields {
                    assert_no_inline_object(value, &format!("{at}.{name}"));
                }
            }
            Value::Array(values) => values.iter().for_each(|v| assert_no_inline_object(v, at)),
            _ => {}
        }
    }

    #[test]
    fn components_have_no_inline_objects() {
        let document = parsed();
        let schemas = document["components"]["schemas"].as_object().unwrap();
        for (name, schema) in schemas {
            // The component itself may be an object; nothing inside it.
            for (keyword, value) in schema.as_object().unwrap() {
                if keyword == "properties" {
                    for (property, value) in value.as_object().unwrap() {
                        assert_no_inline_object(value, &format!("{name}.{property}"));
                    }
                } else {
                    assert_no_inline_object(value, &format!("{name}.{keyword}"));
                }
            }
        }
    }

    /// Asserts that each `enum` and `const` below `value` names its type.
    fn assert_typed(value: &Value, at: &str) {
        match value {
            Value::Object(fields) => {
                if fields.contains_key("enum") || fields.contains_key("const") {
                    assert!(fields.contains_key("type"), "{at}");
                }
                for (name, value) in fields {
                    assert_typed(value, &format!("{at}.{name}"));
                }
            }
            Value::Array(values) => values.iter().for_each(|v| assert_typed(v, at)),
            _ => {}
        }
    }

    #[test]
    fn every_enum_and_const_has_a_type() {
        assert_typed(&parsed(), "");
    }

    #[test]
    fn component_names_are_the_agreed_ones() {
        let document = parsed();
        let schemas = document["components"]["schemas"].as_object().unwrap();
        let names: BTreeSet<_> = schemas.keys().map(String::as_str).collect();
        let agreed = BTreeSet::from([
            "Accepted",
            "Blob",
            "Cause",
            "CommandDecided",
            "CommandStored",
            "DeadLetter",
            "DeadLetterPage",
            "Duplicate",
            "Error",
            "ErrorBody",
            "ErrorCode",
            "Gap",
            "Output",
            "OutputPage",
            "Owner",
            "Owners",
            "Peer",
            "Pending",
            "Record",
            "RecordPage",
            "Rejected",
            "RejectionBody",
            "RejectionCode",
            "Stored",
            "Wait",
        ]);
        assert_eq!(names, agreed);
    }

    #[test]
    fn error_code_lists_every_code() {
        let document = parsed();
        let listed = document["components"]["schemas"]["ErrorCode"]["enum"].as_array();
        let listed: BTreeSet<_> = listed
            .unwrap()
            .iter()
            .map(|code| code.as_str().unwrap().to_owned())
            .collect();
        let codes = Code::ALL.iter();
        let codes: BTreeSet<_> = codes
            .map(|code| {
                let object = ApiError::new(*code).object();
                object["code"].as_str().unwrap().to_owned()
            })
            .collect();
        assert_eq!(listed, codes);
        assert_eq!(listed.len(), 11);
    }

    #[test]
    fn offline_document_is_deterministic() {
        assert_eq!(openapi_document(), openapi_document());
        // Kafka's default record limit, less the default headroom.
        let fixed = document(&GatewayConfig::default(), 995_904);
        assert_eq!(openapi_document(), fixed);
    }
}
