//! The wire types against `sdks/openapi.json`, the gateway's OpenAPI document:
//! every component has a type, and each type takes what its schema describes.

use std::fmt::Debug;
use std::fs;
use std::path::PathBuf;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use truso_client::__private::*;
use truso_client::models::*;

/// Every free string of the instances `debug_shows_no_payload_or_id` prints.
const MARKER: &str = "SECRETMARKER";

fn document() -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../sdks/openapi.json");
    serde_json::from_str(&fs::read_to_string(path).expect("the document")).expect("JSON")
}

fn components(document: &Value) -> &Map<String, Value> {
    document["components"]["schemas"]
        .as_object()
        .expect("components.schemas")
}

/// `schema` with a `$ref` followed.
fn resolved<'a>(document: &'a Value, schema: &'a Value) -> &'a Value {
    match schema.get("$ref").and_then(Value::as_str) {
        Some(reference) => {
            let name = reference.rsplit('/').next().expect("a name");
            &components(document)[name]
        }
        None => schema,
    }
}

/// The schemas `schema` stands for: the branches of a `oneOf`, or itself.
fn branches<'a>(document: &'a Value, schema: &'a Value) -> Vec<&'a Value> {
    match schema.get("oneOf").and_then(Value::as_array) {
        Some(all) => all
            .iter()
            .map(|branch| resolved(document, branch))
            .collect(),
        None => vec![schema],
    }
}

/// An instance of `schema`: with every property if `full`, else with the
/// required ones only. `text` is every free string of it.
fn instance(document: &Value, schema: &Value, full: bool, text: &str) -> Value {
    let schema = branches(document, resolved(document, schema))[0];
    if let Some(value) = schema.get("const") {
        return value.clone();
    }
    if let Some(values) = schema.get("enum") {
        return values[0].clone();
    }
    let kind = match &schema["type"] {
        Value::Array(kinds) => kinds[0].as_str(),
        kind => kind.as_str(),
    };
    match kind {
        Some("string") if schema.get("format").is_some() => json!("2026-01-02T03:04:05Z"),
        Some("string") => json!(text),
        Some("integer") => json!(7),
        Some("boolean") => json!(true),
        Some("array") => json!([instance(document, &schema["items"], full, text)]),
        Some("object") => object(document, schema, full, text),
        Some(other) => panic!("a schema type the test does not build: {other}"),
        // A payload: any JSON.
        None => json!({ "data": [text, 1, null] }),
    }
}

fn object(document: &Value, schema: &Value, full: bool, text: &str) -> Value {
    let required = required(schema);
    let mut object = Map::new();
    for (name, property) in schema["properties"].as_object().expect("properties") {
        if full || required.contains(&name.as_str()) {
            // A record's kind is printed: it names no payload, id or cursor.
            let text = if name == "kind" { "Event" } else { text };
            object.insert(name.clone(), instance(document, property, full, text));
        }
    }
    Value::Object(object)
}

fn required(schema: &Value) -> Vec<&str> {
    let names = schema.get("required").and_then(Value::as_array);
    names
        .into_iter()
        .flatten()
        .map(|name| name.as_str().expect("a property name"))
        .collect()
}

fn parse<T: DeserializeOwned>(value: &Value) -> Result<T, serde_json::Error> {
    serde_json::from_value(value.clone())
}

/// Parses `value` and requires that writing it again gives the same.
fn round_trip<T: DeserializeOwned + Serialize>(name: &str, value: &Value) -> T {
    let parsed: T = parse(value).unwrap_or_else(|e| panic!("{name}: {e}: {value}"));
    let written = serde_json::to_value(&parsed).expect("serialisable");
    assert_eq!(&written, value, "{name}");
    parsed
}

/// Checks `T` against the component `name`.
fn check<T>(document: &Value, name: &str)
where
    T: DeserializeOwned + Serialize + Clone + PartialEq + Debug,
{
    let schema = &components(document)[name];
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        for value in values {
            round_trip::<T>(name, value);
        }
        return;
    }
    for branch in branches(document, schema) {
        let minimal = instance(document, branch, false, "x");
        round_trip::<T>(name, &minimal);
        let full = instance(document, branch, true, "x");
        let parsed = round_trip::<T>(name, &full);
        assert_eq!(parsed.clone(), parsed, "{name}");
        for property in required(branch) {
            let mut without = minimal.clone();
            without.as_object_mut().expect("an object").remove(property);
            assert!(
                parse::<T>(&without).is_err(),
                "{name}: accepted without {property}"
            );
        }
        let properties = branch["properties"].as_object().expect("properties");
        for (property, schema) in properties {
            if schema.get("const").is_some() {
                let mut other = full.clone();
                other[property] = json!("another");
                assert!(parse::<T>(&other).is_err(), "{name}: any {property}");
            }
            // Null where the schema allows it, and as a payload.
            let nullable = schema["type"]
                .as_array()
                .is_some_and(|kinds| kinds.contains(&json!("null")));
            if nullable || property == "payload" {
                let mut null = full.clone();
                null[property] = Value::Null;
                round_trip::<T>(name, &null);
            }
        }
    }
}

/// Both `Debug` forms of a `T` made from `value`.
fn printed<T: DeserializeOwned + Debug>(value: &Value) -> String {
    let parsed: T = parse(value).unwrap_or_else(|e| panic!("{e}: {value}"));
    format!("{parsed:?}\n{parsed:#?}")
}

struct Row {
    name: &'static str,
    check: fn(&Value, &str),
    printed: fn(&Value) -> String,
}

macro_rules! rows {
    ($($name:literal => $type:ty),+ $(,)?) => {
        &[$(Row { name: $name, check: check::<$type>, printed: printed::<$type> }),+]
    };
}

/// The Rust type of every component.
const ROWS: &[Row] = rows![
    "Accepted" => Accepted,
    "Blob" => Blob,
    "Cause" => Cause,
    "CommandDecided" => CommandDecided,
    "CommandStored" => CommandStored,
    "DeadLetter" => DeadLetter,
    "DeadLetterPage" => DeadLetterPage,
    "Duplicate" => Duplicate,
    "Error" => ErrorResponse,
    "ErrorBody" => ErrorBody,
    "ErrorCode" => ErrorCode,
    "Gap" => Gap,
    "Output" => Output,
    "OutputPage" => OutputPage,
    "Owner" => Owner,
    "Owners" => Owners,
    "Peer" => Peer,
    "Pending" => Pending,
    "Record" => Record,
    "RecordPage" => RecordPage,
    "Rejected" => Rejected,
    "RejectionBody" => RejectionBody,
    "RejectionCode" => RejectionCode,
    "Stored" => Stored,
    "Wait" => Wait,
];

#[test]
fn every_component_schema_has_a_type() {
    let document = document();
    let mut names: Vec<&str> = components(&document).keys().map(String::as_str).collect();
    let mut rows: Vec<&str> = ROWS.iter().map(|row| row.name).collect();
    names.sort_unstable();
    rows.sort_unstable();
    assert_eq!(names, rows);
}

#[test]
fn types_match_the_document() {
    let document = document();
    for row in ROWS {
        (row.check)(&document, row.name);
    }
}

#[test]
fn enums_take_the_documents_values() {
    let document = document();
    let values = |name: &str| components(&document)[name]["enum"].clone();
    let values = |name| values(name).as_array().expect("an enum").clone();

    for value in values("ErrorCode") {
        let code: ErrorCode = round_trip("ErrorCode", &value);
        assert!(!matches!(code, ErrorCode::Other(_)), "{value}");
        assert_eq!(value, code.as_str());
    }
    for value in values("RejectionCode") {
        let code: RejectionCode = round_trip("RejectionCode", &value);
        assert!(!matches!(code, RejectionCode::Other(_)), "{value}");
        assert_eq!(value, code.as_str());
    }
    // The gateway may add codes: an unknown one is kept.
    let new = json!("a_new_code");
    let code: ErrorCode = round_trip("ErrorCode", &new);
    assert_eq!(code, ErrorCode::Other("a_new_code".to_owned()));
    let code: RejectionCode = round_trip("RejectionCode", &new);
    assert_eq!(code, RejectionCode::Other("a_new_code".to_owned()));
    // `Wait` is closed.
    assert!(parse::<Wait>(&new).is_err());
}

#[test]
fn integers_keep_their_width() {
    let accepted = json!({
        "status": "accepted",
        "seq": u64::MAX,
        "offset": i64::MAX,
        "partition": i32::MAX,
    });
    let parsed: Accepted = round_trip("Accepted", &accepted);
    assert_eq!(
        (parsed.seq, parsed.offset, parsed.partition),
        (u64::MAX, i64::MAX, i32::MAX)
    );
    for (field, value) in [
        ("seq", json!(-1)),
        ("seq", json!(1.0)),
        ("offset", json!(1.5)),
        ("partition", json!(i64::from(i32::MAX) + 1)),
    ] {
        let mut other = accepted.clone();
        other[field] = value;
        assert!(parse::<Accepted>(&other).is_err(), "{other}");
    }
}

#[test]
fn a_decided_command_keeps_the_text_of_its_payload() {
    // An untagged enum buffers what it reads, which raw JSON cannot be read from.
    let payload = format!(
        "{}123456789012345678901234567890{}",
        "[".repeat(200),
        "]".repeat(200)
    );
    let text = format!(
        r#"{{"status": "accepted", "partition": 0, "offset": 0, "seq": 1, "output": {{
            "agent_id": "a", "seq": 2, "codec": "json", "partition": 0, "offset": 1,
            "payload": {payload}}}}}"#
    );
    let CommandDecided::Accepted(accepted) = serde_json::from_str(&text).expect("decided") else {
        panic!("not accepted");
    };
    let kept = accepted.output.and_then(|output| output.payload);
    assert_eq!(kept.as_ref().map(Json::as_str), Some(payload.as_str()));
}

#[test]
fn integers_keep_their_width_in_listings() {
    let output: Output = round_trip(
        "Output",
        &json!({
            "agent_id": "a", "codec": "json",
            "seq": u64::MAX, "offset": i64::MAX, "partition": i32::MAX,
        }),
    );
    assert_eq!(
        (output.seq, output.offset, output.partition),
        (u64::MAX, i64::MAX, i32::MAX)
    );

    let record: Record = round_trip(
        "Record",
        &json!({
            "seq": u64::MAX, "kind": "Event", "codec": "json", "encrypted": false, "time": null,
            "cause": { "partition": i32::MAX, "offset": i64::MAX },
            "blob": { "hash": "h", "media_type": "m", "size": u64::MAX },
        }),
    );
    assert_eq!(record.seq, u64::MAX);
    assert_eq!(record.cause.map(|cause| cause.offset), Some(i64::MAX));
    assert_eq!(record.blob.map(|blob| blob.size), Some(u64::MAX));

    let dead: DeadLetter = round_trip(
        "DeadLetter",
        &json!({
            "partition": i32::MAX, "offset": i64::MAX, "reason": "r", "key_present": false,
            "payload_bytes": u64::MAX, "truncated": u64::MAX,
        }),
    );
    assert_eq!(
        (dead.offset, dead.payload_bytes, dead.truncated),
        (i64::MAX, u64::MAX, Some(u64::MAX))
    );

    let pending: Pending = round_trip(
        "Pending",
        &json!({
            "status": "pending", "partition": 0, "offset": i64::MAX, "seq": u64::MAX,
        }),
    );
    assert_eq!((pending.offset, pending.seq), (i64::MAX, Some(u64::MAX)));

    let cause: Cause = round_trip("Cause", &json!({ "partition": 0, "offset": i64::MAX }));
    assert_eq!(cause.offset, i64::MAX);
}

/// The request that calls each operation, with `TYPE`, `ID` and `WAIT` for the
/// parameters of its path, and every optional part given.
fn calls() -> Vec<(&'static str, Request)> {
    let options = Options::new("http://gateway").expect("options");
    let waiting = Waiting {
        wait: Some(Wait::Output),
        timeout_ms: Some(1),
    };
    let payload = json!(1).into();
    let page = |listing| page_request(listing, "TYPE", Some("c"), Some(1), &options);
    [
        (
            "sendCommand",
            send_request("TYPE", "ID", &payload, waiting, None, &options),
        ),
        (
            "reply",
            reply_request("TYPE", "ID", "WAIT", &json!(1), waiting, None, &options),
        ),
        ("erase", erase_request("TYPE", "ID", waiting, &options)),
        (
            "regenerate",
            regenerate_request("TYPE", "ID", Some("g"), waiting, &options),
        ),
        ("agentOutputs", page(Listing::Outputs("ID"))),
        (
            "agentOutputs",
            stream_request("TYPE", Some("ID"), Some(1), &options),
        ),
        ("agentJournal", page(Listing::Journal("ID"))),
        ("deadLetters", page(Listing::Dead)),
        ("typeOutputs", stream_request("TYPE", None, None, &options)),
        ("owners", owners_request("TYPE", &options)),
    ]
    .into_iter()
    .map(|(operation, request)| (operation, request.expect(operation)))
    .collect()
}

#[test]
fn every_operation_is_covered() {
    let document = document();
    let calls = calls();
    let mut operations = Vec::new();
    for (template, path) in document["paths"].as_object().expect("paths") {
        for (method, operation) in path.as_object().expect("a path") {
            let id = operation["operationId"].as_str().expect("an operationId");
            operations.push(id);
            let expected = template
                .replace("{type}", "TYPE")
                .replace("{id}", "ID")
                .replace("{wait_id}", "WAIT");
            let declared = |place: &str| -> Vec<&str> {
                operation["parameters"]
                    .as_array()
                    .expect("parameters")
                    .iter()
                    .filter(|parameter| parameter["in"] == place)
                    .map(|parameter| parameter["name"].as_str().expect("a name"))
                    .collect()
            };
            let mut sent = Vec::new();
            for (_, request) in calls.iter().filter(|(called, _)| *called == id) {
                assert_eq!(request.method, method.to_uppercase(), "{id}");
                assert_eq!(request.path, expected, "{id}");
                for (name, _) in &request.query {
                    assert!(declared("query").contains(name), "{id}: {name}");
                    sent.push(*name);
                }
                for (name, _) in &request.headers {
                    if ["Idempotency-Key", "Last-Event-ID"].contains(name) {
                        assert!(declared("header").contains(name), "{id}: {name}");
                        sent.push(*name);
                    }
                }
            }
            // Every optional parameter of the document can be given.
            for name in declared("query").into_iter().chain(declared("header")) {
                assert!(sent.contains(&name), "{id}: never sends {name}");
            }
        }
    }
    let mut called: Vec<&str> = calls.iter().map(|(operation, _)| *operation).collect();
    operations.sort_unstable();
    called.sort_unstable();
    called.dedup();
    assert_eq!(operations, called);
}

#[test]
fn error_examples_parse() {
    let document = document();
    let mut seen = 0;
    for path in document["paths"].as_object().expect("paths").values() {
        for operation in path.as_object().expect("a path").values() {
            let responses = operation["responses"].as_object().expect("responses");
            for response in responses.values() {
                let examples = &response["content"]["application/json"]["examples"];
                for example in examples.as_object().into_iter().flatten() {
                    let error: ErrorResponse = round_trip(example.0, &example.1["value"]);
                    assert!(
                        !matches!(error.error.code, ErrorCode::Other(_)),
                        "{}",
                        example.0
                    );
                    seen += 1;
                }
            }
        }
    }
    assert!(seen > 0, "the document has no error example");
}

#[test]
fn debug_shows_no_payload_or_id() {
    let document = document();
    for row in ROWS {
        let schema = &components(&document)[row.name];
        for branch in branches(&document, schema) {
            let value = instance(&document, branch, true, MARKER);
            let printed = (row.printed)(&value);
            // The enums have no text of the caller's to hold.
            assert!(!printed.contains(MARKER), "{}: {printed}", row.name);
        }
    }
}

#[test]
fn debug_shows_harmless_fields_only_as_plain_words() {
    let record = |kind: &str| {
        printed::<Record>(&json!({
            "seq": 41, "kind": kind, "codec": "json", "encrypted": false, "time": null,
        }))
    };
    let shown = record("Event");
    assert!(shown.contains("41") && shown.contains("Event"), "{shown}");
    assert!(!record("a/SECRETMARKER").contains("SECRETMARKER"));

    let code = ErrorCode::Other("new_code".to_owned());
    assert!(format!("{code:?}").contains("new_code"));
    for text in ["see /v1/SECRETMARKER", &"A".repeat(65)] {
        let error = ErrorBody {
            code: ErrorCode::Other(text.to_owned()),
            message: text.to_owned(),
        };
        let shown = format!("{error:?}");
        assert!(!shown.contains(text), "{shown}");
        let code = RejectionCode::Other(text.to_owned());
        assert!(!format!("{code:?}").contains(text));
    }
}
