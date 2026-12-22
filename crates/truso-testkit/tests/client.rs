//! `CommandClient` control commands, on the storage of `TRUSO_TEST_STORAGE`.

use truso_core::WaitId;
use truso_storage::{CommandRecord, headers};
use truso_testkit::{CommandClient, StorageFixture};

/// The headers of the command at `partition`/`offset` of `name`, as text.
async fn headers_of(
    fixture: &StorageFixture,
    name: &str,
    partition: i32,
    offset: i64,
) -> (Vec<u8>, Vec<(String, String)>) {
    let commands = fixture
        .storage()
        .reader()
        .read_commands(name, partition)
        .await
        .unwrap();
    let record: &CommandRecord = commands
        .iter()
        .filter_map(|c| c.as_ref().ok())
        .find(|c| c.offset == offset)
        .expect("the command was stored");
    let headers = record
        .headers
        .iter()
        .map(|(k, v)| (k.clone(), String::from_utf8(v.clone()).unwrap()))
        .collect();
    (record.payload.clone(), headers)
}

#[tokio::test(flavor = "multi_thread")]
async fn regenerate_sends_the_control_and_generator_headers() {
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    let name = fixture.unique_name("client-regen");
    storage.ensure(&name, 2).await.unwrap();
    let client = CommandClient::new(storage, &name);
    let header = |k: &str, v: &str| (k.to_owned(), v.to_owned());

    let (p, o) = client.regenerate("a", None).await.unwrap();
    let (payload, sent) = headers_of(&fixture, &name, p, o).await;
    assert!(payload.is_empty());
    assert_eq!(
        sent,
        [header(headers::CONTROL, headers::CONTROL_REGENERATE)]
    );

    let (p, o) = client.regenerate("a", Some("other")).await.unwrap();
    let (payload, sent) = headers_of(&fixture, &name, p, o).await;
    assert!(payload.is_empty());
    assert_eq!(
        sent,
        [
            header(headers::CONTROL, headers::CONTROL_REGENERATE),
            header(headers::GENERATOR, "other"),
        ]
    );
    assert_eq!(
        (headers::CONTROL_REGENERATE, headers::GENERATOR),
        ("regenerate", "truso-generator")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reply_sends_the_wait_id_header() {
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    let name = fixture.unique_name("client-reply");
    storage.ensure(&name, 2).await.unwrap();
    let client = CommandClient::new(storage, &name);
    let wait = WaitId("a:w1".to_owned());

    let (p, o) = client.reply("a", &wait, br#"{"ok":true}"#).await.unwrap();
    let (payload, sent) = headers_of(&fixture, &name, p, o).await;
    assert_eq!(payload, br#"{"ok":true}"#);
    let header = |k: &str, v: &str| (k.to_owned(), v.to_owned());
    assert_eq!(
        sent,
        [
            header(headers::KIND, headers::KIND_HUMAN_INPUT),
            header(headers::WAIT_ID, "a:w1"),
        ]
    );
    assert_eq!(
        (headers::KIND_HUMAN_INPUT, headers::WAIT_ID),
        ("human_input", "truso-wait-id")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn send_with_id_sets_the_header() {
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage();
    let name = fixture.unique_name("client-cmdid");
    storage.ensure(&name, 2).await.unwrap();
    let client = CommandClient::new(storage, &name);

    let (p, o) = client
        .send_with_id("a", br#"{"n":1}"#, "c-1")
        .await
        .unwrap();
    let (payload, sent) = headers_of(&fixture, &name, p, o).await;
    assert_eq!(payload, br#"{"n":1}"#);
    assert_eq!(sent, [(headers::COMMAND_ID.to_owned(), "c-1".to_owned())]);
    assert_eq!(headers::COMMAND_ID, "truso-command-id");
}
