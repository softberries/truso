//! `CommandClient` control commands, on the storage of `TRUSO_TEST_STORAGE`.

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
