//! The S3 store against a real MinIO container (needs Docker).
//!
//! `minio/minio` is no longer published on Docker Hub, so the module's default
//! image cannot be pulled; the test runs `bitnamilegacy/minio` (the last
//! Bitnami build of MinIO) with the module's environment and a command that
//! points MinIO at a directory the image's non-root user can write.
//!
//! The bucket is created with the image's own `mc` client, run inside the
//! container: `object_store` has no create-bucket call, and a `mkdir` in the
//! data dir is not picked up reliably by a running MinIO.

use testcontainers_modules::minio::MinIO;
use testcontainers_modules::testcontainers::core::ExecCommand;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use truso_blob::{BlobError, BlobRef, BlobStore, ObjectBlobStore, S3Config};

const BUCKET: &str = "truso-blobs";
const DATA_DIR: &str = "/bitnami/minio/data";
const MC_DIR: &str = "/tmp/mc";
const MINIO_PORT: u16 = 9000;

async fn minio() -> (ContainerAsync<MinIO>, ObjectBlobStore) {
    let container = MinIO::default()
        .with_name("bitnamilegacy/minio")
        .with_tag("latest")
        .with_cmd(["minio", "server", DATA_DIR])
        .start()
        .await
        .expect("start MinIO (is Docker running?)");
    for command in [
        vec![
            "mc",
            "--config-dir",
            MC_DIR,
            "alias",
            "set",
            "local",
            "http://localhost:9000",
            "minioadmin",
            "minioadmin",
        ],
        vec![
            "mc",
            "--config-dir",
            MC_DIR,
            "mb",
            &format!("local/{BUCKET}"),
        ],
    ] {
        let mut result = container.exec(ExecCommand::new(command)).await.unwrap();
        // Drain the output first: the exit code is only known once the command ended.
        let stdout = result.stdout_to_vec().await.unwrap();
        let stderr = result.stderr_to_vec().await.unwrap();
        assert_eq!(
            result.exit_code().await.unwrap(),
            Some(0),
            "mc failed: {}{}",
            String::from_utf8_lossy(&stdout),
            String::from_utf8_lossy(&stderr)
        );
    }
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(MINIO_PORT).await.unwrap();
    let store = ObjectBlobStore::s3(S3Config {
        bucket: BUCKET.to_owned(),
        region: "us-east-1".to_owned(),
        endpoint: Some(format!("http://{host}:{port}")),
        access_key_id: "minioadmin".to_owned(),
        secret_access_key: "minioadmin".to_owned(),
        allow_http: true,
        path_style: true,
    })
    .unwrap();
    (container, store)
}

fn five_mb() -> Vec<u8> {
    (0..5 * 1024 * 1024)
        .map(|i: usize| (i % 251) as u8)
        .collect()
}

#[tokio::test]
async fn s3_store_round_trips_a_5_mb_blob() {
    let (_container, store) = minio().await;
    let bytes = five_mb();
    let blob = store.put(&bytes, "application/octet-stream").await.unwrap();
    assert_eq!(blob.size, bytes.len() as u64);
    assert_eq!(store.get(&blob).await.unwrap(), bytes);
}

#[tokio::test]
async fn s3_get_of_an_unknown_ref_is_not_found() {
    let (_container, store) = minio().await;
    let unknown = BlobRef::of(b"never stored", "a/b");
    assert!(matches!(
        store.get(&unknown).await,
        Err(BlobError::NotFound { hash }) if hash == unknown.hex()
    ));
}

#[tokio::test]
async fn s3_put_twice_is_idempotent() {
    let (_container, store) = minio().await;
    let first = store.put(b"same bytes", "text/plain").await.unwrap();
    let second = store.put(b"same bytes", "text/plain").await.unwrap();
    assert_eq!(first, second);
    assert_eq!(store.get(&second).await.unwrap(), b"same bytes");
}
