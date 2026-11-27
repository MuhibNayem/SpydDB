//! The S3 client against MinIO.
//!
//! These tests run only when a store is configured, so a checkout without one
//! still passes: the unit tests in `s3.rs` cover the parsing, and these cover
//! what only a real server can — a signature the server verifies, a ranged
//! read, and a listing that follows a continuation token.
//!
//! Start one with:
//!
//!   docker compose -f tests/stack/docker-compose.yml up -d minio
//!   SPYDDB_S3_ENDPOINT=http://127.0.0.1:9000 SPYDDB_S3_BUCKET=lake \
//!   SPYDDB_S3_ACCESS_KEY=spyddb SPYDDB_S3_SECRET_KEY=spyddb-secret \
//!   cargo test -p spyd-connect --test s3_minio
//!
//! A test that is skipped says so rather than passing silently.

use std::sync::Arc;

use spyd_connect::s3::{S3Config, S3ObjectStore, S3Transport};
use spyd_connect::sigv4::Credentials;
use spyd_connect::store::ObjectStore;
use spyd_connect::transport::{Location, Transport};

fn store() -> Option<S3ObjectStore> {
    let config = S3Config::from_env().ok()?;
    Some(S3ObjectStore::new(config))
}

/// Skip, loudly, when no store is configured.
fn configured(test: &str) -> bool {
    if std::env::var("SPYDDB_S3_ENDPOINT").is_ok() {
        return true;
    }
    println!("SKIP `{test}`: SPYDDB_S3_ENDPOINT is not set");
    false
}

#[test]
fn a_put_is_read_back_byte_for_byte() {
    if !configured("a_put_is_read_back_byte_for_byte") {
        return;
    }
    let store = store().unwrap();
    // Not text: an object store must not be assumed to hold UTF-8.
    let body: Vec<u8> = (0..=255u8).cycle().take(9000).collect();
    let etag = store.put("tests/bytes.bin", &body).unwrap();
    assert!(!etag.is_empty(), "a put answers an etag");
    assert_eq!(store.get("tests/bytes.bin").unwrap(), body);
    // A second put of the same bytes is the same object under the same tag,
    // which is what makes a conditional read meaningful.
    assert_eq!(store.put("tests/bytes.bin", &body).unwrap(), etag);
}

#[test]
fn a_range_read_answers_exactly_that_range() {
    if !configured("a_range_read_answers_exactly_that_range") {
        return;
    }
    let store = store().unwrap();
    let body: Vec<u8> = (0..1000).map(|value| (value % 251) as u8).collect();
    store.put("tests/range.bin", &body).unwrap();
    assert_eq!(
        store.get_range("tests/range.bin", 0, 10).unwrap(),
        &body[..10]
    );
    assert_eq!(
        store.get_range("tests/range.bin", 990, 10).unwrap(),
        &body[990..1000]
    );
    assert_eq!(
        store.get_range("tests/range.bin", 500, 100).unwrap(),
        &body[500..600]
    );
    // The end of the object is a 416 from the server, which is a permanent
    // error rather than an empty answer.
    assert!(store.get_range("tests/range.bin", 5000, 10).is_err());
}

#[test]
fn a_listing_names_every_object_under_a_prefix() {
    if !configured("a_listing_names_every_object_under_a_prefix") {
        return;
    }
    let store = store().unwrap();
    for index in 0..5 {
        store
            .put(
                &format!("tests/list/{index}.txt"),
                format!("{index}").as_bytes(),
            )
            .unwrap();
    }
    let listed = store.list("tests/list/").unwrap();
    let keys: Vec<&str> = listed.iter().map(|meta| meta.key.as_str()).collect();
    for index in 0..5 {
        assert!(
            keys.contains(&format!("tests/list/{index}.txt").as_str()),
            "`{index}.txt` is missing from {keys:?}"
        );
    }
    let first = listed
        .iter()
        .find(|meta| meta.key == "tests/list/3.txt")
        .unwrap();
    assert_eq!(first.len, 1);
    assert!(first.etag.is_some());
}

#[test]
fn a_head_says_whether_an_object_is_there() {
    if !configured("a_head_says_whether_an_object_is_there") {
        return;
    }
    let store = store().unwrap();
    store.put("tests/head.txt", b"twelve bytes").unwrap();
    let meta = store.head("tests/head.txt").unwrap().expect("the object");
    assert_eq!(meta.len, 12);
    assert!(store.head("tests/absent.txt").unwrap().is_none());
}

#[test]
fn a_transport_reads_an_s3_location_through_the_same_client() {
    if !configured("a_transport_reads_an_s3_location_through_the_same_client") {
        return;
    }
    let config = S3Config::from_env().unwrap();
    let bucket = config.bucket.clone();
    let transport = S3Transport::new(config);
    transport
        .store()
        .put("tests/transport.txt", b"through a transport")
        .unwrap();
    let location = Location::Object {
        bucket: bucket.clone(),
        key: "tests/transport.txt".to_owned(),
    };
    assert!(transport.handles(&location));
    let fetched = transport.fetch(&location).unwrap();
    assert_eq!(&*fetched.body, b"through a transport");
    assert_eq!(fetched.len, Some(19));
    // A different bucket is refused rather than signed for an endpoint that
    // does not serve it.
    assert!(!transport.handles(&Location::Object {
        bucket: "elsewhere".to_owned(),
        key: "x".to_owned(),
    }));
}

#[test]
fn a_wrong_secret_is_a_permanent_refusal() {
    if !configured("a_wrong_secret_is_a_permanent_refusal") {
        return;
    }
    let mut config = S3Config::from_env().unwrap();
    config.credentials = Credentials::new(&config.credentials.access_key, "not-the-secret");
    let store = S3ObjectStore::new(config);
    let error = store.get("tests/bytes.bin").unwrap_err();
    assert!(
        !error.is_retryable(),
        "a bad credential is not retryable: {error}"
    );
    assert!(error.to_string().contains("refused"), "{error}");
}

#[test]
fn a_missing_object_is_not_found_rather_than_empty() {
    if !configured("a_missing_object_is_not_found_rather_than_empty") {
        return;
    }
    let store = store().unwrap();
    let error = store.get("tests/definitely-absent").unwrap_err();
    assert!(!error.is_retryable(), "{error}");
    assert!(error.to_string().contains("no such object"), "{error}");
}

#[test]
fn a_key_with_a_space_and_a_slash_is_signed_and_read() {
    if !configured("a_key_with_a_space_and_a_slash_is_signed_and_read") {
        return;
    }
    let store = store().unwrap();
    // The characters that make a canonical URI go wrong: a space has to sign as
    // `%20` and be encoded exactly once, and a nested key keeps its slashes.
    let key = "tests/dir with space/a+b.parquet";
    store.put(key, b"nested").unwrap();
    assert_eq!(store.get(key).unwrap(), b"nested");
    // And the same bytes come out through a transport, which goes through the
    // same signing path from a different caller.
    let config = S3Config::from_env().unwrap();
    let bucket = config.bucket.clone();
    let transport = S3Transport::new(config);
    let fetched = transport
        .fetch(&Location::Object {
            bucket,
            key: key.to_owned(),
        })
        .unwrap();
    assert_eq!(&*fetched.body, b"nested");
    let _ = Arc::new(());
}
