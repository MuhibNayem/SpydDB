//! An S3-compatible object store: MinIO, Ceph, AWS, and anything else that
//! verifies a Signature Version 4 request.
//!
//! Two things are implemented here, and they are the same client seen from two
//! sides:
//!
//! - [`S3ObjectStore`] is the [`ObjectStore`] the lake readers use, with
//!   `get`, `get_range`, `list`, `head` and `put`. A range read is what makes a
//!   Parquet footer cheap: planning a lake query fetches a few kilobytes rather
//!   than the file.
//! - [`S3Transport`] is the [`Transport`] an external table uses, so
//!   `USING s3 "s3://bucket/key.csv"` reads through the same client.
//!
//! # What a "bucket" is here
//!
//! The store is configured with one endpoint and one bucket, and paths are
//! *path-style*: `http://host:9000/bucket/key`. That is what MinIO serves by
//! default and what a Ceph gateway serves. Virtual-host addressing
//! (`bucket.host/key`) is not used because it needs a wildcard DNS entry that a
//! deployment would have to arrange, and the two addressings reach the same
//! object.
//!
//! # Errors, and which ones are worth retrying
//!
//! A 5xx, a 429 and a connection failure are [`ConnectError::Retryable`]; a 403
//! is a credential that will not start working, and a 404 is an object that is
//! not there. The distinction is what lets a statement fail with the reason
//! instead of a guess.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::{ConnectError, ConnectResult};
use crate::http_client::{self, Request, Response, Timeouts};
use crate::sigv4::{self, Credentials, Scope};
use crate::store::{ObjectMeta, ObjectStore};
use crate::transport::{Fetched, Location, Transport};

/// How to reach an S3-compatible store.
#[derive(Debug, Clone)]
pub struct S3Config {
    /// The endpoint, such as `http://127.0.0.1:9000` or
    /// `https://s3.eu-west-1.amazonaws.com`, with no bucket in the path.
    pub endpoint: String,
    /// The bucket.
    pub bucket: String,
    /// The region the signature names.
    pub region: String,
    /// The credentials.
    pub credentials: Credentials,
    /// How long a request may take.
    pub timeouts: Timeouts,
}

impl S3Config {
    /// A configuration for one bucket at an endpoint.
    pub fn new(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        credentials: Credentials,
    ) -> S3Config {
        S3Config {
            endpoint: endpoint.into().trim_end_matches('/').to_owned(),
            bucket: bucket.into(),
            region: "us-east-1".to_owned(),
            credentials,
            timeouts: Timeouts::default(),
        }
    }

    /// The same configuration in a region.
    pub fn with_region(mut self, region: impl Into<String>) -> S3Config {
        self.region = region.into();
        self
    }

    /// The same configuration with different timeouts.
    pub fn with_timeouts(mut self, timeouts: Timeouts) -> S3Config {
        self.timeouts = timeouts;
        self
    }

    /// The same endpoint and credentials, serving `bucket`.
    ///
    /// A lake declaration names its own bucket, and a deployment configures one
    /// endpoint and one credential for every bucket that endpoint serves. This
    /// is what keeps the declaration from having to repeat a secret.
    pub fn for_bucket(&self, bucket: &str) -> S3Config {
        S3Config {
            bucket: bucket.to_owned(),
            ..self.clone()
        }
    }

    /// Read a configuration from the environment.
    ///
    /// `SPYDDB_S3_ENDPOINT`, `SPYDDB_S3_BUCKET`, `SPYDDB_S3_ACCESS_KEY`,
    /// `SPYDDB_S3_SECRET_KEY`, and optionally `SPYDDB_S3_REGION` and
    /// `SPYDDB_S3_SESSION_TOKEN`. A deployment sets these; a test sets them to
    /// point at MinIO.
    pub fn from_env() -> ConnectResult<S3Config> {
        let read = |name: &str| {
            std::env::var(name).map_err(|_| {
                ConnectError::permanent(format!("`{name}` is not set, and an S3 store needs it"))
            })
        };
        let mut credentials =
            Credentials::new(read("SPYDDB_S3_ACCESS_KEY")?, read("SPYDDB_S3_SECRET_KEY")?);
        if let Ok(token) = std::env::var("SPYDDB_S3_SESSION_TOKEN")
            && !token.is_empty()
        {
            credentials = credentials.with_session_token(token);
        }
        let mut config = S3Config::new(
            read("SPYDDB_S3_ENDPOINT")?,
            read("SPYDDB_S3_BUCKET")?,
            credentials,
        );
        if let Ok(region) = std::env::var("SPYDDB_S3_REGION")
            && !region.is_empty()
        {
            config = config.with_region(region);
        }
        Ok(config)
    }
}

/// A client for one bucket of an S3-compatible store.
#[derive(Debug, Clone)]
pub struct S3ObjectStore {
    config: S3Config,
}

impl S3ObjectStore {
    /// A client over one bucket.
    pub fn new(config: S3Config) -> S3ObjectStore {
        S3ObjectStore { config }
    }

    /// The configuration it was built from.
    pub fn config(&self) -> &S3Config {
        &self.config
    }

    /// The decoded path of one object, before any encoding.
    ///
    /// This is what the signer is given: it encodes the path exactly once, and
    /// the same encoding goes on the wire. Encoding here and again in the
    /// signer turned `a b` into `a%2520b`, which a store reports as a signature
    /// mismatch rather than as a bad key.
    fn object_path(&self, key: &str) -> String {
        format!("/{}/{}", self.config.bucket, key)
    }

    /// The path of the bucket itself, for a listing.
    fn bucket_path(&self) -> String {
        format!("/{}", self.config.bucket)
    }

    /// Send one request, signed, and insist on a 2xx.
    ///
    /// `path` is decoded, and `query` the pairs as they are meant. Both are
    /// encoded once, here, into the request line that goes on the wire and into
    /// the canonical request that is signed — the same bytes in both places,
    /// which is the whole requirement.
    fn call(
        &self,
        method: &str,
        path: &str,
        query: &[(String, String)],
        headers: Vec<(String, String)>,
        body: &[u8],
    ) -> ConnectResult<Response> {
        let without_scheme = self
            .config
            .endpoint
            .strip_prefix("https://")
            .or_else(|| self.config.endpoint.strip_prefix("http://"))
            .unwrap_or(&self.config.endpoint);
        let host = without_scheme
            .split('/')
            .next()
            .unwrap_or_default()
            .to_owned();
        let mut url = format!("{}{}", self.config.endpoint, sigv4::canonical_uri(path));
        if !query.is_empty() {
            // The query goes in the URL as well as in the signature: a signed
            // request whose query never reached the server is a signature the
            // server computes over different input, which it reports as a
            // mismatch rather than as a missing parameter.
            let mut encoded: Vec<(String, String)> = query
                .iter()
                .map(|(name, value)| (sigv4::encode(name), sigv4::encode(value)))
                .collect();
            encoded.sort();
            let text = encoded
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect::<Vec<_>>()
                .join("&");
            url.push('?');
            url.push_str(&text);
        }
        let signed = sigv4::sign(
            &sigv4::Request {
                method,
                host: &host,
                uri: path,
                query,
                headers: &headers,
                body,
            },
            &self.config.credentials,
            &Scope {
                region: self.config.region.clone(),
                service: "s3".to_owned(),
            },
            now_seconds(),
        );
        let request = Request {
            method,
            url: &url,
            headers: signed.headers,
            body,
        };
        let response = http_client::send(&request, self.config.timeouts)?;
        if response.is_success() {
            return Ok(response);
        }
        Err(status_error(method, path, &response))
    }

    /// The query a listing sends, with continuation.
    fn listing_query(prefix: &str, continuation: Option<&str>) -> Vec<(String, String)> {
        let mut query = vec![
            ("list-type".to_owned(), "2".to_owned()),
            ("prefix".to_owned(), prefix.to_owned()),
        ];
        if let Some(token) = continuation {
            query.push(("continuation-token".to_owned(), token.to_owned()));
        }
        query
    }
}

/// Turn a non-2xx response into the error whose retry behaviour matches it.
fn status_error(method: &str, path: &str, response: &Response) -> ConnectError {
    let detail = std::str::from_utf8(&response.body)
        .ok()
        .map(|text| {
            // An S3 error body is XML with `<Code>` and `<Message>`; naming them
            // is what tells a caller whether the credential or the request is
            // wrong.
            let code = between(text, "<Code>", "</Code>");
            let message = between(text, "<Message>", "</Message>");
            match (code, message) {
                (Some(code), Some(message)) => format!(" ({code}: {message})"),
                (Some(code), None) => format!(" ({code})"),
                _ => String::new(),
            }
        })
        .unwrap_or_default();
    match response.status {
        403 => ConnectError::permanent(format!(
            "`{method} {path}` was refused: the credentials do not allow it{detail}"
        )),
        404 => ConnectError::permanent(format!("`{method} {path}`: no such object{detail}")),
        408 | 429 | 500..=599 => ConnectError::retryable(format!(
            "`{method} {path}` answered {}: the store is not able to serve it now{detail}",
            response.status
        )),
        other => ConnectError::permanent(format!("`{method} {path}` answered {other}{detail}")),
    }
}

fn between<'a>(text: &'a str, open: &str, close: &str) -> Option<&'a str> {
    let start = text.find(open)? + open.len();
    let end = text[start..].find(close)? + start;
    Some(&text[start..end])
}

/// A listing page: its objects, whether more follow, and the token for them.
struct ListingPage {
    objects: Vec<ObjectMeta>,
    next: Option<String>,
}

/// Read one `ListObjectsV2` page.
///
/// The XML is read by hand rather than through a parser: the shape is fixed and
/// shallow, and a full XML parser would be a dependency for six tags. Every tag
/// this reads is one S3 defines, and an unknown one is ignored.
fn parse_listing(body: &[u8]) -> ConnectResult<ListingPage> {
    let text = std::str::from_utf8(body)
        .map_err(|error| ConnectError::corrupt(format!("a listing is not UTF-8: {error}")))?;
    let mut objects = Vec::new();
    for block in between_all(text, "<Contents>", "</Contents>") {
        let key = between(block, "<Key>", "</Key>")
            .ok_or_else(|| ConnectError::corrupt("a listing has an object with no key"))?;
        objects.push(ObjectMeta {
            key: xml_unescape(key),
            len: between(block, "<Size>", "</Size>")
                .and_then(|size| size.trim().parse().ok())
                .unwrap_or(0),
            modified_ms: between(block, "<LastModified>", "</LastModified>")
                .and_then(parse_iso8601_ms),
            // An ETag is quoted in the document and entity-escaped, so both
            // layers come off before it is compared.
            etag: between(block, "<ETag>", "</ETag>")
                .map(|tag| xml_unescape(tag.trim()).trim_matches('"').to_owned()),
        });
    }
    let truncated = between(text, "<IsTruncated>", "</IsTruncated>")
        .map(|value| value.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let next = if truncated {
        Some(
            between(text, "<NextContinuationToken>", "</NextContinuationToken>")
                .ok_or_else(|| {
                    ConnectError::corrupt("a truncated listing names no continuation token")
                })?
                .to_owned(),
        )
    } else {
        None
    };
    Ok(ListingPage { objects, next })
}

fn between_all<'a>(text: &'a str, open: &str, close: &str) -> Vec<&'a str> {
    let mut out = Vec::new();
    let mut at = 0usize;
    while let Some(start) = text[at..].find(open) {
        let start = at + start + open.len();
        let Some(end) = text[start..].find(close) else {
            break;
        };
        out.push(&text[start..start + end]);
        at = start + end + close.len();
    }
    out
}

/// Undo the five entities an S3 listing can carry in a key.
fn xml_unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// Parse `2024-01-02T03:04:05.000Z` to milliseconds.
fn parse_iso8601_ms(text: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(text.trim())
        .ok()
        .map(|at| at.timestamp_millis())
}

fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

impl ObjectStore for S3ObjectStore {
    fn get(&self, key: &str) -> ConnectResult<Vec<u8>> {
        let response = self.call("GET", &self.object_path(key), &[], Vec::new(), b"")?;
        Ok(response.body)
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> ConnectResult<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        // S3's range is inclusive at both ends.
        let headers = vec![(
            "Range".to_owned(),
            format!("bytes={start}-{}", start.saturating_add(len - 1)),
        )];
        let response = self.call("GET", &self.object_path(key), &[], headers, b"")?;
        if response.status != 206 && response.status != 200 {
            return Err(ConnectError::permanent(format!(
                "a range read of `{key}` answered {} rather than a partial body",
                response.status
            )));
        }
        Ok(response.body)
    }

    fn list(&self, prefix: &str) -> ConnectResult<Vec<ObjectMeta>> {
        let mut out = Vec::new();
        let mut continuation: Option<String> = None;
        // A bucket can hold more than a page; following the token is what makes
        // `list` answer everything under the prefix rather than the first 1000.
        loop {
            let query = S3ObjectStore::listing_query(prefix, continuation.as_deref());
            let response = self.call("GET", &self.bucket_path(), &query, Vec::new(), b"")?;
            let page = parse_listing(&response.body)?;
            out.extend(page.objects);
            match page.next {
                Some(token) => continuation = Some(token),
                None => break,
            }
        }
        Ok(out)
    }

    fn head(&self, key: &str) -> ConnectResult<Option<ObjectMeta>> {
        match self.call("HEAD", &self.object_path(key), &[], Vec::new(), b"") {
            Ok(response) => Ok(Some(ObjectMeta {
                key: key.to_owned(),
                len: response
                    .header("content-length")
                    .and_then(|length| length.parse().ok())
                    .unwrap_or(0),
                modified_ms: response
                    .header("last-modified")
                    .and_then(|at| chrono::DateTime::parse_from_rfc2822(at).ok())
                    .map(|at| at.timestamp_millis()),
                etag: response
                    .header("etag")
                    .map(|tag| tag.trim_matches('"').to_owned()),
            })),
            Err(ConnectError::Permanent { message }) if message.contains("no such object") => {
                Ok(None)
            }
            Err(other) => Err(other),
        }
    }

    fn put(&self, key: &str, body: &[u8]) -> ConnectResult<String> {
        let headers = vec![(
            "Content-Type".to_owned(),
            "application/octet-stream".to_owned(),
        )];
        let response = self.call("PUT", &self.object_path(key), &[], headers, body)?;
        Ok(response
            .header("etag")
            .map(|tag| tag.trim_matches('"').to_owned())
            .unwrap_or_default())
    }

    fn bucket(&self) -> &str {
        &self.config.bucket
    }
}

/// An `s3://` transport over the same client.
///
/// A declaration names one bucket in its location, and the transport's
/// configuration names the credentials. A location for a different bucket is
/// refused rather than signed with an endpoint that does not serve it, because
/// the two failures are indistinguishable from the answer.
pub struct S3Transport {
    store: S3ObjectStore,
}

impl S3Transport {
    /// A transport over the store's bucket.
    pub fn new(config: S3Config) -> S3Transport {
        S3Transport {
            store: S3ObjectStore::new(config),
        }
    }

    /// The store it reads through.
    pub fn store(&self) -> &S3ObjectStore {
        &self.store
    }
}

impl Transport for S3Transport {
    fn fetch(&self, location: &Location) -> ConnectResult<Fetched> {
        let Location::Object { bucket, key } = location else {
            return Err(ConnectError::unsupported(format!(
                "s3 transport for `{location}`"
            )));
        };
        if *bucket != self.store.config.bucket {
            return Err(ConnectError::permanent(format!(
                "`s3://{bucket}/{key}` names the bucket `{bucket}`, and this store serves `{}`",
                self.store.config.bucket
            )));
        }
        let body = self.store.get(key)?;
        Ok(Fetched {
            len: Some(body.len() as u64),
            body: std::sync::Arc::new(body),
        })
    }

    fn handles(&self, location: &Location) -> bool {
        matches!(location, Location::Object { bucket, .. } if *bucket == self.store.config.bucket)
    }

    fn name(&self) -> &str {
        "s3"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_listing_names_every_object_and_its_size() {
        let body = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>lake</Name><Prefix></Prefix><KeyCount>2</KeyCount><MaxKeys>1000</MaxKeys>
  <IsTruncated>false</IsTruncated>
  <Contents><Key>delta/a.parquet</Key><LastModified>2024-01-02T03:04:05.000Z</LastModified>
    <ETag>&quot;abc123&quot;</ETag><Size>4096</Size></Contents>
  <Contents><Key>delta/_delta_log/00.json</Key>
    <LastModified>2024-01-02T03:04:06.000Z</LastModified>
    <ETag>&quot;def456&quot;</ETag><Size>128</Size></Contents>
</ListBucketResult>"#;
        let page = parse_listing(body).unwrap();
        assert_eq!(page.objects.len(), 2);
        assert_eq!(page.objects[0].key, "delta/a.parquet");
        assert_eq!(page.objects[0].len, 4096);
        assert_eq!(page.objects[0].etag.as_deref(), Some("abc123"));
        assert_eq!(page.objects[1].key, "delta/_delta_log/00.json");
        assert!(page.next.is_none());
    }

    #[test]
    fn a_truncated_listing_carries_its_next_token() {
        let body = br#"<ListBucketResult><IsTruncated>true</IsTruncated>
          <NextContinuationToken>1ueGcxLPRx1Tr</NextContinuationToken>
          <Contents><Key>a</Key><Size>1</Size></Contents></ListBucketResult>"#;
        let page = parse_listing(body).unwrap();
        assert_eq!(page.next.as_deref(), Some("1ueGcxLPRx1Tr"));
    }

    #[test]
    fn a_key_with_a_character_that_escapes_is_unescaped() {
        let body = br#"<ListBucketResult><IsTruncated>false</IsTruncated>
          <Contents><Key>a&amp;b/c&lt;d&gt;.json</Key><Size>1</Size></Contents></ListBucketResult>"#;
        let page = parse_listing(body).unwrap();
        assert_eq!(page.objects[0].key, "a&b/c<d>.json");
    }

    #[test]
    fn a_refusal_says_which_kind_it_is() {
        let refused = Response {
            status: 403,
            headers: Vec::new(),
            body: b"<Error><Code>AccessDenied</Code><Message>no</Message></Error>".to_vec(),
        };
        assert!(!status_error("GET", "/b/k", &refused).is_retryable());
        let throttled = Response {
            status: 503,
            headers: Vec::new(),
            body: Vec::new(),
        };
        assert!(status_error("GET", "/b/k", &throttled).is_retryable());
    }

    #[test]
    fn an_object_url_keeps_its_slashes_and_encodes_the_rest() {
        let store = S3ObjectStore::new(S3Config::new(
            "http://127.0.0.1:9000",
            "lake",
            Credentials::new("k", "s"),
        ));
        assert_eq!(
            store.object_path("delta/a b.parquet"),
            "/lake/delta/a b.parquet"
        );
        assert_eq!(
            sigv4::canonical_uri(&store.object_path("delta/a b.parquet")),
            "/lake/delta/a%20b.parquet"
        );
    }
}
