//! Signing a request the way AWS Signature Version 4 specifies.
//!
//! This is the only part of an object-store client that is a standard rather
//! than a protocol: S3, MinIO, Ceph and every other S3-compatible store verify
//! the same signature, computed the same way. It is implemented here rather
//! than pulled from an SDK because the whole of what an object store needs is
//! these eighty lines, and an SDK brings a runtime, a credential chain and
//! several hundred dependencies for it.
//!
//! The rules are unforgiving and each one is a test:
//!
//! - the canonical URI is the path, percent-encoded once, with `/` left alone;
//! - the canonical query is sorted by the *encoded* name, then the encoded
//!   value, and every character is encoded with `-_.~` as the only safe ones —
//!   not the `*` that `application/x-www-form-urlencoded` would leave;
//! - the canonical headers are lowercased, trimmed, and sorted by name;
//! - `x-amz-content-sha256` must carry the hash of the body, and the same hash
//!   is the last line of the canonical request;
//! - the key is derived by HMAC-ing the date, the region, the service and
//!   `aws4_request` in that order, each time using the previous result.

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// What a request is signed with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Credentials {
    /// The access key identifier.
    pub access_key: String,
    /// The secret access key.
    pub secret_key: String,
    /// The session token, when the credentials are temporary.
    pub session_token: Option<String>,
}

impl Credentials {
    /// A pair of long-lived credentials.
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Credentials {
        Credentials {
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            session_token: None,
        }
    }

    /// The same credentials with a session token.
    pub fn with_session_token(mut self, token: impl Into<String>) -> Credentials {
        self.session_token = Some(token.into());
        self
    }
}

/// The region and service a request is signed for.
///
/// S3 is `s3`; the region must match the one the store was created in or the
/// signature is rejected, which is why it is part of the configuration rather
/// than guessed from the endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scope {
    /// The region, such as `us-east-1`.
    pub region: String,
    /// The service, which for an object store is always `s3`.
    pub service: String,
}

impl Default for Scope {
    fn default() -> Self {
        Scope {
            region: "us-east-1".to_owned(),
            service: "s3".to_owned(),
        }
    }
}

/// A request, signed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signed {
    /// The headers to send, including `Authorization`.
    pub headers: Vec<(String, String)>,
}

/// The headers a signed request always carries.
const CONTENT_SHA256: &str = "x-amz-content-sha256";

/// Everything a signature is computed over except the credentials.
///
/// Grouped because these are what a caller assembles once and reuses, and
/// passing them as seven positional arguments made a call site unreadable.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    /// The method, such as `GET`.
    pub method: &'a str,
    /// The host, as it goes in the `Host` header.
    pub host: &'a str,
    /// The path, decoded.
    pub uri: &'a str,
    /// The query pairs, decoded.
    pub query: &'a [(String, String)],
    /// Headers to sign, besides the ones the signer adds.
    pub headers: &'a [(String, String)],
    /// The body.
    pub body: &'a [u8],
}

/// Sign a request.
///
/// `uri` is the path, already decoded, and `query` the decoded pairs. The
/// caller passes what it means; this function does the encoding, because the
/// encoding is the part that must be identical on both sides of the wire.
pub fn sign(
    request: &Request<'_>,
    credentials: &Credentials,
    scope: &Scope,
    now_unix_seconds: i64,
) -> Signed {
    let Request {
        method,
        host,
        uri,
        query,
        headers,
        body,
    } = *request;
    let (amz_date, date_stamp) = timestamps(now_unix_seconds);
    let payload_hash = hex(&Sha256::digest(body));

    let mut canonical: Vec<(String, String)> = headers
        .iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        .collect();
    canonical.push(("host".to_owned(), host.to_owned()));
    canonical.push((CONTENT_SHA256.to_owned(), payload_hash.clone()));
    canonical.push(("x-amz-date".to_owned(), amz_date.clone()));
    if let Some(token) = &credentials.session_token {
        canonical.push(("x-amz-security-token".to_owned(), token.clone()));
    }
    canonical.sort_by(|left, right| left.0.cmp(&right.0));

    let canonical_headers: String = canonical
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
    let signed_headers = canonical
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(";");

    let mut encoded: Vec<(String, String)> = query
        .iter()
        .map(|(name, value)| (encode(name), encode(value)))
        .collect();
    // Sorted by encoded name, then encoded value: the specification's order,
    // which is not the order of the decoded strings when one contains a
    // character that encodes differently.
    encoded.sort();
    let canonical_query = encoded
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&");

    let canonical_request = format!(
        "{method}\n{}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
        canonical_uri(uri)
    );
    let scope_text = format!(
        "{date_stamp}/{}/{}/aws4_request",
        scope.region, scope.service
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope_text}\n{}",
        hex(&Sha256::digest(canonical_request.as_bytes()))
    );

    let signature = hex(&signing_key(
        credentials,
        scope,
        &date_stamp,
        &string_to_sign,
    ));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope_text}, SignedHeaders={signed_headers}, \
         Signature={signature}",
        credentials.access_key
    );

    let mut out: Vec<(String, String)> = canonical
        .into_iter()
        // `host` goes in the URL rather than as a header, and the transport
        // sets `Authorization` itself, so neither is duplicated here.
        .filter(|(name, _)| name != "host")
        .collect();
    out.push(("Authorization".to_owned(), authorization));
    Signed { headers: out }
}

/// The derived signing key.
fn signing_key(
    credentials: &Credentials,
    scope: &Scope,
    date_stamp: &str,
    string_to_sign: &str,
) -> Vec<u8> {
    let mut key = hmac(
        format!("AWS4{}", credentials.secret_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    key = hmac(&key, scope.region.as_bytes());
    key = hmac(&key, scope.service.as_bytes());
    key = hmac(&key, b"aws4_request");
    hmac(&key, string_to_sign.as_bytes())
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// The canonical URI: the path, percent-encoded once, with `/` left alone.
///
/// Encoding twice is the classic mistake — a key holding a space signs as `%20`
/// and then as `%2520` — so the path is expected decoded and encoded here,
/// exactly once.
pub fn canonical_uri(uri: &str) -> String {
    if uri.is_empty() {
        return "/".to_owned();
    }
    // Splitting on `/` and joining with `/` keeps every slash exactly where it
    // was, including a doubled one and a trailing one, which is what a key can
    // hold.
    uri.split('/').map(encode).collect::<Vec<_>>().join("/")
}

/// Percent-encode with `-_.~` as the only characters left alone.
///
/// This is RFC 3986's unreserved set. `application/x-www-form-urlencoded` leaves
/// `*` alone and encodes a space as `+`, and either choice breaks the
/// signature: the store encodes the same string the other way and the two
/// canonical requests differ.
pub fn encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char)
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

/// The two forms of the time a signature uses: `20130524T000000Z` and
/// `20130524`.
fn timestamps(now_unix_seconds: i64) -> (String, String) {
    let now = chrono::DateTime::from_timestamp(now_unix_seconds, 0)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp(0, 0).expect("the epoch"));
    (
        now.format("%Y%m%dT%H%M%SZ").to_string(),
        now.format("%Y%m%d").to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example request from the AWS documentation, which is what tells an
    /// implementation that agrees with itself from one that agrees with AWS.
    #[test]
    fn the_documented_example_signs_the_documented_way() {
        // "Signature Calculations for the Authorization Header: Transferring
        // Payload in a Single Chunk (AWS Signature Version 4)", the GET example.
        let credentials = Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        let scope = Scope {
            region: "us-east-1".to_owned(),
            service: "s3".to_owned(),
        };
        let signed = sign(
            &Request {
                method: "GET",
                host: "examplebucket.s3.amazonaws.com",
                uri: "/test.txt",
                query: &[],
                headers: &[("Range".to_owned(), "bytes=0-9".to_owned())],
                body: b"",
            },
            &credentials,
            &scope,
            1_369_353_600, // 20130524T000000Z
        );
        let authorization = signed
            .headers
            .iter()
            .find(|(name, _)| name == "Authorization")
            .map(|(_, value)| value.clone())
            .expect("an Authorization header");
        assert!(
            authorization.contains("20130524/us-east-1/s3/aws4_request"),
            "{authorization}"
        );
        // The signature AWS documents for that request.
        assert!(
            authorization
                .ends_with("f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"),
            "{authorization}"
        );
    }

    #[test]
    fn a_space_encodes_once_and_only_once() {
        assert_eq!(encode("a b"), "a%20b");
        assert_eq!(encode("a+b"), "a%2Bb");
        // The two characters that URL-form encoding gets wrong for a signature.
        assert_eq!(encode("*"), "%2A");
        assert_eq!(encode("~"), "~");
    }

    #[test]
    fn the_canonical_uri_keeps_its_slashes_and_encodes_the_rest() {
        assert_eq!(canonical_uri("/a/b c/d"), "/a/b%20c/d");
        assert_eq!(canonical_uri("/"), "/");
        assert_eq!(canonical_uri(""), "/");
        assert_eq!(
            canonical_uri("/lake/data/file.parquet"),
            "/lake/data/file.parquet"
        );
    }

    #[test]
    fn the_query_is_sorted_by_encoded_name() {
        let query = [
            ("prefix".to_owned(), "".to_owned()),
            ("list-type".to_owned(), "2".to_owned()),
            ("max-keys".to_owned(), "1000".to_owned()),
            ("continuation-token".to_owned(), "a/b".to_owned()),
        ];
        let signed = sign(
            &Request {
                method: "GET",
                host: "bucket.s3.amazonaws.com",
                uri: "/",
                query: &query,
                headers: &[],
                body: b"",
            },
            &Credentials::new("key", "secret"),
            &Scope::default(),
            1_700_000_000,
        );
        // A valid signature is deterministic, so two calls with the same
        // inputs agree; a differing order inside the canonical query would make
        // them differ.
        let reordered = [
            ("max-keys".to_owned(), "1000".to_owned()),
            ("list-type".to_owned(), "2".to_owned()),
            ("continuation-token".to_owned(), "a/b".to_owned()),
            ("prefix".to_owned(), "".to_owned()),
        ];
        let again = sign(
            &Request {
                method: "GET",
                host: "bucket.s3.amazonaws.com",
                uri: "/",
                query: &reordered,
                headers: &[],
                body: b"",
            },
            &Credentials::new("key", "secret"),
            &Scope::default(),
            1_700_000_000,
        );
        assert_eq!(signed, again);
    }
}
