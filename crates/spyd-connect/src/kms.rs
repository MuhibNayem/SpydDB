//! The AWS Key Management Service, over its JSON API.
//!
//! # What this is for
//!
//! A keyring on disk is a key next to the data it protects. Encryption at rest
//! is only as strong as where the key lives, so a deployment that means it keeps
//! the wrapping key in a key management service: the service holds the key
//! material, and the database asks it to unwrap a stored data key at start. The
//! wrapping key never leaves the service, and a copy of the data directory and
//! the wrapped key is useless without permission to call `kms:Decrypt`.
//!
//! # The two calls
//!
//! - `GenerateDataKey` asks the service for a fresh 32-byte key, answered twice:
//!   in the clear, and encrypted under the caller's master key. The plaintext is
//!   used and forgotten; the ciphertext is stored.
//! - `Decrypt` answers the plaintext of a stored ciphertext, which is what a
//!   restart does.
//!
//! Both are `POST /` with `X-Amz-Target: TrentService.<Operation>` and a JSON
//! body. That is the whole protocol this module speaks, which is why it needs no
//! SDK: the request shape is four headers and one object.
//!
//! # What it is not
//!
//! It does not cache a plaintext key. A caller asks once at start and holds the
//! result in its own zeroing structure; a cache here would keep a second copy
//! alive past the caller's control and outside its zeroing.
//!
//! It does not retry. A `ThrottlingException` and a `KMSInternalException` are
//! reported as retryable so the caller can, and a `NotFoundException` and an
//! `AccessDeniedException` are permanent, because retrying a permission that
//! does not exist only delays the answer.

use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;

use crate::error::{ConnectError, ConnectResult};
use crate::http_client::{self, Timeouts};
use crate::sigv4::{self, Credentials, Scope};

/// The AWS KMS endpoint for a region, without a path.
pub fn endpoint_of(region: &str) -> String {
    format!("https://kms.{region}.amazonaws.com")
}

/// How to reach a key management service.
#[derive(Debug, Clone)]
pub struct KmsConfig {
    /// The master key, by its ARN or its identifier.
    ///
    /// It is sent in `KeyId`, so the service decides what the caller may use:
    /// an alias and an ARN for the same key are the same key.
    pub key_id: String,
    /// The region, which is part of both the endpoint and the signature.
    pub region: String,
    /// A different endpoint, for a private endpoint or a local service that
    /// speaks the same API. `None` uses the region's AWS endpoint.
    pub endpoint: Option<String>,
    /// The credentials to sign with. `None` sends an unsigned request, which is
    /// what a local endpoint that authenticates another way expects.
    pub credentials: Option<Credentials>,
    /// How long the calls may take.
    pub timeouts: Timeouts,
}

impl KmsConfig {
    /// A configuration for `key_id` in `region`, signed with `credentials`.
    pub fn new(key_id: impl Into<String>, region: impl Into<String>) -> KmsConfig {
        KmsConfig {
            key_id: key_id.into(),
            region: region.into(),
            endpoint: None,
            credentials: None,
            timeouts: Timeouts::default(),
        }
    }

    /// The same configuration with credentials.
    pub fn with_credentials(mut self, credentials: Credentials) -> KmsConfig {
        self.credentials = Some(credentials);
        self
    }

    /// The same configuration against another endpoint.
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> KmsConfig {
        self.endpoint = Some(endpoint.into().trim_end_matches('/').to_owned());
        self
    }

    /// The same configuration with different timeouts.
    pub fn with_timeouts(mut self, timeouts: Timeouts) -> KmsConfig {
        self.timeouts = timeouts;
        self
    }

    /// The endpoint a request goes to.
    fn url(&self) -> String {
        match &self.endpoint {
            Some(endpoint) => format!("{endpoint}/"),
            None => format!("{}/", endpoint_of(&self.region)),
        }
    }
}

/// The service's answer to `GenerateDataKey`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataKey {
    /// The key in the clear, which the caller uses and forgets.
    pub plaintext: Vec<u8>,
    /// The same key encrypted under the master key, which the caller stores.
    pub ciphertext: Vec<u8>,
}

/// A key management service.
#[derive(Debug, Clone)]
pub struct Kms {
    config: KmsConfig,
}

impl Kms {
    /// A client for `config`.
    pub fn new(config: KmsConfig) -> Kms {
        Kms { config }
    }

    /// The configuration.
    pub fn config(&self) -> &KmsConfig {
        &self.config
    }

    /// Ask for a fresh 256-bit data key.
    pub fn generate_data_key(&self) -> ConnectResult<DataKey> {
        let body = serde_json::json!({
            "KeyId": self.config.key_id,
            "KeySpec": "AES_256",
        });
        let response = self.call(
            "GenerateDataKey",
            &serde_json::to_vec(&body).map_err(|error| {
                ConnectError::permanent(format!("a KMS request cannot be written: {error}"))
            })?,
        )?;
        Ok(DataKey {
            plaintext: decode_field(&response, "Plaintext")?,
            ciphertext: decode_field(&response, "CiphertextBlob")?,
        })
    }

    /// Ask for the plaintext of a stored ciphertext.
    pub fn decrypt(&self, ciphertext: &[u8]) -> ConnectResult<Vec<u8>> {
        let body = serde_json::json!({
            "CiphertextBlob": BASE64.encode(ciphertext),
            "KeyId": self.config.key_id,
        });
        let response = self.call(
            "Decrypt",
            &serde_json::to_vec(&body).map_err(|error| {
                ConnectError::permanent(format!("a KMS request cannot be written: {error}"))
            })?,
        )?;
        decode_field(&response, "Plaintext")
    }

    /// One call, answering the decoded object.
    fn call(&self, operation: &str, body: &[u8]) -> ConnectResult<serde_json::Value> {
        let url = self.config.url();
        let host = host_of(&url)?;
        let target = format!("TrentService.{operation}");
        let mut headers = vec![
            (
                "content-type".to_owned(),
                "application/x-amz-json-1.1".to_owned(),
            ),
            ("x-amz-target".to_owned(), target),
        ];
        if let Some(credentials) = &self.config.credentials {
            let signed = sigv4::sign(
                &sigv4::Request {
                    method: "POST",
                    host: &host,
                    uri: "/",
                    query: &[],
                    headers: &headers,
                    body,
                },
                credentials,
                &Scope {
                    region: self.config.region.clone(),
                    service: "kms".to_owned(),
                },
                now_seconds(),
            );
            headers = signed.headers;
        }
        let response = http_client::send(
            &http_client::Request {
                method: "POST",
                url: &url,
                headers,
                body,
            },
            self.config.timeouts,
        )?;
        if !response.is_success() {
            return Err(status_error(operation, &response));
        }
        serde_json::from_slice(&response.body)
            .map_err(|error| ConnectError::permanent(format!("a KMS answer is not JSON: {error}")))
    }
}

/// The host of a URL, for the signature and the `Host` header.
fn host_of(url: &str) -> ConnectResult<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
        .ok_or_else(|| {
            ConnectError::permanent(format!("`{url}` is not an http:// or https:// URL"))
        })?;
    let authority = rest.split('/').next().unwrap_or_default();
    if authority.is_empty() {
        return Err(ConnectError::permanent(format!("`{url}` names no host")));
    }
    Ok(authority.to_owned())
}

/// One field of an answer, base64-decoded.
fn decode_field(response: &serde_json::Value, name: &str) -> ConnectResult<Vec<u8>> {
    let encoded = response
        .get(name)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ConnectError::permanent(format!("a KMS answer has no `{name}` field")))?;
    BASE64.decode(encoded).map_err(|error| {
        ConnectError::permanent(format!("the KMS `{name}` is not base64: {error}"))
    })
}

/// Turn a failure answer into an error that says whether retrying helps.
///
/// The service answers `{"__type": "...", "message": "..."}`, and the type's
/// last component is what a caller acts on. A throttle and an internal failure
/// are worth another attempt; a missing key and a refused permission are not,
/// and retrying them only delays the answer a person needs to see.
fn status_error(operation: &str, response: &http_client::Response) -> ConnectError {
    let detail = serde_json::from_slice::<serde_json::Value>(&response.body).ok();
    let kind = detail
        .as_ref()
        .and_then(|value| value.get("__type"))
        .and_then(serde_json::Value::as_str)
        .map(|kind| kind.rsplit('#').next().unwrap_or(kind).to_owned())
        .unwrap_or_default();
    let message = detail
        .as_ref()
        .and_then(|value| {
            value
                .get("message")
                .or_else(|| value.get("Message"))
                .and_then(serde_json::Value::as_str)
        })
        .unwrap_or("no message");
    let retryable = matches!(
        kind.as_str(),
        "ThrottlingException" | "KMSInternalException" | "DependencyTimeoutException"
    ) || response.status >= 500;
    let text = format!(
        "KMS {operation} answered {} {kind}: {message}",
        response.status
    );
    if retryable {
        ConnectError::retryable(text)
    } else {
        ConnectError::permanent(text)
    }
}

fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// Parse a `kms://<key-id>#<file>` reference.
///
/// `#` separates the two parts rather than `/`, because `/` cannot: a key
/// identifier is an ARN or an alias that holds slashes of its own — as in
/// `arn:aws:kms:us-east-1:123456789012:key/1234-abcd` — and the file may be an
/// absolute path, which begins with one. Splitting at the last `/` would cut an
/// absolute path down to its basename, which the first version of this did and
/// a test caught.
///
/// A region may be named on the key identifier as `<key-id>@<region>`.
pub fn parse_reference(text: &str) -> Option<(String, String)> {
    let rest = text.strip_prefix("kms://")?;
    let (key_id, file) = rest.split_once('#')?;
    if key_id.is_empty() || file.is_empty() {
        return None;
    }
    Some((key_id.to_owned(), file.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A local endpoint that answers the KMS JSON API, so the client is proved
    /// to speak the protocol rather than only to agree with itself.
    struct FakeKms {
        address: String,
        calls: Arc<AtomicUsize>,
    }

    fn serve(plaintext: Vec<u8>, ciphertext: Vec<u8>, status: u16) -> FakeKms {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let counted = Arc::clone(&counted);
                let plaintext = plaintext.clone();
                let ciphertext = ciphertext.clone();
                std::thread::spawn(move || {
                    let _ = answer(&mut stream, &plaintext, &ciphertext, status, &counted);
                });
            }
        });
        FakeKms { address, calls }
    }

    fn answer(
        stream: &mut TcpStream,
        plaintext: &[u8],
        ciphertext: &[u8],
        status: u16,
        calls: &AtomicUsize,
    ) -> std::io::Result<()> {
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if stream.read(&mut byte)? == 0 {
                return Ok(());
            }
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        let length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        let mut body = vec![0u8; length];
        stream.read_exact(&mut body)?;
        calls.fetch_add(1, Ordering::SeqCst);

        let (answer_status, answer_body) = if status != 200 {
            (
                status,
                serde_json::json!({
                    "__type": "AccessDeniedException",
                    "message": "the caller is not allowed",
                })
                .to_string(),
            )
        } else if head.contains("TrentService.GenerateDataKey") {
            (
                200,
                serde_json::json!({
                    "Plaintext": BASE64.encode(plaintext),
                    "CiphertextBlob": BASE64.encode(ciphertext),
                    "KeyId": "arn:aws:kms:us-east-1:1:key/test",
                })
                .to_string(),
            )
        } else {
            (
                200,
                serde_json::json!({ "Plaintext": BASE64.encode(plaintext) }).to_string(),
            )
        };
        let response = format!(
            "HTTP/1.1 {answer_status} X\r\ncontent-type: application/x-amz-json-1.1\r\n\
             content-length: {}\r\nconnection: close\r\n\r\n{answer_body}",
            answer_body.len()
        );
        stream.write_all(response.as_bytes())?;
        stream.flush()
    }

    fn kms(fake: &FakeKms) -> Kms {
        Kms::new(
            KmsConfig::new("alias/spyddb", "us-east-1")
                .with_endpoint(format!("http://{}", fake.address)),
        )
    }

    #[test]
    fn a_data_key_is_asked_for_and_its_two_forms_are_answered() {
        let fake = serve(
            b"0123456789abcdef0123456789abcdef".to_vec(),
            b"wrapped".to_vec(),
            200,
        );
        let key = kms(&fake).generate_data_key().expect("a data key");
        assert_eq!(key.plaintext, b"0123456789abcdef0123456789abcdef");
        assert_eq!(key.ciphertext, b"wrapped");
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_stored_key_is_unwrapped_by_decrypt() {
        let fake = serve(vec![7u8; 32], Vec::new(), 200);
        let plaintext = kms(&fake).decrypt(b"a wrapped key").expect("the key");
        assert_eq!(plaintext, vec![7u8; 32]);
    }

    #[test]
    fn a_refused_permission_is_permanent_rather_than_retryable() {
        let fake = serve(Vec::new(), Vec::new(), 400);
        let error = kms(&fake).decrypt(b"anything").unwrap_err();
        assert!(
            !error.is_retryable(),
            "a refused permission does not start working: {error}"
        );
        assert!(
            error.to_string().contains("AccessDeniedException"),
            "{error}"
        );
    }

    #[test]
    fn a_server_failure_is_retryable() {
        let fake = serve(Vec::new(), Vec::new(), 503);
        let error = kms(&fake).decrypt(b"anything").unwrap_err();
        assert!(
            error.is_retryable(),
            "a 503 is worth another attempt: {error}"
        );
    }

    #[test]
    fn an_arn_survives_parsing_including_its_own_slashes() {
        let (key, file) = parse_reference(
            "kms://arn:aws:kms:us-east-1:123456789012:key/1234-abcd@us-east-1#/var/lib/spyd/keyring.wrapped",
        )
        .expect("a reference");
        assert_eq!(
            key,
            "arn:aws:kms:us-east-1:123456789012:key/1234-abcd@us-east-1"
        );
        assert_eq!(file, "/var/lib/spyd/keyring.wrapped");
        // A relative file works too.
        let (key, file) = parse_reference("kms://alias/spyddb#keyring.wrapped").unwrap();
        assert_eq!(key, "alias/spyddb");
        assert_eq!(file, "keyring.wrapped");
        assert!(parse_reference("env:KEYRING").is_none());
        assert!(parse_reference("kms://only-key").is_none());
        assert!(parse_reference("kms://#file").is_none());
        assert!(parse_reference("kms://key#").is_none());
    }
}
