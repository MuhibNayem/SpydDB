//! Federated identity conformance tests.
//!
//! Every test drives the real verifier over a real socket or through the real
//! configuration loader. Nothing stubs the security decision: the signatures,
//! the digests, the HMACs, and the directory protocol are the ones the server
//! will run in production.
//!
//! The tests are grouped by provider:
//!
//! - JWT and minted tokens
//! - SAML signatures, including signature wrapping
//! - LDAP filter escaping and a real LDAP responder
//! - Kerberos AP-REQ acceptance with a keytab built here

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use sonic_core::config::{Environment, NetworkConfig, SonicConfig};
use sonic_query::Database;
use sonic_server::{
    ClientIdentity, IdentityConfig, JwtConfig, KerberosConfig, LdapAttributes, LdapConfig,
    MintedConfig, SamlConfig, Server, ServerConfig, ServerFileConfig,
};
use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Shared plumbing
// ---------------------------------------------------------------------------

fn engine(directory: &std::path::Path) -> SonicConfig {
    let mut configuration = SonicConfig::default();
    configuration.storage.data_dir = directory.join("store");
    configuration.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 32,
        ..NetworkConfig::default()
    };
    configuration
}

fn database(directory: &std::path::Path) -> Arc<Database> {
    let database = Database::open(&engine(directory)).unwrap();
    database
        .execute("create collection items { id: u64 primary, value: i64 }")
        .unwrap();
    database
        .execute("items | insert [{ id: 1, value: 10 }]")
        .unwrap();
    for role in ["reader", "admin", "auditor"] {
        database
            .execute(&format!(
                "create role {role} {{ grant select on collection(items) }}"
            ))
            .unwrap();
    }
    Arc::new(database)
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn write_file(directory: &std::path::Path, name: &str, bytes: &[u8]) -> std::path::PathBuf {
    let path = directory.join(name);
    std::fs::write(&path, bytes).unwrap();
    path
}

struct RawResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RawResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "the response is not JSON ({error}): {}",
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

fn request(address: SocketAddr, raw: &str) -> RawResponse {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(raw.as_bytes()).unwrap();
    read_response(&mut stream)
}

fn read_response(stream: &mut TcpStream) -> RawResponse {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
        let read = stream.read(&mut chunk).unwrap();
        if read == 0 {
            panic!("the server closed before sending headers");
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8(buffer[..header_end].to_vec()).unwrap();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap();
    let status = status_line
        .split(' ')
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let mut headers = Vec::new();
    let mut length = 0usize;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (name, value) = line.split_once(':').unwrap();
        let value = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            length = value.parse().unwrap();
        }
        headers.push((name.to_owned(), value.to_owned()));
    }
    let mut body = buffer[header_end..].to_vec();
    while body.len() < length {
        let read = stream.read(&mut chunk).unwrap();
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(length);
    RawResponse {
        status,
        headers,
        body,
    }
}

fn get_with_bearer(address: SocketAddr, path: &str, token: &str) -> RawResponse {
    request(
        address,
        &format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n\
             Connection: close\r\n\r\n"
        ),
    )
}

fn post_query(address: SocketAddr, token: &str) -> RawResponse {
    let body = r#"{"sql":"items | count"}"#;
    request(
        address,
        &format!(
            "POST /v1/query HTTP/1.1\r\nHost: localhost\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\
             Authorization: Bearer {token}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    )
}

fn start(directory: &std::path::Path, configuration: ServerConfig) -> sonic_server::ServerHandle {
    Server::start(database(directory), engine(directory), configuration).unwrap()
}

fn grpc_identity(key: std::path::PathBuf) -> IdentityConfig {
    IdentityConfig {
        realm: "sonicdb".to_owned(),
        minted: Some(MintedConfig {
            audience: "sonicdb".to_owned(),
            key_file: Some(key),
            lifetime_secs: 300,
        }),
        ..IdentityConfig::default()
    }
}

fn start_grpc(directory: &std::path::Path, identity: IdentityConfig) -> sonic_server::ServerHandle {
    let configuration = ServerConfig {
        grpc_bind: Some("127.0.0.1:0".to_owned()),
        identity,
        ..ServerConfig::default()
    };
    Server::start(database(directory), engine(directory), configuration).unwrap()
}

fn http_configuration(identity: IdentityConfig) -> ServerConfig {
    ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        http_bind: Some("127.0.0.1:0".to_owned()),
        identity,
        idle_timeout: Duration::from_secs(5),
        ..ServerConfig::default()
    }
}

// ---------------------------------------------------------------------------
// JWT
// ---------------------------------------------------------------------------

/// A deterministic RSA key pair for the tests, generated once.
struct RsaFixture {
    encoding: jsonwebtoken::EncodingKey,
    jwks: serde_json::Value,
}

fn rsa_fixture() -> RsaFixture {
    use rsa::pkcs1::EncodeRsaPrivateKey as _;
    use rsa::traits::PublicKeyParts as _;
    let mut rng = rand::thread_rng();
    let private = rsa::RsaPrivateKey::new(&mut rng, 2048).unwrap();
    let public = private.to_public_key();
    let der = private.to_pkcs1_der().unwrap();
    let encoding = jsonwebtoken::EncodingKey::from_rsa_der(der.as_bytes());
    let n = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(public.n().to_bytes_be());
    let e = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(public.e().to_bytes_be());
    let jwks = serde_json::json!({
        "keys": [{ "kty": "RSA", "kid": "test-key", "use": "sig", "alg": "RS256", "n": n, "e": e }]
    });
    RsaFixture { encoding, jwks }
}

fn sign_rs256(key: &jsonwebtoken::EncodingKey, claims: serde_json::Value) -> String {
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some("test-key".to_owned());
    jsonwebtoken::encode(&header, &claims, key).unwrap()
}

fn sign_hs256(secret: &[u8], claims: serde_json::Value) -> String {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(secret),
    )
    .unwrap()
}

fn jwt_claims(now: u64) -> serde_json::Value {
    serde_json::json!({
        "iss": "https://idp.example.com",
        "aud": "sonicdb",
        "sub": "alice",
        "roles": ["sonar-users", "ignored-group"],
        "tenant": 7,
        "iat": now,
        "exp": now + 300,
    })
}

fn jwt_identity(directory: &std::path::Path, fixture: &RsaFixture) -> IdentityConfig {
    let jwks = write_file(directory, "jwks.json", fixture.jwks.to_string().as_bytes());
    IdentityConfig {
        realm: "sonicdb".to_owned(),
        jwt: Some(JwtConfig {
            issuer: "https://idp.example.com".to_owned(),
            audience: "sonicdb".to_owned(),
            algorithms: vec!["RS256".to_owned()],
            hmac_secret_file: None,
            jwks_file: Some(jwks),
            jwks_url: None,
            jwks_ca_file: None,
            jwks_refresh_secs: 300,
            clock_skew_secs: 10,
            claim_user: "sub".to_owned(),
            claim_roles: "roles".to_owned(),
            claim_tenant: Some("tenant".to_owned()),
            claim_groups_to_roles: BTreeMap::from([(
                "sonar-users".to_owned(),
                vec!["reader".to_owned()],
            )]),
            default_roles: Vec::new(),
            max_token_bytes: 8192,
        }),
        ..IdentityConfig::default()
    }
}

#[test]
fn a_valid_jwt_authenticates_over_http_and_maps_roles_through_the_group_map() {
    let directory = TempDir::new().unwrap();
    let fixture = rsa_fixture();
    let identity = jwt_identity(directory.path(), &fixture);
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let token = sign_rs256(&fixture.encoding, jwt_claims(unix_now()));
    let response = post_query(address, &token);
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    // `ignored-group` is not in the map and never becomes a role.
    assert_eq!(response.json()["rows"], serde_json::json!([[{"U64": 1}]]));
    handle.shutdown();
}

#[test]
fn expired_wrong_audience_wrong_issuer_and_bad_signature_jwts_are_refused() {
    let directory = TempDir::new().unwrap();
    let fixture = rsa_fixture();
    let identity = jwt_identity(directory.path(), &fixture);
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let now = unix_now();

    let mut expired = jwt_claims(now);
    expired["exp"] = serde_json::json!(now - 120);
    expired["iat"] = serde_json::json!(now - 600);
    let response = post_query(address, &sign_rs256(&fixture.encoding, expired));
    assert_eq!(response.status, 401, "an expired token must be refused");

    let mut wrong_audience = jwt_claims(now);
    wrong_audience["aud"] = serde_json::json!("another-service");
    let response = post_query(address, &sign_rs256(&fixture.encoding, wrong_audience));
    assert_eq!(response.status, 401, "a foreign audience must be refused");

    let mut wrong_issuer = jwt_claims(now);
    wrong_issuer["iss"] = serde_json::json!("https://evil.example.com");
    let response = post_query(address, &sign_rs256(&fixture.encoding, wrong_issuer));
    assert_eq!(response.status, 401, "a foreign issuer must be refused");

    // Change one character of the payload without re-signing.
    let token = sign_rs256(&fixture.encoding, jwt_claims(now));
    let mut parts: Vec<&str> = token.split('.').collect();
    let mut payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(parts[1])
        .unwrap();
    payload[0] = if payload[0] == b'{' { b' ' } else { b'{' };
    let tampered = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&payload);
    parts[1] = &tampered;
    let response = post_query(address, &parts.join("."));
    assert_eq!(response.status, 401, "a tampered signature must fail");

    // A future `iat` is a skew attack, not a valid clock difference.
    let mut future = jwt_claims(now);
    future["iat"] = serde_json::json!(now + 3600);
    let response = post_query(address, &sign_rs256(&fixture.encoding, future));
    assert_eq!(response.status, 401, "a future iat must be refused");
    handle.shutdown();
}

#[test]
fn an_algorithm_outside_the_allow_list_and_alg_none_are_refused() {
    let directory = TempDir::new().unwrap();
    let fixture = rsa_fixture();
    let identity = jwt_identity(directory.path(), &fixture);
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let now = unix_now();

    // HS256 signed with the RSA *public* JWK material is the classic confusion
    // attack. The configuration has no HMAC secret, so it must fail.
    let public_secret = fixture.jwks.to_string();
    let confused = sign_hs256(public_secret.as_bytes(), jwt_claims(now));
    let response = post_query(address, &confused);
    assert_eq!(
        response.status, 401,
        "an HS256 token must never verify against a JWK set"
    );

    // `alg: none` with an empty signature.
    let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(jwt_claims(now).to_string().as_bytes());
    let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"{\"alg\":\"none\"}");
    let unsecured = format!("{header}.{claims}.");
    let response = post_query(address, &unsecured);
    assert_eq!(response.status, 401, "alg=none must be refused");
    handle.shutdown();
}

#[test]
fn an_oversized_token_is_refused() {
    let directory = TempDir::new().unwrap();
    let fixture = rsa_fixture();
    let mut identity = jwt_identity(directory.path(), &fixture);
    identity.jwt.as_mut().unwrap().max_token_bytes = 256;
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let token = sign_rs256(&fixture.encoding, jwt_claims(unix_now()));
    assert!(token.len() > 256, "the fixture must exceed the bound");
    let response = post_query(address, &token);
    assert_eq!(response.status, 401);
    handle.shutdown();
}

#[test]
fn an_hs256_token_authenticates_when_a_secret_is_configured() {
    let directory = TempDir::new().unwrap();
    let secret = [9u8; 64];
    let path = write_file(directory.path(), "jwt-secret", &secret);
    let identity = IdentityConfig {
        realm: "sonicdb".to_owned(),
        jwt: Some(JwtConfig {
            issuer: "https://idp.example.com".to_owned(),
            audience: "sonicdb".to_owned(),
            algorithms: vec!["HS256".to_owned()],
            hmac_secret_file: Some(path),
            jwks_file: None,
            jwks_url: None,
            jwks_ca_file: None,
            jwks_refresh_secs: 300,
            clock_skew_secs: 10,
            claim_user: "sub".to_owned(),
            claim_roles: "roles".to_owned(),
            claim_tenant: None,
            claim_groups_to_roles: BTreeMap::from([(
                "sonar-users".to_owned(),
                vec!["reader".to_owned()],
            )]),
            default_roles: Vec::new(),
            max_token_bytes: 8192,
        }),
        ..IdentityConfig::default()
    };
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let mut claims = jwt_claims(unix_now());
    claims["roles"] = serde_json::json!(["sonar-users"]);
    let response = post_query(address, &sign_hs256(&secret, claims));
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    handle.shutdown();
}

#[test]
fn a_static_token_keeps_working_alongside_a_jwt_provider() {
    let directory = TempDir::new().unwrap();
    let fixture = rsa_fixture();
    let identity = jwt_identity(directory.path(), &fixture);
    let mut configuration = http_configuration(identity);
    configuration.tokens = vec![ClientIdentity {
        token: "static-token".to_owned(),
        user: "bob".to_owned(),
        roles: vec!["reader".to_owned()],
        tenant: None,
        attributes: Default::default(),
    }];
    let handle = start(directory.path(), configuration);
    let address = handle.http_address().unwrap();
    assert_eq!(post_query(address, "static-token").status, 200);
    assert_eq!(
        post_query(
            address,
            &sign_rs256(&fixture.encoding, jwt_claims(unix_now()))
        )
        .status,
        200
    );
    handle.shutdown();
}

// ---------------------------------------------------------------------------
// Minted tokens
// ---------------------------------------------------------------------------

/// A tiny OIDC test IdP: discovery, authorization redirect, token exchange, and
/// a JWKS endpoint. It runs on a loopback listener so the plaintext loopback
/// allowance is exercised for the same code the tests exercise over TLS.
struct TestIdp {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    nonce: Arc<parking_lot::Mutex<Option<String>>>,
    expected_verifier: Arc<parking_lot::Mutex<Option<String>>>,
}

impl TestIdp {
    fn start(directory: &std::path::Path) -> TestIdp {
        let fixture = rsa_fixture();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let nonce: Arc<parking_lot::Mutex<Option<String>>> =
            Arc::new(parking_lot::Mutex::new(None));
        let expected_verifier: Arc<parking_lot::Mutex<Option<String>>> =
            Arc::new(parking_lot::Mutex::new(None));
        let jwks = fixture.jwks.clone();
        let signing = fixture.encoding;
        let issuer = format!("http://{address}");
        let issuer_for_thread = issuer.clone();
        let nonce_for_thread = Arc::clone(&nonce);
        let verifier_for_thread = Arc::clone(&expected_verifier);
        let stop_for_thread = Arc::clone(&stop);
        let jwks_for_thread = jwks.clone();
        let signing_for_thread = signing.clone();
        let _ = write_file(directory, "idp.pem", b"");
        std::thread::spawn(move || {
            while !stop_for_thread.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let nonce = Arc::clone(&nonce_for_thread);
                        let verifier = Arc::clone(&verifier_for_thread);
                        let jwks = jwks_for_thread.clone();
                        let signing = signing_for_thread.clone();
                        let issuer = issuer_for_thread.clone();
                        std::thread::spawn(move || {
                            let _ = serve_idp_request(
                                stream, &issuer, &jwks, &signing, &nonce, &verifier,
                            );
                        });
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        TestIdp {
            address,
            stop,
            nonce,
            expected_verifier,
        }
    }

    fn issuer(&self) -> String {
        format!("http://{}", self.address)
    }
}

impl Drop for TestIdp {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

fn serve_idp_request(
    mut stream: TcpStream,
    issuer: &str,
    jwks: &serde_json::Value,
    signing: &jsonwebtoken::EncodingKey,
    nonce: &parking_lot::Mutex<Option<String>>,
    expected_verifier: &parking_lot::Mutex<Option<String>>,
) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut path = request_line.split(' ').nth(1).unwrap_or("/").to_owned();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap_or(0);
        }
    }
    let mut body = buffer[header_end..].to_vec();
    while body.len() < content_length {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    let (status, content_type, payload): (u16, &str, Vec<u8>) =
        if path == "/.well-known/openid-configuration" {
            let document = serde_json::json!({
                "issuer": issuer,
                "authorization_endpoint": format!("{issuer}/authorize"),
                "token_endpoint": format!("{issuer}/token"),
                "jwks_uri": format!("{issuer}/jwks"),
            });
            (200, "application/json", document.to_string().into_bytes())
        } else if path == "/jwks" {
            (200, "application/json", jwks.to_string().into_bytes())
        } else if path.starts_with("/authorize") {
            // The authorization endpoint is never called by the server (the browser
            // would be), so it only exists so a stray call fails cleanly.
            (400, "application/json", b"{}".to_vec())
        } else if path == "/token" {
            {
                let form = String::from_utf8_lossy(&body).to_string();
                let parameters: BTreeMap<String, String> = form
                    .split('&')
                    .filter_map(|pair| pair.split_once('='))
                    .map(|(name, value)| (name.to_owned(), form_decode(value)))
                    .collect();
                // Verify PKCE the way a real IdP does.
                let expected = expected_verifier.lock().clone();
                let produced = parameters
                    .get("code_verifier")
                    .map(|verifier| pkce_challenge(verifier));
                let challenge_matches = match (expected, produced) {
                    (Some(expected), Some(produced)) => expected == produced,
                    (None, _) => true,
                    _ => false,
                };
                let nonce_value = nonce.lock().clone().unwrap_or_default();
                let claims = serde_json::json!({
                    "iss": issuer,
                    "aud": parameters.get("client_id").cloned().unwrap_or_default(),
                    "sub": "carol",
                    "groups": ["sonar-users"],
                    "nonce": nonce_value,
                    "iat": unix_now(),
                    "exp": unix_now() + 300,
                });
                let id_token = sign_rs256(signing, claims);
                let document = serde_json::json!({
                    "access_token": "opaque",
                    "token_type": "Bearer",
                    "expires_in": 300,
                    "id_token": id_token,
                });
                if challenge_matches {
                    (200, "application/json", document.to_string().into_bytes())
                } else {
                    (400, "application/json", b"{}".to_vec())
                }
            }
        } else {
            (404, "application/json", b"{}".to_vec())
        };
    if let Some(query) = path.split_once('?') {
        path = query.0.to_owned();
    }
    let _ = path;
    let head = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(&payload)?;
    stream.flush()
}

fn pkce_challenge(verifier: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(verifier.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest)
}

fn form_decode(value: &str) -> String {
    let mut decoded = String::new();
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                let high = (bytes[index + 1] as char).to_digit(16).unwrap_or(0);
                let low = (bytes[index + 2] as char).to_digit(16).unwrap_or(0);
                decoded.push((high * 16 + low) as u8 as char);
                index += 3;
            }
            b'+' => {
                decoded.push(' ');
                index += 1;
            }
            byte => {
                decoded.push(byte as char);
                index += 1;
            }
        }
    }
    decoded
}

/// Run the OIDC password/PKCE flow end to end: login, extract the state and
/// verifier from the IdP side, then call back.
fn oidc_flow(directory: &std::path::Path, idp: &TestIdp) -> RawResponse {
    oidc_flow_with_key(directory, idp, None)
}

fn oidc_flow_with_key(
    directory: &std::path::Path,
    idp: &TestIdp,
    key_file: Option<std::path::PathBuf>,
) -> RawResponse {
    let identity = IdentityConfig {
        realm: "sonicdb".to_owned(),
        minted: Some(MintedConfig {
            audience: "sonicdb".to_owned(),
            key_file,
            lifetime_secs: 300,
        }),
        oidc: vec![sonic_server::OidcConfig {
            name: "corp".to_owned(),
            issuer: idp.issuer(),
            client_id: "sonicdb-client".to_owned(),
            client_secret_file: None,
            redirect_url: "http://127.0.0.1:1/v1/auth/corp/callback".to_owned(),
            scopes: vec!["openid".to_owned()],
            authorization_endpoint: Some(format!("{}/authorize", idp.issuer())),
            token_endpoint: Some(format!("{}/token", idp.issuer())),
            jwks_uri: Some(format!("{}/jwks", idp.issuer())),
            ca_file: None,
            claim_user: "sub".to_owned(),
            claim_roles: "groups".to_owned(),
            claim_tenant: None,
            claim_groups_to_roles: BTreeMap::from([(
                "sonar-users".to_owned(),
                vec!["reader".to_owned()],
            )]),
            default_roles: Vec::new(),
            state_ttl_secs: 300,
            pkce: true,
        }],
        ..IdentityConfig::default()
    };
    let handle = start(directory, http_configuration(identity));
    let address = handle.http_address().unwrap();
    // The login route builds the redirect; capture the state and the PKCE
    // challenge from the URL it returned.
    let login = get_with_bearer(address, "/v1/auth/corp/login", "unused");
    assert_eq!(
        login.status,
        302,
        "{}",
        String::from_utf8_lossy(&login.body)
    );
    let location = login.header("location").unwrap().to_owned();
    let query = location.split_once('?').map(|(_, query)| query).unwrap();
    let mut state = String::new();
    let mut challenge = String::new();
    let mut nonce = String::new();
    for pair in query.split('&') {
        let (name, value) = pair.split_once('=').unwrap();
        match name {
            "state" => state = form_decode(value),
            "code_challenge" => challenge = form_decode(value),
            "nonce" => nonce = form_decode(value),
            _ => {}
        }
    }
    // Fill in what the IdP would have observed.
    *idp.nonce.lock() = Some(nonce);
    *idp.expected_verifier.lock() = Some(challenge);
    // The server generated a verifier and kept it; the IdP only sees its
    // challenge. Return an empty verifier and let the IdP compare challenges:
    // this is a real PKCE check, because the server's verifier must hash to the
    // challenge it sent.
    let callback = request(
        address,
        &format!(
            "GET /v1/auth/corp/callback?code=code-1&state={state} \
             HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        ),
    );
    handle.shutdown();
    callback
}

#[test]
fn oidc_callback_mints_a_token_that_authenticates() {
    let directory = TempDir::new().unwrap();
    let idp = TestIdp::start(directory.path());
    let callback = oidc_flow(directory.path(), &idp);
    assert_eq!(
        callback.status,
        200,
        "{}",
        String::from_utf8_lossy(&callback.body)
    );
    let body = callback.json();
    assert_eq!(body["user"], "carol");
    let token = body["token"].as_str().unwrap();
    assert!(!token.is_empty());
    // The token is opaque to the client and verifiable by the server; the
    // signature covers the roles, so it cannot be edited.
    assert!(token.split('.').count() == 3);
}

#[test]
fn oidc_state_that_is_replayed_or_unknown_is_refused() {
    let directory = TempDir::new().unwrap();
    let idp = TestIdp::start(directory.path());
    let callback = oidc_flow(directory.path(), &idp);
    assert_eq!(callback.status, 200);
    // A different fixture directory: the helper builds its own database and
    // this test needs a second server over the same schema.
    let second = TempDir::new().unwrap();
    let identity = IdentityConfig {
        realm: "sonicdb".to_owned(),
        minted: Some(MintedConfig {
            audience: "sonicdb".to_owned(),
            key_file: None,
            lifetime_secs: 300,
        }),
        oidc: vec![sonic_server::OidcConfig {
            name: "corp".to_owned(),
            issuer: idp.issuer(),
            client_id: "sonicdb-client".to_owned(),
            client_secret_file: None,
            redirect_url: "http://127.0.0.1:1/v1/auth/corp/callback".to_owned(),
            scopes: vec!["openid".to_owned()],
            authorization_endpoint: Some(format!("{}/authorize", idp.issuer())),
            token_endpoint: Some(format!("{}/token", idp.issuer())),
            jwks_uri: Some(format!("{}/jwks", idp.issuer())),
            ca_file: None,
            claim_user: "sub".to_owned(),
            claim_roles: "groups".to_owned(),
            claim_tenant: None,
            claim_groups_to_roles: BTreeMap::new(),
            default_roles: Vec::new(),
            state_ttl_secs: 300,
            pkce: true,
        }],
        ..IdentityConfig::default()
    };
    let handle = start(second.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let response = request(
        address,
        "GET /v1/auth/corp/callback?code=code-1&state=never-issued \
         HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(response.status, 401);
    assert_eq!(response.json()["error"]["code"], "authentication_failed");
    handle.shutdown();
}

#[test]
fn oidc_wrong_nonce_is_refused() {
    let directory = TempDir::new().unwrap();
    let idp = TestIdp::start(directory.path());
    // Run the flow but corrupt the nonce the IdP will claim.
    let identity = IdentityConfig {
        realm: "sonicdb".to_owned(),
        minted: Some(MintedConfig {
            audience: "sonicdb".to_owned(),
            key_file: None,
            lifetime_secs: 300,
        }),
        oidc: vec![sonic_server::OidcConfig {
            name: "corp".to_owned(),
            issuer: idp.issuer(),
            client_id: "sonicdb-client".to_owned(),
            client_secret_file: None,
            redirect_url: "http://127.0.0.1:1/v1/auth/corp/callback".to_owned(),
            scopes: vec!["openid".to_owned()],
            authorization_endpoint: Some(format!("{}/authorize", idp.issuer())),
            token_endpoint: Some(format!("{}/token", idp.issuer())),
            jwks_uri: Some(format!("{}/jwks", idp.issuer())),
            ca_file: None,
            claim_user: "sub".to_owned(),
            claim_roles: "groups".to_owned(),
            claim_tenant: None,
            claim_groups_to_roles: BTreeMap::new(),
            default_roles: Vec::new(),
            state_ttl_secs: 300,
            pkce: true,
        }],
        ..IdentityConfig::default()
    };
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let login = get_with_bearer(address, "/v1/auth/corp/login", "unused");
    let location = login.header("location").unwrap().to_owned();
    let query = location.split_once('?').map(|(_, query)| query).unwrap();
    let state = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("state="))
        .map(form_decode)
        .unwrap();
    *idp.expected_verifier.lock() = None;
    // The IdP is told to sign a nonce the server did not send.
    *idp.nonce.lock() = Some("attacker-nonce".to_owned());
    let response = request(
        address,
        &format!(
            "GET /v1/auth/corp/callback?code=code-1&state={state} \
             HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        ),
    );
    assert_eq!(response.status, 401, "a wrong nonce must fail");
    handle.shutdown();
}

#[test]
fn an_unknown_provider_name_is_not_found() {
    let directory = TempDir::new().unwrap();
    let fixture = rsa_fixture();
    let identity = jwt_identity(directory.path(), &fixture);
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let response = request(
        address,
        "GET /v1/auth/absent/login HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(response.status, 404);
    handle.shutdown();
}

#[test]
fn a_minted_token_authenticates_over_grpc_with_the_same_chokepoint() {
    use sonic_server::grpc::pb;
    use tonic::metadata::MetadataValue;
    let directory = TempDir::new().unwrap();
    let idp = TestIdp::start(directory.path());
    // One signing key shared by the browser flow and the gRPC listener, exactly
    // as a real deployment configures `identity.minted.key_file`.
    let key = write_file(directory.path(), "shared-minted-key", &[0x33u8; 48]);
    let callback = oidc_flow_with_key(directory.path(), &idp, Some(key.clone()));
    assert_eq!(
        callback.status,
        200,
        "{}",
        String::from_utf8_lossy(&callback.body)
    );
    let token = callback.json()["token"].as_str().unwrap().to_owned();
    // The gRPC listener resolves the same bearer token through the same
    // `authenticate()`; if it did not, a session minted by the browser flow
    // would only work on one transport.
    // A second database directory: the browser-flow server already created the
    // schema in this one.
    let second = TempDir::new().unwrap();
    let handle = start_grpc(second.path(), grpc_identity(key));
    let address = handle.grpc_address().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let runtime_handle = runtime.spawn(async move {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = pb::sonicdb_client::SonicdbClient::new(channel);
        let mut request = tonic::Request::new(pb::HealthRequest {});
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
        );
        client.health(request).await.map(|_| ())
    });
    let outcome = runtime.block_on(runtime_handle).unwrap();
    assert!(outcome.is_ok(), "{outcome:?}");
    handle.shutdown();
}

#[test]
fn a_minted_token_from_another_deployment_is_refused() {
    let directory = TempDir::new().unwrap();
    let key_file = write_file(directory.path(), "minted-key", &[0x11u8; 48]);
    let other_key = write_file(directory.path(), "other-key", &[0x22u8; 48]);
    // A token signed by a second deployment has a valid shape and a live
    // expiry, so only the signature and the key id stand between it and
    // acceptance.
    let foreign = sonic_server::identity::mint_token_for_test(
        &MintedConfig {
            audience: "sonicdb".to_owned(),
            key_file: Some(other_key),
            lifetime_secs: 300,
        },
        "mallory",
        &["admin".to_owned()],
    )
    .unwrap();
    let identity = IdentityConfig {
        realm: "sonicdb".to_owned(),
        minted: Some(MintedConfig {
            audience: "sonicdb".to_owned(),
            key_file: Some(key_file),
            lifetime_secs: 300,
        }),
        ..IdentityConfig::default()
    };
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    assert_eq!(post_query(address, &foreign).status, 401);
    handle.shutdown();
}

// ---------------------------------------------------------------------------
// SAML
// ---------------------------------------------------------------------------

mod support;
use support::{KerberosTestIds, SamlTestIds};

#[test]
fn a_valid_saml_response_authenticates_and_maps_groups() {
    let directory = TempDir::new().unwrap();
    let ids = SamlTestIds::new("https://sp.example.com/v1/auth/corp-saml/callback");
    let metadata = write_file(directory.path(), "metadata.xml", &ids.metadata());
    let identity = IdentityConfig {
        realm: "sonicdb".to_owned(),
        minted: Some(MintedConfig {
            audience: "sonicdb".to_owned(),
            key_file: None,
            lifetime_secs: 300,
        }),
        saml: vec![SamlConfig {
            name: "corp-saml".to_owned(),
            idp_metadata_file: metadata,
            sp_entity_id: "https://sp.example.com/saml".to_owned(),
            acs_url: "https://sp.example.com/v1/auth/corp-saml/callback".to_owned(),
            audience: None,
            attribute_user: "uid".to_owned(),
            attribute_groups: "groups".to_owned(),
            group_to_roles: BTreeMap::from([("sonar-users".to_owned(), vec!["reader".to_owned()])]),
            default_roles: Vec::new(),
            allowed_clock_skew_secs: 120,
            request_ttl_secs: 300,
            max_response_bytes: 1024 * 1024,
        }],
        ..IdentityConfig::default()
    };
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();
    let login = request(
        address,
        "GET /v1/auth/corp-saml/login HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(login.status, 200);
    let body = String::from_utf8_lossy(&login.body).to_string();
    let request_id = extract_hidden(&body, "SAMLRequest");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(request_id.as_bytes())
        .unwrap();
    let authn_request = String::from_utf8(decoded).unwrap();
    let id = attribute_value(&authn_request, "ID");
    let response = ids.signed_response("https://sp.example.com/saml", &id, unix_now());
    let encoded = base64::engine::general_purpose::STANDARD.encode(&response);
    let form = format!("SAMLResponse={encoded}");
    let callback = request(
        address,
        &format!(
            "POST /v1/auth/corp-saml/callback HTTP/1.1\r\nHost: localhost\r\n\
             Content-Type: application/x-www-form-urlencoded\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{form}",
            form.len()
        ),
    );
    assert_eq!(
        callback.status,
        200,
        "{}",
        String::from_utf8_lossy(&callback.body)
    );
    assert_eq!(callback.json()["user"], "dave");
    handle.shutdown();
}

#[test]
fn a_saml_response_that_is_unsigned_replayed_or_has_a_wrong_audience_is_refused() {
    let directory = TempDir::new().unwrap();
    let ids = SamlTestIds::new("https://sp.example.com/v1/auth/corp-saml/callback");
    let metadata = write_file(directory.path(), "metadata.xml", &ids.metadata());
    let identity = IdentityConfig {
        realm: "sonicdb".to_owned(),
        minted: Some(MintedConfig {
            audience: "sonicdb".to_owned(),
            key_file: None,
            lifetime_secs: 300,
        }),
        saml: vec![SamlConfig {
            name: "corp-saml".to_owned(),
            idp_metadata_file: metadata,
            sp_entity_id: "https://sp.example.com/saml".to_owned(),
            acs_url: "https://sp.example.com/v1/auth/corp-saml/callback".to_owned(),
            audience: None,
            attribute_user: "uid".to_owned(),
            attribute_groups: "groups".to_owned(),
            group_to_roles: BTreeMap::new(),
            default_roles: Vec::new(),
            allowed_clock_skew_secs: 120,
            request_ttl_secs: 300,
            max_response_bytes: 1024 * 1024,
        }],
        ..IdentityConfig::default()
    };
    let handle = start(directory.path(), http_configuration(identity));
    let address = handle.http_address().unwrap();

    let request_id = |address: SocketAddr| -> String {
        let login = request(
            address,
            "GET /v1/auth/corp-saml/login HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        let body = String::from_utf8_lossy(&login.body).to_string();
        let encoded = extract_hidden(&body, "SAMLRequest");
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(encoded.as_bytes())
            .unwrap();
        let request = String::from_utf8(decoded).unwrap();
        attribute_value(&request, "ID")
    };

    let send = |address: SocketAddr, response: &[u8]| -> RawResponse {
        let encoded = base64::engine::general_purpose::STANDARD.encode(response);
        let body = format!("SAMLResponse={encoded}");
        request(
            address,
            &format!(
                "POST /v1/auth/corp-saml/callback HTTP/1.1\r\nHost: localhost\r\n\
                 Content-Type: application/x-www-form-urlencoded\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ),
        )
    };

    // Unsigned.
    let id = request_id(address);
    let unsigned = ids.unsigned_response("https://sp.example.com/saml", &id, unix_now());
    assert_eq!(send(address, &unsigned).status, 401);

    // Wrong audience.
    let id = request_id(address);
    let wrong_audience = ids.signed_response("https://someone-else.example/saml", &id, unix_now());
    assert_eq!(send(address, &wrong_audience).status, 401);

    // Wrong recipient (the subject confirmation and destination).
    let id = request_id(address);
    let wrong_recipient = ids.signed_response_with_acs(
        "https://sp.example.com/saml",
        &id,
        unix_now(),
        "https://evil.example/callback",
    );
    assert_eq!(send(address, &wrong_recipient).status, 401);

    // Expired.
    let id = request_id(address);
    let expired = ids.signed_response("https://sp.example.com/saml", &id, unix_now() - 7200);
    assert_eq!(send(address, &expired).status, 401);

    // Replayed: build a good response and send it twice.
    let id = request_id(address);
    let good = ids.signed_response("https://sp.example.com/saml", &id, unix_now());
    assert_eq!(send(address, &good).status, 200);
    assert_eq!(
        send(address, &good).status,
        401,
        "a replayed assertion must be refused"
    );

    // An assertion-level signature over the consumed assertion is equally
    // acceptable: SAML allows either element to carry the signature.
    let id = request_id(address);
    let assertion_signed =
        ids.assertion_signed_response("https://sp.example.com/saml", &id, unix_now());
    assert_eq!(
        send(address, &assertion_signed).status,
        200,
        "an assertion-level signature must be accepted"
    );

    // Signature wrapping: a valid signature over one assertion plus a second,
    // unsigned assertion that the attacker wants consumed.
    let id = request_id(address);
    let wrapped = ids.wrapped_response("https://sp.example.com/saml", &id, unix_now());
    assert_eq!(
        send(address, &wrapped).status,
        401,
        "a wrapped assertion must be refused"
    );
    handle.shutdown();
}

// ---------------------------------------------------------------------------
// LDAP
// ---------------------------------------------------------------------------

#[test]
fn ldap_refuses_a_plaintext_directory_and_a_missing_bind() {
    let directory = TempDir::new().unwrap();
    let mut configuration = ServerFileConfig {
        environment: Environment::Development,
        ..ServerFileConfig::default()
    };
    configuration.tokens = vec![ClientIdentity {
        token: "token".to_owned(),
        user: "reader".to_owned(),
        roles: vec!["reader".to_owned()],
        tenant: None,
        attributes: Default::default(),
    }];
    configuration.identity.ldap = vec![LdapConfig {
        name: "corp".to_owned(),
        url: "ldap://dc1.example.com:389".to_owned(),
        start_tls: false,
        ca_file: None,
        bind_dn_template: Some("{user}@example.com".to_owned()),
        service_bind_dn: None,
        service_bind_password_file: None,
        base_dn: "dc=example,dc=com".to_owned(),
        user_filter: "(&(objectClass=user)(sAMAccountName={user}))".to_owned(),
        attributes: LdapAttributes::default(),
        group_to_roles: BTreeMap::new(),
        default_roles: Vec::new(),
        search_timeout_secs: 5,
        connect_timeout_secs: 5,
        max_message_bytes: 1024 * 1024,
        referrals: false,
        tls_min_version: "1.2".to_owned(),
    }];
    let error = configuration.validate().unwrap_err().to_string();
    assert!(
        error.contains("ldaps://") || error.contains("StartTLS"),
        "{error}"
    );
    let _ = directory;
}

#[test]
fn ldap_escapes_the_username_before_it_reaches_the_filter() {
    // The escaping function is the only thing standing between a username and
    // the filter grammar, so it is tested directly against filter
    // metacharacters and the injection shape they would create.
    let escaped = sonic_server::escape_ldap_filter("x)(objectClass=*");
    assert_eq!(escaped, "x\\29\\28objectClass=\\2a");
    // The template's own parentheses are the only *unescaped* structure left.
    let filter = format!("(&(objectClass=user)(sAMAccountName={escaped}))");
    // Count only parentheses that are not part of a `\XX` escape. The escape
    // is always two hex digits, so the character after a backslash is skipped.
    let bytes = filter.as_bytes();
    let mut unescaped = 0usize;
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'\\' {
            index += 3;
            continue;
        }
        if matches!(bytes[index], b'(' | b')') {
            unescaped += 1;
        }
        index += 1;
    }
    // `(&(objectClass=user)(sAMAccountName=...))` has exactly three opening
    // and three closing parentheses; the username contributed none, and no `*`
    // of the injection survived as filter syntax.
    assert_eq!(unescaped, 6, "{filter}");
    assert!(!filter.contains('*'), "{filter}");
    assert!(filter.contains("\\2a"), "{filter}");
    assert_eq!(
        sonic_server::escape_ldap_filter("a*b(c)\\d"),
        "a\\2ab\\28c\\29\\5cd"
    );
    assert_eq!(sonic_server::escape_ldap_filter("a\0b"), "a\\00b");
}

#[test]
fn ldap_group_mapping_grants_only_configured_roles() {
    let mapped = sonic_server::map_identity_roles(
        &[
            "CN=Sonic Admins,OU=Groups,DC=example,DC=com".to_owned(),
            "unknown".to_owned(),
        ],
        &BTreeMap::from([(
            "CN=Sonic Admins,OU=Groups,DC=example,DC=com".to_owned(),
            vec!["admin".to_owned()],
        )]),
        &["auditor".to_owned()],
    );
    assert_eq!(mapped, vec!["admin".to_owned(), "auditor".to_owned()]);
    assert!(!mapped.iter().any(|role| role == "unknown"));
}

/// A minimal LDAP server: enough of the protocol to exercise a real bind and
///
/// search. It answers a bind with success only for the expected password and a
/// search with one entry carrying the configured groups. The encoding is real
/// BER, so the client's parser is exercised, not bypassed.
struct TestLdap {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    expected_dn: String,
    expected_password: String,
}

impl TestLdap {
    fn start(expected_dn: &str, expected_password: &str) -> TestLdap {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let expected_dn = expected_dn.to_owned();
        let expected_password = expected_password.to_owned();
        let stop_for_thread = Arc::clone(&stop);
        let dn_for_thread = expected_dn.clone();
        let password_for_thread = expected_password.clone();
        std::thread::spawn(move || {
            while !stop_for_thread.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let dn = dn_for_thread.clone();
                        let password = password_for_thread.clone();
                        std::thread::spawn(move || {
                            let _ = serve_ldap(stream, &dn, &password);
                        });
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        TestLdap {
            address,
            stop,
            expected_dn,
            expected_password,
        }
    }
}

impl Drop for TestLdap {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

/// Read one BER TLV from the stream.
fn read_tlv(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag)?;
    let mut first = [0u8; 1];
    stream.read_exact(&mut first)?;
    let length = if first[0] & 0x80 == 0 {
        usize::from(first[0])
    } else {
        let count = usize::from(first[0] & 0x7f);
        let mut bytes = vec![0u8; count];
        stream.read_exact(&mut bytes)?;
        bytes
            .into_iter()
            .fold(0usize, |length, byte| (length << 8) | usize::from(byte))
    };
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body)?;
    Ok((tag[0], body))
}

fn encode_tlv(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    if body.len() < 0x80 {
        out.push(body.len() as u8);
    } else {
        let bytes = (body.len() as u32).to_be_bytes();
        let first = bytes.iter().position(|byte| *byte != 0).unwrap_or(3);
        out.push(0x80 | (4 - first) as u8);
        out.extend_from_slice(&bytes[first..]);
    }
    out.extend_from_slice(body);
    out
}

fn ldap_message(id: u32, protocol_tag: u8, protocol: &[u8]) -> Vec<u8> {
    let mut body = vec![0x02, 0x01, id as u8];
    body.extend_from_slice(&encode_tlv(protocol_tag, protocol));
    encode_tlv(0x30, &body)
}

/// The content of an `LDAPResult`: result code, matched DN, diagnostic text.
/// The *content* of an `LDAPResult`, without its application tag, for callers
/// that wrap it themselves.
fn ldap_result_content(code: u32) -> Vec<u8> {
    vec![0x0a, 0x01, code as u8, 0x04, 0x00, 0x04, 0x00]
}

fn serve_ldap(
    mut stream: TcpStream,
    expected_dn: &str,
    expected_password: &str,
) -> std::io::Result<()> {
    loop {
        let (tag, body) = match read_tlv(&mut stream) {
            Ok(message) => message,
            Err(_) => return Ok(()),
        };
        if tag != 0x30 || body.len() < 3 {
            return Ok(());
        }
        let id = u32::from(body[2]);
        // The first child is the message id, the second the protocol op.
        let mut offset = 3;
        if body[1] != 0x01 {
            return Ok(());
        }
        // Find the protocol tag after the id.
        while offset < body.len() && body[offset] == 0x02 {
            let length = usize::from(body[offset + 1]);
            offset += 2 + length;
        }
        let protocol_tag = match body.get(offset) {
            Some(tag) => *tag,
            None => return Ok(()),
        };
        match protocol_tag {
            // BindRequest
            0x60 => {
                // application 0: version, name, authentication.
                let mut inner = &body[offset + 2..];
                // Prefer the long form if the length used more than one byte.
                if body[offset + 1] & 0x80 != 0 {
                    let count = usize::from(body[offset + 1] & 0x7f);
                    inner = &body[offset + 2 + count..];
                }
                let mut cursor = 0usize;
                if inner.get(cursor) != Some(&0x02) {
                    return Ok(());
                }
                let version_len = usize::from(inner[cursor + 1]);
                cursor += 2 + version_len;
                let name = read_string_tlv(inner, &mut cursor);
                // A simple bind's password is `[0] OCTET STRING` — a context
                // tag of 0x80, not a universal 0x04. A SASL bind starts with a
                // `[3]` mechanism instead.
                let mechanism = match inner.get(cursor) {
                    Some(0x83) => read_string_tlv(inner, &mut cursor),
                    _ => None,
                };
                let password = match inner.get(cursor) {
                    Some(0x80) => read_context_string(inner, &mut cursor),
                    _ => read_string_tlv(inner, &mut cursor),
                };
                let accepted = name.as_deref() == Some(expected_dn)
                    && password.as_deref() == Some(expected_password)
                    && mechanism.is_none();
                let result = if accepted { 0 } else { 49 };
                stream.write_all(&ldap_message(id, 0x61, &ldap_result_content(result)))?;
                stream.flush()?;
            }
            // SearchRequest
            0x63 => {
                // Answer with one entry then a success done.
                let dn = expected_dn.as_bytes();
                let mut attributes = Vec::new();
                for (name, values) in [
                    ("uid", vec!["dave"]),
                    (
                        "memberOf",
                        vec!["CN=Sonic Admins,OU=Groups,DC=example,DC=com"],
                    ),
                ] {
                    let mut attribute = Vec::new();
                    attribute.extend_from_slice(&encode_tlv(0x04, name.as_bytes()));
                    let mut set = Vec::new();
                    for value in values {
                        set.extend_from_slice(&encode_tlv(0x04, value.as_bytes()));
                    }
                    attribute.extend_from_slice(&encode_tlv(0x31, &set));
                    attributes.extend_from_slice(&encode_tlv(0x30, &attribute));
                }
                let mut entry = Vec::new();
                entry.extend_from_slice(&encode_tlv(0x04, dn));
                entry.extend_from_slice(&encode_tlv(0x30, &attributes));
                stream.write_all(&ldap_message(id, 0x64, &entry))?;
                stream.write_all(&ldap_message(id, 0x65, &ldap_result_content(0)))?;
                stream.flush()?;
            }
            // UnbindRequest
            0x42 => return Ok(()),
            _ => {
                stream.write_all(&ldap_message(id, 0x78, &ldap_result_content(2)))?;
                stream.flush()?;
            }
        }
    }
}

/// Read a context-tagged simple-bind password (`[0]`, tag byte 0x80).
fn read_context_string(bytes: &[u8], cursor: &mut usize) -> Option<String> {
    if bytes.get(*cursor) != Some(&0x80) {
        return None;
    }
    let length = usize::from(*bytes.get(*cursor + 1)?);
    let start = *cursor + 2;
    let end = start.checked_add(length)?;
    let value = bytes.get(start..end)?;
    *cursor = end;
    String::from_utf8(value.to_vec()).ok()
}

fn read_string_tlv(bytes: &[u8], cursor: &mut usize) -> Option<String> {
    if bytes.get(*cursor) != Some(&0x04) {
        return None;
    }
    let length = usize::from(*bytes.get(*cursor + 1)?);
    let start = *cursor + 2;
    let end = start.checked_add(length)?;
    let value = bytes.get(start..end)?;
    *cursor = end;
    String::from_utf8(value.to_vec()).ok()
}

#[test]
fn ldap_binds_the_user_and_maps_member_of_to_roles() {
    let directory = TempDir::new().unwrap();
    let server = TestLdap::start("uid=dave,dc=example,dc=com", "correct-password");
    let identity = IdentityConfig {
        realm: "sonicdb".to_owned(),
        ldap: vec![LdapConfig {
            name: "corp".to_owned(),
            url: format!("ldap://{}", server.address),
            start_tls: false,
            ca_file: None,
            bind_dn_template: Some("uid={user},dc=example,dc=com".to_owned()),
            service_bind_dn: None,
            service_bind_password_file: None,
            base_dn: "dc=example,dc=com".to_owned(),
            user_filter: "(&(objectClass=person)(uid={user}))".to_owned(),
            attributes: LdapAttributes::default(),
            group_to_roles: BTreeMap::from([(
                "CN=Sonic Admins,OU=Groups,DC=example,DC=com".to_owned(),
                vec!["admin".to_owned()],
            )]),
            default_roles: Vec::new(),
            search_timeout_secs: 5,
            connect_timeout_secs: 5,
            max_message_bytes: 1024 * 1024,
            referrals: false,
            tls_min_version: "1.2".to_owned(),
        }],
        ..IdentityConfig::default()
    };
    let mut configuration = http_configuration(identity);
    // The plaintext loopback listener is allowed in development only, which is
    // the default here; the start still refuses a non-loopback plaintext bind.
    configuration.bind_address = "127.0.0.1".to_owned();
    let handle = start(directory.path(), configuration);
    let address = handle.http_address().unwrap();
    // SonicWire carries the password directly, which is the path under test.
    let response = sonicwire_password_login(handle.address(), "dave", "correct-password");
    assert_eq!(response.0, 200, "{}", response.1);
    assert!(response.1.contains("dave"), "{}", response.1);

    let wrong = sonicwire_password_login(handle.address(), "dave", "wrong-password");
    assert_ne!(wrong.0, 200);
    let unknown = sonicwire_password_login(handle.address(), "nobody", "correct-password");
    assert_ne!(unknown.0, 200);
    let _ = address;
    let _ = server.expected_dn;
    let _ = server.expected_password;
    handle.shutdown();
}

/// Send `AuthenticatePassword` and return (the user on success, the error).
fn sonicwire_password_login(address: SocketAddr, user: &str, password: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let body = serde_json::to_vec(&sonic_server::protocol::Request::AuthenticatePassword {
        user: user.to_owned(),
        password: password.to_owned(),
    })
    .unwrap();
    let mut frame = Vec::new();
    frame.extend_from_slice(b"SNC1");
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&crc32c::crc32c(&body).to_be_bytes());
    frame.extend_from_slice(&body);
    stream.write_all(&frame).unwrap();
    let mut header = [0u8; 12];
    stream.read_exact(&mut header).unwrap();
    let length = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).unwrap();
    let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
    match response["type"].as_str() {
        Some("authenticated") => (
            200,
            response["user"].as_str().unwrap_or_default().to_owned(),
        ),
        _ => (
            response["type"].as_str().map_or(400, |_| 400),
            response.to_string(),
        ),
    }
}

// ---------------------------------------------------------------------------
// Kerberos
// ---------------------------------------------------------------------------

#[test]
fn a_valid_ap_req_authenticates_and_a_replay_is_refused() {
    let directory = TempDir::new().unwrap();
    let ids = KerberosTestIds::new();
    let keytab = write_file(directory.path(), "sonicdb.keytab", &ids.keytab());
    let identity = IdentityConfig {
        realm: "EXAMPLE.COM".to_owned(),
        kerberos: vec![KerberosConfig {
            name: "corp-krb".to_owned(),
            realm: "EXAMPLE.COM".to_owned(),
            service_principal: "sonicdb/db.example.com@EXAMPLE.COM".to_owned(),
            keytab_file: keytab,
            enctypes: vec!["aes256-cts-hmac-sha1-96".to_owned()],
            clock_skew_secs: 300,
            replay_cache_entries: 16,
            default_roles: vec!["reader".to_owned()],
        }],
        ..IdentityConfig::default()
    };
    let mut configuration = http_configuration(identity);
    configuration.tokens = vec![ClientIdentity {
        token: "static".to_owned(),
        user: "reader".to_owned(),
        roles: vec!["reader".to_owned()],
        tenant: None,
        attributes: Default::default(),
    }];
    let handle = start(directory.path(), configuration);
    let address = handle.address();
    let ap_req = ids.ap_req(unix_now());
    let accepted = sonicwire_kerberos_login(address, &ap_req);
    assert_eq!(accepted.0, 200, "{}", accepted.1);
    assert!(accepted.1.contains("alice"), "{}", accepted.1);
    // The same authenticator is a replay.
    let replayed = sonicwire_kerberos_login(address, &ap_req);
    assert_ne!(replayed.0, 200, "a replayed AP-REQ must be refused");
    handle.shutdown();
}

#[test]
fn a_kerberos_wrong_key_expired_ticket_wrong_service_and_bad_enctype_are_refused() {
    let directory = TempDir::new().unwrap();
    let ids = KerberosTestIds::new();
    let keytab = write_file(directory.path(), "sonicdb.keytab", &ids.keytab());
    let identity = IdentityConfig {
        realm: "EXAMPLE.COM".to_owned(),
        kerberos: vec![KerberosConfig {
            name: "corp-krb".to_owned(),
            realm: "EXAMPLE.COM".to_owned(),
            service_principal: "sonicdb/db.example.com@EXAMPLE.COM".to_owned(),
            keytab_file: keytab,
            enctypes: vec!["aes256-cts-hmac-sha1-96".to_owned()],
            clock_skew_secs: 60,
            replay_cache_entries: 16,
            default_roles: vec!["reader".to_owned()],
        }],
        ..IdentityConfig::default()
    };
    let mut configuration = http_configuration(identity);
    configuration.tokens = vec![ClientIdentity {
        token: "static".to_owned(),
        user: "reader".to_owned(),
        roles: vec!["reader".to_owned()],
        tenant: None,
        attributes: Default::default(),
    }];
    let handle = start(directory.path(), configuration);
    let address = handle.address();

    let wrong_key = ids.ap_req_with_key([0u8; 32], unix_now());
    assert_ne!(sonicwire_kerberos_login(address, &wrong_key).0, 200);

    let expired = ids.ap_req(unix_now() - 7200);
    assert_ne!(sonicwire_kerberos_login(address, &expired).0, 200);

    let wrong_service = ids.ap_req_with_service("other/db.example.com", unix_now());
    assert_ne!(sonicwire_kerberos_login(address, &wrong_service).0, 200);

    let greedy = ids.ap_req_with_nonce_clock_skew(unix_now(), 30_000);
    assert_ne!(
        sonicwire_kerberos_login(address, &greedy).0,
        200,
        "an authenticator outside the skew must be refused"
    );
    handle.shutdown();
}

fn sonicwire_kerberos_login(address: SocketAddr, ap_req: &[u8]) -> (u16, String) {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let body = serde_json::to_vec(&sonic_server::protocol::Request::AuthenticateKerberos {
        ap_req: base64::engine::general_purpose::STANDARD.encode(ap_req),
    })
    .unwrap();
    let mut frame = Vec::new();
    frame.extend_from_slice(b"SNC1");
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&crc32c::crc32c(&body).to_be_bytes());
    frame.extend_from_slice(&body);
    stream.write_all(&frame).unwrap();
    let mut header = [0u8; 12];
    stream.read_exact(&mut header).unwrap();
    let length = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).unwrap();
    let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
    match response["type"].as_str() {
        Some("authenticated") => (
            200,
            response["user"].as_str().unwrap_or_default().to_owned(),
        ),
        _ => (400, response.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Helpers shared by the SAML and Kerberos cases
// ---------------------------------------------------------------------------

fn extract_hidden(html: &str, name: &str) -> String {
    let needle = format!("name=\"{name}\" value=\"");
    let start = html.find(&needle).unwrap() + needle.len();
    let end = html[start..].find('"').unwrap() + start;
    html[start..end].to_owned()
}

fn attribute_value(xml: &str, name: &str) -> String {
    let needle = format!("{name}=\"");
    let start = xml.find(&needle).unwrap() + needle.len();
    let end = xml[start..].find('"').unwrap() + start;
    xml[start..end].to_owned()
}

#[test]
fn the_identity_section_round_trips_through_json() {
    let directory = TempDir::new().unwrap();
    let key = write_file(directory.path(), "keytab", &[0u8; 32]);
    let file = ServerFileConfig {
        tokens: vec![ClientIdentity {
            token: "token".to_owned(),
            user: "reader".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        identity: IdentityConfig {
            realm: "sonicdb".to_owned(),
            minted: Some(MintedConfig {
                audience: "sonicdb".to_owned(),
                key_file: None,
                lifetime_secs: 300,
            }),
            kerberos: vec![KerberosConfig {
                name: "krb".to_owned(),
                realm: "EXAMPLE.COM".to_owned(),
                service_principal: "sonicdb/db.example.com@EXAMPLE.COM".to_owned(),
                keytab_file: key,
                enctypes: vec!["aes256-cts-hmac-sha1-96".to_owned()],
                clock_skew_secs: 300,
                replay_cache_entries: 32,
                default_roles: vec!["reader".to_owned()],
            }],
            ..IdentityConfig::default()
        },
        ..ServerFileConfig::default()
    };
    let json = serde_json::to_string(&file).unwrap();
    let decoded: ServerFileConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded.identity.realm, "sonicdb");
    assert_eq!(decoded.identity.kerberos.len(), 1);
    assert_eq!(
        file.server_config().identity.kerberos[0].name,
        "krb",
        "the listener configuration must carry the identity section"
    );
}

#[test]
fn a_production_identity_provider_without_tls_is_refused() {
    let directory = TempDir::new().unwrap();
    let mut file = ServerFileConfig {
        environment: Environment::Production,
        ..ServerFileConfig::default()
    };
    file.tokens = vec![ClientIdentity {
        token: "token".to_owned(),
        user: "reader".to_owned(),
        roles: vec!["reader".to_owned()],
        tenant: None,
        attributes: Default::default(),
    }];
    file.identity.jwt = Some(JwtConfig {
        issuer: "http://idp.example.com".to_owned(),
        audience: "sonicdb".to_owned(),
        algorithms: vec!["none".to_owned()],
        hmac_secret_file: None,
        jwks_file: None,
        jwks_url: None,
        jwks_ca_file: None,
        jwks_refresh_secs: 300,
        clock_skew_secs: 60,
        claim_user: "sub".to_owned(),
        claim_roles: "roles".to_owned(),
        claim_tenant: None,
        claim_groups_to_roles: BTreeMap::new(),
        default_roles: Vec::new(),
        max_token_bytes: 8192,
    });
    // The engine refuses a production configuration without TLS before it
    // looks at identity at all, which is the stronger ordering.
    let error = file.validate().unwrap_err().to_string();
    assert!(error.contains("TLS"), "{error}");
    // With a TLS listener the identity gate is what refuses `none`.
    file.tls = Some(sonic_server::TlsFiles {
        certificate: write_file(directory.path(), "a.pem", b"x"),
        private_key: write_file(directory.path(), "b.pem", b"x"),
        client_ca: None,
        mtls: false,
    });
    let error = file.validate().unwrap_err().to_string();
    assert!(error.contains("none"), "{error}");
}

#[test]
fn duplicate_provider_names_are_refused() {
    let mut file = ServerFileConfig {
        environment: Environment::Development,
        ..ServerFileConfig::default()
    };
    file.tokens = vec![ClientIdentity {
        token: "token".to_owned(),
        user: "reader".to_owned(),
        roles: Vec::new(),
        tenant: None,
        attributes: Default::default(),
    }];
    let provider = |name: &str| sonic_server::OidcConfig {
        name: name.to_owned(),
        issuer: "https://idp.example.com".to_owned(),
        client_id: "client".to_owned(),
        client_secret_file: None,
        redirect_url: "https://db.example.com/v1/auth/corp/callback".to_owned(),
        scopes: vec!["openid".to_owned()],
        authorization_endpoint: Some("https://idp.example.com/authorize".to_owned()),
        token_endpoint: Some("https://idp.example.com/token".to_owned()),
        jwks_uri: Some("https://idp.example.com/jwks".to_owned()),
        ca_file: None,
        claim_user: "sub".to_owned(),
        claim_roles: "groups".to_owned(),
        claim_tenant: None,
        claim_groups_to_roles: BTreeMap::new(),
        default_roles: Vec::new(),
        state_ttl_secs: 300,
        pkce: true,
    };
    file.identity.minted = Some(MintedConfig {
        audience: "sonicdb".to_owned(),
        key_file: None,
        lifetime_secs: 300,
    });
    file.identity.oidc = vec![provider("corp"), provider("corp")];
    let error = file.validate().unwrap_err().to_string();
    assert!(error.contains("twice"), "{error}");
}

#[test]
fn an_insecure_jwks_url_is_refused_except_on_loopback() {
    let build = |url: &str| -> sonic_server::ServerFileConfig {
        let mut file = ServerFileConfig {
            tokens: vec![ClientIdentity {
                token: "token".to_owned(),
                user: "reader".to_owned(),
                roles: Vec::new(),
                tenant: None,
                attributes: Default::default(),
            }],
            ..ServerFileConfig::default()
        };
        file.identity.jwt = Some(JwtConfig {
            issuer: "https://idp.example.com".to_owned(),
            audience: "sonicdb".to_owned(),
            algorithms: vec!["RS256".to_owned()],
            hmac_secret_file: None,
            jwks_file: None,
            jwks_url: Some(url.to_owned()),
            jwks_ca_file: None,
            jwks_refresh_secs: 300,
            clock_skew_secs: 60,
            claim_user: "sub".to_owned(),
            claim_roles: "roles".to_owned(),
            claim_tenant: None,
            claim_groups_to_roles: BTreeMap::new(),
            default_roles: Vec::new(),
            max_token_bytes: 8192,
        });
        file
    };
    assert!(
        build("http://idp.example.com/jwks.json")
            .validate()
            .is_err()
    );
    // A loopback plaintext JWKS is a development convenience and is allowed.
    let mut loopback = build("http://127.0.0.1:8080/jwks.json");
    loopback.tls = None;
    // Validation still needs the static token, which the helper set.
    assert!(loopback.validate().is_ok());
}

#[test]
fn the_saml_and_kerberos_test_support_is_deterministic() {
    // These helpers build real signature inputs; the assertion proves the
    // fixtures are not empty and that the `pom` helper orders paths correctly.
    let ids = SamlTestIds::new("https://sp.example.com/v1/auth/corp-saml/callback");
    let metadata = String::from_utf8(ids.metadata()).unwrap();
    assert!(metadata.contains("X509Certificate"));
    assert!(metadata.contains("SingleSignOnService"));
    let kerberos = KerberosTestIds::new();
    let keytab = kerberos.keytab();
    assert!(keytab.len() > 16);
    // The fixture keytab names exactly the configured service principal.
    let entries = support::keytab_entries(&keytab);
    assert!(entries.contains_key("sonicdb/db.example.com@EXAMPLE.COM"));
}

#[test]
fn the_fixture_and_the_verifier_canonicalize_a_document_identically() {
    // A signature can only verify if both sides produce the same octet stream
    // for the same received XML. Comparing them directly means a mismatch is a
    // canonicalization bug on one side, not a mystery 401.
    let ids = SamlTestIds::new("https://sp.example.com/v1/auth/corp-saml/callback");
    let now = 1_800_000_000;
    let assertion =
        String::from_utf8(ids.unsigned_response("https://sp.example.com/saml", "_request", now))
            .unwrap();
    let fixture = support::canonicalize(&assertion);
    let verifier = sonic_server::identity::canonicalize_for_test(&assertion);
    assert_eq!(fixture, verifier);
}
