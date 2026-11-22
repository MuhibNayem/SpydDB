# Identity federation

SonicDB accepts five kinds of externally issued identity, all funnelled through
one chokepoint so every transport inherits them:

| Provider | Credential | Transports |
|---|---|---|
| static token | `Authorization: Bearer <token>` | SonicWire, HTTP, gRPC, pgwire password |
| minted session | `Authorization: Bearer <session-jwt>` | SonicWire, HTTP, gRPC |
| federated JWT | `Authorization: Bearer <idp-jwt>` | SonicWire, HTTP, gRPC, pgwire password |
| LDAP / Active Directory | username + directory password | SonicWire `AuthenticatePassword`, pgwire password |
| Kerberos 5 | AP-REQ (optionally GSS-wrapped) | SonicWire `AuthenticateKerberos`, pgwire GSSAPI |

OIDC and SAML are browser flows: they authenticate the user at the IdP and mint
a **minted session token**, which the client then presents as an ordinary
bearer token. Nothing about a session is stored server-side.

Configuration lives in one optional `identity` section of the server JSON file.
An absent section means only the static `tokens` and SCRAM tables authenticate
clients — exactly the behaviour of a deployment that has never configured a
provider.

---

## Configuration reference

```jsonc
{
  "identity": {
    "realm": "sonicdb",

    "jwt": {
      "issuer": "https://idp.example.com",
      "audience": "sonicdb",
      "algorithms": ["RS256", "ES256", "HS256"],
      "hmac_secret_file": "/etc/sonicdb/jwt-hmac",
      "jwks_file": "/etc/sonicdb/jwks.json",
      "jwks_url": "https://idp.example.com/jwks.json",
      "jwks_ca_file": "/etc/sonicdb/idp-ca.pem",
      "jwks_refresh_secs": 300,
      "clock_skew_secs": 60,
      "claim_user": "sub",
      "claim_roles": "roles",
      "claim_tenant": "tenant",
      "claim_groups_to_roles": { "sonar-users": ["reader"] },
      "default_roles": [],
      "max_token_bytes": 8192
    },

    "minted": {
      "audience": "sonicdb",
      "key_file": "/etc/sonicdb/session-key",
      "lifetime_secs": 900
    },

    "oidc": [{
      "name": "corp",
      "issuer": "https://idp.example.com",
      "client_id": "sonicdb",
      "client_secret_file": "/etc/sonicdb/oidc-secret",
      "redirect_url": "https://db.example.com/v1/auth/corp/callback",
      "scopes": ["openid", "profile", "email"],
      "authorization_endpoint": "https://idp.example.com/authorize",
      "token_endpoint": "https://idp.example.com/token",
      "jwks_uri": "https://idp.example.com/jwks.json",
      "ca_file": "/etc/sonicdb/idp-ca.pem",
      "claim_user": "email",
      "claim_roles": "groups",
      "claim_tenant": "tenant",
      "claim_groups_to_roles": { "sonar-admins": ["admin"] },
      "default_roles": [],
      "state_ttl_secs": 300,
      "pkce": true
    }],

    "saml": [{
      "name": "corp-saml",
      "idp_metadata_file": "/etc/sonicdb/idp-metadata.xml",
      "sp_entity_id": "https://db.example.com/saml",
      "acs_url": "https://db.example.com/v1/auth/corp-saml/callback",
      "audience": "https://db.example.com/saml",
      "attribute_user": "uid",
      "attribute_groups": "groups",
      "group_to_roles": { "sonar-users": ["reader"] },
      "default_roles": [],
      "allowed_clock_skew_secs": 120,
      "request_ttl_secs": 300,
      "max_response_bytes": 1048576
    }],

    "ldap": [{
      "name": "corp-ad",
      "url": "ldaps://dc1.example.com:636",
      "start_tls": false,
      "ca_file": "/etc/sonicdb/directory-ca.pem",
      "bind_dn_template": "{user}@example.com",
      "service_bind_dn": "CN=sonicdb,OU=Service,DC=example,DC=com",
      "service_bind_password_file": "/etc/sonicdb/directory-bind",
      "base_dn": "dc=example,dc=com",
      "user_filter": "(&(objectClass=user)(sAMAccountName={user}))",
      "attributes": {
        "user": "sAMAccountName",
        "roles": "memberOf",
        "tenant": "extensionAttribute1"
      },
      "group_to_roles": {
        "CN=Sonic Admins,OU=Groups,DC=example,DC=com": ["admin"]
      },
      "default_roles": [],
      "search_timeout_secs": 5,
      "connect_timeout_secs": 5,
      "max_message_bytes": 1048576,
      "referrals": false,
      "tls_min_version": "1.2"
    }],

    "kerberos": [{
      "name": "corp-krb",
      "realm": "EXAMPLE.COM",
      "service_principal": "sonicdb/db.example.com@EXAMPLE.COM",
      "keytab_file": "/etc/sonicdb/sonicdb.keytab",
      "enctypes": ["aes256-cts-hmac-sha1-96", "aes128-cts-hmac-sha1-96"],
      "clock_skew_secs": 300,
      "replay_cache_entries": 4096,
      "default_roles": []
    }]
  }
}
```

### Validation

`ServerFileConfig::validate` refuses a configuration that cannot work or that
would silently weaken a control. It rejects, naming the field and never a value:

- a duplicate provider `name` within a family;
- an empty `jwt.issuer`, `jwt.audience`, `oidc.client_id`, `oidc.issuer`, or
  `saml.sp_entity_id`;
- `algorithms` containing `none` (which is not even a variant of the algorithm
  type, so it can only ever be rejected);
- `HS*` together with a JWK set — a symmetric key may only come from
  `hmac_secret_file`, never from a published key set;
- a `jwks_url` that is not `https`, unless it is a loopback literal;
- an OIDC `redirect_url` or SAML `acs_url` that is not absolute, or that is
  plaintext off-loopback;
- a referenced key, secret, CA, metadata, or keytab file that does not exist;
- an LDAP URL scheme other than `ldap`/`ldaps`, an LDAP bind template or filter
  without `{user}`, or plaintext LDAP off-loopback;
- Kerberos without a keytab or a service principal, a service principal whose
  realm disagrees with `realm`, or `rc4-hmac` (refused explicitly);
- OIDC or SAML without the `minted` section, because neither can issue a session
  without it;
- in `Environment::Production`, any provider whose public endpoint is not TLS.

A provider that is configured but cannot be initialised is a start failure, not
a warning: the server must never run in a state where a configured identity
source silently does nothing.

---

## JWT

Implemented with `jsonwebtoken` 9.3.1 (MIT), pure Rust.

**Checked, in this order:**

1. The token is non-empty, no longer than `max_token_bytes`, and has three
   dot-separated segments.
2. The header is strict JSON with a known `alg`.
3. `alg` is in the configured allow-list. The key is then chosen *by that
   algorithm's family*: a JWK produces an RSA, EC, or Ed key and can only verify
   its own family, so an `HS256` token presented to a server holding an RSA
   public key fails rather than being HMAC-verified with the public key as a
   secret. A JWK set containing an `oct` (symmetric) key is refused at load.
4. The signature is verified before any claim is read.
5. `exp` is required and must be in the future; `nbf` must be reached; `iat`
   must not be in the future beyond the skew. The tolerance is
   `clock_skew_secs`, capped at 600 by validation.
6. `iss` and `aud` must match exactly (array or string form; an array must be a
   subset of the configured values).

**Claim mapping:** `claim_user` names the principal; `claim_roles` names the
group claim; `claim_tenant` names an optional tenant. Roles are
`default_roles` ∪ the explicit `claim_groups_to_roles` image of the groups. A
group that is not in the map grants nothing, so a token can only ever receive
roles the operator wrote down. The engine then additionally refuses a session
that names a role absent from the catalog, so a stale map fails closed.

**Key sources:** `jwks_file` (offline, preferred), `jwks_url` (fetched, cached
for `jwks_refresh_secs`, bounded to 256 KiB and 64 keys, redirects refused,
`https` required off-loopback), or `hmac_secret_file` (at least 32 bytes).

### Limitation

There is no revocation list. A JWT is accepted until it expires, which is why
the recommended lifetime is short and why `jwks_refresh_secs` exists: a
revoked key stops verifying once the cache refreshes.

---

## Minted session tokens

A minted token is a real signed credential, not a shared secret:

```
base64url({"alg":"HS256","kid":"<8 hex>","typ":"sonicdb-session+json"})
  . base64url({iss:"sonicdb", aud:<audience>, sub:<user>, roles:[...],
               tenant, attributes, iat, exp, jti, provider})
  . base64url(HMAC-SHA256(...))
```

- The key is 32 random bytes from the OS, or at least 32 bytes from `key_file`.
  Without a file the key does not survive a restart, which invalidates every
  outstanding session — a deliberate, documented trade.
- `kid` is the first four bytes of the key's SHA-256 digest. A token whose `kid`
  is not the current one is refused rather than tried against a key history.
- Verification uses the signer's **own** key and audience, never the federated
  JWT verifier, so an IdP key can never validate a SonicDB session.
- `exp` is required and checked with zero leeway; `aud` and `iss` are checked.
  The signature comparison is constant time.
- `lifetime_secs` is capped at 24 hours by validation; 15 minutes is the
  default.

---

## OIDC (authorization code + PKCE)

1. `GET /v1/auth/{name}/login` mints a `state`, a `nonce`, and a 48-byte PKCE
   verifier, stores all three under the state for `state_ttl_secs`, and
   redirects to the authorization endpoint with
   `response_type=code`, `state`, `nonce`, `code_challenge`, and
   `code_challenge_method=S256`.
2. `GET /v1/auth/{name}/callback?code=&state=` consumes the state (single use,
   TTL-checked), exchanges the code at the token endpoint over TLS with the
   verifier and the client secret, and verifies the returned `id_token` as a
   JWT against the provider's JWKS with the `nonce`, `iss`, `aud`, `exp`, and
   signature all checked.
3. It returns `{"token": "...", "user": "...", "expires_in": N}`.

**Security properties**

- The `state` is a single locked remove, so two concurrent callbacks cannot both
  redeem it; a replayed state is refused.
- The `nonce` binds the `id_token` to this login, defeating a token replayed
  from another session.
- PKCE `S256` binds the code to the verifier that never left the server.
- The token exchange, discovery, and JWKS fetches use a purpose-written client:
  TLS required off-loopback, certificate verification against `webpki-roots`
  plus an optional pinned `ca_file`, no redirects, bounded headers and body, and
  a bounded timeout. Discovery must name the configured issuer.
- All failures return the same generic `401` body and charge the shared
  per-peer auth-failure limiter, so the route is not an oracle for which step
  failed. The IdP's `error` parameter is never echoed, because it can contain
  the code.

### Limitation

There is no refresh-token handling and no RP-initiated logout. A session simply
expires. Client secrets are sent in the request body (`client_secret_post`),
which is the interoperable choice for a confidential client.

---

## SAML 2.0 (SP)

1. `GET /v1/auth/{name}/login` returns an auto-posted HTML form carrying a
   `AuthnRequest` with a fresh single-use `ID`.
2. `POST {acs_url}` validates the `SAMLResponse` and returns a minted session.

**Validation order — every step is a hard denial:**

1. Bounded size, valid base64, UTF-8 XML, **no DTD and no entity declaration**
   (a document with either is refused before parsing).
2. `Status` is `Success`; `Destination` equals the configured ACS URL;
   `InResponseTo` names a live request id.
3. **Exactly one** `Assertion` element. Zero or two is a denial — this is what
   makes "pick the assertion that happens to verify" impossible.
4. The signature verifies, and the element it covers is the element consumed.
5. `AudienceRestriction` contains this SP; `NotBefore`/`NotOnOrAfter` are within
   `allowed_clock_skew_secs`.
6. Subject confirmation is `bearer`, its `Recipient` is this ACS URL, and its
   `InResponseTo` matches.
7. The assertion id has not been seen before.

**Signature verification** (`src/identity/saml.rs`, `src/identity/c14n.rs`)

- Exclusive XML Canonicalization 1.0, without comments, is implemented in full
  for the accepted subset: no DTD, no comments in digested content, UTF-8, no
  entity references beyond the five predefined and numeric character
  references.
- Exclusive c14n distinguishes two questions. *Resolution* takes a prefix from
  the received document, including ancestors. *Rendering* writes a declaration
  unless an **output ancestor** already wrote that binding — and because a
  signature reference selects one subtree, the selected element has no output
  ancestor and renders every namespace it visibly uses. This is what
  `xmllint --exc-c14n` produces for the same element, and a test compares the
  two implementations directly.
- Transforms: `enveloped-signature` (required for a same-document reference)
  followed by exclusive c14n. Nothing else is accepted: an XSLT or XPath
  transform would make the digest depend on executable logic.
- Digest: SHA-256 only, compared in constant time.
- Signature: RSA-SHA256 or ECDSA-SHA256 against a certificate from the IdP
  metadata. An RSA key under 2048 bits is refused.

**Signature wrapping is structurally impossible.** The verifier never searches
for "an assertion with a valid signature". It finds the `Signature`, resolves
its single `Reference` URI to an element **by id in the tree it parsed**,
canonicalizes *that* element with the signature removed, and checks the digest.
It then independently requires that the response contains exactly one
`Assertion` and that the consumed assertion is the referenced one. Moving,
duplicating, or adding an assertion changes either the digest or the count.

**Replay protection:** request ids are single-use with a TTL, and assertion ids
are in a bounded cache. Both are redeemed only *after* the signature verifies,
so an unauthenticated request cannot burn a live request id and make the real
response fail.

### Limitation

Only the HTTP-POST binding and the Web Browser SSO profile are implemented.
Single logout, attribute queries, artifact binding, and encrypted assertions
are out of scope. A `Response` must be signed, or its single assertion must be
signed; an unsigned response carrying a signed assertion is accepted, which is
the common IdP shape.

---

## LDAP / Active Directory

Implemented with `ldap3` 0.12 with the `tls-rustls` feature, so there is no
native TLS or LDAP library.

**Two bind shapes, both ending in a bind as the user:**

1. **Direct bind.** `bind_dn_template` names the DN (`{user}` is replaced with
   the RFC 4514-escaped username), e.g. `{user}@example.com` for Active
   Directory UPN login.
2. **Search then bind.** `service_bind_dn` + `service_bind_password_file`
   authenticate a search; `user_filter` locates the entry; the password is then
   tried against the DN the search returned. A search that returns zero or more
   than one entry is the same generic denial.

**Filter injection is impossible.** The username is escaped for RFC 4515 — `*`,
`(`, `)`, `\`, NUL, and every control character become `\XX` — before it is
placed in the filter. There is no unescaped interpolation anywhere, and there
is a test that reviews the produced filter's structure, not just its substring.

**Other properties**

- TLS is required: `ldaps://`, or `ldap://` with StartTLS and a `ca_file`.
  Plaintext LDAP is only accepted against a loopback directory.
- The password is held in a buffer that is zeroized on drop and explicitly
  zeroized once the bind completes. It is never stored, logged, or converted to
  an owned `String` that outlives the bind.
- The session's `token` field is empty: a directory password is never retained
  as if it were a reusable token.
- Groups (`memberOf` or the configured attribute) map to roles through the
  explicit `group_to_roles` map plus `default_roles`. A group that is not in the
  map grants nothing.
- The attribute values a directory returns are bounded by `max_message_bytes`;
  a directory that returns more is treated as having returned nothing, which
  narrows access rather than widening it.
- Referrals are never followed (`referrals` exists but the client does not chase
  them): a referral is an attacker-controlled URL and following it server-side
  is SSRF.
- Connect and search each have their own timeout (`connect_timeout_secs`,
  `search_timeout_secs`).
- A wrong password and an unknown user produce the same denial.

### Limitation

Only simple bind is implemented; there is no SASL/GSSAPI bind, no paged search,
and no client-certificate bind. `referrals` is accepted in configuration for
forward compatibility but has no effect today.

---

## Kerberos 5

A pure-Rust acceptor for `aes256-cts-hmac-sha1-96` (etype 18) and
`aes128-cts-hmac-sha1-96` (etype 17).

**What it does**

1. Unwraps GSS-API framing (`[APPLICATION 0] { OID, TOK_ID 01 00, AP-REQ }`)
   and SPNEGO nesting, and also accepts a bare AP-REQ.
2. Decrypts the ticket's `EncTicketPart` with the service key from the keytab
   (key usage 2).
3. Decrypts the `Authenticator` with the ticket's session key (usage 7).
4. Checks the ticket's realm, service principal, and validity window;
   the authenticator's client principal and timestamp; and the service
   principal's realm against the configured `realm`.
5. Records `(client principal, ctime, cusec, checksum)` in a bounded replay
   cache and refuses a repeat.

**Cryptography** (`src/identity/kerberos_crypto.rs`)

- Key derivation is RFC 3961 §5.1: `DK(base, usage || 0xAA)` for encryption,
  `|| 0x55` for integrity, `|| 0x99` for checksums; `DK` is n-fold then AES-ECB.
- CBC with ciphertext stealing is RFC 3962 CS3, via the RustCrypto `cts` crate.
- HMAC-SHA1 truncated to 96 bits, compared in constant time.
- The unit tests check the implementation against RFC 3962's own
  ciphertext-stealing vectors and RFC 3961's n-fold vectors, and the
  integration fixture implements the same profile **independently** and is
  checked against the same vectors, so a shared bug cannot hide.

**Keytab:** the MIT format (`0x0502`), read in either byte order (decided by the
version word, because MIT writes native-endian data), with the entry size
cross-checked against the bytes consumed. Entries whose enctype the acceptor
cannot use are skipped rather than treated as fatal, so a normal multi-enctype
keytab works.

### Limitations — precise

- **RC4-HMAC (etype 23) is refused, explicitly.** A half-implemented RC4 or a
  subtly wrong checksum profile would be a security bug; the server says
  `rc4-hmac is not supported by this acceptor` instead. Validation also refuses
  `rc4-hmac` and `arcfour-hmac` in `enctypes`.
- **AES-SHA2 (`aes256-cts-hmac-sha384-96`, etype 20) is not implemented.** Only
  the SHA-1 profiles are. Validation names the allowed enctypes.
- **No mutual authentication (AP-REP).** The acceptor proves the client holds a
  service ticket; it does not establish or confirm a session key. The transport
  is already authenticated by the time Kerberos runs, and the ticket is the
  second factor, not a session-key agreement.
- **No address checking.** `caddr` in the ticket is not enforced; NAT makes it
  unreliable and it is not a security boundary here.
- **Clients must negotiate GSSAPI.** pgwire advertises `AuthenticationGSS`
  (code 7) only when a Kerberos provider is configured, and reads the AP-REQ
  from the following `PasswordMessage`. GSSAPI *encryption* (`GSSENCRequest`) is
  refused — confidentiality is the TLS listener's job.

---

## Transports

| Transport | Static token | Minted session | JWT | LDAP | Kerberos |
|---|---|---|---|---|---|
| SonicWire `Authenticate{token}` | yes | yes | yes | — | — |
| SonicWire `AuthenticatePassword{user,password}` | yes (token as password) | — | yes (token as password) | yes | — |
| SonicWire `AuthenticateKerberos{ap_req}` | — | — | — | — | yes |
| HTTP `Authorization: Bearer` | yes | yes | yes | — | — |
| gRPC `authorization` metadata | yes | yes | yes | — | — |
| pgwire password | yes | — | yes | yes | — |
| pgwire GSSAPI | — | — | — | — | yes |
| SCRAM-SHA-256 | unchanged | — | — | — | — |

`Authenticate`, `AuthenticatePassword`, and `AuthenticateKerberos` are additive
wire variants; the original `Authenticate{token}` and the SCRAM exchange are
byte-for-byte unchanged, so an existing client keeps working.

A pgwire user with no local credential and a configured LDAP provider gets the
password exchange routed to the directory. A pgwire user *with* a local
credential keeps the token exchange; the directory is never tried for them, so a
wrong local token cannot become a second directory guess.

---

## Threat-model delta

**What a compromised IdP can do**

- Authenticate any principal it can name, with any roles this deployment's
  explicit maps grant. It cannot grant a role the operator did not map, and it
  cannot grant a role the engine catalog does not contain.
- Set any tenant the tenant claim names. A deployment that must not let an IdP
  choose a tenant should leave `claim_tenant` unset.
- Cause a denial of service for its own provider by signing slowly or not at
  all. It cannot affect the static token table, SCRAM, or another provider.

**What it cannot do**

- Forge a static token, a SCRAM proof, or a SonicDB minted session (different
  key, different audience).
- Reach another provider's identities, or bypass a configured role map.
- Change the `aud`, `iss`, or lifetime checks: those are configuration.
- Replay an OIDC code (PKCE + single-use state) or a SAML assertion (single-use
  id) against this server.

**Residual risks**

- No JWT revocation list; a stolen token is valid until `exp`.
- A minted key in `key_file` that an attacker can read lets them mint sessions
  until the key is rotated. Without `key_file` the key is process memory only.
- SAML metadata is read at start and not re-fetched, so a certificate rotation
  requires a restart or a config reload.
- Kerberos replay protection is per-process and bounded; a restart forgets the
  cache, and an attacker who can replay inside the restart window is not
  detected. The clock skew bounds that window.

---

## Failure modes

| Symptom | Cause |
|---|---|
| server refuses to start: `the identity configuration is invalid: …` | validation, above; the message names the field |
| every bearer token returns 401 | `jwks_url` unreachable and no `jwks_file`, or `aud`/`iss` mismatch |
| JWTs verify at the IdP but not here | `algorithms` missing the IdP's `alg`, or `claim_user` naming a claim the token lacks |
| OIDC login redirects but the callback 401s | `redirect_url` differs from the one registered, or the IdP returned no `nonce` |
| SAML callback 401s | metadata certificate is stale, `acs_url` differs from the IdP's `Destination`, or the SP entity id is not the audience |
| LDAP always denies | `bind_dn_template` and `user_filter` disagree, or the directory returns more than one entry for the filter |
| pgwire Kerberos never offered | no provider configured, so `GSSENCRequest` is answered `N` |

Every authentication failure charges the shared `auth_failure_limit` /
`auth_failure_window` limiter. The SSO routes charge it on login start and clear
it on a successful callback; the callback itself always returns the same
`401 authentication_failed` body, so it cannot be used to learn which step
failed or whether a user exists.

---

## How to test each provider

```bash
# Everything, including the fixtures' own RFC vector checks.
cargo test -p sonic-server --test identity

# One provider.
cargo test -p sonic-server --test identity jwt
cargo test -p sonic-server --test identity saml
cargo test -p sonic-server --test identity ldap
cargo test -p sonic-server --test identity kerberos
cargo test -p sonic-server --test identity oidc
cargo test -p sonic-server --test identity minted
```

The tests are not mocks of the decision:

| Control | Test |
|---|---|
| a valid JWT authenticates and maps roles | `a_valid_jwt_authenticates_over_http_and_maps_roles_through_the_group_map` |
| expired / wrong aud / wrong iss / bad signature / future `iat` | `expired_wrong_audience_wrong_issuer_and_bad_signature_jwts_are_refused` |
| `alg=none` and HS-against-RS confusion | `an_algorithm_outside_the_allow_list_and_alg_none_are_refused` |
| bounded token size | `an_oversized_token_is_refused` |
| HS256 with a configured secret | `an_hs256_token_authenticates_when_a_secret_is_configured` |
| static tokens keep working | `a_static_token_keeps_working_alongside_a_jwt_provider` |
| minted token round trip over gRPC | `a_minted_token_authenticates_over_grpc_with_the_same_chokepoint` |
| a foreign deployment's minted token | `a_minted_token_from_another_deployment_is_refused` |
| OIDC full flow | `oidc_callback_mints_a_token_that_authenticates` |
| replayed / unknown state | `oidc_state_that_is_replayed_or_unknown_is_refused` |
| wrong `nonce` | `oidc_wrong_nonce_is_refused` |
| SAML good assertion, group map | `a_valid_saml_response_authenticates_and_maps_groups` |
| unsigned, wrong audience, wrong recipient, expired, replayed, wrapped | `a_saml_response_that_is_unsigned_replayed_or_has_a_wrong_audience_is_refused` |
| c14n agreement with an independent implementation | `the_fixture_and_the_verifier_canonicalize_a_document_identically` |
| LDAP bind, `memberOf` → roles, wrong password, unknown user | `ldap_binds_the_user_and_maps_member_of_to_roles` |
| LDAP filter escaping | `ldap_escapes_the_username_before_it_reaches_the_filter` |
| plaintext LDAP refused | `ldap_refuses_a_plaintext_directory_and_a_missing_bind` |
| Kerberos valid AP-REQ and replay | `a_valid_ap_req_authenticates_and_a_replay_is_refused` |
| wrong key, expired ticket, wrong service, clock skew | `a_kerberos_wrong_key_expired_ticket_wrong_service_and_bad_enctype_are_refused` |
| RFC 3962 / RFC 3961 vectors | `the_fixture_cipher_matches_rfc3962`, `the_fixture_fold_matches_rfc3961` |
| config round trip and validation | `the_identity_section_round_trips_through_json`, `duplicate_provider_names_are_refused`, `an_insecure_jwks_url_is_refused_except_on_loopback`, `a_production_identity_provider_without_tls_is_refused` |

To test against a real IdP, point a provider at it and use
`cargo test -p sonic-server --test identity` as the shape of the exchange; the
fixtures document exactly which fields an IdP must produce.
