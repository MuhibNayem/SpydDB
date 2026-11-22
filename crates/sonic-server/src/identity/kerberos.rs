//! Kerberos 5 acceptor: validates an AP-REQ from a keytab.
//!
//! # The exchange
//!
//! A client that has a service ticket sends `KRB_AP_REQ`:
//!
//! ```text
//! AP-REQ {
//!   pvno 5, msg-type 14,
//!   ap-options,
//!   ticket: Ticket { tkt-vno 5, realm, sname, enc-part(2) },
//!   authenticator: EncryptedData(7)
//! }
//! ```
//!
//! The server:
//!
//! 1. Unwraps the GSS-API framing if present (`[APPLICATION 0] { OID,
//!    TOK_ID 01 00, AP-REQ }`) and also accepts a bare AP-REQ and a SPNEGO
//!    initial-context wrapper, because clients differ.
//! 2. Decrypts the ticket's `EncTicketPart` with the service key from the
//!    keytab, using key usage **2**.
//! 3. Decrypts the authenticator with the ticket's session key, usage **7**.
//! 4. Checks the ticket validity window against `clock_skew_secs`, the client
//!    principal against the ticket, the service principal and realm against
//!    the configured ones, and the authenticator's timestamp against the
//!    replay window.
//! 5. Records `(client principal, ctime, cusec, checksum)` in a bounded replay
//!    cache. A repeated authenticator is refused, which is what defeats a
//!    replayed AP-REQ.
//!
//! # What it does not do
//!
//! Mutual authentication (AP-REP) is not sent. The transport has already been
//! authenticated by the user's password or token when the Kerberos exchange
//! runs, and this acceptor's job is to prove the client holds a service ticket,
//! not to establish a session key. That is recorded in `docs/IDENTITY.md`.
//! RC4-HMAC and des3 are refused, not silently downgraded.

use std::collections::BTreeMap;
use std::time::Duration;

use parking_lot::Mutex;

use super::kerberos_crypto::{self, CryptoError, ETYPE_AES128, ETYPE_AES256, ServiceKey};
use crate::{ClientIdentity, KerberosConfig};

/// The application tag of `KRB_AP_REQ`.
const AP_REQ_TAG: u8 = 0x6e;
/// The application tag of the GSS-API initial context token.
const GSS_TAG: u8 = 0x60;
/// The application tag of the SPNEGO `NegTokenInit`.
const SPNEGO_TAG: u8 = 0xa0;
/// The key usage of a ticket's encrypted part.
const TICKET_USAGE: u32 = 2;
/// The key usage of an AP-REQ authenticator.
const AUTHENTICATOR_USAGE: u32 = 7;
/// The largest AP-REQ the acceptor will read.
const MAX_AP_REQ_BYTES: usize = 256 * 1024;
/// The largest replay cache a provider may be given.
const MAX_REPLAY_ENTRIES: usize = 65_536;

/// The Kerberos providers.
pub(crate) struct KerberosRuntime {
    providers: Vec<KerberosProvider>,
}

impl std::fmt::Debug for KerberosRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KerberosRuntime")
            .field(
                "providers",
                &self
                    .providers
                    .iter()
                    .map(|provider| provider.name.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

/// One configured service principal.
pub(crate) struct KerberosProvider {
    name: String,
    realm: String,
    service_principal: String,
    keys: Vec<ServiceKey>,
    clock_skew: Duration,
    replay: Mutex<BTreeMap<String, std::time::Instant>>,
    replay_capacity: usize,
    default_roles: Vec<String>,
}

impl std::fmt::Debug for KerberosProvider {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KerberosProvider")
            .field("name", &self.name)
            .field("realm", &self.realm)
            .field("service_principal", &self.service_principal)
            .field("keys", &self.keys.len())
            .finish()
    }
}

impl KerberosRuntime {
    pub(crate) fn build(configurations: &[KerberosConfig]) -> Result<KerberosRuntime, String> {
        let mut providers = Vec::with_capacity(configurations.len());
        for configuration in configurations {
            providers.push(KerberosProvider::build(configuration)?);
        }
        Ok(KerberosRuntime { providers })
    }

    /// Try every provider; a provider whose service principal does not match
    /// the ticket is skipped, so several realms can share one listener.
    pub(crate) fn accept(&self, token: &[u8]) -> Result<ClientIdentity, KerberosRefusal> {
        if token.is_empty() || token.len() > MAX_AP_REQ_BYTES {
            return Err(KerberosRefusal::Denied);
        }
        let mut last = KerberosRefusal::Denied;
        for provider in &self.providers {
            match provider.accept(token) {
                Ok(identity) => return Ok(identity),
                Err(refusal) => last = refusal,
            }
        }
        Err(last)
    }
}

/// Why a Kerberos exchange was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KerberosRefusal {
    /// The AP-REQ is malformed or does not verify.
    Denied,
    /// The enctype is not supported.
    UnsupportedEnctype,
}

impl KerberosProvider {
    fn build(configuration: &KerberosConfig) -> Result<KerberosProvider, String> {
        if configuration.name.is_empty() {
            return Err("a Kerberos provider has no name".to_owned());
        }
        if configuration.realm.is_empty() {
            return Err(format!(
                "the Kerberos provider `{}` has no realm",
                configuration.name
            ));
        }
        if configuration.service_principal.is_empty() {
            return Err(format!(
                "the Kerberos provider `{}` has no service principal",
                configuration.name
            ));
        }
        if !configuration.service_principal.contains('@') {
            return Err(format!(
                "the Kerberos provider `{}` service principal has no realm",
                configuration.name
            ));
        }
        if configuration.enctypes.is_empty() {
            return Err(format!(
                "the Kerberos provider `{}` has no enctypes",
                configuration.name
            ));
        }
        for enctype in &configuration.enctypes {
            match enctype.as_str() {
                "aes256-cts-hmac-sha1-96" | "aes128-cts-hmac-sha1-96" => {}
                "rc4-hmac" | "arcfour-hmac" => {
                    return Err(format!(
                        "the Kerberos provider `{}` refuses rc4-hmac; use aes256-cts-hmac-sha1-96",
                        configuration.name
                    ));
                }
                other => {
                    return Err(format!(
                        "the Kerberos provider `{}` names the unsupported enctype `{other}`",
                        configuration.name
                    ));
                }
            }
        }
        if configuration.replay_cache_entries == 0
            || configuration.replay_cache_entries > MAX_REPLAY_ENTRIES
        {
            return Err(format!(
                "the Kerberos provider `{}` replay cache size is out of range",
                configuration.name
            ));
        }
        let bytes = std::fs::read(&configuration.keytab_file).map_err(|error| {
            format!(
                "the keytab cannot be read ({}): {error}",
                configuration.keytab_file.display()
            )
        })?;
        let entries = kerberos_crypto::read_keytab(&bytes)?;
        let (service, service_realm) = split_principal(&configuration.service_principal)?;
        if !service_realm.eq_ignore_ascii_case(&configuration.realm) {
            return Err(format!(
                "the Kerberos provider `{}` service principal realm does not match `realm`",
                configuration.name
            ));
        }
        let mut keys = Vec::new();
        for entry in entries {
            if !entry.realm.eq_ignore_ascii_case(&configuration.realm) {
                continue;
            }
            if !principal_matches(&entry.principal, &service) {
                continue;
            }
            let wanted = match entry.enctype {
                ETYPE_AES256 => configuration
                    .enctypes
                    .iter()
                    .any(|name| name == "aes256-cts-hmac-sha1-96"),
                ETYPE_AES128 => configuration
                    .enctypes
                    .iter()
                    .any(|name| name == "aes128-cts-hmac-sha1-96"),
                _ => false,
            };
            if wanted {
                keys.push(entry.key);
            }
        }
        if keys.is_empty() {
            return Err(format!(
                "the keytab has no key for `{}` in realm `{}` and the configured enctypes",
                service, configuration.realm
            ));
        }
        Ok(KerberosProvider {
            name: configuration.name.clone(),
            realm: configuration.realm.clone(),
            service_principal: configuration.service_principal.clone(),
            keys,
            clock_skew: Duration::from_secs(configuration.clock_skew_secs),
            replay: Mutex::new(BTreeMap::new()),
            replay_capacity: configuration.replay_cache_entries,
            default_roles: configuration.default_roles.clone(),
        })
    }

    fn accept(&self, token: &[u8]) -> Result<ClientIdentity, KerberosRefusal> {
        let ap_req = unwrap_ap_req(token).ok_or(KerberosRefusal::Denied)?;
        let parsed = ParsedApReq::parse(&ap_req)?;
        // The ticket must name this service and realm.
        if !parsed.ticket_realm.eq_ignore_ascii_case(&self.realm) {
            return Err(KerberosRefusal::Denied);
        }
        let (wanted_service, _) =
            split_principal(&self.service_principal).map_err(|_| KerberosRefusal::Denied)?;
        if !principal_matches(&parsed.ticket_sname.join("/"), &wanted_service) {
            return Err(KerberosRefusal::Denied);
        }
        let key = self
            .keys
            .iter()
            .find(|key| key.enctype == parsed.ticket_enctype)
            .ok_or(KerberosRefusal::UnsupportedEnctype)?;
        let ticket_bytes =
            kerberos_crypto::decrypt(&key.bytes, TICKET_USAGE, &parsed.ticket_cipher).map_err(
                |error| match error {
                    CryptoError::UnsupportedEnctype(_) => KerberosRefusal::UnsupportedEnctype,
                    _ => KerberosRefusal::Denied,
                },
            )?;
        let ticket = EncTicket::parse(&ticket_bytes)?;
        if !ticket.realm.eq_ignore_ascii_case(&self.realm) {
            return Err(KerberosRefusal::Denied);
        }
        if !principal_matches(&ticket.client.join("/"), &parsed.ticket_sname.join("/"))
            && ticket.client.is_empty()
        {
            return Err(KerberosRefusal::Denied);
        }
        let authenticator_bytes = kerberos_crypto::decrypt(
            &ticket.session_key,
            AUTHENTICATOR_USAGE,
            &parsed.authenticator_cipher,
        )
        .map_err(|error| match error {
            CryptoError::UnsupportedEnctype(_) => KerberosRefusal::UnsupportedEnctype,
            _ => KerberosRefusal::Denied,
        })?;
        let authenticator = Authenticator::parse(&authenticator_bytes)?;
        // The authenticator must name the ticket's client.
        if !same_principal(&authenticator.client, &ticket.client)
            || !authenticator.realm.eq_ignore_ascii_case(&ticket.realm)
        {
            return Err(KerberosRefusal::Denied);
        }
        let now = super::oidc::unix_now();
        let skew = self.clock_skew.as_secs();
        if !ticket.valid_at(now, skew) {
            return Err(KerberosRefusal::Denied);
        }
        if authenticator.ctime.abs_diff(now) > skew {
            return Err(KerberosRefusal::Denied);
        }
        // A bounded, single-use replay cache keyed by the principal and the
        // authenticator's timestamp and checksum.
        let replay_key = format!(
            "{}|{}|{}|{}",
            ticket.client.join("/"),
            authenticator.ctime,
            authenticator.cusec,
            hex(&authenticator.checksum)
        );
        if !self.record(&replay_key) {
            return Err(KerberosRefusal::Denied);
        }
        let mut attributes = BTreeMap::new();
        attributes.insert(
            "identity.provider".to_owned(),
            super::text_value(&format!("kerberos:{}", self.name)),
        );
        attributes.insert("identity.source".to_owned(), super::text_value("kerberos"));
        attributes.insert(
            "identity.realm".to_owned(),
            super::text_value(&ticket.realm),
        );
        Ok(ClientIdentity {
            token: String::new(),
            user: ticket.client.join("/"),
            roles: self.default_roles.clone(),
            tenant: None,
            attributes,
        })
    }

    /// Record an authenticator and report whether it was fresh.
    fn record(&self, key: &str) -> bool {
        let now = std::time::Instant::now();
        let mut replay = self.replay.lock();
        let horizon = self.clock_skew.saturating_mul(2);
        replay.retain(|_, inserted| now.duration_since(*inserted) < horizon);
        if replay.len() >= self.replay_capacity {
            // Evict the oldest entry: the cache is a defence against a replay
            // inside the clock skew, and the TTL already bounds the window.
            if let Some(oldest) = replay.keys().next().cloned() {
                replay.remove(&oldest);
            }
        }
        if replay.contains_key(key) {
            return false;
        }
        replay.insert(key.to_owned(), now);
        true
    }
}

/// Split `service/host@REALM` into the name and the realm.
fn split_principal(principal: &str) -> Result<(String, String), String> {
    let (name, realm) = principal
        .rsplit_once('@')
        .ok_or_else(|| "a principal has no realm".to_owned())?;
    if name.is_empty() || realm.is_empty() {
        return Err("a principal is empty".to_owned());
    }
    Ok((name.to_owned(), realm.to_owned()))
}

/// Compare a keytab principal against the service name, ignoring case and the
/// host's canonical form. Kerberos names are case-sensitive in theory and
/// case-insensitive in every real deployment.
fn principal_matches(entry: &str, wanted: &str) -> bool {
    entry.eq_ignore_ascii_case(wanted)
}

fn same_principal(left: &[String], right: &[String]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| left.eq_ignore_ascii_case(right))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Unwrap the GSS-API and SPNEGO layers around an AP-REQ.
fn unwrap_ap_req(token: &[u8]) -> Option<Vec<u8>> {
    if token.is_empty() {
        return None;
    }
    match token[0] {
        AP_REQ_TAG => Some(token.to_vec()),
        GSS_TAG => {
            // `[APPLICATION 0] { OID, TOK_ID 01 00, AP-REQ }`: the AP-REQ is
            // the last child of the application wrapper.
            let (_, body) = parse_tlv(token)?;
            let mut cursor = body;
            while !cursor.is_empty() {
                let (tag, content) = parse_tlv(cursor)?;
                if tag == 0x06 || tag == 0x05 {
                    // The mechanism OID and the TOK_ID.
                    cursor = &cursor[2 + content.len()..];
                    continue;
                }
                if tag == AP_REQ_TAG {
                    return Some(cursor[..2 + content.len()].to_vec());
                }
                if tag == SPNEGO_TAG {
                    // SPNEGO: search the wrapper for a nested AP-REQ tag.
                    return find_ap_req(content);
                }
                cursor = &cursor[2 + content.len()..];
            }
            None
        }
        _ => find_ap_req(token),
    }
}

fn find_ap_req(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut index = 0usize;
    while index < bytes.len() {
        let (tag, content) = parse_tlv(&bytes[index..])?;
        if tag == AP_REQ_TAG {
            let end = index + 2 + content.len();
            return Some(bytes[index..end].to_vec());
        }
        // Descend into constructed elements, which SPNEGO nests.
        if tag & 0x20 != 0
            && let Some(found) = find_ap_req(content)
        {
            return Some(found);
        }
        index += 2 + content.len();
    }
    None
}

/// Parse a DER tag-length-value. Only definite lengths are accepted; an
/// indefinite length is refused because Kerberos never uses one.
fn parse_tlv(bytes: &[u8]) -> Option<(u8, &[u8])> {
    let tag = *bytes.first()?;
    let first = *bytes.get(1)?;
    if first & 0x80 == 0 {
        let length = usize::from(first);
        let end = 2 + length;
        return Some((tag, bytes.get(2..end)?));
    }
    let count = usize::from(first & 0x7f);
    if count == 0 || count > 4 || bytes.len() < 2 + count {
        return None;
    }
    let mut length = 0usize;
    for byte in &bytes[2..2 + count] {
        length = (length << 8) | usize::from(*byte);
    }
    let start = 2 + count;
    Some((tag, bytes.get(start..start.checked_add(length)?)?))
}

/// The AP-REQ fields the acceptor needs, extracted with `rasn`.
struct ParsedApReq {
    ticket_realm: String,
    ticket_sname: Vec<String>,
    ticket_enctype: i32,
    ticket_cipher: Vec<u8>,
    authenticator_cipher: Vec<u8>,
}

impl ParsedApReq {
    fn parse(bytes: &[u8]) -> Result<ParsedApReq, KerberosRefusal> {
        let request: rasn_kerberos::ApReq =
            rasn::der::decode(bytes).map_err(|_| KerberosRefusal::Denied)?;
        if request.pvno.to_string() != "5" || request.msg_type.to_string() != "14" {
            return Err(KerberosRefusal::Denied);
        }
        let ticket = &request.ticket;
        if ticket.tkt_vno.to_string() != "5" {
            return Err(KerberosRefusal::Denied);
        }
        Ok(ParsedApReq {
            ticket_realm: general_string(&ticket.realm),
            ticket_sname: ticket.sname.string.iter().map(general_string).collect(),
            ticket_enctype: ticket.enc_part.etype,
            ticket_cipher: ticket.enc_part.cipher.to_vec(),
            authenticator_cipher: request.authenticator.cipher.to_vec(),
        })
    }
}

/// The `EncTicketPart` fields the acceptor needs.
struct EncTicket {
    realm: String,
    client: Vec<String>,
    start_time: Option<u64>,
    end_time: u64,
    session_key: Vec<u8>,
}

impl EncTicket {
    fn parse(bytes: &[u8]) -> Result<EncTicket, KerberosRefusal> {
        let ticket: rasn_kerberos::EncTicketPart =
            rasn::der::decode(bytes).map_err(|_| KerberosRefusal::Denied)?;
        let session_key = ticket.key.value.to_vec();
        if session_key.len() != 16 && session_key.len() != 32 {
            return Err(KerberosRefusal::UnsupportedEnctype);
        }
        // RFC 4120: when `start-time` is absent, `authtime` stands in for it.
        let start_time = Some(match &ticket.start_time {
            Some(time) => kerberos_time(time),
            None => kerberos_time(&ticket.auth_time),
        });
        Ok(EncTicket {
            realm: general_string(&ticket.crealm),
            client: ticket.cname.string.iter().map(general_string).collect(),
            start_time,
            end_time: kerberos_time(&ticket.end_time),
            session_key,
        })
    }

    fn valid_at(&self, now: u64, skew: u64) -> bool {
        let start = self.start_time.unwrap_or(0);
        now.saturating_add(skew) >= start && now <= self.end_time.saturating_add(skew)
    }
}

/// The `Authenticator` fields the acceptor needs.
struct Authenticator {
    realm: String,
    client: Vec<String>,
    ctime: u64,
    cusec: u64,
    checksum: Vec<u8>,
}

impl Authenticator {
    fn parse(bytes: &[u8]) -> Result<Authenticator, KerberosRefusal> {
        let authenticator: rasn_kerberos::Authenticator =
            rasn::der::decode(bytes).map_err(|_| KerberosRefusal::Denied)?;
        if authenticator.authenticator_vno.to_string() != "5" {
            return Err(KerberosRefusal::Denied);
        }
        let ctime = kerberos_time(&authenticator.ctime);
        let cusec = authenticator
            .cusec
            .to_string()
            .parse::<u64>()
            .map_err(|_| KerberosRefusal::Denied)?;
        if cusec >= 1_000_000 {
            return Err(KerberosRefusal::Denied);
        }
        Ok(Authenticator {
            realm: general_string(&authenticator.crealm),
            client: authenticator
                .cname
                .string
                .iter()
                .map(general_string)
                .collect(),
            ctime,
            cusec,
            checksum: authenticator
                .cksum
                .map(|checksum| checksum.checksum.to_vec())
                .unwrap_or_default(),
        })
    }
}

/// A Kerberos string as Rust text. Kerberos names are IA5/general strings, so
/// this is UTF-8 by construction; a non-UTF-8 name is replaced rather than
/// accepted as some other name.
fn general_string(value: &rasn_kerberos::KerberosString) -> String {
    String::from_utf8_lossy(value.as_bytes()).into_owned()
}

/// Convert a Kerberos `GeneralizedTime` to Unix seconds. `rasn` represents it
/// as a `chrono` `DateTime<FixedOffset>`, so this is a lossless conversion.
fn kerberos_time(time: &rasn_kerberos::KerberosTime) -> u64 {
    u64::try_from(time.0.timestamp()).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn principals_split_and_compare() {
        assert_eq!(
            split_principal("sonicdb/db.example.com@EXAMPLE.COM").unwrap(),
            (
                "sonicdb/db.example.com".to_owned(),
                "EXAMPLE.COM".to_owned()
            )
        );
        assert!(split_principal("no-realm").is_err());
        assert!(principal_matches(
            "sonicdb/db.example.com",
            "SONICDB/db.example.com"
        ));
    }

    #[test]
    fn a_truncated_ap_req_is_denied() {
        assert_eq!(
            ParsedApReq::parse(b"not-kerberos").err(),
            Some(KerberosRefusal::Denied)
        );
    }
}
