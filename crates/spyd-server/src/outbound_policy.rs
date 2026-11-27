//! Trust and address policy for outbound calls to configured peers.
//!
//! * [`OutboundTls`] chooses which server certificates are trusted: the public
//!   web roots, a private CA, and optionally a SHA-256 pin of the leaf
//!   certificate. A pin is checked *in addition to* chain validation unless
//!   the peer is explicitly configured as pin-only (a self-signed spoke).
//! * [`AddressPolicy`] is applied to every address a host name resolves to,
//!   right before connecting, so DNS rebinding cannot steer a call to a cloud
//!   metadata service or another blocked range.
//!
//! TLS client configurations are built once and shared: building one copies
//! the whole root store, which is far too much work to repeat per request.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use sha2::{Digest, Sha256};

/// How many distinct custom TLS configurations are kept. Each link has one;
/// past this many, the cache starts over rather than growing without bound.
const MAX_CACHED_CONFIGS: usize = 1024;

/// Which server certificates an outbound call trusts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub(crate) struct OutboundTls {
    /// PEM certificates of a private CA, trusted alongside the web roots.
    pub(crate) ca_pem: Option<String>,
    /// SHA-256 of the leaf certificate (DER), as 32 bytes.
    pub(crate) pin: Option<[u8; 32]>,
    /// Trust the pinned leaf alone, without a chain (self-signed peers).
    /// Meaningful only with a pin.
    pub(crate) pin_only: bool,
}

impl OutboundTls {
    /// Parse a 64-character hexadecimal SHA-256 pin. Colons are allowed.
    pub(crate) fn parse_pin(text: &str) -> Result<[u8; 32], String> {
        let hex: String = text.chars().filter(|c| *c != ':').collect();
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("a certificate pin is 64 hexadecimal characters (SHA-256)".to_owned());
        }
        let mut out = [0u8; 32];
        for (i, slot) in out.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)
                .map_err(|_| "the certificate pin is not hexadecimal".to_owned())?;
        }
        Ok(out)
    }

    /// Check a CA bundle parses to at least one certificate.
    pub(crate) fn validate_ca(pem: &str) -> Result<(), String> {
        let count = CertificateDer::pem_slice_iter(pem.as_bytes())
            .map(|cert| cert.map_err(|e| format!("the CA certificate is not valid PEM: {e}")))
            .collect::<Result<Vec<_>, _>>()?
            .len();
        if count == 0 {
            return Err("the CA bundle has no certificate".to_owned());
        }
        Ok(())
    }

    /// The shared client configuration for this policy.
    pub(crate) fn client_config(&self) -> Result<Arc<ClientConfig>, String> {
        if *self == OutboundTls::default() {
            return Ok(Arc::clone(default_config()));
        }
        static CACHE: OnceLock<Mutex<HashMap<OutboundTls, Arc<ClientConfig>>>> = OnceLock::new();
        let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
        if let Some(config) = cache.lock().get(self) {
            return Ok(Arc::clone(config));
        }
        let config = Arc::new(self.build()?);
        let mut guard = cache.lock();
        if guard.len() >= MAX_CACHED_CONFIGS {
            guard.clear();
        }
        guard.insert(self.clone(), Arc::clone(&config));
        Ok(config)
    }

    fn build(&self) -> Result<ClientConfig, String> {
        if self.pin_only && self.pin.is_none() {
            return Err("pin-only trust needs a certificate pin".to_owned());
        }
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(pem) = &self.ca_pem {
            for cert in CertificateDer::pem_slice_iter(pem.as_bytes()) {
                let cert = cert.map_err(|e| format!("the CA certificate is not valid PEM: {e}"))?;
                roots
                    .add(cert)
                    .map_err(|e| format!("the CA certificate was refused: {e}"))?;
            }
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("TLS setup failed: {e}"))?;
        let Some(pin) = self.pin else {
            return Ok(builder.with_root_certificates(roots).with_no_client_auth());
        };
        let chain = if self.pin_only {
            None
        } else {
            Some(
                WebPkiServerVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
                    .build()
                    .map_err(|e| format!("TLS setup failed: {e}"))?,
            )
        };
        let verifier = PinnedVerifier {
            pin,
            chain,
            provider,
        };
        Ok(builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth())
    }
}

fn default_config() -> &'static Arc<ClientConfig> {
    static DEFAULT: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    DEFAULT.get_or_init(|| {
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        Arc::new(
            ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .expect("the ring provider supports the default protocol versions")
                .with_root_certificates(roots)
                .with_no_client_auth(),
        )
    })
}

/// Accepts a server only if its leaf certificate hashes to the pin, and
/// (unless pin-only) its chain also validates against the trusted roots.
#[derive(Debug)]
struct PinnedVerifier {
    pin: [u8; 32],
    chain: Option<Arc<WebPkiServerVerifier>>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let digest: [u8; 32] = Sha256::digest(end_entity.as_ref()).into();
        // Constant-time compare: the pin is not secret, but there is no
        // reason to leak how many leading bytes matched.
        let mut diff = 0u8;
        for (a, b) in digest.iter().zip(self.pin.iter()) {
            diff |= a ^ b;
        }
        if diff != 0 {
            return Err(rustls::Error::General(
                "the server certificate does not match the configured pin".to_owned(),
            ));
        }
        if let Some(chain) = &self.chain {
            chain.verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)?;
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Which resolved addresses an outbound call may connect to.
#[derive(Debug, Clone, Default)]
pub(crate) struct AddressPolicy {
    /// Refuse cloud metadata, link-local, unspecified, broadcast, and
    /// multicast addresses.
    pub(crate) block_special: bool,
    /// When non-empty, only these networks are allowed (after the block list).
    pub(crate) allow: Vec<(IpAddr, u8)>,
}

impl AddressPolicy {
    /// The policy for calls to configured cluster peers.
    pub(crate) fn peers(allow: Vec<(IpAddr, u8)>) -> AddressPolicy {
        AddressPolicy {
            block_special: true,
            allow,
        }
    }

    pub(crate) fn check(&self, address: IpAddr) -> Result<(), String> {
        let address = canonical(address);
        if self.block_special && is_special(address) {
            return Err(format!(
                "connecting to {address} is not allowed (metadata, link-local, or reserved address)"
            ));
        }
        if !self.allow.is_empty()
            && !self
                .allow
                .iter()
                .any(|(network, prefix)| in_network(address, *network, *prefix))
        {
            return Err(format!(
                "{address} is outside the networks allowed for cluster links"
            ));
        }
        Ok(())
    }

    /// Parse `10.0.0.0/8`, `2001:db8::/32`, or a single address.
    pub(crate) fn parse_cidr(text: &str) -> Result<(IpAddr, u8), String> {
        let (address, prefix) = match text.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (text, None),
        };
        let address: IpAddr = address
            .trim()
            .parse()
            .map_err(|_| format!("`{text}` is not an IP network"))?;
        let max = if address.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            Some(prefix) => prefix
                .trim()
                .parse::<u8>()
                .ok()
                .filter(|p| *p <= max)
                .ok_or_else(|| format!("`{text}` has an invalid prefix length"))?,
            None => max,
        };
        Ok((canonical(address), prefix))
    }
}

/// IPv4-mapped IPv6 addresses are judged as the IPv4 address they carry.
fn canonical(address: IpAddr) -> IpAddr {
    match address {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        v4 => v4,
    }
}

fn is_special(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            o[0] == 0 // 0.0.0.0/8
                || (o[0] == 169 && o[1] == 254) // link-local, cloud metadata
                || (o[0] == 100 && o[1] == 100 && o[2] == 100 && o[3] == 200) // Alibaba metadata
                || v4.is_broadcast()
                || v4.is_multicast()
        }
        IpAddr::V6(v6) => {
            let s = v6.segments();
            v6.is_unspecified()
                || v6.is_multicast()
                || (s[0] & 0xffc0) == 0xfe80 // fe80::/10 link-local
                || v6 == "fd00:ec2::254".parse::<std::net::Ipv6Addr>().expect("literal")
        }
    }
}

fn in_network(address: IpAddr, network: IpAddr, prefix: u8) -> bool {
    match (address, network) {
        (IpAddr::V4(a), IpAddr::V4(n)) => {
            let mask = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - prefix)
            };
            (u32::from(a) & mask) == (u32::from(n) & mask)
        }
        (IpAddr::V6(a), IpAddr::V6(n)) => {
            let mask = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - prefix)
            };
            (u128::from(a) & mask) == (u128::from(n) & mask)
        }
        _ => false,
    }
}

/// Everything an outbound call to a configured peer needs to know.
#[derive(Debug, Clone, Default)]
pub(crate) struct OutboundOptions {
    pub(crate) tls: OutboundTls,
    pub(crate) addresses: AddressPolicy,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_and_link_local_addresses_are_refused() {
        let policy = AddressPolicy::peers(Vec::new());
        for blocked in [
            "169.254.169.254",
            "0.0.0.0",
            "100.100.100.200",
            "fe80::1",
            "fd00:ec2::254",
            "::ffff:169.254.169.254",
            "224.0.0.1",
        ] {
            assert!(policy.check(blocked.parse().unwrap()).is_err(), "{blocked}");
        }
        for allowed in ["10.0.0.5", "127.0.0.1", "192.168.1.9", "2001:db8::1", "::1"] {
            assert!(policy.check(allowed.parse().unwrap()).is_ok(), "{allowed}");
        }
    }

    #[test]
    fn an_allowlist_confines_peers_to_its_networks() {
        let policy = AddressPolicy::peers(vec![
            AddressPolicy::parse_cidr("10.0.0.0/8").unwrap(),
            AddressPolicy::parse_cidr("2001:db8::/32").unwrap(),
        ]);
        assert!(policy.check("10.200.1.1".parse().unwrap()).is_ok());
        assert!(policy.check("2001:db8:5::1".parse().unwrap()).is_ok());
        assert!(policy.check("192.168.1.1".parse().unwrap()).is_err());
        assert!(policy.check("::ffff:10.1.1.1".parse().unwrap()).is_ok());
        assert!(AddressPolicy::parse_cidr("10.0.0.0/33").is_err());
        assert!(AddressPolicy::parse_cidr("nope").is_err());
    }

    #[test]
    fn pins_are_64_hex_characters() {
        let pin = "ab".repeat(32);
        assert_eq!(OutboundTls::parse_pin(&pin).unwrap(), [0xab; 32]);
        let colons = ["ab"; 32].join(":");
        assert_eq!(OutboundTls::parse_pin(&colons).unwrap(), [0xab; 32]);
        assert!(OutboundTls::parse_pin("abc").is_err());
        assert!(OutboundTls::parse_pin(&"zz".repeat(32)).is_err());
    }

    #[test]
    fn pin_only_without_a_pin_is_refused_and_configs_are_shared() {
        let bad = OutboundTls {
            pin_only: true,
            ..OutboundTls::default()
        };
        assert!(bad.client_config().is_err());
        let pinned = OutboundTls {
            pin: Some([7; 32]),
            ..OutboundTls::default()
        };
        let a = pinned.client_config().unwrap();
        let b = pinned.client_config().unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert!(Arc::ptr_eq(
            &OutboundTls::default().client_config().unwrap(),
            &OutboundTls::default().client_config().unwrap()
        ));
    }
}
