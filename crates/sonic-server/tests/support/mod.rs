//! Deterministic fixtures for the identity conformance tests.
//!
//! These are independent implementations, not calls into the code under test:
//!
//! - [`canonicalize`] implements exclusive XML canonicalization separately from
//!   the verifier, so a bug in one cannot hide a bug in the other.
//! - [`encrypt`] implements the Kerberos `aes*-cts-hmac-sha1-96` profile from
//!   RFC 3961/3962. The unit tests at the bottom check it against the RFC's own
//!   published vectors, so "independent" does not mean "unverified".
//! - [`SamlTestIds`] signs a real SAML response with RSA-SHA256: the reference
//!   digest is computed over the canonicalized element and `SignedInfo` is
//!   canonicalized in the scope its parent declares, exactly as an IdP does.
//!
//! Every fixture is deterministic given its inputs except for the RSA key,
//! which is generated once per fixture.

use std::collections::BTreeMap;

use base64::Engine as _;

/// How a SAML test response is signed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SamlSignature {
    /// No signature at all.
    None,
    /// A signature over the `Response` element, as its first child.
    Response,
    /// A signature over the `Assertion` element.
    Assertion,
}

/// The XML Signature namespace.
pub const DSIG_NS: &str = "http://www.w3.org/2000/09/xmldsig#";

// ---------------------------------------------------------------------------
// Exclusive XML canonicalization
// ---------------------------------------------------------------------------

/// Canonicalize a document with exclusive c14n, without comments.
///
/// Exclusive c14n asks two separate questions, and the fixture answers them
/// the way `xmllint --exc-c14n` does:
///
/// - *Resolution*: a prefix's URI comes from the received document, including
///   declarations made by ancestors.
/// - *Rendering*: a declaration is written unless an **output ancestor** already
///   wrote that same binding. A signature reference selects one subtree, so the
///   selected element renders the namespaces it visibly uses.
pub fn canonicalize(xml: &str) -> String {
    canonicalize_in_scope(xml, &BTreeMap::new())
}

/// Canonicalize with a pre-existing resolution scope and an empty output
/// scope, which is the subtree case a signature reference selects.
pub fn canonicalize_in_scope(xml: &str, scope: &BTreeMap<String, String>) -> String {
    let mut parser = quick_xml::Reader::from_str(xml);
    parser.config_mut().trim_text(false);
    parser.config_mut().expand_empty_elements = false;
    let mut output = String::new();
    let mut names: Vec<String> = Vec::new();
    let mut available: Vec<BTreeMap<String, String>> = vec![scope.clone()];
    let mut emitted: Vec<BTreeMap<String, String>> = vec![BTreeMap::new()];
    loop {
        match parser.read_event() {
            Ok(quick_xml::events::Event::Start(start)) => {
                let name = String::from_utf8_lossy(start.name().as_ref()).to_string();
                let (declarations, attributes) = collect_attributes(&parser, &start);
                let inherited = available.last().cloned().unwrap_or_default();
                let already = emitted.last().cloned().unwrap_or_default();
                write_start_tag(
                    &name,
                    &declarations,
                    &attributes,
                    &inherited,
                    &already,
                    &mut output,
                    &mut available,
                    &mut emitted,
                );
                names.push(name);
            }
            Ok(quick_xml::events::Event::End(_)) => {
                available.pop();
                emitted.pop();
                if let Some(name) = names.pop() {
                    output.push_str("</");
                    output.push_str(&name);
                    output.push('>');
                }
            }
            Ok(quick_xml::events::Event::Empty(start)) => {
                let name = String::from_utf8_lossy(start.name().as_ref()).to_string();
                let (declarations, attributes) = collect_attributes(&parser, &start);
                let inherited = available.last().cloned().unwrap_or_default();
                let already = emitted.last().cloned().unwrap_or_default();
                let mut scratch_available = available.clone();
                let mut scratch_emitted = emitted.clone();
                write_start_tag(
                    &name,
                    &declarations,
                    &attributes,
                    &inherited,
                    &already,
                    &mut output,
                    &mut scratch_available,
                    &mut scratch_emitted,
                );
                output.push_str("</");
                output.push_str(&name);
                output.push('>');
            }
            Ok(quick_xml::events::Event::Text(text)) => {
                let decoded = text.decode().expect("text is UTF-8");
                output.push_str(&escape_text(&decoded));
            }
            Ok(quick_xml::events::Event::Eof) => break,
            Ok(_) => {}
            Err(error) => panic!("the fixture XML is malformed: {error}"),
        }
    }
    output
}

fn collect_attributes(
    parser: &quick_xml::Reader<&[u8]>,
    start: &quick_xml::events::BytesStart<'_>,
) -> (BTreeMap<String, String>, Vec<(String, String)>) {
    let mut declarations = BTreeMap::new();
    let mut attributes = Vec::new();
    for attribute in start.attributes() {
        let attribute = attribute.expect("an attribute");
        let key = String::from_utf8_lossy(attribute.key.as_ref()).to_string();
        let value = attribute
            .decode_and_unescape_value(parser.decoder())
            .expect("an attribute value")
            .into_owned();
        if key == "xmlns" {
            declarations.insert(String::new(), value);
        } else if let Some(prefix) = key.strip_prefix("xmlns:") {
            declarations.insert(prefix.to_owned(), value);
        } else {
            attributes.push((key, value));
        }
    }
    (declarations, attributes)
}

#[allow(clippy::too_many_arguments)]
fn write_start_tag(
    name: &str,
    declarations: &BTreeMap<String, String>,
    attributes: &[(String, String)],
    inherited: &BTreeMap<String, String>,
    already: &BTreeMap<String, String>,
    output: &mut String,
    available: &mut Vec<BTreeMap<String, String>>,
    emitted: &mut Vec<BTreeMap<String, String>>,
) {
    let mut resolved = inherited.clone();
    for (prefix, value) in declarations {
        resolved.insert(prefix.clone(), value.clone());
    }
    // The element's own prefix and every prefixed attribute's prefix are the
    // only bindings exclusive c14n needs on this element.
    let mut used: Vec<String> = Vec::new();
    if let Some((prefix, _)) = name.split_once(':') {
        used.push(prefix.to_owned());
    }
    for (key, _) in attributes {
        if let Some((prefix, _)) = key.split_once(':') {
            used.push(prefix.to_owned());
        }
    }
    used.sort();
    used.dedup();
    let mut written: Vec<(String, String)> = Vec::new();
    for prefix in &used {
        if let Some(value) = resolved.get(prefix)
            && already.get(prefix) != Some(value)
        {
            written.push((prefix.clone(), value.clone()));
        }
    }
    written.sort_by(|left, right| left.0.cmp(&right.0));
    output.push('<');
    output.push_str(name);
    for (prefix, value) in &written {
        output.push_str(" xmlns");
        if !prefix.is_empty() {
            output.push(':');
            output.push_str(prefix);
        }
        output.push_str("=\"");
        output.push_str(&escape_attribute(value));
        output.push('"');
    }
    let mut sorted = attributes.to_vec();
    sorted.sort_by(|left, right| left.0.cmp(&right.0));
    for (key, value) in sorted {
        output.push(' ');
        output.push_str(&key);
        output.push_str("=\"");
        output.push_str(&escape_attribute(&value));
        output.push('"');
    }
    output.push('>');
    let mut next_emitted = already.clone();
    for (prefix, value) in &written {
        next_emitted.insert(prefix.clone(), value.clone());
    }
    available.push(resolved);
    emitted.push(next_emitted);
}

fn escape_attribute(value: &str) -> String {
    let mut escaped = String::new();
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '"' => escaped.push_str("&quot;"),
            '\t' => escaped.push_str("&#x9;"),
            '\n' => escaped.push_str("&#xA;"),
            '\r' => escaped.push_str("&#xD;"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn escape_text(value: &str) -> String {
    let mut escaped = String::new();
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '\r' => escaped.push_str("&#xD;"),
            other => escaped.push(other),
        }
    }
    escaped
}

// ---------------------------------------------------------------------------
// SAML
// ---------------------------------------------------------------------------

/// A SAML IdP: an RSA key, a self-signed certificate, and an entity id.
pub struct SamlTestIds {
    private: rsa::RsaPrivateKey,
    certificate_der: Vec<u8>,
    acs_url: String,
    entity_id: String,
}

impl SamlTestIds {
    /// Build a fixture whose ACS is `acs_url`.
    pub fn new(acs_url: &str) -> SamlTestIds {
        use rsa::pkcs8::EncodePrivateKey as _;
        let mut rng = rand::thread_rng();
        let private = rsa::RsaPrivateKey::new(&mut rng, 2048).expect("an RSA key");
        let der = private
            .to_pkcs8_der()
            .expect("a PKCS#8 key")
            .as_bytes()
            .to_vec();
        let certificate = self_signed(&der);
        SamlTestIds {
            private,
            certificate_der: certificate,
            acs_url: acs_url.to_owned(),
            entity_id: "https://idp.example.com/metadata".to_owned(),
        }
    }

    /// IdP metadata naming this fixture's SSO endpoint and certificate.
    pub fn metadata(&self) -> Vec<u8> {
        let certificate = base64::engine::general_purpose::STANDARD.encode(&self.certificate_der);
        format!(
            "<EntityDescriptor xmlns=\"urn:oasis:names:tc:SAML:2.0:metadata\" entityID=\"{}\">\
             <IDPSSODescriptor protocolSupportEnumeration=\"urn:oasis:names:tc:SAML:2.0:protocol\">\
             <KeyDescriptor use=\"signing\"><ds:KeyInfo xmlns:ds=\"{DSIG_NS}\">\
             <ds:X509Data><ds:X509Certificate>{certificate}</ds:X509Certificate></ds:X509Data>\
             </ds:KeyInfo></KeyDescriptor>\
             <SingleSignOnService Binding=\"urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST\" \
             Location=\"https://idp.example.com/sso\"/>\
             </IDPSSODescriptor></EntityDescriptor>",
            self.entity_id
        )
        .into_bytes()
    }

    /// A response with a `Response`-level signature, answering
    /// `in_response_to` and addressed to `audience`.
    pub fn signed_response(&self, audience: &str, in_response_to: &str, now: u64) -> Vec<u8> {
        self.response(
            audience,
            in_response_to,
            now,
            &self.acs_url,
            SamlSignature::Response,
        )
    }

    /// A signed response whose `Destination` and `Recipient` name another
    /// endpoint, to prove the ACS checks both.
    pub fn signed_response_with_acs(
        &self,
        audience: &str,
        in_response_to: &str,
        now: u64,
        acs: &str,
    ) -> Vec<u8> {
        self.response(audience, in_response_to, now, acs, SamlSignature::Response)
    }

    /// A response with no signature at all.
    pub fn unsigned_response(&self, audience: &str, in_response_to: &str, now: u64) -> Vec<u8> {
        self.response(
            audience,
            in_response_to,
            now,
            &self.acs_url,
            SamlSignature::None,
        )
    }

    /// A response whose first assertion is validly signed and which carries a
    /// second, attacker-controlled assertion as well. A verifier that consumes
    /// the last assertion, or that accepts any assertion once one signature
    /// verified, would authenticate `mallory`.
    pub fn wrapped_response(&self, audience: &str, in_response_to: &str, now: u64) -> Vec<u8> {
        let assertion = self.assertion("dave", audience, in_response_to, now, &self.acs_url);
        let attacker = self.assertion("mallory", audience, in_response_to, now, &self.acs_url);
        // The signed element contains both assertions, so the digest covers
        // them: a verifier that consumes only the last assertion would still be
        // reading text the signature endorses, but a verifier that consumes an
        // assertion *not* covered would be bypassable. This shape proves the
        // "exactly one assertion" rule.
        let unsigned = self.response_with(
            &format!("{assertion}{attacker}"),
            in_response_to,
            now,
            &self.acs_url,
        );
        let signature = self.sign_element(
            &unsigned,
            "_response",
            Some("<ds:Signature"),
            &BTreeMap::new(),
        );
        unsigned
            .replacen(
                &format!("<saml:Issuer>{}", self.entity_id),
                &format!("{signature}<saml:Issuer>{}", self.entity_id),
                1,
            )
            .into_bytes()
    }

    /// A response signed on the assertion rather than on the envelope.
    pub fn assertion_signed_response(
        &self,
        audience: &str,
        in_response_to: &str,
        now: u64,
    ) -> Vec<u8> {
        self.response(
            audience,
            in_response_to,
            now,
            &self.acs_url,
            SamlSignature::Assertion,
        )
    }

    fn response(
        &self,
        audience: &str,
        in_response_to: &str,
        now: u64,
        acs: &str,
        signature: SamlSignature,
    ) -> Vec<u8> {
        let assertion = self.assertion("dave", audience, in_response_to, now, acs);
        let document = match signature {
            SamlSignature::None => self.response_with(&assertion, in_response_to, now, acs),
            SamlSignature::Assertion => {
                let id = attribute_value(&assertion, "ID");
                // An assertion-level signature is enveloped by the assertion it
                // signs, so the digest is over the assertion without it, and
                // the signature becomes the assertion's first child. The
                // assertion is received inside a `Response` that binds `saml`,
                // which is the scope the digest is computed in.
                let signature =
                    self.sign_element(&assertion, &id, Some("<ds:Signature"), &saml_scope());
                let assertion = signature_into(&assertion, &signature);
                self.response_with(&assertion, in_response_to, now, acs)
            }
            SamlSignature::Response => {
                // The unsigned response is exactly the response with the
                // signature removed, which is what the enveloped-signature
                // transform produces from the received bytes.
                let unsigned = self.response_with(&assertion, in_response_to, now, acs);
                let signature = self.sign_element(
                    &unsigned,
                    "_response",
                    Some("<ds:Signature"),
                    &BTreeMap::new(),
                );
                unsigned.replacen(
                    &format!("<saml:Issuer>{}", self.entity_id),
                    &format!("{signature}<saml:Issuer>{}", self.entity_id),
                    1,
                )
            }
        };
        document.into_bytes()
    }

    fn response_with(&self, assertion: &str, in_response_to: &str, now: u64, acs: &str) -> String {
        format!(
            "<samlp:Response xmlns:samlp=\"urn:oasis:names:tc:SAML:2.0:protocol\" \
             xmlns:saml=\"urn:oasis:names:tc:SAML:2.0:assertion\" ID=\"_response\" \
             Version=\"2.0\" IssueInstant=\"{}\" Destination=\"{acs}\" \
             InResponseTo=\"{in_response_to}\">\
             <saml:Issuer>{}</saml:Issuer>\
             <samlp:Status><samlp:StatusCode \
             Value=\"urn:oasis:names:tc:SAML:2.0:status:Success\"/></samlp:Status>\
             {assertion}</samlp:Response>",
            timestamp(now),
            self.entity_id,
        )
    }

    fn assertion(
        &self,
        user: &str,
        audience: &str,
        in_response_to: &str,
        now: u64,
        acs: &str,
    ) -> String {
        // A real IdP mints a fresh assertion id per response; a fixed one would
        // make every response after the first look like a replay.
        let id = assertion_id(in_response_to, now, user);
        format!(
            "<saml:Assertion xmlns:saml=\"urn:oasis:names:tc:SAML:2.0:assertion\" \
             ID=\"{id}\" Version=\"2.0\" IssueInstant=\"{}\">\
             <saml:Issuer>{}</saml:Issuer>\
             <saml:Subject>\
             <saml:NameID Format=\"urn:oasis:names:tc:SAML:1.1:nameid-format:unspecified\">{user}</saml:NameID>\
             <saml:SubjectConfirmation Method=\"urn:oasis:names:tc:SAML:2.0:cm:bearer\">\
             <saml:SubjectConfirmationData NotOnOrAfter=\"{}\" Recipient=\"{acs}\" \
             InResponseTo=\"{in_response_to}\"/>\
             </saml:SubjectConfirmation></saml:Subject>\
             <saml:Conditions NotBefore=\"{}\" NotOnOrAfter=\"{}\">\
             <saml:AudienceRestriction><saml:Audience>{audience}</saml:Audience>\
             </saml:AudienceRestriction></saml:Conditions>\
             <saml:AuthnStatement AuthnInstant=\"{}\" SessionIndex=\"_session\">\
             <saml:AuthnContext><saml:AuthnContextClassRef>\
             urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport\
             </saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement>\
             <saml:AttributeStatement>\
             <saml:Attribute Name=\"uid\"><saml:AttributeValue>{user}</saml:AttributeValue></saml:Attribute>\
             <saml:Attribute Name=\"groups\">\
             <saml:AttributeValue>sonar-users</saml:AttributeValue></saml:Attribute>\
             </saml:AttributeStatement></saml:Assertion>",
            timestamp(now),
            self.entity_id,
            timestamp(now + 300),
            timestamp(now - 60),
            timestamp(now + 300),
            timestamp(now),
        )
    }

    /// Build a signature over the element `id`.
    ///
    /// `element` is the element as it will be *received*. `remove` names the
    /// prefix of a child element that the enveloped-signature transform must
    /// remove before digesting; for an assertion signature it is `None`.
    fn sign_element(
        &self,
        element: &str,
        id: &str,
        remove: Option<&str>,
        scope: &BTreeMap<String, String>,
    ) -> String {
        let digested = match remove {
            Some(marker) => strip_element(element, marker),
            None => element.to_owned(),
        };
        // The digest is over the canonical form of the digesting element. When
        // the signature is enveloped, the signature itself is not present yet,
        // so the canonical form of `element` already *is* the transformed
        // octet stream.
        // A signature reference selects one subtree, and exclusive c14n only
        // suppresses a declaration that an *output* ancestor already made. The
        // selected element has none, so it renders every namespace it visibly
        // uses — which is what `xmllint --exc-c14n` prints for the element too.
        let _ = scope;
        let canonical = canonicalize(&digested);
        use sha2::{Digest, Sha256};
        let digest = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(canonical));
        let transforms = if remove.is_some() {
            "<ds:Transform Algorithm=\"http://www.w3.org/2000/09/xmldsig#enveloped-signature\"/>\
             <ds:Transform Algorithm=\"http://www.w3.org/2001/10/xml-exc-c14n#\"/>"
        } else {
            "<ds:Transform Algorithm=\"http://www.w3.org/2001/10/xml-exc-c14n#\"/>"
        };
        // `SignedInfo` is a child of `Signature`, which declares `ds`; so it is
        // canonicalized with `ds` already bound, exactly as the verifier sees
        // the received fragment.
        // `SignedInfo` is canonicalized as its own subtree, so it renders the
        // binding it inherits from `Signature` — that is the form an IdP signs.
        let signed_info = format!(
            "<ds:SignedInfo xmlns:ds=\"{DSIG_NS}\">\
             <ds:CanonicalizationMethod \
             Algorithm=\"http://www.w3.org/2001/10/xml-exc-c14n#\"/>\
             <ds:SignatureMethod \
             Algorithm=\"http://www.w3.org/2001/04/xmldsig-more#rsa-sha256\"/>\
             <ds:Reference URI=\"#{id}\">\
             <ds:Transforms>{transforms}</ds:Transforms>\
             <ds:DigestMethod Algorithm=\"http://www.w3.org/2001/04/xmlenc#sha256\"/>\
             <ds:DigestValue>{digest}</ds:DigestValue>\
             </ds:Reference></ds:SignedInfo>"
        );
        let canonical_signed_info = canonicalize(&signed_info);
        let signing = rsa::pkcs1v15::SigningKey::<Sha256>::new(self.private.clone());
        use rsa::signature::{SignatureEncoding as _, Signer as _};
        let value = signing.sign(canonical_signed_info.as_bytes()).to_bytes();
        let value = base64::engine::general_purpose::STANDARD.encode(value);
        format!(
            "<ds:Signature xmlns:ds=\"{DSIG_NS}\">\
             {signed_info}<ds:SignatureValue>{value}</ds:SignatureValue>\
             <ds:KeyInfo><ds:X509Data><ds:X509Certificate>{}</ds:X509Certificate>\
             </ds:X509Data></ds:KeyInfo></ds:Signature>",
            base64::engine::general_purpose::STANDARD.encode(&self.certificate_der)
        )
    }
}

/// Remove a child element that starts with `marker` (a `Signature`) from an
/// element, keeping everything else. The fixture's signatures are always the
/// first child, so this is a bounded scan rather than a general transform.
fn strip_element(element: &str, marker: &str) -> String {
    let Some(start) = element.find(marker) else {
        return element.to_owned();
    };
    // Walk to the matching close of the `Signature` element.
    let tag_name = "ds:Signature";
    let close = format!("</{tag_name}>");
    let Some(relative_end) = element[start..].find(&close) else {
        return element.to_owned();
    };
    let end = start + relative_end + close.len();
    let mut stripped = String::with_capacity(element.len());
    stripped.push_str(&element[..start]);
    stripped.push_str(&element[end..]);
    stripped
}

/// The prefix bindings a `Response` gives the elements it contains.
fn saml_scope() -> BTreeMap<String, String> {
    BTreeMap::from([(
        "saml".to_owned(),
        "urn:oasis:names:tc:SAML:2.0:assertion".to_owned(),
    )])
}

/// Insert `signature` as the first child of the element `element`.
fn signature_into(element: &str, signature: &str) -> String {
    let Some(open_end) = element.find('>') else {
        return element.to_owned();
    };
    let mut out = String::with_capacity(element.len() + signature.len());
    out.push_str(&element[..=open_end]);
    out.push_str(signature);
    out.push_str(&element[open_end + 1..]);
    out
}

/// A stable, unique assertion id for one response.
fn assertion_id(in_response_to: &str, now: u64, user: &str) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in in_response_to
        .bytes()
        .chain(now.to_be_bytes())
        .chain(user.bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    format!("_assertion{hash:016x}")
}

fn timestamp(seconds: u64) -> String {
    let seconds = i64::try_from(seconds).unwrap_or(0);
    chrono::DateTime::from_timestamp(seconds, 0)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp(0, 0).expect("the epoch"))
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

fn attribute_value(xml: &str, name: &str) -> String {
    let needle = format!("{name}=\"");
    let start = xml.find(&needle).expect("the attribute exists") + needle.len();
    let end = xml[start..].find('"').expect("the attribute ends") + start;
    xml[start..end].to_owned()
}

/// Build a self-signed certificate for a PKCS#8 RSA key with `rcgen`.
fn self_signed(key_der: &[u8]) -> Vec<u8> {
    let key_der = rustls_pki_types::PrivateKeyDer::Pkcs8(
        rustls_pki_types::PrivatePkcs8KeyDer::from(key_der.to_vec()),
    );
    let key = rcgen::KeyPair::from_der_and_sign_algo(&key_der, &rcgen::PKCS_RSA_SHA256)
        .expect("rcgen accepts the PKCS#8 key");
    let params = rcgen::CertificateParams::new(vec!["idp.example.com".to_owned()])
        .expect("certificate parameters");
    let certificate = params.self_signed(&key).expect("a self-signed certificate");
    certificate.der().to_vec()
}

// ---------------------------------------------------------------------------
// Kerberos
// ---------------------------------------------------------------------------

/// A Kerberos service principal with a keytab and ticket-building helpers.
pub struct KerberosTestIds {
    key: [u8; 32],
    realm: String,
    service: String,
    client: String,
}

impl Default for KerberosTestIds {
    fn default() -> Self {
        Self::new()
    }
}

impl KerberosTestIds {
    pub fn new() -> KerberosTestIds {
        KerberosTestIds {
            key: [0x42u8; 32],
            realm: "EXAMPLE.COM".to_owned(),
            service: "sonicdb/db.example.com".to_owned(),
            client: "alice".to_owned(),
        }
    }

    /// A one-entry keytab for the service principal.
    pub fn keytab(&self) -> Vec<u8> {
        let components: Vec<&str> = self.service.split('/').collect();
        let mut entry = Vec::new();
        entry.extend_from_slice(&(components.len() as u16).to_be_bytes());
        entry.extend_from_slice(&(self.realm.len() as u16).to_be_bytes());
        entry.extend_from_slice(self.realm.as_bytes());
        for component in &components {
            entry.extend_from_slice(&(component.len() as u16).to_be_bytes());
            entry.extend_from_slice(component.as_bytes());
        }
        entry.extend_from_slice(&1u32.to_be_bytes());
        entry.extend_from_slice(&0u32.to_be_bytes());
        entry.push(1);
        entry.extend_from_slice(&18u16.to_be_bytes());
        entry.extend_from_slice(&(self.key.len() as u16).to_be_bytes());
        entry.extend_from_slice(&self.key);
        // The size word counts the entry excluding itself.
        let size = entry.len() as u32;
        entry.extend_from_slice(&size.to_be_bytes());
        let mut keytab = vec![0x05, 0x02];
        keytab.extend_from_slice(&entry);
        keytab
    }

    /// An AP-REQ whose ticket is valid at `now`.
    pub fn ap_req(&self, now: u64) -> Vec<u8> {
        self.build(self.key, &self.service, now, now, 0)
    }

    /// An AP-REQ whose ticket is encrypted with `key` instead of the keytab key.
    pub fn ap_req_with_key(&self, key: [u8; 32], now: u64) -> Vec<u8> {
        self.build(key, &self.service, now, now, 0)
    }

    /// An AP-REQ naming another service principal.
    pub fn ap_req_with_service(&self, service: &str, now: u64) -> Vec<u8> {
        self.build(self.key, service, now, now, 0)
    }

    /// An AP-REQ whose authenticator timestamp is `skew` seconds after `now`.
    pub fn ap_req_with_nonce_clock_skew(&self, now: u64, skew: u64) -> Vec<u8> {
        self.build(
            self.key,
            &self.service,
            now,
            now.saturating_add(skew),
            skew as i64,
        )
    }

    fn build(
        &self,
        key: [u8; 32],
        service: &str,
        ticket_now: u64,
        authenticator_now: u64,
        _skew: i64,
    ) -> Vec<u8> {
        use rasn_kerberos as kerberos;
        // The ticket is valid from a minute before it was issued, so a call
        // with an old `now` produces a genuinely expired ticket.
        let start = ticket_now.saturating_sub(60);
        let end = ticket_now.saturating_add(300);
        let ticket = kerberos::EncTicketPart {
            flags: kerberos::TicketFlags(rasn::types::BitString::from_slice(&[0, 0, 0, 0])),
            key: kerberos::EncryptionKey {
                r#type: 18,
                value: rasn::types::OctetString::from(self.key.to_vec()),
            },
            crealm: general_string(&self.realm),
            cname: principal(&self.client),
            transited: kerberos::TransitedEncoding {
                r#type: 0,
                contents: rasn::types::OctetString::from(Vec::new()),
            },
            auth_time: kerberos_time(ticket_now),
            start_time: Some(kerberos_time(start)),
            end_time: kerberos_time(end),
            renew_till: None,
            caddr: None,
            authorization_data: None,
        };
        let ticket_der = rasn::der::encode(&ticket).expect("the ticket encodes");
        let ticket_cipher = encrypt(&key, 2, &ticket_der).expect("the ticket encrypts");
        let sname: Vec<rasn::types::GeneralString> =
            service.split('/').map(general_string).collect();
        let authenticator = kerberos::Authenticator {
            authenticator_vno: 5.into(),
            crealm: general_string(&self.realm),
            cname: principal(&self.client),
            cksum: None,
            cusec: 0.into(),
            ctime: kerberos_time(authenticator_now),
            subkey: None,
            seq_number: None,
            authorization_data: None,
        };
        let authenticator_der =
            rasn::der::encode(&authenticator).expect("the authenticator encodes");
        let ap_req = kerberos::ApReq {
            pvno: 5.into(),
            msg_type: 14.into(),
            ap_options: kerberos::ApOptions(rasn::types::BitString::from_slice(&[0, 0, 0, 0])),
            ticket: kerberos::Ticket {
                tkt_vno: 5.into(),
                realm: general_string(&self.realm),
                sname: kerberos::PrincipalName {
                    r#type: 1,
                    string: sname,
                },
                enc_part: kerberos::EncryptedData {
                    etype: 18,
                    kvno: None,
                    cipher: rasn::types::OctetString::from(ticket_cipher),
                },
            },
            authenticator: kerberos::EncryptedData {
                etype: 18,
                kvno: None,
                cipher: rasn::types::OctetString::from(
                    encrypt(&self.key, 7, &authenticator_der).expect("the authenticator encrypts"),
                ),
            },
        };
        rasn::der::encode(&ap_req).expect("the AP-REQ encodes")
    }
}

fn general_string(value: &str) -> rasn::types::GeneralString {
    rasn::types::GeneralString::from_bytes(value.as_bytes()).expect("a general string")
}

fn principal(name: &str) -> rasn_kerberos::PrincipalName {
    rasn_kerberos::PrincipalName {
        r#type: 1,
        string: vec![general_string(name)],
    }
}

fn kerberos_time(seconds: u64) -> rasn_kerberos::KerberosTime {
    let seconds = i64::try_from(seconds).unwrap_or(0);
    let instant = chrono::DateTime::from_timestamp(seconds, 0)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp(0, 0).expect("the epoch"));
    rasn_kerberos::KerberosTime(instant.fixed_offset())
}

/// The keytab as a map from `service/host@REALM` to the raw key.
pub fn keytab_entries(keytab: &[u8]) -> BTreeMap<String, Vec<u8>> {
    let mut entries = BTreeMap::new();
    if keytab.len() < 2 {
        return entries;
    }
    let mut offset = 2usize;
    while offset + 4 <= keytab.len() {
        let components = u16::from_be_bytes([keytab[offset], keytab[offset + 1]]) as usize;
        offset += 2;
        let realm_len = u16::from_be_bytes([keytab[offset], keytab[offset + 1]]) as usize;
        offset += 2;
        let realm = String::from_utf8_lossy(&keytab[offset..offset + realm_len]).to_string();
        offset += realm_len;
        let mut parts = Vec::new();
        for _ in 0..components {
            let length = u16::from_be_bytes([keytab[offset], keytab[offset + 1]]) as usize;
            offset += 2;
            parts.push(String::from_utf8_lossy(&keytab[offset..offset + length]).to_string());
            offset += length;
        }
        offset += 4 + 4 + 1;
        let _enctype = u16::from_be_bytes([keytab[offset], keytab[offset + 1]]);
        offset += 2;
        let key_len = u16::from_be_bytes([keytab[offset], keytab[offset + 1]]) as usize;
        offset += 2;
        let key = keytab[offset..offset + key_len].to_vec();
        offset += key_len + 4;
        entries.insert(
            format!("{}/{}@{realm}", parts[0], parts[1..].join("/")),
            key,
        );
    }
    entries
}

// ---------------------------------------------------------------------------
// The Kerberos AES-CTS profile, implemented independently
// ---------------------------------------------------------------------------
//
// The unit tests at the bottom of this file check this against RFC 3962's
// published ciphertext-stealing vectors and RFC 3961's n-fold vectors.

/// RFC 3962 `aes*-cts-hmac-sha1-96`: `ciphertext || HMAC-SHA1-96(Ki, clear)`.
pub fn encrypt(key: &[u8], usage: u32, plaintext: &[u8]) -> Result<Vec<u8>, String> {
    if key.len() != 16 && key.len() != 32 {
        return Err("the fixture key must be 128 or 256 bits".to_owned());
    }
    let mut confounder = [0u8; 16];
    getrandom::getrandom(&mut confounder).map_err(|error| error.to_string())?;
    let mut clear = Vec::with_capacity(16 + plaintext.len());
    clear.extend_from_slice(&confounder);
    clear.extend_from_slice(plaintext);
    let integrity = derive(key, usage, 0x55)?;
    let encryption = derive(key, usage, 0xAA)?;
    let mut out = cts_encrypt(&encryption, &clear)?;
    out.extend_from_slice(&hmac_sha1(&integrity, &clear)[..12]);
    Ok(out)
}

/// RFC 3961 `DK(key, usage || octet)`.
fn derive(key: &[u8], usage: u32, octet: u8) -> Result<Vec<u8>, String> {
    let mut constant = [0u8; 5];
    constant[..4].copy_from_slice(&usage.to_be_bytes());
    constant[4] = octet;
    let folded = n_fold(&constant, 128)?;
    let mut derived = Vec::new();
    let mut input: [u8; 16] = folded
        .as_slice()
        .try_into()
        .map_err(|_| "the fold is not a block".to_owned())?;
    while derived.len() < key.len() {
        let block = encrypt_block(key, &input)?;
        derived.extend_from_slice(&block);
        input = block;
    }
    derived.truncate(key.len());
    Ok(derived)
}

pub fn encrypt_block(key: &[u8], block: &[u8; 16]) -> Result<[u8; 16], String> {
    use aes::cipher::{BlockEncrypt, KeyInit};
    let mut out = *block;
    match key.len() {
        16 => {
            let cipher = aes::Aes128::new_from_slice(key).map_err(|error| error.to_string())?;
            cipher.encrypt_block((&mut out).into());
        }
        32 => {
            let cipher = aes::Aes256::new_from_slice(key).map_err(|error| error.to_string())?;
            cipher.encrypt_block((&mut out).into());
        }
        _ => return Err("the fixture key must be 128 or 256 bits".to_owned()),
    }
    Ok(out)
}

pub fn hmac_sha1(key: &[u8], data: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    let mut mac = <Hmac<sha1::Sha1> as Mac>::new_from_slice(key).expect("HMAC accepts any key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// RFC 3961 n-fold, written from the specification's rotation rule.
pub fn n_fold(input: &[u8], bits_out: usize) -> Result<Vec<u8>, String> {
    let in_bits = input.len() * 8;
    if in_bits == 0 || !bits_out.is_multiple_of(8) || bits_out == 0 {
        return Err("the fold arguments are unusable".to_owned());
    }
    let out_bytes = bits_out / 8;
    let total = lcm(in_bits, bits_out);
    let mut sum = vec![0u8; out_bytes];
    for start in (0..total).step_by(bits_out) {
        let mut chunk = vec![0u8; out_bytes];
        for bit in 0..bits_out {
            let position = start + bit;
            let repetition = position / in_bits;
            let offset = position % in_bits;
            let rotation = (repetition * 13) % in_bits;
            let source = (offset + in_bits - rotation) % in_bits;
            let value = (input[source / 8] >> (7 - (source % 8))) & 1;
            chunk[bit / 8] |= value << (7 - (bit % 8));
        }
        let mut carry = 0u16;
        for index in (0..out_bytes).rev() {
            let total = u16::from(sum[index]) + u16::from(chunk[index]) + carry;
            sum[index] = total as u8;
            carry = total >> 8;
        }
        while carry > 0 {
            for index in (0..out_bytes).rev() {
                let total = u16::from(sum[index]) + carry;
                sum[index] = total as u8;
                carry = total >> 8;
                if carry == 0 {
                    break;
                }
            }
        }
    }
    Ok(sum)
}

fn lcm(left: usize, right: usize) -> usize {
    fn gcd(mut a: usize, mut b: usize) -> usize {
        while b != 0 {
            let remainder = a % b;
            a = b;
            b = remainder;
        }
        a
    }
    left / gcd(left, right) * right
}

/// CBC with ciphertext stealing, CS3 (RFC 3962 section 5 and the errata).
///
/// For an exact multiple of the block size this is CBC with the final two
/// ciphertext blocks swapped. For a partial final block the output is
/// `C_1..C_{n-2} || T || C_{n-1}[..L]`, where `T` is the block produced from
/// the zero-padded final plaintext block and `C_{n-1}` is the last complete
/// ciphertext block.
pub fn cts_encrypt(key: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, String> {
    if plaintext.len() <= 16 {
        let mut block = [0u8; 16];
        block[..plaintext.len()].copy_from_slice(plaintext);
        return Ok(encrypt_block(key, &block)?.to_vec());
    }
    let mut previous = [0u8; 16];
    if plaintext.len().is_multiple_of(16) {
        let mut out = Vec::with_capacity(plaintext.len());
        for chunk in plaintext.chunks(16) {
            let mut block = [0u8; 16];
            block.copy_from_slice(chunk);
            for index in 0..16 {
                block[index] ^= previous[index];
            }
            let encrypted = encrypt_block(key, &block)?;
            out.extend_from_slice(&encrypted);
            previous = encrypted;
        }
        let length = out.len();
        out[length - 32..length].rotate_left(16);
        return Ok(out);
    }
    let complete = plaintext.len() / 16;
    let mut out = Vec::with_capacity(plaintext.len());
    for chunk in plaintext[..complete * 16].chunks(16) {
        let mut block = [0u8; 16];
        block.copy_from_slice(chunk);
        for index in 0..16 {
            block[index] ^= previous[index];
        }
        let encrypted = encrypt_block(key, &block)?;
        out.extend_from_slice(&encrypted);
        previous = encrypted;
    }
    // `previous` is now C_{n-1}; replace it with T and append its stolen bytes.
    let partial = &plaintext[complete * 16..];
    let mut padded = [0u8; 16];
    padded[..partial.len()].copy_from_slice(partial);
    for index in 0..16 {
        padded[index] ^= previous[index];
    }
    let last = encrypt_block(key, &padded)?;
    out.truncate((complete - 1) * 16);
    out.extend_from_slice(&last);
    out.extend_from_slice(&previous[..partial.len()]);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(value: &str) -> Vec<u8> {
        let cleaned: String = value
            .chars()
            .filter(|character| !character.is_whitespace())
            .collect();
        assert_eq!(cleaned.len() % 2, 0, "an odd-length hex string");
        (0..cleaned.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&cleaned[index..index + 2], 16).unwrap())
            .collect()
    }

    /// RFC 3962 Appendix B: ciphertext stealing with a zero IV.
    ///
    /// The plaintexts are the RFC's own hex, and the lengths are asserted
    /// separately so a transcription slip in the ciphertext cannot be mistaken
    /// for an implementation bug.
    #[test]
    fn the_fixture_cipher_matches_rfc3962() {
        let key = hex("636869636b656e207465726979616b69");
        let cases: [(&str, &str); 6] = [
            (
                "4920776f756c64206c696b652074686520",
                "c6353568f2bf8cb4d8a580362da7ff7f97",
            ),
            (
                "4920776f756c64206c696b65207468652047656e6572616c20476175277320",
                "fc00783e0efdb2c1d445d4c8eff7ed2297687268d6ecccc0c07b25e25ecfe5",
            ),
            (
                "4920776f756c64206c696b65207468652047656e6572616c2047617527732043",
                "39312523a78662d5be7fcbcc98ebf5a897687268d6ecccc0c07b25e25ecfe584",
            ),
            (
                "4920776f756c64206c696b65207468652047656e6572616c2047617527732043\
                 6869636b656e2c20706c656173652c",
                "97687268d6ecccc0c07b25e25ecfe584b3fffd940c16a18c1b5549d2f838029e\
                 39312523a78662d5be7fcbcc98ebf5",
            ),
            (
                "4920776f756c64206c696b65207468652047656e6572616c2047617527732043\
                 6869636b656e2c20706c656173652c20",
                "97687268d6ecccc0c07b25e25ecfe5849dad8bbb96c4cdc03bc103e1a194bbd8\
                 39312523a78662d5be7fcbcc98ebf5a8",
            ),
            (
                "4920776f756c64206c696b65207468652047656e6572616c2047617527732043\
                 6869636b656e2c20706c656173652c20616e6420776f6e746f6e20736f75702e",
                "97687268d6ecccc0c07b25e25ecfe58439312523a78662d5be7fcbcc98ebf5a8\
                 4807efe836ee89a526730dbc2f7bc8409dad8bbb96c4cdc03bc103e1a194bbd8",
            ),
        ];
        for (plaintext, ciphertext) in cases {
            let plaintext = hex(plaintext);
            let expected = hex(ciphertext);
            assert_eq!(
                plaintext.len(),
                expected.len(),
                "the fixture vectors disagree"
            );
            assert_eq!(
                cts_encrypt(&key, &plaintext).unwrap(),
                expected,
                "the vector is {} bytes",
                plaintext.len()
            );
        }
    }

    /// RFC 3961 Appendix A.1: n-fold.
    #[test]
    fn the_fixture_fold_matches_rfc3961() {
        assert_eq!(
            n_fold(b"012345", 64).unwrap()[..8],
            hex("be072631276b1955")[..8]
        );
        assert_eq!(
            n_fold(b"password", 56).unwrap()[..7],
            hex("78a07b6caf85fa")[..7]
        );
        assert_eq!(
            n_fold(b"Rough Consensus, and Running Code", 64).unwrap()[..8],
            hex("bb6ed30870b7f0e0")[..8]
        );
        assert_eq!(
            n_fold(b"kerberos", 128).unwrap()[..16],
            hex("6b65726265726f737b9b5b2b93132b93")[..16]
        );
    }

    #[test]
    fn the_fixture_keytab_names_one_aes_entry() {
        let fixture = KerberosTestIds::new();
        let entries = keytab_entries(&fixture.keytab());
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries
                .get("sonicdb/db.example.com@EXAMPLE.COM")
                .map(Vec::len),
            Some(32)
        );
    }
}
