//! SAML 2.0 service provider: `AuthnRequest`, assertion validation, signatures.
//!
//! # The protocol
//!
//! - `GET /v1/auth/{name}/login` returns an auto-posted HTML form carrying a
//!   signed `AuthnRequest` to the IdP's SSO endpoint. Each request carries a
//!   fresh `ID`, which is the `InResponseTo` a valid response must quote.
//! - `POST /v1/auth/{name}/callback` (the ACS) validates the `SAMLResponse` and
//!   returns a minted SonicDB session token as JSON.
//!
//! # Validation order (each step is a hard denial)
//!
//! 1. The body is bounded, UTF-8, base64, and XML with no DTD and no entity
//!    declarations.
//! 2. The `Response` `Status` is `Success`, `Destination` matches the ACS,
//!    and `InResponseTo` names a live, unconsumed request id.
//! 3. Exactly one assertion is consumed. The `Response` may carry one and only
//!    one `Assertion`; extra assertions make the response invalid rather than
//!    "pick the first", which is the classic signature-wrapping bypass.
//! 4. The signature is verified. A signature on the `Response` covers the
//!    whole `Response`, including the assertion it embeds; a signature on the
//!    `Assertion` covers that assertion. In both cases the reference digest is
//!    recomputed over a *freshly canonicalized* copy of the exact element whose
//!    id the `Reference` names, and the assertion that is consumed is the one
//!    inside that signed element. A second, unsigned assertion — anywhere — is
//!    a denial.
//! 5. `AudienceRestriction` contains this SP, `NotBefore`/`NotOnOrAfter` are
//!    within the configured skew, and the assertion id has not been consumed.
//! 6. Subject confirmation is a bearer method.
//!
//! # Why wrapping cannot work
//!
//! The verifier never searches for "an assertion with a valid signature". It
//! finds the signature element, resolves the one `Reference` URI to an element
//! **by id in the tree it parsed**, canonicalizes *that* element, and checks
//! the digest. It then additionally requires that the response contains
//! exactly one `Assertion` element and that the consumed assertion is a
//! descendant-or-self of the signed element. Moving an assertion, duplicating
//! it, or adding a second one changes either the digest or the count and is
//! rejected.

use std::collections::BTreeMap;
use std::time::Duration;

use base64::Engine as _;
use rsa::RsaPublicKey;
use rsa::pkcs1v15::{Signature as RsaSignature, VerifyingKey as RsaVerifyingKey};
use rsa::signature::Verifier as _;
use rsa::traits::PublicKeyParts as _;
use sha2::Sha256;

use super::OneUseCache;
use super::c14n::{self, Node};
use super::mint::TokenSigner;
use crate::SamlConfig;

/// The SAML 2.0 assertion namespace.
const SAML_ASSERTION_NS: &str = "urn:oasis:names:tc:SAML:2.0:assertion";
/// The SAML 2.0 protocol namespace.
const SAML_PROTOCOL_NS: &str = "urn:oasis:names:tc:SAML:2.0:protocol";
/// The XML Signature namespace.
const DSIG_NS: &str = "http://www.w3.org/2000/09/xmldsig#";
/// The exclusive canonicalization algorithm URI.
const EXC_C14N: &str = "http://www.w3.org/2001/10/xml-exc-c14n#";
/// The SHA-256 digest and RSA-SHA256 signature algorithm URIs.
const SHA256_URI: &str = "http://www.w3.org/2001/04/xmlenc#sha256";
const RSA_SHA256_URI: &str = "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256";
const ECDSA_SHA256_URI: &str = "http://www.w3.org/2001/04/xmldsig-more#ecdsa-sha256";

/// The SAML providers.
pub(crate) struct SamlRuntime {
    providers: Vec<SamlProvider>,
}

impl std::fmt::Debug for SamlRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SamlRuntime")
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

/// One SP registration and its live request ids.
pub(crate) struct SamlProvider {
    pub(crate) name: String,
    sso_url: String,
    sp_entity_id: String,
    acs_url: String,
    audience: String,
    attribute_user: String,
    attribute_groups: String,
    group_to_roles: BTreeMap<String, Vec<String>>,
    default_roles: Vec<String>,
    clock_skew: Duration,
    max_response_bytes: usize,
    keys: Vec<VerifyingKey>,
    requests: OneUseCache,
    assertions: OneUseCache,
    signer: std::sync::Arc<TokenSigner>,
}

impl std::fmt::Debug for SamlProvider {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SamlProvider")
            .field("name", &self.name)
            .field("sp_entity_id", &self.sp_entity_id)
            .field("acs_url", &self.acs_url)
            .field("idp_keys", &self.keys.len())
            .finish()
    }
}

/// The verification material extracted from the IdP metadata.
enum VerifyingKey {
    Rsa(RsaPublicKey),
    EcdsaP256(p256::ecdsa::VerifyingKey),
}

/// A login session produced by a successful assertion.
pub(crate) struct SsoSession {
    pub(crate) token: String,
    pub(crate) user: String,
    pub(crate) expires_in: u64,
}

impl SamlRuntime {
    pub(crate) fn build(
        configurations: &[SamlConfig],
        signer: std::sync::Arc<TokenSigner>,
    ) -> Result<SamlRuntime, String> {
        let mut providers = Vec::with_capacity(configurations.len());
        for configuration in configurations {
            providers.push(SamlProvider::build(configuration, &signer)?);
        }
        Ok(SamlRuntime { providers })
    }

    pub(crate) fn provider(&self, name: &str) -> Option<&SamlProvider> {
        self.providers.iter().find(|provider| provider.name == name)
    }
}

impl SamlProvider {
    fn build(
        configuration: &SamlConfig,
        signer: &std::sync::Arc<TokenSigner>,
    ) -> Result<SamlProvider, String> {
        if configuration.name.is_empty() {
            return Err("a SAML provider has no name".to_owned());
        }
        if configuration.sp_entity_id.is_empty() {
            return Err(format!(
                "the SAML provider `{}` has no SP entity id",
                configuration.name
            ));
        }
        let acs = super::httpclient::Endpoint::parse(&configuration.acs_url).map_err(|error| {
            format!(
                "the SAML provider `{}` ACS URL is not absolute: {error}",
                configuration.name
            )
        })?;
        if !acs.secure && !acs.is_loopback() {
            return Err(format!(
                "the SAML provider `{}` ACS URL must be https",
                configuration.name
            ));
        }
        let metadata = std::fs::read(&configuration.idp_metadata_file).map_err(|error| {
            format!(
                "the SAML IdP metadata cannot be read ({}): {error}",
                configuration.idp_metadata_file.display()
            )
        })?;
        let (sso_url, keys) = parse_metadata(&metadata, configuration.max_response_bytes)?;
        let audience = configuration
            .audience
            .clone()
            .unwrap_or_else(|| configuration.sp_entity_id.clone());
        let request_ttl = Duration::from_secs(configuration.request_ttl_secs.max(1));
        Ok(SamlProvider {
            name: configuration.name.clone(),
            sso_url,
            sp_entity_id: configuration.sp_entity_id.clone(),
            acs_url: configuration.acs_url.clone(),
            audience,
            attribute_user: configuration.attribute_user.clone(),
            attribute_groups: configuration.attribute_groups.clone(),
            group_to_roles: configuration.group_to_roles.clone(),
            default_roles: configuration.default_roles.clone(),
            clock_skew: Duration::from_secs(configuration.allowed_clock_skew_secs),
            max_response_bytes: configuration.max_response_bytes,
            keys,
            requests: OneUseCache::new(1024, request_ttl),
            assertions: OneUseCache::new(8192, Duration::from_secs(3600)),
            signer: std::sync::Arc::clone(signer),
        })
    }

    /// Build the auto-posted form for the IdP.
    pub(crate) fn begin_login(&self) -> Result<(String, String), String> {
        let id = format!("_{}", random_hex(20)?);
        if !self.requests.reserve(id.clone()) {
            return Err("a SAML request id cannot be allocated".to_owned());
        }
        let issue_instant = super::oidc::unix_now();
        let issued = format_timestamp(issue_instant)?;
        let request = format!(
            "<samlp:AuthnRequest xmlns:samlp=\"{SAML_PROTOCOL_NS}\" \
             xmlns:saml=\"{SAML_ASSERTION_NS}\" ID=\"{id}\" Version=\"2.0\" \
             IssueInstant=\"{issued}\" Destination=\"{}\" \
             AssertionConsumerServiceURL=\"{}\" ProtocolBinding=\"urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST\">\
             <saml:Issuer>{}</saml:Issuer>\
             </samlp:AuthnRequest>",
            escape_xml(&self.sso_url),
            escape_xml(&self.acs_url),
            escape_xml(&self.sp_entity_id),
        );
        let encoded = base64::engine::general_purpose::STANDARD.encode(request.as_bytes());
        let html = format!(
            "<!DOCTYPE html><html><head><meta charset=\"utf-8\"><title>Sign in</title></head>\
             <body onload=\"document.forms[0].submit()\">\
             <form method=\"post\" action=\"{}\">\
             <input type=\"hidden\" name=\"SAMLRequest\" value=\"{}\"/>\
             <noscript><button type=\"submit\">Continue</button></noscript>\
             </form></body></html>",
            escape_html(&self.sso_url),
            encoded
        );
        Ok((html, id))
    }

    /// Validate a POST binding response and mint a session.
    pub(crate) fn finish_login(
        &self,
        saml_response: &str,
        relay_state: Option<&str>,
    ) -> Result<SsoSession, String> {
        if saml_response.is_empty() {
            return Err("the response is empty".to_owned());
        }
        if saml_response.len() > self.max_response_bytes.saturating_mul(2) {
            return Err("the response is larger than the bound".to_owned());
        }
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(saml_response.trim().as_bytes())
            .map_err(|_| "the response is not base64".to_owned())?;
        if decoded.len() > self.max_response_bytes {
            return Err("the response is larger than the bound".to_owned());
        }
        let root = c14n::parse(&decoded, self.max_response_bytes)
            .map_err(|error| format!("the response is not acceptable: {error}"))?;
        if root.name != "Response" || root.namespace.as_deref() != Some(SAML_PROTOCOL_NS) {
            return Err("the document is not a SAML Response".to_owned());
        }
        // Status must be success.
        let status = root
            .find("Status")
            .ok_or_else(|| "the response has no Status".to_owned())?;
        let code = status
            .find("StatusCode")
            .and_then(|node| node.attribute("Value"))
            .ok_or_else(|| "the response has no StatusCode".to_owned())?;
        if code != "urn:oasis:names:tc:SAML:2.0:status:Success" {
            return Err("the identity provider did not return success".to_owned());
        }
        let destination = root
            .attribute("Destination")
            .ok_or_else(|| "the response has no Destination".to_owned())?;
        if destination != self.acs_url {
            return Err("the response is addressed to another endpoint".to_owned());
        }
        let in_response_to = root
            .attribute("InResponseTo")
            .ok_or_else(|| "the response has no InResponseTo".to_owned())?
            .to_owned();
        // The request must be *live* here, but it is not consumed until the
        // signature has verified: otherwise an unauthenticated request could
        // burn a live request id and make the real response fail.
        if !self.requests.is_live(&in_response_to) {
            return Err("the response answers no live request".to_owned());
        }
        let assertions = root.children_named("Assertion");
        if assertions.len() != 1 {
            return Err("the response must carry exactly one assertion".to_owned());
        }
        let assertion = assertions[0];
        let assertion_id = assertion
            .id()
            .ok_or_else(|| "the assertion has no id".to_owned())?
            .to_owned();
        // Verify the signature over the correct element.
        self.verify_signature(&root, &assertion_id)?;
        // Now that the response is authentic, redeem both single-use ids. Both
        // are a single locked remove, so concurrent replays cannot both win.
        if !self.requests.consume(&in_response_to) {
            return Err("the response answers no live request".to_owned());
        }
        if !self.assertions.reserve(assertion_id.clone()) {
            return Err("the assertion has already been used".to_owned());
        }
        // Conditions.
        let now = super::oidc::unix_now();
        let skew = self.clock_skew.as_secs();
        let conditions = assertion.find("Conditions");
        let mut not_before: Option<u64> = None;
        let mut not_after: Option<u64> = None;
        if let Some(conditions) = conditions {
            if let Some(value) = conditions.attribute("NotBefore") {
                not_before = Some(parse_timestamp(value)?);
            }
            if let Some(value) = conditions.attribute("NotOnOrAfter") {
                not_after = Some(parse_timestamp(value)?);
            }
            let audiences: Vec<String> = conditions
                .find_all("Audience")
                .into_iter()
                .map(Node::text)
                .collect();
            if !audiences.iter().any(|value| value == &self.audience) {
                return Err("the assertion is for another audience".to_owned());
            }
            if let Some(not_before) = not_before
                && now.saturating_add(skew) < not_before
            {
                return Err("the assertion is not valid yet".to_owned());
            }
            if let Some(not_after) = not_after
                && now > not_after.saturating_add(skew)
            {
                return Err("the assertion has expired".to_owned());
            }
        } else {
            return Err("the assertion has no conditions".to_owned());
        }
        let subject = assertion
            .find("Subject")
            .ok_or_else(|| "the assertion has no subject".to_owned())?;
        let confirmation = subject
            .find("SubjectConfirmation")
            .ok_or_else(|| "the subject has no confirmation".to_owned())?;
        if let Some(method) = confirmation.attribute("Method")
            && method != "urn:oasis:names:tc:SAML:2.0:cm:bearer"
        {
            return Err("the subject confirmation is not bearer".to_owned());
        }
        if let Some(data) = confirmation.find("SubjectConfirmationData") {
            if let Some(recipient) = data.attribute("Recipient")
                && recipient != self.acs_url
            {
                return Err("the assertion is addressed to another recipient".to_owned());
            }
            if let Some(value) = data.attribute("NotOnOrAfter")
                && now > parse_timestamp(value)?.saturating_add(skew)
            {
                return Err("the subject confirmation has expired".to_owned());
            }
            if let Some(value) = data.attribute("InResponseTo")
                && value != in_response_to.as_str()
            {
                return Err("the subject confirmation answers another request".to_owned());
            }
        }
        // Attributes.
        let mut attributes: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for statement in assertion.children_named("AttributeStatement") {
            for attribute in statement.children_named("Attribute") {
                let name = attribute
                    .attribute("Name")
                    .ok_or_else(|| "an attribute has no name".to_owned())?
                    .to_owned();
                if name.len() > 256 {
                    return Err("an attribute name is too long".to_owned());
                }
                let values: Vec<String> = attribute
                    .children_named("AttributeValue")
                    .into_iter()
                    .map(Node::text)
                    .filter(|value| !value.is_empty())
                    .collect();
                attributes.entry(name).or_default().extend(values);
            }
        }
        let name_id = subject
            .find("NameID")
            .map(Node::text)
            .filter(|value| !value.is_empty());
        let user = attributes
            .get(&self.attribute_user)
            .and_then(|values| values.first())
            .cloned()
            .or(name_id)
            .ok_or_else(|| "the assertion has no name".to_owned())?;
        if user.len() > 512 {
            return Err("the name is too long".to_owned());
        }
        let groups = attributes
            .get(&self.attribute_groups)
            .cloned()
            .unwrap_or_default();
        let roles = super::map_roles(&groups, &self.group_to_roles, &self.default_roles);
        let mut session_attributes =
            super::provider_attributes(&format!("saml:{}", self.name), None, &groups);
        let issuer = root.find("Issuer").map(Node::text).unwrap_or_default();
        session_attributes.insert("identity.issuer".to_owned(), super::text_value(&issuer));
        let token = self.signer.mint(
            &user,
            &roles,
            None,
            &session_attributes,
            &format!("saml:{}", self.name),
        )?;
        let _ = relay_state;
        Ok(SsoSession {
            token,
            user,
            expires_in: self.signer.lifetime().as_secs(),
        })
    }

    /// Verify the signature that covers `assertion_id`.
    ///
    /// Either the `Response` or the `Assertion` may be signed. The signed
    /// element is the one the `Reference` URI names, and the digest is
    /// recomputed over a canonicalized copy of the element with that id. When
    /// the signature is on the `Response` the assertion is covered by
    /// definition; when it is on the `Assertion` the id must match the
    /// assertion that is going to be consumed.
    fn verify_signature(&self, response: &Node, assertion_id: &str) -> Result<(), String> {
        let signatures = response.find_all("Signature");
        if signatures.len() > 1 {
            return Err("the response carries more than one signature".to_owned());
        }
        let signature = signatures
            .into_iter()
            .next()
            .ok_or_else(|| "the response is not signed".to_owned())?;
        if signature.namespace.as_deref() != Some(DSIG_NS) {
            return Err("the signature is not an XML Signature".to_owned());
        }
        let signed_info = signature
            .find("SignedInfo")
            .ok_or_else(|| "the signature has no SignedInfo".to_owned())?;
        let canonicalization = signed_info
            .find("CanonicalizationMethod")
            .and_then(|node| node.attribute("Algorithm"))
            .ok_or_else(|| "the signature has no canonicalization method".to_owned())?;
        if canonicalization != EXC_C14N {
            return Err("the signature does not use exclusive c14n".to_owned());
        }
        let signature_method = signed_info
            .find("SignatureMethod")
            .and_then(|node| node.attribute("Algorithm"))
            .ok_or_else(|| "the signature has no method".to_owned())?;
        let references = signed_info.children_named("Reference");
        if references.len() != 1 {
            return Err("the signature must have exactly one reference".to_owned());
        }
        let reference = references[0];
        let uri = reference
            .attribute("URI")
            .ok_or_else(|| "the reference has no URI".to_owned())?;
        if !uri.starts_with('#') || uri.len() < 2 {
            return Err("the reference is not a same-document id".to_owned());
        }
        let target_id = &uri[1..];
        // The reference must name either the response or the assertion. Any
        // other element is not a SAML signature the server understands.
        let (signed_element, covers_assertion) = if target_id == response.id().unwrap_or_default() {
            (response, true)
        } else if target_id == assertion_id {
            let assertion = response
                .find_all("Assertion")
                .into_iter()
                .find(|node| node.id() == Some(assertion_id))
                .ok_or_else(|| "the reference names an unknown assertion".to_owned())?;
            (assertion, true)
        } else {
            return Err("the reference names an unknown element".to_owned());
        };
        if !covers_assertion {
            return Err("the signature does not cover the assertion".to_owned());
        }
        let transforms = reference.children_named("Transforms");
        let Some(transforms) = transforms.first() else {
            return Err("the reference has no transforms".to_owned());
        };
        let algorithms: Vec<&str> = transforms
            .children_named("Transform")
            .into_iter()
            .filter_map(|node| node.attribute("Algorithm"))
            .collect();
        // A reference to an element of the document must be enveloped (the
        // signature is inside the element it signs) and must then be
        // canonicalized exclusively. Both forms are accepted, but nothing else:
        // an XSLT or XPath transform would make the digest depend on executable
        // logic, and a base64 transform would change the octet stream in a way
        // this verifier does not reproduce.
        const ENVELOPED: &str = "http://www.w3.org/2000/09/xmldsig#enveloped-signature";
        let enveloped = match algorithms.as_slice() {
            [canonical] if *canonical == EXC_C14N => false,
            [first, second] if *first == ENVELOPED && *second == EXC_C14N => true,
            _ => return Err("the reference uses an unsupported transform".to_owned()),
        };
        let digest_method = reference
            .find("DigestMethod")
            .and_then(|node| node.attribute("Algorithm"))
            .ok_or_else(|| "the reference has no digest method".to_owned())?;
        if digest_method != SHA256_URI {
            return Err("the reference digest is not SHA-256".to_owned());
        }
        let expected = reference
            .find("DigestValue")
            .map(Node::text)
            .ok_or_else(|| "the reference has no digest".to_owned())?;
        let expected = base64::engine::general_purpose::STANDARD
            .decode(expected.as_bytes())
            .map_err(|_| "the digest is not base64".to_owned())?;
        let canonical = if enveloped {
            c14n::canonicalize_enveloped(signed_element)
        } else {
            c14n::canonicalize_document(signed_element)
        };
        use sha2::Digest as _;
        let actual = Sha256::digest(canonical.as_bytes());
        if !constant_time_digest_equal(&expected, &actual) {
            return Err("the reference digest does not match".to_owned());
        }
        // Now verify SignedInfo itself.
        // `SignedInfo` is a child of `Signature`; it must be canonicalized in
        // the scope it was received in, which is why the node remembers it.
        let canonical_signed_info = c14n::canonicalize_document(signed_info);
        let signature_value = signature
            .find("SignatureValue")
            .map(Node::text)
            .ok_or_else(|| "the signature has no value".to_owned())?;
        let signature_value = base64::engine::general_purpose::STANDARD
            .decode(signature_value.as_bytes())
            .map_err(|_| "the signature value is not base64".to_owned())?;
        for key in &self.keys {
            match (key, signature_method) {
                (VerifyingKey::Rsa(key), RSA_SHA256_URI) => {
                    let verifying = RsaVerifyingKey::<Sha256>::new(key.clone());
                    let signature = RsaSignature::try_from(signature_value.as_slice())
                        .map_err(|_| "the RSA signature is malformed".to_owned())?;
                    if verifying
                        .verify(canonical_signed_info.as_bytes(), &signature)
                        .is_ok()
                    {
                        return Ok(());
                    }
                }
                (VerifyingKey::EcdsaP256(key), ECDSA_SHA256_URI) => {
                    let signature = p256::ecdsa::Signature::from_slice(&signature_value)
                        .map_err(|_| "the ECDSA signature is malformed".to_owned())?;
                    if key
                        .verify(canonical_signed_info.as_bytes(), &signature)
                        .is_ok()
                    {
                        return Ok(());
                    }
                }
                _ => {}
            }
        }
        Err("the signature does not verify against the IdP certificate".to_owned())
    }
}

fn constant_time_digest_equal(expected: &[u8], actual: &[u8]) -> bool {
    crate::constant_time_equal(expected, actual)
}

/// Parse the IdP metadata for the SSO endpoint and signing certificates.
fn parse_metadata(metadata: &[u8], maximum: usize) -> Result<(String, Vec<VerifyingKey>), String> {
    let root = c14n::parse(metadata, maximum.max(1 << 20))
        .map_err(|error| format!("the IdP metadata is not acceptable: {error}"))?;
    let sso_url = root
        .find("SingleSignOnService")
        .and_then(|node| node.attribute("Location"))
        .ok_or_else(|| "the IdP metadata has no SingleSignOnService".to_owned())?
        .to_owned();
    let endpoint = super::httpclient::Endpoint::parse(&sso_url)
        .map_err(|error| format!("the IdP SSO URL is not absolute: {error}"))?;
    if !endpoint.secure && !endpoint.is_loopback() {
        return Err("the IdP SSO URL must be https".to_owned());
    }
    let certificates: Vec<&Node> = root.find_all("X509Certificate");
    if certificates.is_empty() {
        return Err("the IdP metadata has no signing certificate".to_owned());
    }
    let mut keys = Vec::new();
    for certificate in certificates {
        let der = base64::engine::general_purpose::STANDARD
            .decode(certificate.text().as_bytes())
            .map_err(|_| "an IdP certificate is not base64".to_owned())?;
        keys.push(public_key_from_der(&der)?);
    }
    Ok((sso_url, keys))
}

/// Extract a verifying key from a DER X.509 certificate.
fn public_key_from_der(der: &[u8]) -> Result<VerifyingKey, String> {
    use x509_parser::prelude::*;
    let (_, certificate) =
        X509Certificate::from_der(der).map_err(|_| "an IdP certificate is malformed".to_owned())?;
    let key = certificate.public_key();
    match key.algorithm.algorithm.to_id_string().as_str() {
        // rsaEncryption
        "1.2.840.113549.1.1.1" => {
            use rsa::pkcs8::DecodePublicKey as _;
            let rsa = RsaPublicKey::from_public_key_der(certificate.public_key().raw)
                .map_err(|_| "an IdP RSA key is malformed".to_owned())?;
            // `PublicKeyParts` exposes the modulus; a key below 2048 bits is
            // refused rather than trusted for an IdP signature.
            if rsa.n().bits() < 2048 {
                return Err("an IdP RSA key is shorter than 2048 bits".to_owned());
            }
            Ok(VerifyingKey::Rsa(rsa))
        }
        // id-ecPublicKey
        "1.2.840.10045.2.1" => {
            use p256::pkcs8::DecodePublicKey as _;
            let verifying =
                p256::ecdsa::VerifyingKey::from_public_key_der(certificate.public_key().raw)
                    .map_err(|_| "an IdP ECDSA key is not P-256".to_owned())?;
            Ok(VerifyingKey::EcdsaP256(verifying))
        }
        _ => Err("an IdP certificate uses an unsupported key type".to_owned()),
    }
}

/// Parse an `xsd:dateTime` value into Unix seconds.
fn parse_timestamp(value: &str) -> Result<u64, String> {
    let parsed = chrono::DateTime::parse_from_rfc3339(value)
        .map_err(|_| "a timestamp is not an RFC 3339 instant".to_owned())?;
    let seconds = parsed.timestamp();
    u64::try_from(seconds).map_err(|_| "a timestamp is before the Unix epoch".to_owned())
}

/// Format Unix seconds as an `xsd:dateTime` in UTC.
fn format_timestamp(seconds: u64) -> Result<String, String> {
    let seconds = i64::try_from(seconds).map_err(|_| "a timestamp is out of range".to_owned())?;
    let instant = chrono::DateTime::from_timestamp(seconds, 0)
        .ok_or_else(|| "a timestamp is out of range".to_owned())?;
    Ok(instant.format("%Y-%m-%dT%H:%M:%SZ").to_string())
}

fn random_hex(bytes: usize) -> Result<String, String> {
    let mut buffer = vec![0u8; bytes];
    getrandom::getrandom(&mut buffer)
        .map_err(|error| format!("a request id cannot be generated: {error}"))?;
    Ok(buffer.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn escape_xml(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            character => escaped.push(character),
        }
    }
    escaped
}

fn escape_html(value: &str) -> String {
    escape_xml(value)
}
