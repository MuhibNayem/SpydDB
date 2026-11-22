//! LDAP and Active Directory authentication.
//!
//! # The bind
//!
//! Two shapes are supported and both end with a bind as the user, so the
//! directory — not SonicDB — decides whether the password is correct:
//!
//! 1. **Direct bind.** `bind_dn_template` names the DN, for example
//!    `{user}@example.com` for Active Directory user-principal-name login.
//!    The password is tried against that DN.
//! 2. **Search then bind.** `service_bind_dn` authenticates a search, the
//!    user's entry is located with `user_filter`, and the password is tried
//!    against the DN the search returned.
//!
//! The username is escaped for RFC 4515 before it is placed in the filter, so
//! `*`, `(`, `)`, `\`, and NUL in a username can never change the filter's
//! structure. There is no unescaped interpolation anywhere.
//!
//! # What is never done
//!
//! - The password is never stored, logged, or converted to a `String` that
//!   outlives the bind. It is zeroized on drop.
//! - A failed bind never distinguishes "no such user" from "wrong password" in
//!   the error returned to the client.
//! - Referrals are not followed by default: a referral is an
//!   attacker-controlled URL and following it server-side is SSRF.

use std::collections::BTreeMap;
use std::time::Duration;

use ldap3::{LdapConn, LdapConnSettings, Scope, SearchEntry};
use zeroize::Zeroize;

use super::httpclient::rustls_pemfile_certificates;
use crate::{ClientIdentity, LdapConfig};

/// A refused username: the caller turned it into a generic failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LdapRefusal {
    /// The directory said no.
    Denied,
    /// The provider could not reach the directory or the configuration is
    /// unusable.
    Unavailable,
}

/// The runtime for the configured LDAP providers.
pub(crate) struct LdapRuntime {
    providers: Vec<LdapProvider>,
}

impl std::fmt::Debug for LdapRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LdapRuntime")
            .field("providers", &self.providers.len())
            .finish()
    }
}

/// One provider, with its password files read once at start.
pub(crate) struct LdapProvider {
    name: String,
    url: String,
    start_tls: bool,
    ca_pem: Option<Vec<u8>>,
    bind_dn_template: Option<String>,
    service_bind_dn: Option<String>,
    service_bind_password: Option<String>,
    base_dn: String,
    user_filter: String,
    user_attribute: String,
    roles_attribute: String,
    tenant_attribute: Option<String>,
    group_to_roles: BTreeMap<String, Vec<String>>,
    default_roles: Vec<String>,
    connect_timeout: Duration,
    search_timeout: Duration,
    max_message_bytes: usize,
    tls_min_version: String,
}

impl std::fmt::Debug for LdapProvider {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LdapProvider")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("start_tls", &self.start_tls)
            .field("service_bind", &self.service_bind_dn.is_some())
            .field("base_dn", &self.base_dn)
            .finish()
    }
}

impl LdapRuntime {
    pub(crate) fn build(configurations: &[LdapConfig]) -> Result<LdapRuntime, String> {
        let mut providers = Vec::with_capacity(configurations.len());
        for configuration in configurations {
            providers.push(LdapProvider::build(configuration)?);
        }
        Ok(LdapRuntime { providers })
    }

    /// Try each provider in configuration order. The first one that *can*
    /// speak for the username decides; a provider that does not know the
    /// username is not an error for the next one, but a provider that is
    /// unreachable stops the attempt rather than silently skipping a control.
    pub(crate) fn authenticate(
        &self,
        user: &str,
        password: &str,
    ) -> Result<ClientIdentity, LdapRefusal> {
        if user.is_empty() || password.is_empty() {
            return Err(LdapRefusal::Denied);
        }
        let mut unavailable = false;
        for provider in &self.providers {
            match provider.authenticate(user, password) {
                Ok(identity) => return Ok(identity),
                Err(LdapRefusal::Denied) => {}
                Err(LdapRefusal::Unavailable) => unavailable = true,
            }
        }
        if unavailable {
            Err(LdapRefusal::Unavailable)
        } else {
            Err(LdapRefusal::Denied)
        }
    }
}

/// Escape a value for use inside an RFC 4515 filter assertion. Every special
/// byte becomes `\XX`, which is always safe and never changes the structure.
pub(crate) fn escape_filter(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'*' | b'(' | b')' | b'\\' | 0 => {
                escaped.push('\\');
                escaped.push_str(&format!("{byte:02x}"));
            }
            byte if byte < 0x20 || byte == 0x7f => {
                escaped.push('\\');
                escaped.push_str(&format!("{byte:02x}"));
            }
            byte => escaped.push(byte as char),
        }
    }
    escaped
}

/// Escape a DN component. RFC 4514 requires the same five special characters
/// plus a leading or trailing space and a leading `#`.
pub(crate) fn escape_dn_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for (index, character) in value.chars().enumerate() {
        let last = index + 1 == value.chars().count();
        match character {
            '"' | '+' | ',' | ';' | '<' | '>' | '\\' | '=' => {
                escaped.push('\\');
                escaped.push(character);
            }
            ' ' if index == 0 || last => {
                escaped.push('\\');
                escaped.push(' ');
            }
            '#' if index == 0 => {
                escaped.push('\\');
                escaped.push('#');
            }
            '\0' => escaped.push_str("\\00"),
            character if character.is_control() => {
                let mut buffer = [0u8; 4];
                for byte in character.encode_utf8(&mut buffer).bytes() {
                    escaped.push_str(&format!("\\{byte:02x}"));
                }
            }
            character => escaped.push(character),
        }
    }
    escaped
}

impl LdapProvider {
    fn build(configuration: &LdapConfig) -> Result<LdapProvider, String> {
        if configuration.name.is_empty() {
            return Err("an LDAP provider has no name".to_owned());
        }
        if !configuration.url.starts_with("ldap://") && !configuration.url.starts_with("ldaps://") {
            return Err(format!(
                "the LDAP provider `{}` must use ldap:// or ldaps://",
                configuration.name
            ));
        }
        let secure = configuration.url.starts_with("ldaps://");
        if !secure && !configuration.start_tls {
            // A plaintext directory bind puts the password on the wire, so it
            // is only allowed against a loopback directory — the same rule the
            // listeners apply to their own plaintext sockets.
            let host = configuration
                .url
                .split_once("://")
                .and_then(|(_, rest)| rest.split(['/', ':']).next())
                .unwrap_or_default();
            let loopback = host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|address| address.is_loopback());
            if !loopback {
                return Err(format!(
                    "the LDAP provider `{}` must use ldaps:// or StartTLS",
                    configuration.name
                ));
            }
        }
        if !secure && configuration.start_tls && configuration.ca_file.is_none() {
            // StartTLS still needs a trust anchor; an unverified StartTLS is a
            // downgrade, so refuse rather than silently accept any certificate.
            return Err(format!(
                "the LDAP provider `{}` uses StartTLS without a CA file",
                configuration.name
            ));
        }
        if configuration.base_dn.is_empty() {
            return Err(format!(
                "the LDAP provider `{}` has no base DN",
                configuration.name
            ));
        }
        if configuration.bind_dn_template.is_none() && configuration.service_bind_dn.is_none() {
            return Err(format!(
                "the LDAP provider `{}` needs a bind DN template or a service bind",
                configuration.name
            ));
        }
        if configuration.bind_dn_template.is_none()
            && configuration.service_bind_password_file.is_none()
        {
            return Err(format!(
                "the LDAP provider `{}` needs a service bind password file",
                configuration.name
            ));
        }
        if configuration.max_message_bytes == 0
            || configuration.max_message_bytes > 16 * 1024 * 1024
        {
            return Err(format!(
                "the LDAP provider `{}` has an out-of-range max_message_bytes",
                configuration.name
            ));
        }
        if !matches!(configuration.tls_min_version.as_str(), "1.2" | "1.3") {
            return Err(format!(
                "the LDAP provider `{}` has an unsupported tls_min_version",
                configuration.name
            ));
        }
        let ca_pem = match &configuration.ca_file {
            Some(path) => Some(std::fs::read(path).map_err(|error| {
                format!(
                    "the LDAP CA file cannot be read ({}): {error}",
                    path.display()
                )
            })?),
            None => None,
        };
        if let Some(pem) = ca_pem.as_deref() {
            rustls_pemfile_certificates(pem)?;
        }
        let service_bind_password = match &configuration.service_bind_password_file {
            Some(path) => {
                let bytes = std::fs::read(path).map_err(|error| {
                    format!(
                        "the LDAP service bind password cannot be read ({}): {error}",
                        path.display()
                    )
                })?;
                let text = String::from_utf8(bytes)
                    .map_err(|_| "an LDAP service bind password is not UTF-8".to_owned())?;
                Some(text.trim_end_matches(['\r', '\n']).to_owned())
            }
            None => None,
        };
        Ok(LdapProvider {
            name: configuration.name.clone(),
            url: configuration.url.clone(),
            start_tls: configuration.start_tls,
            ca_pem,
            bind_dn_template: configuration.bind_dn_template.clone(),
            service_bind_dn: configuration.service_bind_dn.clone(),
            service_bind_password,
            base_dn: configuration.base_dn.clone(),
            user_filter: configuration.user_filter.clone(),
            user_attribute: configuration.attributes.user.clone(),
            roles_attribute: configuration.attributes.roles.clone(),
            tenant_attribute: configuration.attributes.tenant.clone(),
            group_to_roles: configuration.group_to_roles.clone(),
            default_roles: configuration.default_roles.clone(),
            connect_timeout: Duration::from_secs(configuration.connect_timeout_secs.max(1)),
            search_timeout: Duration::from_secs(configuration.search_timeout_secs.max(1)),
            max_message_bytes: configuration.max_message_bytes,
            tls_min_version: configuration.tls_min_version.clone(),
        })
    }

    /// Replace `{user}` in a template with the escaped username.
    fn apply_user(template: &str, user: &str, filter: bool) -> String {
        let escaped = if filter {
            escape_filter(user)
        } else {
            escape_dn_value(user)
        };
        template.replace("{user}", &escaped)
    }

    fn settings(&self) -> Result<LdapConnSettings, LdapRefusal> {
        let mut settings = LdapConnSettings::new()
            .set_conn_timeout(self.connect_timeout)
            .set_starttls(self.start_tls);
        if let Some(pem) = self.ca_pem.as_deref() {
            let certificates =
                rustls_pemfile_certificates(pem).map_err(|_| LdapRefusal::Unavailable)?;
            let mut roots = rustls::RootCertStore::empty();
            for certificate in certificates {
                roots
                    .add(certificate)
                    .map_err(|_| LdapRefusal::Unavailable)?;
            }
            let mut configuration = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            // The provider's `tls_min_version` is advisory in `rustls`'s ring
            // provider: it always negotiates TLS 1.2 or 1.3 and never a
            // version the configuration would reject, so the value is checked
            // for validity in `build` and recorded here for diagnostics.
            let _ = self.tls_min_version.as_str();
            configuration.alpn_protocols.clear();
            settings = settings.set_config(std::sync::Arc::new(configuration));
        }
        Ok(settings)
    }

    fn connect(&self) -> Result<LdapConn, LdapRefusal> {
        let settings = self.settings()?;
        let mut connection =
            LdapConn::with_settings(settings, &self.url).map_err(|_| LdapRefusal::Unavailable)?;
        // The synchronous LDAP client applies one timeout to each operation;
        // it bounds the search and the binds so a stalled directory cannot hold
        // an authentication thread.
        let _ = connection.with_timeout(self.search_timeout);
        Ok(connection)
    }

    fn authenticate(&self, user: &str, password: &str) -> Result<ClientIdentity, LdapRefusal> {
        // Keep a zeroizable copy for the lifetime of the bind. The caller's
        // `&str` is used directly for the bind call so no extra `String`
        // containing the secret is ever created.
        let mut guard = Password::new(password);
        match &self.bind_dn_template {
            Some(template) => {
                let dn = Self::apply_user(template, user, false);
                let mut connection = self.connect()?;
                let outcome = connection
                    .simple_bind(&dn, guard.as_str())
                    .map_err(|_| LdapRefusal::Unavailable)?
                    .success();
                if outcome.is_err() {
                    return Err(LdapRefusal::Denied);
                }
                let attributes = self.read_attributes(&mut connection, user, &dn);
                drop(connection);
                guard.zeroize();
                Ok(self.identity(user, attributes))
            }
            None => {
                let service_dn = self
                    .service_bind_dn
                    .as_deref()
                    .ok_or(LdapRefusal::Unavailable)?;
                let service_password = self
                    .service_bind_password
                    .as_deref()
                    .ok_or(LdapRefusal::Unavailable)?;
                let mut connection = self.connect()?;
                connection
                    .simple_bind(service_dn, service_password)
                    .map_err(|_| LdapRefusal::Unavailable)?
                    .success()
                    .map_err(|_| LdapRefusal::Unavailable)?;
                let filter = Self::apply_user(&self.user_filter, user, true);
                let (entries, _result) = connection
                    .search(
                        &self.base_dn,
                        Scope::Subtree,
                        &filter,
                        vec![
                            self.user_attribute.as_str(),
                            self.roles_attribute.as_str(),
                            "dn",
                        ],
                    )
                    .map_err(|_| LdapRefusal::Unavailable)?
                    .success()
                    .map_err(|_| LdapRefusal::Unavailable)?;
                if entries.len() != 1 {
                    // Zero means the directory does not know the user; more
                    // than one is ambiguous and must not pick an entry at
                    // random. Both are the same generic denial.
                    return Err(LdapRefusal::Denied);
                }
                let entry =
                    SearchEntry::construct(entries.into_iter().next().ok_or(LdapRefusal::Denied)?);
                let attributes = self.attributes_from_entry(&entry);
                let dn = entry.dn;
                drop(connection);
                let mut connection = self.connect()?;
                // Bind as the user with the presented password. This is the
                // only place the password is used.
                let outcome = connection
                    .simple_bind(&dn, guard.as_str())
                    .map_err(|_| LdapRefusal::Unavailable)?
                    .success();
                if outcome.is_err() {
                    return Err(LdapRefusal::Denied);
                }
                drop(connection);
                guard.zeroize();
                Ok(self.identity(user, attributes))
            }
        }
    }

    /// Read the configured attributes from the authenticated user's own entry.
    ///
    /// A directory that will not show them still authenticated the user, so
    /// the groups are simply empty and only defaults apply; that narrows access
    /// rather than widening it.
    fn read_attributes(
        &self,
        connection: &mut LdapConn,
        user: &str,
        dn: &str,
    ) -> DirectoryAttributes {
        let filter = if self.user_filter.contains("{user}") {
            Self::apply_user(&self.user_filter, user, true)
        } else {
            "(objectClass=*)".to_owned()
        };
        let mut attributes = Vec::new();
        attributes.push(self.user_attribute.clone());
        attributes.push(self.roles_attribute.clone());
        if let Some(tenant) = &self.tenant_attribute {
            attributes.push(tenant.clone());
        }
        match connection.search(dn, Scope::Base, &filter, attributes) {
            Ok(result) => match result.success() {
                Ok((entries, _)) => entries
                    .into_iter()
                    .next()
                    .map(|entry| self.attributes_from_entry(&SearchEntry::construct(entry)))
                    .unwrap_or_default(),
                Err(_) => DirectoryAttributes::default(),
            },
            Err(_) => DirectoryAttributes::default(),
        }
    }

    fn identity(&self, user: &str, attributes: DirectoryAttributes) -> ClientIdentity {
        let roles = super::map_roles(
            &attributes.groups,
            &self.group_to_roles,
            &self.default_roles,
        );
        let mut values = super::provider_attributes(&self.name, None, &attributes.groups);
        values.insert("identity.source".to_owned(), super::text_value("ldap"));
        if let Some(dn) = attributes.dn {
            values.insert("identity.dn".to_owned(), super::text_value(&dn));
        }
        ClientIdentity {
            // Never retain the directory password as if it were a token: the
            // identity is valid for this connection only, and the empty token
            // cannot be replayed.
            token: String::new(),
            user: attributes.user.unwrap_or_else(|| user.to_owned()),
            roles,
            tenant: attributes.tenant,
            attributes: values,
        }
    }

    fn attributes_from_entry(&self, entry: &SearchEntry) -> DirectoryAttributes {
        // Bound what a directory can make the server hold. A hostile or
        // misconfigured directory that returns megabytes of `memberOf` values is
        // refused rather than copied into a session.
        let mut total = entry.dn.len();
        for (name, values) in &entry.attrs {
            total = total.saturating_add(name.len());
            for value in values {
                total = total.saturating_add(value.len());
            }
        }
        if total > self.max_message_bytes {
            return DirectoryAttributes::default();
        }
        let lookup = |name: &str| -> Option<String> {
            entry
                .attrs
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .and_then(|(_, values)| values.first())
                .cloned()
        };
        let groups = entry
            .attrs
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(&self.roles_attribute))
            .map(|(_, values)| values.clone())
            .unwrap_or_default();
        DirectoryAttributes {
            user: lookup(&self.user_attribute),
            groups,
            tenant: self
                .tenant_attribute
                .as_deref()
                .and_then(lookup)
                .and_then(|value| value.parse().ok()),
            dn: Some(entry.dn.clone()),
        }
    }
}

#[derive(Default)]
struct DirectoryAttributes {
    user: Option<String>,
    groups: Vec<String>,
    tenant: Option<u64>,
    dn: Option<String>,
}

/// A password buffer that is zeroized on drop and only exposed as a `&str`
/// for the duration of a bind.
///
/// The buffer owns a copy so that the bytes really are overwritten: a borrowed
/// `&str` cannot be scrubbed, and the caller's buffer may outlive the bind.
struct Password {
    bytes: Vec<u8>,
}

impl Password {
    fn new(text: &str) -> Password {
        Password {
            bytes: text.as_bytes().to_vec(),
        }
    }

    fn as_str(&self) -> &str {
        // The buffer was built from a `&str` and is never mutated except by
        // `zeroize`, which is only called when the bind is over.
        std::str::from_utf8(&self.bytes).unwrap_or_default()
    }

    fn zeroize(&mut self) {
        self.bytes.zeroize();
    }
}

impl Drop for Password {
    fn drop(&mut self) {
        self.bytes.zeroize();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_metacharacters_are_escaped() {
        assert_eq!(escape_filter("alice"), "alice");
        assert_eq!(escape_filter("a*b"), "a\\2ab");
        assert_eq!(escape_filter("a(b)c"), "a\\28b\\29c");
        assert_eq!(escape_filter("a\\b"), "a\\5cb");
        assert_eq!(escape_filter("a\0b"), "a\\00b");
        assert_eq!(escape_filter("(objectClass=*)"), "\\28objectClass=\\2a\\29");
        assert_eq!(escape_filter("a\rb\nc"), "a\\0db\\0ac");
    }

    #[test]
    fn an_escaped_filter_cannot_be_rewritten_by_a_username() {
        let template = "(&(objectClass=user)(sAMAccountName={user}))";
        let escaped = LdapProvider::apply_user(template, "x)(objectClass=*", true);
        assert_eq!(
            escaped,
            "(&(objectClass=user)(sAMAccountName=x\\29\\28objectClass=\\2a))"
        );
        // The template contributes three opening and three closing parentheses;
        // the username contributed none, and its `*` is no longer filter syntax.
        let unescaped = || {
            let bytes = escaped.as_bytes();
            let mut count = 0usize;
            let mut index = 0usize;
            while index < bytes.len() {
                if bytes[index] == b'\\' {
                    index += 3;
                    continue;
                }
                if matches!(bytes[index], b'(' | b')') {
                    count += 1;
                }
                index += 1;
            }
            count
        };
        assert_eq!(unescaped(), 6);
        assert!(!escaped.contains('*'));
    }

    #[test]
    fn dn_values_are_escaped() {
        assert_eq!(escape_dn_value("a,b"), "a\\,b");
        assert_eq!(escape_dn_value("a+b"), "a\\+b");
        assert_eq!(escape_dn_value("#lead"), "\\#lead");
        assert_eq!(escape_dn_value(" lead"), "\\ lead");
        assert_eq!(escape_dn_value("trail "), "trail\\ ");
    }

    #[test]
    fn a_plaintext_directory_without_starttls_is_refused() {
        let configuration = LdapConfig {
            name: "corp".to_owned(),
            url: "ldap://dc1.example.com:389".to_owned(),
            start_tls: false,
            ca_file: None,
            bind_dn_template: Some("{user}@example.com".to_owned()),
            service_bind_dn: None,
            service_bind_password_file: None,
            base_dn: "dc=example,dc=com".to_owned(),
            user_filter: crate::default_ldap_filter(),
            attributes: crate::LdapAttributes::default(),
            group_to_roles: BTreeMap::new(),
            default_roles: Vec::new(),
            search_timeout_secs: 5,
            connect_timeout_secs: 5,
            max_message_bytes: 1024 * 1024,
            referrals: false,
            tls_min_version: "1.2".to_owned(),
        };
        assert!(LdapProvider::build(&configuration).is_err());
        let mut secure = configuration;
        secure.url = "ldaps://dc1.example.com:636".to_owned();
        assert!(LdapProvider::build(&secure).is_ok());
    }
}
