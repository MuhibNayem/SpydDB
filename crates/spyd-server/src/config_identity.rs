//! Validation of the `identity` configuration section.
//!
//! The rule is that a configuration which cannot possibly work, or which would
//! silently weaken a control, is refused at load time rather than at first
//! login. Every message names the field, never a value, so an error log cannot
//! leak a secret.

use std::collections::BTreeSet;
use std::path::Path;

use spyd_core::config::Environment;
use spyd_core::{SpydError, SpydResult};

use crate::IdentityConfig;
use crate::identity::httpclient::Endpoint;
use crate::identity::jwt::parse_algorithm;

/// Validate the identity section for `environment`.
pub(crate) fn validate(
    identity: &IdentityConfig,
    environment: Environment,
    check_files: bool,
) -> SpydResult<()> {
    let production = environment == Environment::Production;
    validate_realm(identity)?;
    validate_jwt(identity, production, check_files)?;
    validate_minted(identity, check_files)?;
    validate_oidc(identity, production, check_files)?;
    validate_saml(identity, production, check_files)?;
    validate_ldap(identity, production, check_files)?;
    validate_kerberos(identity, check_files)?;
    Ok(())
}

fn invalid(message: impl Into<String>) -> SpydError {
    SpydError::InvalidArgument(message.into())
}

fn validate_realm(identity: &IdentityConfig) -> SpydResult<()> {
    if let Some(minted) = &identity.minted
        && minted.audience.is_empty()
        && identity.realm.is_empty()
    {
        return Err(invalid(
            "`identity.minted.audience` and `identity.realm` are both empty",
        ));
    }
    Ok(())
}

fn validate_jwt(identity: &IdentityConfig, production: bool, check_files: bool) -> SpydResult<()> {
    let Some(jwt) = &identity.jwt else {
        return Ok(());
    };
    if jwt.issuer.trim().is_empty() {
        return Err(invalid("`identity.jwt.issuer` is empty"));
    }
    if jwt.audience.trim().is_empty() {
        return Err(invalid("`identity.jwt.audience` is empty"));
    }
    if jwt.algorithms.is_empty() {
        return Err(invalid("`identity.jwt.algorithms` is empty"));
    }
    let mut hmac = false;
    let mut asymmetric = false;
    for name in &jwt.algorithms {
        if name.trim().eq_ignore_ascii_case("none") {
            return Err(invalid("`identity.jwt.algorithms` may not contain `none`"));
        }
        let algorithm = parse_algorithm(name)
            .map_err(|error| invalid(format!("`identity.jwt.algorithms`: {error}")))?;
        if matches!(
            algorithm,
            jsonwebtoken::Algorithm::HS256
                | jsonwebtoken::Algorithm::HS384
                | jsonwebtoken::Algorithm::HS512
        ) {
            hmac = true;
        } else {
            asymmetric = true;
        }
    }
    if hmac && (jwt.jwks_file.is_some() || jwt.jwks_url.is_some()) {
        return Err(invalid(
            "`identity.jwt` may not combine an HMAC algorithm with a JWK set",
        ));
    }
    if hmac && jwt.hmac_secret_file.is_none() {
        return Err(invalid(
            "`identity.jwt` allows HS* but has no `hmac_secret_file`",
        ));
    }
    if let Some(path) = &jwt.hmac_secret_file {
        require_file(path, "`identity.jwt.hmac_secret_file`", check_files)?;
    }
    if let Some(path) = &jwt.jwks_file {
        require_file(path, "`identity.jwt.jwks_file`", check_files)?;
    }
    if let Some(path) = &jwt.jwks_ca_file {
        require_file(path, "`identity.jwt.jwks_ca_file`", check_files)?;
    }
    if let Some(url) = &jwt.jwks_url {
        let endpoint = Endpoint::parse(url)
            .map_err(|error| invalid(format!("`identity.jwt.jwks_url` is not a URL: {error}")))?;
        if !endpoint.secure && !endpoint.is_loopback() {
            return Err(invalid(
                "`identity.jwt.jwks_url` must be https unless it is a loopback address",
            ));
        }
        if production && !endpoint.secure && !endpoint.is_loopback() {
            return Err(invalid(
                "a production `identity.jwt.jwks_url` must be https",
            ));
        }
    }
    if asymmetric && jwt.jwks_file.is_none() && jwt.jwks_url.is_none() {
        return Err(invalid(
            "`identity.jwt` allows an asymmetric algorithm but has no key source",
        ));
    }
    if jwt.max_token_bytes == 0 || jwt.max_token_bytes > 1024 * 1024 {
        return Err(invalid(
            "`identity.jwt.max_token_bytes` must be between 1 and 1048576",
        ));
    }
    if jwt.claim_user.trim().is_empty() {
        return Err(invalid("`identity.jwt.claim_user` is empty"));
    }
    if jwt.claim_roles.trim().is_empty() {
        return Err(invalid("`identity.jwt.claim_roles` is empty"));
    }
    if jwt.clock_skew_secs > 600 {
        return Err(invalid(
            "`identity.jwt.clock_skew_secs` must not exceed 600",
        ));
    }
    validate_role_names(&jwt.default_roles, "`identity.jwt.default_roles`")?;
    for (group, roles) in &jwt.claim_groups_to_roles {
        if group.trim().is_empty() {
            return Err(invalid(
                "`identity.jwt.claim_groups_to_roles` has an empty group name",
            ));
        }
        validate_role_names(roles, "`identity.jwt.claim_groups_to_roles`")?;
    }
    Ok(())
}

fn validate_minted(identity: &IdentityConfig, check_files: bool) -> SpydResult<()> {
    if let Some(minted) = &identity.minted {
        let audience = if minted.audience.is_empty() {
            &identity.realm
        } else {
            &minted.audience
        };
        if audience.trim().is_empty() {
            return Err(invalid("`identity.minted.audience` is empty"));
        }
        if minted.lifetime_secs == 0 || minted.lifetime_secs > 86_400 {
            return Err(invalid(
                "`identity.minted.lifetime_secs` must be between 1 and 86400",
            ));
        }
        if let Some(path) = &minted.key_file {
            require_file(path, "`identity.minted.key_file`", check_files)?;
            if check_files {
                let bytes = std::fs::metadata(path).map_err(|error| {
                    invalid(format!(
                        "`identity.minted.key_file` cannot be inspected: {error}"
                    ))
                })?;
                if bytes.len() < 32 {
                    return Err(invalid(
                        "`identity.minted.key_file` must hold at least 32 bytes",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn validate_oidc(
    identity: &IdentityConfig,
    production: bool,
    check_files: bool,
) -> SpydResult<()> {
    if identity.oidc.is_empty() {
        return Ok(());
    }
    if identity.minted.is_none() {
        return Err(invalid(
            "an OIDC provider needs the `identity.minted` section to issue sessions",
        ));
    }
    let mut names = BTreeSet::new();
    for provider in &identity.oidc {
        if provider.name.trim().is_empty() {
            return Err(invalid("an OIDC provider has an empty name"));
        }
        if !names.insert(provider.name.as_str()) {
            return Err(invalid(format!(
                "the OIDC provider name `{}` is used twice",
                provider.name
            )));
        }
        if provider.client_id.trim().is_empty() {
            return Err(invalid(format!(
                "the OIDC provider `{}` has an empty client id",
                provider.name
            )));
        }
        if provider.issuer.trim().is_empty() {
            return Err(invalid(format!(
                "the OIDC provider `{}` has an empty issuer",
                provider.name
            )));
        }
        let issuer = Endpoint::parse(&provider.issuer).map_err(|error| {
            invalid(format!(
                "the OIDC provider `{}` issuer is not a URL: {error}",
                provider.name
            ))
        })?;
        if production && !issuer.secure {
            return Err(invalid(format!(
                "the OIDC provider `{}` issuer must be https in production",
                provider.name
            )));
        }
        let redirect = Endpoint::parse(&provider.redirect_url).map_err(|error| {
            invalid(format!(
                "the OIDC provider `{}` redirect is not absolute: {error}",
                provider.name
            ))
        })?;
        if !redirect.secure && !redirect.is_loopback() {
            return Err(invalid(format!(
                "the OIDC provider `{}` redirect must be https unless it is loopback",
                provider.name
            )));
        }
        if let Some(path) = &provider.client_secret_file {
            require_file(path, "an OIDC client secret", check_files)?;
        }
        if let Some(path) = &provider.ca_file {
            require_file(path, "an OIDC CA file", check_files)?;
        }
        for (label, url) in [
            ("authorization_endpoint", &provider.authorization_endpoint),
            ("token_endpoint", &provider.token_endpoint),
            ("jwks_uri", &provider.jwks_uri),
        ] {
            if let Some(url) = url {
                let endpoint = Endpoint::parse(url).map_err(|error| {
                    invalid(format!(
                        "the OIDC provider `{}` {label} is not a URL: {error}",
                        provider.name
                    ))
                })?;
                if !endpoint.secure && !endpoint.is_loopback() {
                    return Err(invalid(format!(
                        "the OIDC provider `{}` {label} must be https",
                        provider.name
                    )));
                }
            }
        }
        if provider.state_ttl_secs == 0 || provider.state_ttl_secs > 3600 {
            return Err(invalid(format!(
                "the OIDC provider `{}` state_ttl_secs must be between 1 and 3600",
                provider.name
            )));
        }
        if provider.claim_user.trim().is_empty() {
            return Err(invalid(format!(
                "the OIDC provider `{}` has an empty claim_user",
                provider.name
            )));
        }
        validate_role_names(
            &provider.default_roles,
            "an OIDC provider's `default_roles`",
        )?;
        for roles in provider.claim_groups_to_roles.values() {
            validate_role_names(roles, "an OIDC provider's `claim_groups_to_roles`")?;
        }
    }
    Ok(())
}

fn validate_saml(
    identity: &IdentityConfig,
    production: bool,
    check_files: bool,
) -> SpydResult<()> {
    if identity.saml.is_empty() {
        return Ok(());
    }
    if identity.minted.is_none() {
        return Err(invalid(
            "a SAML provider needs the `identity.minted` section to issue sessions",
        ));
    }
    let mut names = BTreeSet::new();
    for provider in &identity.saml {
        if provider.name.trim().is_empty() {
            return Err(invalid("a SAML provider has an empty name"));
        }
        if !names.insert(provider.name.as_str()) {
            return Err(invalid(format!(
                "the SAML provider name `{}` is used twice",
                provider.name
            )));
        }
        if provider.sp_entity_id.trim().is_empty() {
            return Err(invalid(format!(
                "the SAML provider `{}` has an empty SP entity id",
                provider.name
            )));
        }
        require_file(
            &provider.idp_metadata_file,
            "SAML IdP metadata",
            check_files,
        )?;
        let acs = Endpoint::parse(&provider.acs_url).map_err(|error| {
            invalid(format!(
                "the SAML provider `{}` ACS URL is not absolute: {error}",
                provider.name
            ))
        })?;
        if !acs.secure && !acs.is_loopback() {
            return Err(invalid(format!(
                "the SAML provider `{}` ACS URL must be https unless it is loopback",
                provider.name
            )));
        }
        if production && !acs.secure {
            return Err(invalid(format!(
                "the SAML provider `{}` ACS URL must be https in production",
                provider.name
            )));
        }
        if provider.attribute_user.trim().is_empty() {
            return Err(invalid(format!(
                "the SAML provider `{}` has an empty attribute_user",
                provider.name
            )));
        }
        if provider.max_response_bytes == 0 || provider.max_response_bytes > 16 * 1024 * 1024 {
            return Err(invalid(format!(
                "the SAML provider `{}` has an out-of-range max_response_bytes",
                provider.name
            )));
        }
        if provider.request_ttl_secs == 0 || provider.request_ttl_secs > 3600 {
            return Err(invalid(format!(
                "the SAML provider `{}` request_ttl_secs must be between 1 and 3600",
                provider.name
            )));
        }
        if provider.allowed_clock_skew_secs > 600 {
            return Err(invalid(format!(
                "the SAML provider `{}` allowed_clock_skew_secs must not exceed 600",
                provider.name
            )));
        }
        validate_role_names(&provider.default_roles, "a SAML provider's `default_roles`")?;
    }
    Ok(())
}

fn validate_ldap(
    identity: &IdentityConfig,
    production: bool,
    check_files: bool,
) -> SpydResult<()> {
    if identity.ldap.is_empty() {
        return Ok(());
    }
    let mut names = BTreeSet::new();
    for provider in &identity.ldap {
        if provider.name.trim().is_empty() {
            return Err(invalid("an LDAP provider has an empty name"));
        }
        if !names.insert(provider.name.as_str()) {
            return Err(invalid(format!(
                "the LDAP provider name `{}` is used twice",
                provider.name
            )));
        }
        let secure = provider.url.starts_with("ldaps://");
        if !secure && !provider.url.starts_with("ldap://") {
            return Err(invalid(format!(
                "the LDAP provider `{}` must use ldap:// or ldaps://",
                provider.name
            )));
        }
        if !secure && !provider.start_tls {
            // Plaintext is only tolerable against a loopback directory, exactly
            // as the server's own listeners treat a loopback bind.
            let host = provider
                .url
                .split_once("://")
                .and_then(|(_, rest)| rest.split(['/', ':']).next())
                .unwrap_or_default();
            let loopback = host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|address| address.is_loopback());
            if !loopback {
                return Err(invalid(format!(
                    "the LDAP provider `{}` must use ldaps:// or StartTLS",
                    provider.name
                )));
            }
        }
        if !secure && provider.start_tls && provider.ca_file.is_none() {
            return Err(invalid(format!(
                "the LDAP provider `{}` needs a CA file for StartTLS",
                provider.name
            )));
        }
        if production && !secure && !provider.start_tls {
            return Err(invalid(format!(
                "a production LDAP provider `{}` needs TLS",
                provider.name
            )));
        }
        let endpoint = Endpoint::parse(&provider.url).map_err(|error| {
            invalid(format!(
                "the LDAP provider `{}` URL is not valid: {error}",
                provider.name
            ))
        })?;
        if endpoint.path != "/" {
            return Err(invalid(format!(
                "the LDAP provider `{}` URL must not carry a path",
                provider.name
            )));
        }
        if provider.base_dn.trim().is_empty() {
            return Err(invalid(format!(
                "the LDAP provider `{}` has an empty base DN",
                provider.name
            )));
        }
        if provider.bind_dn_template.is_none() && provider.service_bind_dn.is_none() {
            return Err(invalid(format!(
                "the LDAP provider `{}` needs a bind DN template or a service bind",
                provider.name
            )));
        }
        if let Some(template) = &provider.bind_dn_template
            && !template.contains("{user}")
        {
            return Err(invalid(format!(
                "the LDAP provider `{}` bind DN template has no `{{user}}`",
                provider.name
            )));
        }
        if provider.service_bind_dn.is_some() && provider.service_bind_password_file.is_none() {
            return Err(invalid(format!(
                "the LDAP provider `{}` needs a service bind password file",
                provider.name
            )));
        }
        if let Some(path) = &provider.service_bind_password_file {
            require_file(path, "an LDAP service bind password", check_files)?;
        }
        if let Some(path) = &provider.ca_file {
            require_file(path, "an LDAP CA file", check_files)?;
        }
        if !provider.user_filter.contains("{user}") {
            return Err(invalid(format!(
                "the LDAP provider `{}` user filter has no `{{user}}`",
                provider.name
            )));
        }
        if provider.max_message_bytes == 0 || provider.max_message_bytes > 16 * 1024 * 1024 {
            return Err(invalid(format!(
                "the LDAP provider `{}` has an out-of-range max_message_bytes",
                provider.name
            )));
        }
        if provider.search_timeout_secs == 0 || provider.search_timeout_secs > 300 {
            return Err(invalid(format!(
                "the LDAP provider `{}` search_timeout_secs must be between 1 and 300",
                provider.name
            )));
        }
        if provider.connect_timeout_secs == 0 || provider.connect_timeout_secs > 60 {
            return Err(invalid(format!(
                "the LDAP provider `{}` connect_timeout_secs must be between 1 and 60",
                provider.name
            )));
        }
        if !matches!(provider.tls_min_version.as_str(), "1.2" | "1.3") {
            return Err(invalid(format!(
                "the LDAP provider `{}` tls_min_version must be 1.2 or 1.3",
                provider.name
            )));
        }
        validate_role_names(
            &provider.default_roles,
            "an LDAP provider's `default_roles`",
        )?;
        for roles in provider.group_to_roles.values() {
            validate_role_names(roles, "an LDAP provider's `group_to_roles`")?;
        }
    }
    Ok(())
}

fn validate_kerberos(identity: &IdentityConfig, check_files: bool) -> SpydResult<()> {
    if identity.kerberos.is_empty() {
        return Ok(());
    }
    let mut names = BTreeSet::new();
    let mut principals = BTreeSet::new();
    for provider in &identity.kerberos {
        if provider.name.trim().is_empty() {
            return Err(invalid("a Kerberos provider has an empty name"));
        }
        if !names.insert(provider.name.as_str()) {
            return Err(invalid(format!(
                "the Kerberos provider name `{}` is used twice",
                provider.name
            )));
        }
        if provider.realm.trim().is_empty() {
            return Err(invalid(format!(
                "the Kerberos provider `{}` has an empty realm",
                provider.name
            )));
        }
        if provider.service_principal.trim().is_empty() {
            return Err(invalid(format!(
                "the Kerberos provider `{}` has no service principal",
                provider.name
            )));
        }
        let Some((_, realm)) = provider.service_principal.rsplit_once('@') else {
            return Err(invalid(format!(
                "the Kerberos provider `{}` service principal has no realm",
                provider.name
            )));
        };
        if !realm.eq_ignore_ascii_case(&provider.realm) {
            return Err(invalid(format!(
                "the Kerberos provider `{}` service principal realm does not match `realm`",
                provider.name
            )));
        }
        if !principals.insert(provider.service_principal.to_lowercase()) {
            return Err(invalid(format!(
                "the Kerberos service principal `{}` is used twice",
                provider.service_principal
            )));
        }
        require_file(&provider.keytab_file, "a Kerberos keytab", check_files)?;
        if provider.enctypes.is_empty() {
            return Err(invalid(format!(
                "the Kerberos provider `{}` has no enctypes",
                provider.name
            )));
        }
        for enctype in &provider.enctypes {
            match enctype.as_str() {
                "aes256-cts-hmac-sha1-96" | "aes128-cts-hmac-sha1-96" => {}
                "rc4-hmac" | "arcfour-hmac" => {
                    return Err(invalid(format!(
                        "the Kerberos provider `{}` refuses rc4-hmac; use aes256-cts-hmac-sha1-96",
                        provider.name
                    )));
                }
                other => {
                    return Err(invalid(format!(
                        "the Kerberos provider `{}` names the unsupported enctype `{other}`",
                        provider.name
                    )));
                }
            }
        }
        if provider.clock_skew_secs > 900 {
            return Err(invalid(format!(
                "the Kerberos provider `{}` clock_skew_secs must not exceed 900",
                provider.name
            )));
        }
        if provider.replay_cache_entries == 0 || provider.replay_cache_entries > 65_536 {
            return Err(invalid(format!(
                "the Kerberos provider `{}` replay_cache_entries is out of range",
                provider.name
            )));
        }
        validate_role_names(
            &provider.default_roles,
            "a Kerberos provider's `default_roles`",
        )?;
    }
    Ok(())
}

fn validate_role_names(roles: &[String], field: &str) -> SpydResult<()> {
    for role in roles {
        if role.trim().is_empty() || role.len() > 128 {
            return Err(invalid(format!("{field} names an unusable role")));
        }
        if role.contains(|character: char| character.is_control()) {
            return Err(invalid(format!(
                "{field} names a role with a control character"
            )));
        }
    }
    Ok(())
}

fn require_file(path: &Path, field: &str, check_files: bool) -> SpydResult<()> {
    if path.as_os_str().is_empty() {
        return Err(invalid(format!("{field} path cannot be empty")));
    }
    if check_files && !path.is_file() {
        return Err(invalid(format!(
            "{field} does not exist or is not a file: {}",
            path.display()
        )));
    }
    Ok(())
}
