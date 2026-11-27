//! TLS for every CLI transport: server verification and client certificates.
//!
//! The server is always verified. With a CA file, only that CA is trusted;
//! without one, the operating system's trust store is. A client certificate
//! and key, when given, are presented for mutual TLS. There is no option to
//! skip verification.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use spyd_core::{SpydError, SpydResult};

/// How to secure a connection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TlsSettings {
    /// PEM CA bundle that verifies the server; the system trust store when absent.
    pub ca: Option<PathBuf>,
    /// The name the server certificate must carry; the host when absent.
    pub server_name: Option<String>,
    /// PEM client certificate chain, for mutual TLS.
    pub client_certificate: Option<PathBuf>,
    /// PEM private key of the client certificate.
    pub client_key: Option<PathBuf>,
}

fn invalid(message: String) -> SpydError {
    SpydError::InvalidArgument(message)
}

fn certificates(path: &Path, what: &str) -> SpydResult<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_file_iter(path)
        .map_err(|error| {
            invalid(format!(
                "the {what} {} cannot be read: {error}",
                path.display()
            ))
        })?
        .map(|certificate| {
            certificate.map_err(|error| {
                invalid(format!("the {what} {} is invalid: {error}", path.display()))
            })
        })
        .collect()
}

impl TlsSettings {
    /// The rustls client configuration these settings describe.
    pub fn client_config(&self) -> SpydResult<Arc<rustls::ClientConfig>> {
        let mut roots = rustls::RootCertStore::empty();
        match &self.ca {
            Some(path) => {
                for certificate in certificates(path, "CA certificate")? {
                    roots.add(certificate).map_err(|error| {
                        invalid(format!("the CA certificate cannot be trusted: {error}"))
                    })?;
                }
            }
            None => {
                let native = rustls_native_certs::load_native_certs();
                for certificate in native.certs {
                    let _ = roots.add(certificate);
                }
                if roots.is_empty() {
                    return Err(invalid(
                        "the system trust store is empty; pass --ca with the server's CA"
                            .to_owned(),
                    ));
                }
            }
        }
        let builder = rustls::ClientConfig::builder().with_root_certificates(roots);
        let config = match (&self.client_certificate, &self.client_key) {
            (Some(certificate), Some(key)) => {
                let chain = certificates(certificate, "client certificate")?;
                let key = PrivateKeyDer::from_pem_file(key).map_err(|error| {
                    invalid(format!(
                        "the client key {} cannot be read: {error}",
                        key.display()
                    ))
                })?;
                builder.with_client_auth_cert(chain, key).map_err(|error| {
                    invalid(format!(
                        "the client certificate and key do not match: {error}"
                    ))
                })?
            }
            (None, None) => builder.with_no_client_auth(),
            _ => {
                return Err(invalid("mutual TLS needs both --cert and --key".to_owned()));
            }
        };
        Ok(Arc::new(config))
    }

    /// The server name to verify, defaulting to `host`.
    pub fn verified_name(&self, host: &str) -> SpydResult<rustls::pki_types::ServerName<'static>> {
        let name = self.server_name.clone().unwrap_or_else(|| host.to_owned());
        rustls::pki_types::ServerName::try_from(name.clone())
            .map_err(|error| invalid(format!("`{name}` is not a valid TLS server name: {error}")))
    }
}
