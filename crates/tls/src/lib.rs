#![doc = include_str!("../README.md")]

use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use tokio_rustls::rustls::crypto::CryptoProvider;
use tokio_rustls::rustls::pki_types::pem::{self, PemObject};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::server::{ClientHello, ResolvesServerCert};
use tokio_rustls::rustls::sign::CertifiedKey;
use tokio_rustls::rustls::{self, ServerConfig};

/// Paths to the PEM certificate chain and private key.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    /// Full PEM certificate chain, leaf first.
    pub certificate: PathBuf,
    pub key: PathBuf,
}

#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("{}: {source}", path.display())]
    Read { path: PathBuf, source: pem::Error },
    #[error("{} holds no certificate", path.display())]
    NoCertificate { path: PathBuf },
    #[error("{}: invalid X.509 certificate", path.display())]
    Unreadable { path: PathBuf },
    #[error(transparent)]
    Rustls(#[from] rustls::Error),
}

/// Rustls server configuration and its hot-reloadable certificate chain.
#[derive(Debug, Clone)]
pub struct Served {
    pub config: Arc<ServerConfig>,
    certificate: Arc<Swappable>,
}

impl Served {
    /// Reloads the certificate chain and key from disk for new handshakes,
    /// keeping the current certificate on error.
    ///
    /// # Errors
    ///
    /// As [`Tls::serve`].
    pub fn reload(&self) -> Result<(), TlsError> {
        let read = self.certificate.tls.read(&self.certificate.provider)?;
        *self
            .certificate
            .current
            .write()
            .unwrap_or_else(PoisonError::into_inner) = read;
        Ok(())
    }

    /// Earliest `not_after` timestamp across the served certificate chain.
    #[must_use]
    pub fn expires(&self) -> SystemTime {
        self.certificate.current().expires
    }
}

#[derive(Debug)]
struct Swappable {
    tls: Tls,
    provider: Arc<CryptoProvider>,
    current: RwLock<Certificate>,
}

impl Swappable {
    fn current(&self) -> Certificate {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl ResolvesServerCert for Swappable {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current().key)
    }
}

#[derive(Debug, Clone)]
struct Certificate {
    key: Arc<CertifiedKey>,
    expires: SystemTime,
}

impl Tls {
    /// # Errors
    ///
    /// Returns an error if a file cannot be read, contains no valid X.509
    /// certificate chain, or is rejected by `rustls`.
    pub fn serve(&self) -> Result<Served, TlsError> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let certificate = Arc::new(Swappable {
            current: RwLock::new(self.read(&provider)?),
            tls: self.clone(),
            provider: Arc::clone(&provider),
        });
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_cert_resolver(Arc::clone(&certificate) as Arc<dyn ResolvesServerCert>);
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        Ok(Served {
            config: Arc::new(config),
            certificate,
        })
    }

    fn read(&self, provider: &CryptoProvider) -> Result<Certificate, TlsError> {
        let read = |source| TlsError::Read {
            path: self.certificate.clone(),
            source,
        };
        let chain = CertificateDer::pem_file_iter(&self.certificate)
            .map_err(read)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(read)?;
        if chain.is_empty() {
            return Err(TlsError::NoCertificate {
                path: self.certificate.clone(),
            });
        }
        let unreadable = || TlsError::Unreadable {
            path: self.certificate.clone(),
        };
        let mut expires = None;
        for cert in &chain {
            let (_, parsed) =
                x509_parser::parse_x509_certificate(cert).map_err(|_| unreadable())?;
            let cert_expires = u64::try_from(parsed.validity().not_after.timestamp())
                .map(|seconds| UNIX_EPOCH + Duration::from_secs(seconds))
                .map_err(|_| unreadable())?;
            expires = Some(expires.map_or(cert_expires, |min: SystemTime| min.min(cert_expires)));
        }
        let expires = expires.expect("non-empty chain");
        let key = PrivateKeyDer::from_pem_file(&self.key).map_err(|source| TlsError::Read {
            path: self.key.clone(),
            source,
        })?;
        Ok(Certificate {
            key: Arc::new(CertifiedKey::from_der(chain, key, provider)?),
            expires,
        })
    }
}

#[cfg(test)]
mod tests;
