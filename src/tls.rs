//! TLS for the AMQP connection, from the PHP package's `ssl_options`.

use std::sync::Arc;

use amq_protocol_tcp::RustlsConnector;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, ring};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};

use crate::error::fail;
use crate::settings::SslOptions;

/// Accepts any certificate: `verify_peer = false`.
#[derive(Debug)]
struct NoVerification(Arc<CryptoProvider>);

impl ServerCertVerifier for NoVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// Build the rustls connector for the options.
pub(crate) fn connector(options: &SslOptions) -> laravel::Result<RustlsConnector> {
    // The deprecation only notes the missing post-quantum key exchange, which the broker side doesn't offer anyway.
    #[allow(deprecated)]
    let provider = Arc::new(ring::default_provider());
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|error| fail(format!("RabbitMQ TLS: {error}")))?;

    let builder = if options.verify_peer {
        let mut roots = RootCertStore::empty();
        if let Some(cafile) = &options.cafile {
            for certificate in CertificateDer::pem_file_iter(cafile)
                .map_err(|error| fail(format!("RabbitMQ TLS: can't read the CA file `{cafile}`: {error}")))?
            {
                let certificate = certificate
                    .map_err(|error| fail(format!("RabbitMQ TLS: bad certificate in `{cafile}`: {error}")))?;
                roots
                    .add(certificate)
                    .map_err(|error| fail(format!("RabbitMQ TLS: bad CA certificate in `{cafile}`: {error}")))?;
            }
        } else {
            let native = rustls_native_certs::load_native_certs();
            for certificate in native.certs {
                // A system root rustls can't parse is skipped, as other TLS clients do.
                let _ = roots.add(certificate);
            }
        }
        builder.with_root_certificates(roots)
    } else {
        builder.dangerous().with_custom_certificate_verifier(Arc::new(NoVerification(provider)))
    };

    let config = match (&options.local_cert, &options.local_key) {
        (Some(cert), Some(key)) => {
            let chain = CertificateDer::pem_file_iter(cert)
                .map_err(|error| fail(format!("RabbitMQ TLS: can't read the client certificate `{cert}`: {error}")))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| fail(format!("RabbitMQ TLS: bad client certificate `{cert}`: {error}")))?;
            let key = PrivateKeyDer::from_pem_file(key).map_err(|error| {
                fail(format!(
                    "RabbitMQ TLS: can't read the client key `{key}` (encrypted keys are not supported): {error}"
                ))
            })?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|error| fail(format!("RabbitMQ TLS: the client certificate was refused: {error}")))?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => return Err(fail("RabbitMQ TLS: local_cert and local_key must be set together")),
    };

    Ok(RustlsConnector::from(config))
}
