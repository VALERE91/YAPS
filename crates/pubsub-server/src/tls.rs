//! QUIC endpoint configuration: TLS 1.3 certificate, ALPN and transport limits.

use std::sync::Arc;
use std::time::Duration;

use quinn::crypto::rustls::QuicServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

use crate::{Config, Error};

/// Builds the quinn server config. Returns the leaf certificate too, so tests and dev clients
/// can pin it.
pub(crate) fn server_config(
    config: &Config,
) -> Result<(quinn::ServerConfig, CertificateDer<'static>), Error> {
    let (chain, key) = load_cert(config)?;
    let leaf = chain
        .first()
        .cloned()
        .ok_or(Error::Cert("empty certificate chain".into()))?;

    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])?
    .with_no_client_auth()
    .with_single_cert(chain, key)?;
    tls.alpn_protocols = vec![pubsub_proto::ALPN.to_vec()];
    // 0-RTT data is replayable; nothing in this protocol is safe to replay.
    tls.max_early_data_size = 0;

    let crypto = QuicServerConfig::try_from(tls).map_err(|e| Error::Cert(e.to_string()))?;
    let mut server = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    let mut transport = pubsub_net::game_transport_config();
    transport
        .max_idle_timeout(Some(
            Duration::from_millis(config.idle_timeout_ms)
                .try_into()
                .map_err(|_| Error::Cert("idle_timeout_ms out of range".into()))?,
        ))
        .max_concurrent_uni_streams(config.max_uni_streams.into())
        // One bidirectional stream: the control stream.
        .max_concurrent_bidi_streams(1u8.into());
    server.transport_config(Arc::new(transport));
    Ok((server, leaf))
}

fn load_cert(
    config: &Config,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), Error> {
    let tls = &config.tls;
    if tls.dev {
        let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
            .map_err(|e| Error::Cert(e.to_string()))?;
        let cert = ck.cert.der().clone();
        if let Some(path) = &tls.dev_cert_out {
            std::fs::write(path, &cert)?;
        }
        let key = PrivatePkcs8KeyDer::from(ck.signing_key.serialize_der());
        return Ok((vec![cert], key.into()));
    }
    let (Some(cert), Some(key)) = (&tls.cert, &tls.key) else {
        return Err(Error::Cert(
            "set tls.cert and tls.key, or tls.dev = true".into(),
        ));
    };
    let pem = |e: rustls::pki_types::pem::Error| Error::Cert(e.to_string());
    let chain = CertificateDer::pem_file_iter(cert)
        .map_err(pem)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(pem)?;
    let key = PrivateKeyDer::from_pem_file(key).map_err(pem)?;
    Ok((chain, key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dev_cert_builds_and_missing_cert_is_an_error() {
        let mut c = Config::default();
        assert!(matches!(server_config(&c), Err(Error::Cert(_))));
        c.tls.dev = true;
        assert!(server_config(&c).is_ok());
    }
}
