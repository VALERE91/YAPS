//! QUIC endpoint configuration: TLS 1.3 certificate, ALPN and transport limits.

use std::sync::Arc;
use std::time::Duration;

use quinn::crypto::rustls::QuicServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

use crate::{Config, Error};

/// The quinn server configs: raw QUIC, and WebTransport if configured (same certificate).
pub(crate) struct ServerConfigs {
    pub(crate) quic: quinn::ServerConfig,
    #[cfg_attr(not(feature = "webtransport"), allow(dead_code))]
    pub(crate) webtransport: Option<quinn::ServerConfig>,
    /// The leaf certificate, so tests and dev clients can pin it.
    pub(crate) leaf: CertificateDer<'static>,
}

/// Builds the quinn server configs.
pub(crate) fn server_config(config: &Config) -> Result<ServerConfigs, Error> {
    let (chain, key) = load_cert(config)?;
    let leaf = chain
        .first()
        .cloned()
        .ok_or(Error::Cert("empty certificate chain".into()))?;
    let webtransport = match config.webtransport {
        // HTTP/3: the CONNECT request stream, then our control stream; and the browser's
        // HTTP/3 control and QPACK streams on top of its topic streams.
        Some(_) => Some(build(
            config,
            chain.clone(),
            key.clone_key(),
            b"h3",
            2,
            config.max_uni_streams.saturating_add(3),
        )?),
        None => None,
    };
    // One bidirectional stream: the control stream.
    let quic = build(
        config,
        chain,
        key,
        pubsub_proto::ALPN,
        1,
        config.max_uni_streams,
    )?;
    Ok(ServerConfigs {
        quic,
        webtransport,
        leaf,
    })
}

fn build(
    config: &Config,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    alpn: &[u8],
    bidi: u8,
    uni: u32,
) -> Result<quinn::ServerConfig, Error> {
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])?
    .with_no_client_auth()
    .with_single_cert(chain, key)?;
    tls.alpn_protocols = vec![alpn.to_vec()];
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
        .max_concurrent_uni_streams(uni.into())
        .max_concurrent_bidi_streams(bidi.into());
    server.transport_config(Arc::new(transport));
    Ok(server)
}

fn load_cert(
    config: &Config,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), Error> {
    let tls = &config.tls;
    if tls.dev {
        let (cert, key) = dev_cert(config.webtransport.is_some())?;
        if let Some(path) = &tls.dev_cert_out {
            std::fs::write(path, &cert)?;
        }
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

/// A self-signed ECDSA P-256 certificate for `localhost`. `short`: valid 13 days, so browsers
/// accept it pinned by hash (they refuse more than 14 days).
fn dev_cert(short: bool) -> Result<(CertificateDer<'static>, PrivatePkcs8KeyDer<'static>), Error> {
    let err = |e: rcgen::Error| Error::Cert(e.to_string());
    #[cfg_attr(not(feature = "webtransport"), allow(unused_mut))]
    let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).map_err(err)?;
    #[cfg(feature = "webtransport")]
    if short {
        let now = time::OffsetDateTime::now_utc();
        params.not_before = now - time::Duration::minutes(5);
        params.not_after = now + time::Duration::days(13);
    }
    #[cfg(not(feature = "webtransport"))]
    let _ = short;
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).map_err(err)?;
    let cert = params.self_signed(&key).map_err(err)?;
    Ok((
        cert.der().clone(),
        PrivatePkcs8KeyDer::from(key.serialize_der()),
    ))
}

/// SHA-256 of a certificate, as browsers' `serverCertificateHashes` take it.
#[cfg(feature = "webtransport")]
pub(crate) fn sha256(cert: &CertificateDer<'_>) -> [u8; 32] {
    let d = ring::digest::digest(&ring::digest::SHA256, cert);
    let mut out = [0; 32];
    out.copy_from_slice(d.as_ref());
    out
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
