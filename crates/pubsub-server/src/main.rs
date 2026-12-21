//! `pubsub-server` binary: loads the TOML config, applies CLI overrides, runs the broker until
//! Ctrl-C.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use pubsub_server::{Config, Server};
use tracing::{error, info};

/// Gaming PubSub broker over QUIC.
#[derive(Debug, Parser)]
#[command(version)]
struct Args {
    /// TOML configuration file.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Override the listen address.
    #[arg(long)]
    listen: Option<SocketAddr>,
    /// Use a self-signed localhost certificate (development only).
    #[arg(long)]
    dev: bool,
    /// Where to write the dev certificate (DER) for clients to pin.
    #[arg(long)]
    dev_cert_out: Option<PathBuf>,
    /// Override the PEM certificate chain.
    #[arg(long)]
    cert: Option<PathBuf>,
    /// Override the PEM private key.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Also accept browsers over WebTransport on this address (`webtransport` feature).
    #[arg(long)]
    webtransport: Option<SocketAddr>,
}

fn load(args: Args) -> Result<Config, String> {
    let mut config = match &args.config {
        Some(path) => {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("reading {}: {e}", path.display()))?;
            Config::from_toml(&text).map_err(|e| format!("{}: {e}", path.display()))?
        }
        None => Config::default(),
    };
    if let Some(l) = args.listen {
        config.listen = l;
    }
    config.tls.dev |= args.dev;
    if args.dev_cert_out.is_some() {
        config.tls.dev_cert_out = args.dev_cert_out;
    }
    if args.cert.is_some() {
        config.tls.cert = args.cert;
    }
    if args.key.is_some() {
        config.tls.key = args.key;
    }
    if let Some(listen) = args.webtransport {
        config.webtransport = Some(pubsub_server::WebTransportConfig { listen });
    }
    Ok(config)
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let config = match load(Args::parse()) {
        Ok(c) => c,
        Err(e) => {
            error!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.worker_count())
        .enable_all()
        .build();
    match runtime {
        Ok(rt) => rt.block_on(serve(config)),
        Err(e) => {
            error!("starting runtime: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn serve(config: Config) -> ExitCode {
    let server = match Server::bind(config) {
        Ok(s) => s,
        Err(e) => {
            error!("{e}");
            return ExitCode::FAILURE;
        }
    };
    tokio::select! {
        () = server.run() => {}
        _ = tokio::signal::ctrl_c() => info!("shutting down"),
    }
    server.close(0u8.into(), b"shutdown");
    // Give clients a moment to receive the close; do not wait on unresponsive peers.
    let _ = tokio::time::timeout(Duration::from_secs(3), server.wait_idle()).await;
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_overrides_apply() {
        let args = Args::parse_from(["pubsub-server", "--dev", "--listen", "127.0.0.1:1"]);
        let c = load(args).unwrap();
        assert!(c.tls.dev);
        assert_eq!(c.listen.port(), 1);
    }
}
