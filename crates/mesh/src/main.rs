mod artifact_transfer;
mod cli;
mod controller;
mod enforcement;
mod execution;
mod monitor;
mod observability;
mod resources;
mod store;
mod worker;

use mesh_client::transport::{RPC_TIMEOUT, Token, authenticated, random, rpc};
use std::{net::IpAddr, path::Path, process::ExitCode};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use tokio::signal::unix::{SignalKind, signal};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

const MAX_LOG_BYTES: usize = 64 * 1024;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let _telemetry = match observability::init() {
        Ok(guard) => guard,
        Err(error) => {
            eprintln!("mesh: {error:#}");
            return ExitCode::FAILURE;
        }
    };
    match cli::run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("mesh: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn channel(address: &str, ca: Option<&Path>) -> Result<Channel> {
    let mut endpoint = Endpoint::from_shared(address.to_owned())
        .context("invalid controller URL")?
        .connect_timeout(RPC_TIMEOUT);
    let uri = endpoint.uri();
    let scheme = uri.scheme_str().unwrap_or_default();
    let host = uri.host().context("controller URL is missing a host")?;
    ensure!(
        uri.path() == "/" || uri.path().is_empty(),
        "controller URL must have no path"
    );
    ensure!(uri.query().is_none(), "controller URL must have no query");
    match scheme {
        "http" => {
            let ip = host.trim_matches(['[', ']']).parse::<IpAddr>();
            ensure!(
                ip.is_ok_and(|ip| ip.is_loopback()),
                "plaintext controller URLs require a loopback IP"
            );
            ensure!(ca.is_none(), "--ca requires an HTTPS controller URL");
        }
        "https" => {
            let path = ca.context("HTTPS requires a controller CA PEM file via --ca or MESH_CA")?;
            let ca = Certificate::from_pem(std::fs::read(path).context("reading controller CA")?);
            endpoint = endpoint.tls_config(ClientTlsConfig::new().ca_certificate(ca))?;
        }
        _ => anyhow::bail!("controller URL must start with http:// or https://"),
    }
    Ok(endpoint.connect_lazy())
}

fn worker_id(key: &[u8]) -> String {
    hex::encode(Sha256::digest(key))
}

async fn shutdown() {
    let terminate = signal(SignalKind::terminate());
    if let Ok(mut terminate) = terminate {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
    } else {
        let _ = tokio::signal::ctrl_c().await;
    }
}
