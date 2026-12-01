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

use std::{future::Future, net::IpAddr, path::Path, process::ExitCode, time::Duration};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::timeout,
};
use tonic::{
    Request, Response, Status,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

const MAX_LOG_BYTES: usize = 64 * 1024;
const RPC_TIMEOUT: Duration = Duration::from_millis(900);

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

#[derive(Clone, PartialEq)]
struct Token(String);

impl Token {
    fn from_env(name: &str) -> Result<Self> {
        let token =
            std::env::var(name).with_context(|| format!("set {name} to a 32-byte hex secret"))?;
        ensure!(
            token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "{name} must contain 64 hexadecimal characters"
        );
        Ok(Self(token.to_ascii_lowercase()))
    }

    fn encoded(&self) -> &str {
        &self.0
    }
}

fn authenticated<T>(token: &Token, body: T) -> Request<T> {
    let mut request = Request::new(body);
    let mut value: tonic::metadata::MetadataValue<_> = format!("Bearer {}", token.encoded())
        .parse()
        .expect("token uses ASCII hexadecimal");
    value.set_sensitive(true);
    request.metadata_mut().insert("authorization", value);
    request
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

#[allow(clippy::result_large_err)]
async fn rpc<T>(
    response: impl Future<Output = std::result::Result<Response<T>, Status>>,
) -> std::result::Result<T, Status> {
    timeout(RPC_TIMEOUT, response)
        .await
        .map_err(|_| Status::deadline_exceeded("controller did not respond in time"))?
        .map(Response::into_inner)
}

fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes)
        .map_err(|error| anyhow::anyhow!("obtaining secure random bytes: {error}"))?;
    Ok(bytes)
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
