use anyhow::{Context, Result, ensure};
use std::{future::Future, time::Duration};
use tokio::time::timeout;
use tonic::{Request, Response, Status};
pub const RPC_TIMEOUT: Duration = Duration::from_millis(900);

#[derive(Clone, PartialEq)]
pub struct Token(String);
impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Token([redacted])")
    }
}
impl Token {
    pub fn parse(value: &str) -> Result<Self> {
        ensure!(
            value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()),
            "token must contain 64 hexadecimal characters"
        );
        Ok(Self(value.to_ascii_lowercase()))
    }
    pub fn from_env(name: &str) -> Result<Self> {
        Self::parse(
            &std::env::var(name).with_context(|| format!("set {name} to a 32-byte hex secret"))?,
        )
    }
    pub fn encoded(&self) -> &str {
        &self.0
    }
}
pub fn authenticated<T>(token: &Token, body: T) -> Request<T> {
    let mut request = Request::new(body);
    let mut value: tonic::metadata::MetadataValue<_> = format!("Bearer {}", token.encoded())
        .parse()
        .expect("validated token");
    value.set_sensitive(true);
    request.metadata_mut().insert("authorization", value);
    request
}
#[allow(clippy::result_large_err)]
pub async fn rpc<T>(
    response: impl Future<Output = Result<Response<T>, Status>>,
) -> Result<T, Status> {
    timeout(RPC_TIMEOUT, response)
        .await
        .map_err(|_| Status::deadline_exceeded("controller did not respond in time"))?
        .map(Response::into_inner)
}
pub fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes)
        .map_err(|e| anyhow::anyhow!("obtaining secure random bytes: {e}"))?;
    Ok(bytes)
}
