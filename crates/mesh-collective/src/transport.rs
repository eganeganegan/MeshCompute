use anyhow::{Result, bail, ensure};
use serde::{Serialize, de::DeserializeOwned};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
    time::{Instant, timeout_at},
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{self, RootCertStore, pki_types::ServerName},
};

pub trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}
pub type Stream = Box<dyn Socket>;
pub type Writer = tokio::io::WriteHalf<Stream>;

#[derive(Clone)]
pub struct Security {
    client: Arc<rustls::ClientConfig>,
    server: Arc<rustls::ServerConfig>,
    name: String,
}
impl Security {
    /// Build mutual TLS from PEM bytes. Load files before entering an RPC executor.
    /// The server certificate must contain `server_name` in its DNS SANs.
    pub fn mutual_tls(
        ca: &[u8],
        certificate: &[u8],
        key: &[u8],
        server_name: String,
    ) -> Result<Self> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut roots = RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut &*ca) {
            roots.add(cert?)?;
        }
        ensure!(!roots.is_empty(), "empty collective CA");
        let certs =
            rustls_pemfile::certs(&mut &*certificate).collect::<std::io::Result<Vec<_>>>()?;
        let key = rustls_pemfile::private_key(&mut &*key)?
            .ok_or_else(|| anyhow::anyhow!("missing TLS private key"))?;
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots.clone()),
            provider.clone(),
        )
        .build()?;
        let server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs.clone(), key.clone_key())?;
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)?;
        Ok(Self {
            client: Arc::new(client),
            server: Arc::new(server),
            name: server_name,
        })
    }
}

pub async fn accept(listener: &TcpListener, security: &Option<Security>) -> Result<Stream> {
    let (socket, _) = listener.accept().await?;
    socket.set_nodelay(true)?;
    if let Some(tls) = security {
        Ok(Box::new(
            TlsAcceptor::from(tls.server.clone()).accept(socket).await?,
        ))
    } else {
        Ok(Box::new(socket))
    }
}
pub async fn connect(address: std::net::SocketAddr, security: &Option<Security>) -> Result<Stream> {
    loop {
        match TcpStream::connect(address).await {
            Ok(socket) => {
                socket.set_nodelay(true)?;
                return if let Some(tls) = security {
                    Ok(Box::new(
                        TlsConnector::from(tls.client.clone())
                            .connect(ServerName::try_from(tls.name.clone())?, socket)
                            .await?,
                    ))
                } else {
                    Ok(Box::new(socket))
                };
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::TimedOut
                ) =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            Err(e) => return Err(e.into()),
        }
    }
}
pub async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin + ?Sized),
    bytes: &[u8],
) -> Result<()> {
    writer.write_u32(bytes.len().try_into()?).await?;
    writer.write_all(bytes).await?;
    Ok(())
}
pub async fn read_frame(
    reader: &mut (impl AsyncRead + Unpin + ?Sized),
    max: usize,
) -> Result<Vec<u8>> {
    let n = reader.read_u32().await? as usize;
    ensure!(n <= max, "frame exceeds configured limit");
    let mut bytes = vec![0; n];
    reader.read_exact(&mut bytes).await?;
    Ok(bytes)
}
pub async fn write_json<T: Serialize>(
    writer: &mut (impl AsyncWrite + Unpin + ?Sized),
    value: &T,
) -> Result<()> {
    let bytes = serde_json::to_vec(value)?;
    ensure!(bytes.len() <= 16384, "control frame too large");
    write_frame(writer, &bytes).await
}
pub async fn read_json<T: DeserializeOwned>(
    reader: &mut (impl AsyncRead + Unpin + ?Sized),
) -> Result<T> {
    Ok(serde_json::from_slice(&read_frame(reader, 16384).await?)?)
}

#[derive(Clone)]
pub(crate) struct Failure(pub watch::Sender<Option<String>>);
impl Failure {
    pub fn new() -> Self {
        Self(watch::channel(None).0)
    }
    pub fn abort(&self, reason: impl Into<String>) {
        self.0.send_if_modified(|state| {
            if state.is_none() {
                *state = Some(reason.into());
                true
            } else {
                false
            }
        });
    }
    pub async fn failed(&self) -> String {
        let mut rx = self.0.subscribe();
        loop {
            if let Some(reason) = rx.borrow_and_update().clone() {
                return reason;
            }
            let _ = rx.changed().await;
        }
    }
}
#[derive(Clone)]
pub struct Cancellation(watch::Sender<bool>);
impl Default for Cancellation {
    fn default() -> Self {
        Self(watch::channel(false).0)
    }
}
impl Cancellation {
    pub fn cancel(&self) {
        self.0.send_replace(true);
    }
    async fn cancelled(&self) {
        let mut rx = self.0.subscribe();
        loop {
            if *rx.borrow_and_update() {
                return;
            }
            let _ = rx.changed().await;
        }
    }
}
#[derive(Clone)]
pub struct Options {
    pub timeout: Duration,
    pub cancellation: Cancellation,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            cancellation: Cancellation::default(),
        }
    }
}
struct AbortOnDrop {
    failure: Failure,
    armed: bool,
}
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.failure
                .abort("operation future dropped before completion");
        }
    }
}
pub(crate) async fn bounded<T>(
    failure: &Failure,
    options: &Options,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    let mut guard = AbortOnDrop {
        failure: failure.clone(),
        armed: true,
    };
    let deadline = Instant::now()
        .checked_add(options.timeout)
        .ok_or_else(|| anyhow::anyhow!("operation timeout is out of range"))?;
    let result = tokio::select! { biased;
        reason=failure.failed()=>Err(anyhow::anyhow!("group aborted: {reason}")),
        _=options.cancellation.cancelled()=>Err(anyhow::anyhow!("operation cancelled")),
        result=timeout_at(deadline,future)=>match result { Ok(result)=>result, Err(_)=>Err(anyhow::anyhow!("operation deadline exceeded")) },
    };
    guard.armed = false;
    if let Err(error) = &result {
        failure.abort(error.to_string());
    }
    result
}
pub(crate) fn closed() -> anyhow::Error {
    anyhow::anyhow!("communication channel closed")
}
pub(crate) fn check_token(token: &str) -> Result<()> {
    ensure!(
        token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()),
        "group token must be 64 hexadecimal characters"
    );
    Ok(())
}
pub(crate) fn token_equal(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    use subtle::ConstantTimeEq;
    bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}
pub(crate) fn unexpected<T>() -> Result<T> {
    bail!("unexpected control message")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn malformed_and_truncated_frames_are_rejected() {
        let (mut writer, mut reader) = tokio::io::duplex(32);
        writer.write_u32(u32::MAX).await.unwrap();
        assert!(
            read_frame(&mut reader, 1024)
                .await
                .unwrap_err()
                .to_string()
                .contains("limit")
        );
        writer.write_u32(4).await.unwrap();
        writer.write_all(&[1, 2]).await.unwrap();
        drop(writer);
        assert!(read_frame(&mut reader, 1024).await.is_err());
    }
}
