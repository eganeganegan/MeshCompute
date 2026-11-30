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
    write_parts_frame(writer, &[], bytes).await
}
/// Flush the complete frame before switching to a different connection. A TLS
/// writer can accept the last plaintext bytes while ciphertext remains buffered.
/// Without this flush a receiver can wait forever for the tail of a large frame.
pub async fn write_parts_frame(
    writer: &mut (impl AsyncWrite + Unpin + ?Sized),
    header: &[u8],
    bytes: &[u8],
) -> Result<()> {
    writer
        .write_u32((header.len() + bytes.len()).try_into()?)
        .await?;
    writer.write_all(header).await?;
    writer.write_all(bytes).await?;
    writer.flush().await?;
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
    /// Wait until this cancellation token is set; shared by higher-level operations.
    pub async fn cancelled(&self) {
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

#[cfg(test)]
mod tls_regression {
    use super::*;
    use std::process::{Command, Stdio};
    #[tokio::test]
    async fn tls_frame_tail_is_flushed_under_backpressure() -> Result<()> {
        // Default CI platforms provide OpenSSL. Keep GPU SDKs and test-only key
        // material out of the workspace; keys exist only in this temporary dir.
        if Command::new("openssl").arg("version").output().is_err() {
            eprintln!("TLS regression unverified: openssl executable unavailable");
            return Ok(());
        }
        let dir = tempfile::tempdir()?;
        std::fs::write(
            dir.path().join("cert.cnf"),
            "[req]\ndistinguished_name=dn\nx509_extensions=ca\nprompt=no\n[dn]\nCN=mesh-collective-test\n[ca]\nbasicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign,cRLSign\n[leaf]\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:mesh-collective\n",
        )?;
        for args in [
            vec![
                "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out",
                "ca.pem", "-days", "1", "-config", "cert.cnf",
            ],
            vec![
                "req", "-newkey", "rsa:2048", "-nodes", "-keyout", "leaf.key", "-out", "leaf.csr",
                "-config", "cert.cnf",
            ],
            vec![
                "x509",
                "-req",
                "-in",
                "leaf.csr",
                "-CA",
                "ca.pem",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-out",
                "leaf.pem",
                "-days",
                "1",
                "-extfile",
                "cert.cnf",
                "-extensions",
                "leaf",
            ],
        ] {
            ensure!(
                Command::new("openssl")
                    .args(args)
                    .current_dir(dir.path())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()?
                    .success(),
                "generating ephemeral test certificate"
            );
        }
        let security = Security::mutual_tls(
            &std::fs::read(dir.path().join("ca.pem"))?,
            &std::fs::read(dir.path().join("leaf.pem"))?,
            &std::fs::read(dir.path().join("leaf.key"))?,
            "mesh-collective".into(),
        )?;
        // 512 bytes forces TLS ciphertext backpressure even for its last record.
        let (client, server) = tokio::io::duplex(512);
        let (client, server) = tokio::join!(
            TlsConnector::from(security.client)
                .connect(ServerName::try_from("mesh-collective")?, client),
            TlsAcceptor::from(security.server).accept(server)
        );
        let mut client = client?;
        let mut server = server?;
        let payload = vec![37u8; 1024 * 1024 + 7];
        let (tx, rx) = tokio::sync::oneshot::channel();
        let sending = async {
            write_parts_frame(&mut client, &[9u8; 25], &payload).await?;
            rx.await?;
            Ok::<(), anyhow::Error>(())
        };
        let receiving = async {
            let frame = read_frame(&mut server, 2 * 1024 * 1024).await?;
            ensure!(
                frame[..25] == [9u8; 25] && frame[25..] == payload,
                "TLS payload corrupted"
            );
            let _ = tx.send(());
            Ok::<(), anyhow::Error>(())
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::try_join!(sending, receiving)
        })
        .await??;
        Ok(())
    }
}
