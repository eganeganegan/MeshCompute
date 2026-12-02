use crate::{Token, artifact, authenticated, random, view};
use anyhow::{Context, Result, ensure};
use mesh_protocol::v1::{
    self as wire, artifact_service_client::ArtifactServiceClient,
    operator_service_client::OperatorServiceClient,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};
use tonic::{
    Request, Response, Status,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

pub const API_MAJOR: u32 = 1;
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Connection {
    pub endpoint: String,
    pub token: Option<String>,
    pub ca: Option<PathBuf>,
    pub rpc_timeout_ms: u64,
}
impl Default for Connection {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:50051".into(),
            token: None,
            ca: None,
            rpc_timeout_ms: 5000,
        }
    }
}
#[derive(Clone)]
pub struct Client {
    pub(crate) endpoint: String,
    pub(crate) channel: Channel,
    pub(crate) token: Token,
    timeout: Duration,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Resources {
    pub cpus: u32,
    pub memory_bytes: u64,
    pub gpu_count: u32,
    pub gpu_memory_bytes: u64,
    pub backend: String,
    pub requires: Vec<String>,
    pub labels: Vec<String>,
    pub exclusive: Vec<String>,
}
impl Default for Resources {
    fn default() -> Self {
        Self {
            cpus: 1,
            memory_bytes: 0,
            gpu_count: 0,
            gpu_memory_bytes: 0,
            backend: "native".into(),
            requires: vec![],
            labels: vec![],
            exclusive: vec![],
        }
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Platform {
    pub os: String,
    pub arch: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub artifact: mesh_artifact::Descriptor,
    pub path: String,
    #[serde(default)]
    pub executable: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub path: String,
    #[serde(default = "output_kind")]
    pub kind: mesh_artifact::ArtifactKind,
}
fn output_kind() -> mesh_artifact::ArtifactKind {
    mesh_artifact::ArtifactKind::Output
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Task {
    pub argv: Vec<String>,
    pub resources: Resources,
    pub platform: Option<Platform>,
    pub max_attempts: u32,
    pub inputs: Vec<Input>,
    pub outputs: Vec<Output>,
    pub request_id: Option<String>,
    pub retry_exit_codes: Vec<i32>,
    pub retry_worker_errors: bool,
}
impl Default for Task {
    fn default() -> Self {
        Self {
            argv: vec![],
            resources: Resources::default(),
            platform: None,
            max_attempts: 1,
            inputs: vec![],
            outputs: vec![],
            request_id: None,
            retry_exit_codes: vec![],
            retry_worker_errors: false,
        }
    }
}
impl Task {
    pub fn request_id(&mut self) -> Result<Vec<u8>> {
        if self.request_id.is_none() {
            self.request_id = Some(hex::encode(random::<16>()?));
        }
        let key = self.request_id.as_ref().unwrap();
        let bytes = hex::decode(key).context("request_id must be 32 hex digits")?;
        ensure!(bytes.len() == 16, "request_id must be 16 bytes");
        Ok(bytes)
    }
    pub fn wire(&self) -> Result<wire::Task> {
        ensure!(
            !self.argv.is_empty()
                && self.argv.len() <= 4096
                && self.argv.iter().all(|s| !s.contains('\0')),
            "task requires a nonempty NUL-free argv"
        );
        let r = &self.resources;
        Ok(wire::Task {
            argv: self.argv.clone(),
            platform: self.platform.as_ref().map(|p| wire::Platform {
                os: p.os.clone(),
                arch: p.arch.clone(),
            }),
            max_attempts: self.max_attempts,
            resources: Some(wire::ResourceRequest {
                cpus: r.cpus,
                memory_bytes: r.memory_bytes,
                gpu_count: r.gpu_count,
                gpu_memory_bytes: r.gpu_memory_bytes,
                backend: r.backend.clone(),
                requires: r.requires.clone(),
                labels: r.labels.clone(),
                exclusive: r.exclusive.clone(),
            }),
            inputs: self
                .inputs
                .iter()
                .map(|i| wire::ArtifactInput {
                    artifact: Some(artifact::to_wire_descriptor(&i.artifact)),
                    path: i.path.clone(),
                    executable: i.executable,
                })
                .collect(),
            outputs: self
                .outputs
                .iter()
                .map(|o| wire::ArtifactOutput {
                    path: o.path.clone(),
                    kind: artifact::kind_to_wire(o.kind),
                })
                .collect(),
            retry: Some(wire::RetryPolicy {
                initial_backoff_ms: 1000,
                max_backoff_ms: 30000,
                retry_worker_errors: self.retry_worker_errors,
                retry_exit_codes: self.retry_exit_codes.clone(),
            }),
            ..Default::default()
        })
    }
}
impl Client {
    pub async fn connect(config: Connection) -> Result<Self> {
        ensure!(
            (1..=120000).contains(&config.rpc_timeout_ms),
            "rpc timeout must be 1..120000 ms"
        );
        let token = match config.token {
            Some(value) => Token::parse(&value)?,
            None => Token::from_env("MESH_OPERATOR_TOKEN")?,
        };
        let mut address = config.endpoint;
        if !address.contains("://") {
            address = format!("http://{address}");
        }
        if address.starts_with("http://localhost:") {
            address = address.replacen("http://localhost:", "http://127.0.0.1:", 1);
        }
        let endpoint_name = address.clone();
        let mut endpoint = Endpoint::from_shared(address)?
            .connect_timeout(Duration::from_millis(config.rpc_timeout_ms));
        let uri = endpoint.uri();
        ensure!(
            !uri.authority().is_some_and(|v| v.as_str().contains('@')),
            "credentials in endpoint URLs are unsupported"
        );
        let host = uri.host().context("endpoint requires a host")?;
        ensure!(
            uri.query().is_none() && (uri.path() == "/" || uri.path().is_empty()),
            "endpoint cannot have a path or query"
        );
        let identity = crate::transport::tls_identity().await?;
        match uri.scheme_str() {
            Some("http") => {
                ensure!(
                    host.trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|v| v.is_loopback()),
                    "plaintext requires a loopback IP"
                );
                ensure!(
                    config.ca.is_none() && identity.is_none(),
                    "CA and client identity require HTTPS"
                );
            }
            Some("https") => {
                let path = config.ca.context("HTTPS requires a CA PEM file")?;
                let pem = tokio::task::spawn_blocking(move || std::fs::read(path)).await??;
                let mut tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem));
                if let Some(identity) = identity {
                    tls = tls.identity(identity);
                }
                endpoint = endpoint.tls_config(tls)?;
            }
            _ => anyhow::bail!("endpoint must use http or https"),
        }
        let channel = endpoint.connect_lazy();
        let client = Self {
            endpoint: endpoint_name,
            channel,
            token,
            timeout: Duration::from_millis(config.rpc_timeout_ms),
        };
        let features = client.features().await?;
        ensure!(
            features["resource_protocol"].as_u64().unwrap_or(0) >= 1,
            "controller does not support resource requests"
        );
        Ok(client)
    }
    fn operator(&self) -> OperatorServiceClient<Channel> {
        OperatorServiceClient::new(self.channel.clone()).max_decoding_message_size(16 * 1024 * 1024)
    }
    pub fn artifacts(&self) -> ArtifactServiceClient<Channel> {
        ArtifactServiceClient::new(self.channel.clone()).max_decoding_message_size(16 * 1024 * 1024)
    }
    pub(crate) fn request<T>(&self, body: T) -> Request<T> {
        let mut r = authenticated(&self.token, body);
        r.set_timeout(self.timeout);
        r
    }
    pub(crate) async fn call<T>(
        &self,
        f: impl std::future::Future<Output = Result<Response<T>, Status>>,
    ) -> Result<T> {
        Ok(tokio::time::timeout(self.timeout, f)
            .await
            .context("client RPC deadline exceeded")??
            .into_inner())
    }
    pub async fn features(&self) -> Result<Value> {
        let v = self
            .call(self.operator().features(self.request(wire::Ack {})))
            .await?;
        Ok(
            json!({"api_major":API_MAJOR,"resource_protocol":v.resource_protocol,"artifact_protocol":v.artifact_protocol,"recovery_protocol":v.recovery_protocol}),
        )
    }
    pub async fn workers(&self) -> Result<Value> {
        let mut out = vec![];
        let mut after = String::new();
        loop {
            let page = self
                .call(
                    self.operator()
                        .list_workers(self.request(wire::ListWorkersRequest {
                            limit: 100,
                            after_id: after.clone(),
                        })),
                )
                .await?;
            if page.workers.is_empty() {
                break;
            }
            after = page.workers.last().unwrap().id.clone();
            out.extend(page.workers.into_iter().map(view::worker_json));
            ensure!(out.len() <= 100000, "worker inventory exceeds client limit");
        }
        Ok(json!(out))
    }
    pub async fn submit(&self, mut task: Task) -> Result<Value> {
        let id = task.request_id()?;
        let request = wire::SubmitRequest {
            task: Some(task.wire()?),
            request_id: id,
        };
        let mut last = None;
        for attempt in 0..3 {
            match self
                .call(self.operator().submit(self.request(request.clone())))
                .await
            {
                Ok(job) => {
                    return Ok(json!({"job":view::job_json(job),"request_id":task.request_id}));
                }
                Err(error) => {
                    let transient = error.downcast_ref::<Status>().is_some_and(|s| {
                        matches!(
                            s.code(),
                            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                        )
                    });
                    if !transient || attempt == 2 {
                        return Err(error.context(format!(
                            "submission request_id={}",
                            task.request_id.as_deref().unwrap()
                        )));
                    }
                    last = Some(error);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        Err(last.unwrap())
    }
    pub async fn job(&self, id: u64) -> Result<Value> {
        Ok(view::job_json(
            self.call(
                self.operator()
                    .get_job(self.request(wire::JobRequest { job_id: id })),
            )
            .await?,
        ))
    }
    pub async fn cancel(&self, id: u64) -> Result<Value> {
        Ok(view::job_json(
            self.call(
                self.operator()
                    .cancel(self.request(wire::JobRequest { job_id: id })),
            )
            .await?,
        ))
    }
    pub async fn logs(&self, id: u64) -> Result<Value> {
        let logs = self
            .call(
                self.operator()
                    .logs(self.request(wire::JobRequest { job_id: id })),
            )
            .await?;
        Ok(
            json!({"stdout":logs.stdout,"stderr":logs.stderr,"stdout_truncated":logs.stdout_truncated,"stderr_truncated":logs.stderr_truncated}),
        )
    }
    pub async fn wait(&self, id: u64, timeout_ms: u64) -> Result<Value> {
        ensure!(
            (1..=86400000).contains(&timeout_ms),
            "wait timeout must be 1..86400000 ms"
        );
        let start = Instant::now();
        loop {
            let remaining = Duration::from_millis(timeout_ms).saturating_sub(start.elapsed());
            ensure!(
                !remaining.is_zero(),
                "job wait deadline exceeded; job remains attached by id {id}"
            );
            let job = tokio::time::timeout(remaining, self.job(id))
                .await
                .context("job wait deadline exceeded")??;
            if terminal(&job) {
                return Ok(job);
            }
            tokio::time::sleep(remaining.min(Duration::from_millis(100))).await;
        }
    }
    pub async fn artifact_status(&self, digest: String) -> Result<Value> {
        let status = self
            .call(
                self.artifacts()
                    .status(self.request(wire::ArtifactRequest { digest })),
            )
            .await?;
        ensure!(
            status.complete,
            "artifact is not complete on the controller"
        );
        Ok(view::artifact_json(
            status
                .artifact
                .as_ref()
                .context("missing artifact descriptor")?,
        ))
    }
    pub async fn put(&self, path: PathBuf, kind: mesh_artifact::ArtifactKind) -> Result<Value> {
        let value = artifact::upload_file(
            &mut self.artifacts(),
            &self.token,
            &path,
            kind,
            mesh_artifact::Compression::None,
        )
        .await?;
        Ok(view::artifact_json(&value))
    }
    pub async fn get(&self, digest: String, path: PathBuf) -> Result<Value> {
        let d = artifact::download_file(
            &mut self.artifacts(),
            &self.token,
            digest.parse().map_err(anyhow::Error::msg)?,
            &path,
            mesh_artifact::Compression::None,
        )
        .await?;
        Ok(serde_json::to_value(d)?)
    }
}
pub fn terminal(job: &Value) -> bool {
    matches!(
        job["state"].as_str(),
        Some("succeeded" | "failed" | "cancelled" | "lost")
    )
}
