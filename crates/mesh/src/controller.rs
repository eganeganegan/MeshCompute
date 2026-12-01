// Tonic server traits and wire errors use tonic::Status directly.
#![allow(clippy::result_large_err)]

use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use mesh_artifact::{
    ArtifactKind as StoredKind, Compression as StoredCompression, Descriptor as StoredDescriptor,
    Digest, Store as ArtifactStore,
};
use mesh_protocol::v1::{
    artifact_service_server::{ArtifactService, ArtifactServiceServer},
    operator_service_server::{OperatorService, OperatorServiceServer},
    worker_service_server::{WorkerService, WorkerServiceServer},
    *,
};
use prost::Message;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc},
};
use tokio_stream::{
    Stream, StreamExt,
    wrappers::{ReceiverStream, TcpListenerStream},
};
use tonic::{
    Code, Request, Response, Status,
    transport::{Certificate, Identity, Server, ServerTlsConfig},
};

use crate::{
    MAX_LOG_BYTES, Token, resources,
    security::{Permission, Security},
    shutdown,
    store::{Error, LeaseState, Store},
    worker_id,
};

type Reply<T> = std::result::Result<Response<T>, Status>;
type Checked<T> = std::result::Result<T, Status>;

#[derive(Clone)]
struct Controller {
    store: Arc<Mutex<Store>>,
    artifacts: ArtifactStore,
    artifact_bytes_sent: Arc<AtomicU64>,
    artifact_bytes_received: Arc<AtomicU64>,
    database_slot: Arc<Semaphore>,
    #[cfg(test)]
    worker_token: Token,
    #[cfg(test)]
    operator_token: Token,
    ttl_ms: u32,
    security: Security,
    transfers: Arc<Semaphore>,
    max_artifact_bytes: u64,
}

pub struct Options {
    pub address: SocketAddr,
    pub database: PathBuf,
    pub artifact_store: PathBuf,
    pub tls: Option<(PathBuf, PathBuf)>,
    pub lease_secs: u32,
    pub client_ca: Option<PathBuf>,
    pub security_policy: Option<PathBuf>,
    pub artifact_quota: u64,
    pub max_artifact_bytes: u64,
    pub scheduling: Option<mesh_scheduler::EnergyConfig>,
}

pub async fn start(options: Options) -> Result<()> {
    use std::io::Write;

    anyhow::ensure!(
        options.address.ip().is_loopback()
            || (options.tls.is_some()
                && options.client_ca.is_some()
                && options.security_policy.is_some()),
        "remote listening requires TLS, --client-ca, and --security-policy"
    );
    anyhow::ensure!(
        options.client_ca.is_none() || options.tls.is_some(),
        "--client-ca requires TLS"
    );
    anyhow::ensure!(
        options.artifact_quota > 0
            && options.max_artifact_bytes > 0
            && options.max_artifact_bytes <= options.artifact_quota,
        "artifact limits must be positive and max artifact must fit quota"
    );
    let (security, reloader) = if let Some(path) = options.security_policy {
        let (security, reloader) = Security::managed(path).await?;
        (security, Some(reloader))
    } else {
        let worker = Token::from_env("MESH_WORKER_TOKEN")?;
        let operator = Token::from_env("MESH_OPERATOR_TOKEN")?;
        anyhow::ensure!(worker != operator, "operator and worker tokens must differ");
        (Security::legacy(&worker, &operator), None)
    };
    let quota = options.artifact_quota;
    let database = options.database;
    let artifacts_path = options.artifact_store;
    let scheduling = options.scheduling;
    let (store, artifacts) = tokio::task::spawn_blocking(move || {
        let mut store = Store::open(&database)?;
        if let Some(config) = scheduling {
            store.configure_energy(config).map_err(anyhow::Error::msg)?;
        }
        Ok::<_, anyhow::Error>((store, ArtifactStore::open_durable(artifacts_path, quota)?))
    })
    .await??;
    let service = Controller {
        store: Arc::new(Mutex::new(store)),
        artifacts,
        artifact_bytes_sent: Arc::new(AtomicU64::new(0)),
        artifact_bytes_received: Arc::new(AtomicU64::new(0)),
        database_slot: Arc::new(Semaphore::new(1)),
        #[cfg(test)]
        worker_token: Token::parse(&"ab".repeat(32))?,
        #[cfg(test)]
        operator_token: Token::parse(&"cd".repeat(32))?,
        security: security.clone(),
        transfers: Arc::new(Semaphore::new(8)),
        max_artifact_bytes: options.max_artifact_bytes,
        ttl_ms: options.lease_secs * 1000,
    };

    service.db(Store::maintain).await?;

    let mut server = Server::builder()
        .concurrency_limit_per_connection(16)
        .max_concurrent_streams(16)
        .http2_max_header_list_size(16 * 1024)
        .timeout(Duration::from_secs(30))
        .http2_keepalive_interval(Some(Duration::from_secs(15)))
        .http2_keepalive_timeout(Some(Duration::from_secs(5)));
    let scheme = if let Some((cert, key)) = options.tls {
        let client_ca = options.client_ca;
        let tls = tokio::task::spawn_blocking(move || -> Result<_> {
            let identity = Identity::from_pem(std::fs::read(cert)?, std::fs::read(key)?);
            let mut tls = ServerTlsConfig::new().identity(identity);
            if let Some(path) = client_ca {
                tls = tls.client_ca_root(Certificate::from_pem(std::fs::read(path)?));
            }
            Ok(tls)
        })
        .await??;
        server = server.tls_config(tls)?;
        "https"
    } else {
        anyhow::ensure!(
            options.address.ip().is_loopback(),
            "remote listening requires --tls-cert and --tls-key"
        );
        "http"
    };
    let listener = TcpListener::bind(options.address)
        .await
        .context("binding controller")?;
    println!("{scheme}://{}", listener.local_addr()?);
    std::io::stdout().flush()?;

    let maintenance = service.clone();
    let caretaker = tokio::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_millis(500));
        let mut garbage_at = tokio::time::Instant::now() + Duration::from_secs(300);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            if let Err(error) = maintenance.db(|store, now| store.maintain(now)).await {
                tracing::warn!("mesh controller: maintenance: {}", error.message());
            }
            if tokio::time::Instant::now() >= garbage_at {
                garbage_at += Duration::from_secs(300);
                let artifacts = maintenance.artifacts.clone();
                tokio::task::spawn_blocking(move || {
                    if let Err(error) = artifacts.collect_garbage() {
                        tracing::warn!("mesh controller: artifact cleanup: {error}");
                    }
                });
            }
        }
    });

    let admission = move |request| {
        security.admit()?;
        security.authenticate(&request, Permission::Connect)?;
        Ok(request)
    };
    let connections = Arc::new(Semaphore::new(128));
    let incoming = TcpListenerStream::new(listener).filter_map(move |socket| match socket {
        Ok(socket) => connections.clone().try_acquire_owned().ok().map(|permit| {
            Ok::<_, std::io::Error>(crate::admission::Connection {
                socket,
                _permit: permit,
            })
        }),
        Err(error) => Some(Err(error)),
    });
    let (stopping, incoming_stop) = tokio::sync::oneshot::channel();
    let server = server
        .add_service(tonic::service::interceptor::InterceptedService::new(
            WorkerServiceServer::new(service.clone())
                .max_decoding_message_size(256 * 1024)
                .max_encoding_message_size(16 * 1024 * 1024),
            admission.clone(),
        ))
        .add_service(tonic::service::interceptor::InterceptedService::new(
            OperatorServiceServer::new(service.clone())
                .max_decoding_message_size(64 * 1024)
                .max_encoding_message_size(4 * 1024 * 1024),
            admission.clone(),
        ))
        .add_service(tonic::service::interceptor::InterceptedService::new(
            ArtifactServiceServer::new(service)
                .max_decoding_message_size(1024 * 1024)
                .max_encoding_message_size(1024 * 1024),
            admission,
        ))
        .serve_with_incoming_shutdown(incoming, async {
            let _ = incoming_stop.await;
        });
    tokio::pin!(server);
    let result = tokio::select! {
        result = &mut server => result,
        () = shutdown() => {
            let _ = stopping.send(());
            match tokio::time::timeout(Duration::from_secs(3), &mut server).await {
                Ok(result) => result,
                Err(_) => Ok(()),
            }
        }
    };
    caretaker.abort();
    if let Some(reloader) = reloader {
        reloader.abort();
    }
    result?;
    Ok(())
}

impl Controller {
    async fn db<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Store, i64) -> crate::store::Result<T> + Send + 'static,
    ) -> Checked<T> {
        let permit = self
            .database_slot
            .clone()
            .acquire_owned()
            .await
            .map_err(internal)?;
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut store = store.lock().map_err(internal)?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(internal)?;
            let now = i64::try_from(now.as_millis()).map_err(internal)?;
            work(&mut store, now).map_err(|error| match error {
                Error::Rpc(code, message) => status(code, message),
                Error::Sql(error) => internal(error),
            })
        })
        .await
        .map_err(internal)?
    }

    fn lease(&self, id: String, state: LeaseState) -> Lease {
        Lease {
            worker_id: id,
            valid_for_ms: self.ttl_ms,
            heartbeat_every_ms: (self.ttl_ms / 4).min(1000),
            cancel_requested: !state.cancellations.is_empty(),
            cancellations: state.cancellations,
            active: state.active,
            draining: state.draining,
            recovery_protocol: u32::from(state.recovery),
        }
    }
}

#[tonic::async_trait]
impl WorkerService for Controller {
    async fn publish_logs(&self, request: Request<LiveLogUpdate>) -> Reply<Ack> {
        let mut update = self.security.authorize_worker(request)?;
        let (id, session) = credentials(update.credentials.take())?;
        let logs = update
            .logs
            .as_ref()
            .ok_or_else(|| invalid("logs are required"))?;
        if update.job_id == 0
            || update.job_id > i64::MAX as u64
            || !(1..=5).contains(&update.attempt)
            || update.execution_id.len() != 16
            || logs.stdout.len() > MAX_LOG_BYTES
            || logs.stderr.len() > MAX_LOG_BYTES
        {
            return Err(invalid("invalid live logs"));
        }
        self.db(move |store, now| store.publish_logs(now, &id, &session, update))
            .await?;
        Ok(Response::new(Ack {}))
    }

    async fn register(&self, request: Request<RegisterRequest>) -> Reply<Lease> {
        let request = self.security.authorize_worker(request)?;
        if request.recovery_protocol > 1
            || (self.security.is_managed() && request.recovery_protocol != 1)
        {
            return Err(invalid("unsupported recovery protocol"));
        }
        let (id, session) = credentials(request.credentials)?;
        let caps = request
            .capabilities
            .ok_or_else(|| invalid("capabilities are required"))?;
        if !identifier(&caps.os)
            || !identifier(&caps.arch)
            || caps.cpu_parallelism == 0
            || !resources::valid_capacity(&caps)
            || !valid_json(&caps.inventory_json)
            || !valid_json(&caps.calibration_json)
            || validate_cache_inventory(caps.cache.as_ref()).is_err()
            || caps.system_memory_bytes == Some(0)
            || request.name.len() > 128
            || request.name.chars().any(char::is_control)
        {
            return Err(invalid("invalid worker name or capabilities"));
        }
        let worker_id = id.clone();
        validate_telemetry(&caps.telemetry_json)?;
        let ttl = i64::from(self.ttl_ms);
        let cancel = self
            .db(move |store, now| {
                store.register(
                    now,
                    ttl,
                    &worker_id,
                    &session,
                    &request.name,
                    &caps,
                    request.recovery_protocol >= 1,
                )
            })
            .await?;
        Ok(Response::new(self.lease(id, cancel)))
    }

    async fn heartbeat(&self, request: Request<HeartbeatRequest>) -> Reply<Lease> {
        let request = self.security.authorize_worker(request)?;
        validate_cache_inventory(request.cache.as_ref())?;
        validate_telemetry(&request.telemetry_json)?;
        if request.known.len() > 2 * resources::MAX_SLOTS as usize
            || request.known.iter().any(|a| {
                a.job_id == 0 || a.job_id > i64::MAX as u64 || !(1..=5).contains(&a.attempt)
            })
        {
            return Err(invalid("invalid acknowledged attempts"));
        }
        let (id, session) = credentials(request.credentials)?;
        let worker_id = id.clone();
        let ttl = i64::from(self.ttl_ms);
        let cancel = self
            .db(move |store, now| {
                store.heartbeat_with_telemetry(
                    now,
                    ttl,
                    &worker_id,
                    &session,
                    request.cache,
                    &request.known,
                    request.draining,
                    request.telemetry_json,
                )
            })
            .await?;
        Ok(Response::new(self.lease(id, cancel)))
    }

    async fn acquire(&self, request: Request<AcquireRequest>) -> Reply<Assignment> {
        let request = self.security.authorize_worker(request)?;
        if request.known.len() > 2 * resources::MAX_SLOTS as usize
            || request.known.iter().any(|a| {
                a.job_id == 0 || a.job_id > i64::MAX as u64 || !(1..=5).contains(&a.attempt)
            })
        {
            return Err(invalid("too many acknowledged assignments"));
        }
        let (id, session) = credentials(request.credentials)?;
        let task = self
            .db(move |store, now| {
                store.acquire(
                    now,
                    &id,
                    &session,
                    request.multi_slot.then_some(request.known.as_slice()),
                )
            })
            .await?;
        Ok(Response::new(Assignment { task }))
    }

    async fn probe(&self, request: Request<ProbeRequest>) -> Reply<ProbeResponse> {
        let request = self.security.authorize(request, Permission::Worker)?;
        if request.data.len() > 128 * 1024 {
            return Err(invalid("calibration payload exceeds 128 KiB"));
        }
        Ok(Response::new(ProbeResponse { data: request.data }))
    }

    async fn report(&self, request: Request<ReportRequest>) -> Reply<Ack> {
        let mut request = self.security.authorize_worker(request)?;
        let (id, session) = credentials(request.credentials.take())?;
        checked_id(request.job_id)?;
        let result = request
            .result
            .as_ref()
            .ok_or_else(|| invalid("result is required"))?;
        let logs = request
            .logs
            .as_ref()
            .ok_or_else(|| invalid("logs are required"))?;
        if request.attempt == 0
            || request.attempt > 5
            || !matches!(request.execution_id.len(), 0 | 16)
            || FailureClass::try_from(result.failure).is_err()
            || result.error.len() > 2048
            || result.duration_ms > i64::MAX as u64
            || (result.exit_code.is_some() && result.signal.is_some())
            || (result.exit_code.is_none() && result.signal.is_none() && result.error.is_empty())
            || logs.stdout.len() > MAX_LOG_BYTES
            || logs.stderr.len() > MAX_LOG_BYTES
            || request.outputs.len() > 128
            || request.outputs.iter().any(|output| {
                !safe_relative(&output.path)
                    || output
                        .artifact
                        .as_ref()
                        .is_none_or(|descriptor| from_wire_descriptor(descriptor).is_err())
            })
            || request
                .execution_metadata
                .as_ref()
                .is_some_and(|descriptor| {
                    from_wire_descriptor(descriptor)
                        .map_or(true, |value| value.kind != StoredKind::WorkflowMetadata)
                })
            || request.result_manifest.as_ref().is_some_and(|descriptor| {
                from_wire_descriptor(descriptor)
                    .map_or(true, |value| value.kind != StoredKind::TaskResultManifest)
            })
        {
            return Err(invalid("invalid result summary, attempt, or log size"));
        }
        let descriptors = request
            .outputs
            .iter()
            .filter_map(|output| output.artifact.as_ref())
            .chain(request.execution_metadata.iter())
            .chain(request.result_manifest.iter())
            .map(from_wire_descriptor)
            .collect::<Checked<Vec<_>>>()?;
        if !descriptors.is_empty() {
            let report = request.clone();
            let worker = id.clone();
            let nonce = session.clone();
            let needs_verification = self
                .db(move |store, now| {
                    store.report_needs_verification(now, &worker, &nonce, &report)
                })
                .await?;
            if !needs_verification {
                return Ok(Response::new(Ack {}));
            }
            let store = self.artifacts.clone();
            tokio::task::spawn_blocking(move || {
                for descriptor in descriptors {
                    verify_artifact(&store, &descriptor)?;
                    if descriptor.kind == StoredKind::DirectoryManifest {
                        let manifest =
                            mesh_artifact::DirectoryManifest::read(&store, descriptor.digest)
                                .map_err(artifact_error)?;
                        for member in manifest.entries {
                            verify_artifact(
                                &store,
                                &StoredDescriptor {
                                    digest: member.digest,
                                    size: member.size,
                                    kind: StoredKind::Output,
                                },
                            )?;
                        }
                    }
                }
                Ok::<_, Status>(())
            })
            .await
            .map_err(internal)??;
        }
        self.db(move |store, now| store.report(now, &id, &session, request))
            .await?;
        Ok(Response::new(Ack {}))
    }

    async fn publish_checkpoint(&self, request: Request<PublishCheckpointRequest>) -> Reply<Ack> {
        let mut request = self.security.authorize_worker(request)?;
        let (id, session) = credentials(request.credentials.take())?;
        checked_id(request.job_id)?;
        if !(1..=5).contains(&request.attempt)
            || request.execution_id.len() != 16
            || request.sequence == 0
            || request.sequence > i64::MAX as u64
        {
            return Err(invalid("invalid checkpoint attempt or sequence"));
        }
        let descriptor = from_wire_descriptor(
            request
                .artifact
                .as_ref()
                .ok_or_else(|| invalid("checkpoint artifact is required"))?,
        )?;
        if descriptor.kind != StoredKind::Checkpoint {
            return Err(invalid("artifact is not a checkpoint"));
        }
        if let Some(artifact) = request.artifact.as_mut() {
            artifact.digest = descriptor.digest.to_string();
        }
        let artifacts = self.artifacts.clone();
        tokio::task::spawn_blocking(move || verify_artifact(&artifacts, &descriptor))
            .await
            .map_err(internal)??;
        self.db(move |store, now| store.publish_checkpoint(now, &id, &session, request))
            .await?;
        Ok(Response::new(Ack {}))
    }

    async fn disconnect(&self, request: Request<DisconnectRequest>) -> Reply<Ack> {
        let (id, session) = credentials(self.security.authorize_worker(request)?.credentials)?;
        self.db(move |store, now| store.disconnect(now, &id, &session))
            .await?;
        Ok(Response::new(Ack {}))
    }
}

#[tonic::async_trait]
impl OperatorService for Controller {
    async fn monitor(&self, request: Request<MonitorRequest>) -> Reply<MonitorResponse> {
        let mut query = self.security.authorize(request, Permission::Read)?;
        if query.limit == 0 {
            query.limit = 100;
        }
        if query.limit > 200
            || query.job_id > i64::MAX as u64
            || query.before_job_id > i64::MAX as u64
            || query.after_event_id > i64::MAX as u64
            || query.worker_id.len() > 128
            || !crate::monitor::TOPICS.contains(&query.topic.as_str())
            || (matches!(query.topic.as_str(), "trace" | "explain") && query.job_id == 0)
        {
            return Err(invalid("invalid monitoring query"));
        }
        let value = self.db(move |store, now| store.monitor(now, query)).await?;
        let json = serde_json::to_vec(&value).map_err(internal)?;
        if json.len() > 4 * 1024 * 1024 {
            return Err(Status::resource_exhausted(
                "monitoring response exceeds 4 MiB; reduce limit",
            ));
        }
        Ok(Response::new(MonitorResponse { json }))
    }

    async fn configure_monitoring(
        &self,
        request: Request<MonitorConfiguration>,
    ) -> Reply<MonitorResponse> {
        let request = self.security.authorize(request, Permission::Admin)?;
        if request.json.len() > 4096 {
            return Err(invalid("monitoring config exceeds 4 KiB"));
        }
        let config: crate::monitor::Config = serde_json::from_slice(&request.json)
            .map_err(|_| invalid("invalid monitoring config"))?;
        config
            .validate()
            .map_err(|_| invalid("monitoring retention outside allowed bounds"))?;
        let value = self
            .db(move |store, now| store.configure_monitoring(now, config))
            .await?;
        tracing::info!(event="monitoring_configured", config=%value);
        Ok(Response::new(MonitorResponse {
            json: serde_json::to_vec(&value).map_err(internal)?,
        }))
    }

    async fn features(&self, request: Request<Ack>) -> Reply<ControllerFeatures> {
        self.security.authorize(request, Permission::Read)?;
        Ok(Response::new(ControllerFeatures {
            monitoring_protocol: 1,
            resource_protocol: 1,
            artifact_protocol: 1,
            recovery_protocol: 1,
        }))
    }

    async fn submit(&self, request: Request<SubmitRequest>) -> Reply<Job> {
        let principal = self.security.authenticate(&request, Permission::Submit)?;
        let request = request.into_inner();
        if self.security.is_managed() && request.request_id.len() != 16 {
            return Err(invalid("managed submissions require a 16-byte request ID"));
        }
        let mut task = request.task.ok_or_else(|| invalid("task is required"))?;
        if let Some(platform) = &mut task.platform {
            platform.arch = resources::canonical_arch(&platform.arch).to_string();
        }
        validate_task(&task)?;
        principal.execution(&task)?;
        task.staging_objects.clear();
        if !task.inputs.is_empty() {
            let store = self.artifacts.clone();
            let mut inputs = task.inputs.clone();
            let (inputs, objects) = tokio::task::spawn_blocking(move || -> Checked<_> {
                let mut members = BTreeMap::new();
                for input in &mut inputs {
                    let wire = input.artifact.as_mut().expect("validated input");
                    let descriptor = from_wire_descriptor(wire)?;
                    let stored = require_artifact(&store, &descriptor)?;
                    wire.digest = descriptor.digest.to_string();
                    if descriptor.kind == StoredKind::DirectoryManifest
                        || stored.kind == StoredKind::DirectoryManifest
                    {
                        if input.executable {
                            return Err(invalid("directory inputs cannot be executable"));
                        }
                        wire.kind = ArtifactKind::DirectoryManifest as i32;
                        let manifest =
                            mesh_artifact::DirectoryManifest::read(&store, descriptor.digest)
                                .map_err(artifact_error)?;
                        for member in manifest.entries {
                            let descriptor = StoredDescriptor {
                                digest: member.digest,
                                size: member.size,
                                kind: StoredKind::Output,
                            };
                            require_artifact(&store, &descriptor)?;
                            members
                                .entry(descriptor.digest)
                                .or_insert_with(|| to_wire_descriptor(&descriptor));
                            if members.len() > 100_000 {
                                return Err(invalid("task exceeds the directory member limit"));
                            }
                        }
                    }
                }
                Ok((inputs, members.into_values().collect()))
            })
            .await
            .map_err(internal)??;
            task.inputs = inputs;
            task.staging_objects = objects;
        }
        let key = match request.request_id.len() {
            0 => None,
            16 => Some(request.request_id),
            _ => return Err(invalid("request ID must be 16 bytes")),
        };
        Ok(Response::new(
            self.db(move |store, now| store.submit(now, task, key))
                .await?,
        ))
    }

    async fn list_jobs(&self, request: Request<ListJobsRequest>) -> Reply<JobList> {
        let request = self.security.authorize(request, Permission::Read)?;
        let before = if request.before_id == 0 {
            0
        } else {
            checked_id(request.before_id)?
        };
        let limit = page_limit(request.limit)?;
        let jobs = self
            .db(move |store, now| store.jobs(now, limit, before))
            .await?;
        Ok(Response::new(JobList { jobs }))
    }

    async fn get_job(&self, request: Request<JobRequest>) -> Reply<Job> {
        let id = checked_id(self.security.authorize(request, Permission::Read)?.job_id)?;
        Ok(Response::new(
            self.db(move |store, now| store.get(now, id)).await?,
        ))
    }

    async fn logs(&self, request: Request<JobRequest>) -> Reply<JobLogs> {
        let id = checked_id(self.security.authorize(request, Permission::Read)?.job_id)?;
        Ok(Response::new(
            self.db(move |store, now| store.monitored_logs(now, id))
                .await?,
        ))
    }

    async fn cancel(&self, request: Request<JobRequest>) -> Reply<Job> {
        let id = checked_id(self.security.authorize(request, Permission::Admin)?.job_id)?;
        Ok(Response::new(
            self.db(move |store, now| store.cancel(now, id)).await?,
        ))
    }

    async fn set_worker_mode(&self, request: Request<SetWorkerModeRequest>) -> Reply<Worker> {
        let request = self.security.authorize(request, Permission::Admin)?;
        let mode =
            WorkerMode::try_from(request.mode).map_err(|_| invalid("invalid worker mode"))?;
        if mode == WorkerMode::Unspecified
            || request.worker_id.len() != 64
            || !request
                .worker_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(invalid("invalid worker ID or mode"));
        }
        let id = request.worker_id.to_ascii_lowercase();
        Ok(Response::new(
            self.db(move |store, now| store.set_worker_mode(now, &id, mode))
                .await?,
        ))
    }

    async fn list_workers(&self, request: Request<ListWorkersRequest>) -> Reply<WorkerList> {
        let request = self.security.authorize(request, Permission::Read)?;
        let limit = page_limit(request.limit)?;
        if !request.after_id.is_empty() && !identifier(&request.after_id) {
            return Err(invalid("invalid worker cursor"));
        }
        let workers = self
            .db(move |store, now| {
                store.maintain(now)?;
                store.workers(now, limit, &request.after_id)
            })
            .await?;
        Ok(Response::new(WorkerList { workers }))
    }
}

#[tonic::async_trait]
impl ArtifactService for Controller {
    type DownloadStream =
        Pin<Box<dyn Stream<Item = std::result::Result<ArtifactChunk, Status>> + Send>>;

    async fn status(&self, request: Request<ArtifactRequest>) -> Reply<ArtifactStatus> {
        self.security
            .authenticate(&request, Permission::ArtifactRead)?;
        let digest = parse_digest(&request.get_ref().digest)?;
        let store = self.artifacts.clone();
        let status = tokio::task::spawn_blocking(move || -> Checked<ArtifactStatus> {
            if let Some(descriptor) = store.descriptor(digest) {
                Ok(ArtifactStatus {
                    committed_size: descriptor.size,
                    artifact: Some(to_wire_descriptor(&descriptor)),
                    complete: true,
                })
            } else {
                Ok(ArtifactStatus {
                    committed_size: store.partial_offset(digest).map_err(artifact_error)?,
                    artifact: None,
                    complete: false,
                })
            }
        })
        .await
        .map_err(internal)??;
        Ok(Response::new(status))
    }

    async fn upload(
        &self,
        request: Request<tonic::Streaming<ArtifactChunk>>,
    ) -> Reply<ArtifactDescriptor> {
        self.security
            .authenticate(&request, Permission::ArtifactWrite)?;
        let permit = self
            .transfers
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("artifact transfer capacity reached"))?;
        let maximum = self.max_artifact_bytes;
        let mut stream = request.into_inner();
        let first = artifact_message(&mut stream)
            .await?
            .ok_or_else(|| invalid("artifact upload contains no chunks"))?;
        let expected = from_wire_descriptor(
            first
                .artifact
                .as_ref()
                .ok_or_else(|| invalid("first artifact chunk requires a descriptor"))?,
        )?;
        if expected.size > maximum {
            return Err(Status::resource_exhausted(
                "artifact exceeds per-object quota",
            ));
        }
        let expected_descriptor = expected.clone();
        let bytes_received = self.artifact_bytes_received.clone();
        bytes_received.fetch_add(first.data.len() as u64, Ordering::Relaxed);
        let (sender, mut receiver) = mpsc::channel::<ArtifactChunk>(4);
        sender
            .send(first)
            .await
            .map_err(|_| internal("artifact writer stopped"))?;
        let store = self.artifacts.clone();
        let writer = tokio::task::spawn_blocking(move || -> Checked<StoredDescriptor> {
            let _permit = permit;
            let mut writer = store.begin(expected).map_err(artifact_error)?;
            if writer.is_complete() {
                return Ok(expected_descriptor);
            }
            // A concurrent uploader may advance the durable prefix after
            // the sender queries status. Let it query the new offset and retry.
            let mut first = true;
            while let Some(chunk) = receiver.blocking_recv() {
                if first && chunk.offset != writer.offset() {
                    return Err(Status::aborted("artifact upload position changed"));
                }
                first = false;
                if let Some(descriptor) = chunk.artifact.as_ref() {
                    let descriptor = from_wire_descriptor(descriptor)?;
                    if descriptor != expected_descriptor {
                        return Err(invalid("artifact descriptor changed during upload"));
                    }
                }
                let compression = from_wire_compression(chunk.compression)?;
                writer
                    .write_chunk_limited(chunk.offset, &chunk.data, compression, 256 * 1024)
                    .map_err(artifact_error)?;
            }
            writer.finish().map_err(|error| {
                if error.kind() == std::io::ErrorKind::UnexpectedEof {
                    Status::aborted("artifact upload stopped before all bytes arrived")
                } else {
                    artifact_error(error)
                }
            })
        });
        while let Some(chunk) = artifact_message(&mut stream).await? {
            bytes_received.fetch_add(chunk.data.len() as u64, Ordering::Relaxed);
            if sender.send(chunk).await.is_err() {
                break;
            }
        }
        drop(sender);
        let descriptor = writer.await.map_err(internal)??;
        Ok(Response::new(to_wire_descriptor(&descriptor)))
    }

    async fn download(&self, request: Request<ArtifactReadRequest>) -> Reply<Self::DownloadStream> {
        self.security
            .authenticate(&request, Permission::ArtifactRead)?;
        let permit = self
            .transfers
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("artifact transfer capacity reached"))?;
        let request = request.into_inner();
        let digest = parse_digest(&request.digest)?;
        let chunk_size = match request.chunk_size {
            0 => 256 * 1024,
            1..=262_144 => request.chunk_size as usize,
            _ => return Err(invalid("artifact chunk size exceeds 256 KiB")),
        };
        let compression = from_wire_compression(request.compression)?;
        let compression_wire = request.compression;
        let store = self.artifacts.clone();
        let bytes_sent = self.artifact_bytes_sent.clone();
        let (sender, receiver) = mpsc::channel(4);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let chunks = store.read_chunks(digest, request.offset, chunk_size, compression);
            let result = match chunks {
                Ok(mut chunks) => {
                    let descriptor = to_wire_descriptor(chunks.descriptor());
                    let mut first = true;
                    let mut failure = None;
                    for chunk in &mut chunks {
                        match chunk {
                            Ok((offset, data)) => {
                                bytes_sent.fetch_add(data.len() as u64, Ordering::Relaxed);
                                let message = ArtifactChunk {
                                    artifact: first.then(|| descriptor.clone()),
                                    offset,
                                    data,
                                    compression: compression_wire,
                                };
                                first = false;
                                if send_artifact_chunk(&sender, Ok(message)).is_err() {
                                    return;
                                }
                            }
                            Err(error) => {
                                failure = Some(artifact_error(error));
                                break;
                            }
                        }
                    }
                    failure
                }
                Err(error) => Some(artifact_error(error)),
            };
            if let Some(error) = result {
                let _ = send_artifact_chunk(&sender, Err(error));
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    async fn inventory(&self, request: Request<Ack>) -> Reply<ArtifactCacheInventory> {
        self.security
            .authenticate(&request, Permission::ArtifactRead)?;
        let store = self.artifacts.clone();
        let sent = self.artifact_bytes_sent.load(Ordering::Relaxed);
        let received = self.artifact_bytes_received.load(Ordering::Relaxed);
        let mut inventory =
            tokio::task::spawn_blocking(move || to_wire_inventory(store.inventory_limit(1024)))
                .await
                .map_err(internal)?;
        inventory.network_bytes_sent = sent;
        inventory.network_bytes_received = received;
        Ok(Response::new(inventory))
    }
}

fn send_artifact_chunk(
    sender: &mpsc::Sender<std::result::Result<ArtifactChunk, Status>>,
    mut value: std::result::Result<ArtifactChunk, Status>,
) -> Checked<()> {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match sender.try_send(value) {
            Ok(()) => return Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                return Err(Status::cancelled("download closed"));
            }
            Err(mpsc::error::TrySendError::Full(chunk)) => value = chunk,
        }
        if std::time::Instant::now() >= deadline {
            return Err(Status::deadline_exceeded(
                "download consumer stopped making progress",
            ));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

async fn artifact_message(
    stream: &mut tonic::Streaming<ArtifactChunk>,
) -> Checked<Option<ArtifactChunk>> {
    tokio::time::timeout(Duration::from_secs(30), stream.message())
        .await
        .map_err(|_| Status::deadline_exceeded("artifact upload stopped making progress"))?
}

fn parse_digest(value: &str) -> Checked<Digest> {
    value
        .parse()
        .map_err(|_| invalid("invalid artifact digest"))
}

fn from_wire_descriptor(descriptor: &ArtifactDescriptor) -> Checked<StoredDescriptor> {
    if descriptor.size > i64::MAX as u64 {
        return Err(invalid("artifact exceeds supported size"));
    }
    let kind = match ArtifactKind::try_from(descriptor.kind).unwrap_or_default() {
        ArtifactKind::Input => StoredKind::Input,
        ArtifactKind::Output => StoredKind::Output,
        ArtifactKind::DirectoryManifest => StoredKind::DirectoryManifest,
        ArtifactKind::Executable => StoredKind::Executable,
        ArtifactKind::WorkflowMetadata => StoredKind::WorkflowMetadata,
        ArtifactKind::Checkpoint => StoredKind::Checkpoint,
        ArtifactKind::TaskResultManifest => StoredKind::TaskResultManifest,
        ArtifactKind::Unspecified => return Err(invalid("artifact kind is required")),
    };
    Ok(StoredDescriptor {
        digest: parse_digest(&descriptor.digest)?,
        size: descriptor.size,
        kind,
    })
}

fn to_wire_descriptor(descriptor: &StoredDescriptor) -> ArtifactDescriptor {
    let kind = match descriptor.kind {
        StoredKind::Input => ArtifactKind::Input,
        StoredKind::Output => ArtifactKind::Output,
        StoredKind::DirectoryManifest => ArtifactKind::DirectoryManifest,
        StoredKind::Executable => ArtifactKind::Executable,
        StoredKind::WorkflowMetadata => ArtifactKind::WorkflowMetadata,
        StoredKind::Checkpoint => ArtifactKind::Checkpoint,
        StoredKind::TaskResultManifest => ArtifactKind::TaskResultManifest,
    };
    ArtifactDescriptor {
        digest: descriptor.digest.to_string(),
        size: descriptor.size,
        kind: kind as i32,
    }
}

fn from_wire_compression(compression: i32) -> Checked<StoredCompression> {
    match ArtifactCompression::try_from(compression)
        .map_err(|_| invalid("unknown artifact compression"))?
    {
        ArtifactCompression::None => Ok(StoredCompression::None),
        ArtifactCompression::Rle => Ok(StoredCompression::Rle),
    }
}

fn to_wire_inventory(inventory: mesh_artifact::Inventory) -> ArtifactCacheInventory {
    ArtifactCacheInventory {
        capacity_bytes: inventory.capacity_bytes,
        used_bytes: inventory.used_bytes,
        pinned_bytes: inventory.pinned_bytes,
        artifacts: inventory.artifacts.iter().map(to_wire_descriptor).collect(),
        bytes_read: inventory.metrics.bytes_read,
        bytes_written: inventory.metrics.bytes_written,
        cache_hits: inventory.metrics.cache_hits,
        cache_misses: inventory.metrics.cache_misses,
        evictions: inventory.metrics.evictions,
        integrity_failures: inventory.metrics.integrity_failures,
        active_transfers: 0,
        network_bytes_sent: 0,
        network_bytes_received: 0,
        ..Default::default()
    }
}

fn artifact_error(error: std::io::Error) -> Status {
    let code = match error.kind() {
        std::io::ErrorKind::NotFound => Code::NotFound,
        std::io::ErrorKind::InvalidInput | std::io::ErrorKind::UnexpectedEof => {
            Code::FailedPrecondition
        }
        std::io::ErrorKind::InvalidData => Code::DataLoss,
        std::io::ErrorKind::PermissionDenied => Code::PermissionDenied,
        std::io::ErrorKind::StorageFull => Code::ResourceExhausted,
        _ => Code::Internal,
    };
    tracing::warn!("mesh controller: artifact store: {error}");
    Status::new(code, "artifact store operation failed; see controller logs")
}

fn credentials(credentials: Option<WorkerCredentials>) -> Checked<(String, Vec<u8>)> {
    let credentials = credentials.ok_or_else(|| invalid("worker credentials are required"))?;
    if credentials.key.len() != 32 || credentials.session.len() != 16 {
        return Err(invalid("invalid worker credential lengths"));
    }
    Ok((worker_id(&credentials.key), credentials.session))
}

fn validate_task(task: &Task) -> Checked<()> {
    if task.argv.first().is_none_or(String::is_empty)
        || task.argv.len() > 128
        || task.argv.iter().map(String::len).sum::<usize>() > 16 * 1024
        || task.argv.iter().any(|argument| argument.contains('\0'))
        || !(1..=5).contains(&task.max_attempts)
    {
        return Err(invalid("invalid task arguments or attempt limit"));
    }
    if task.platform.as_ref().is_some_and(|p| {
        (!p.os.is_empty() && !identifier(&p.os)) || (!p.arch.is_empty() && !identifier(&p.arch))
    }) {
        return Err(invalid("invalid task platform"));
    }
    if task
        .resources
        .as_ref()
        .is_some_and(|request| !resources::valid_request(request))
    {
        return Err(invalid("invalid resource request"));
    }
    if task.inputs.len() > 128
        || task.outputs.len() > 128
        || task
            .inputs
            .iter()
            .map(|input| input.path.len())
            .chain(task.outputs.iter().map(|output| output.path.len()))
            .sum::<usize>()
            > 32 * 1024
        || task.inputs.iter().any(|input| {
            !safe_relative(&input.path)
                || input
                    .artifact
                    .as_ref()
                    .is_none_or(|descriptor| from_wire_descriptor(descriptor).is_err())
        })
        || task.outputs.iter().any(|output| {
            !safe_relative(&output.path)
                || !matches!(
                    ArtifactKind::try_from(output.kind).unwrap_or_default(),
                    ArtifactKind::Output
                        | ArtifactKind::Checkpoint
                        | ArtifactKind::WorkflowMetadata
                )
        })
    {
        return Err(invalid("invalid artifact input or output specification"));
    }
    if let Some(retry) = &task.retry
        && (!(100..=300_000).contains(&retry.initial_backoff_ms)
            || !(retry.initial_backoff_ms..=300_000).contains(&retry.max_backoff_ms)
            || retry.retry_exit_codes.len() > 32
            || retry
                .retry_exit_codes
                .iter()
                .any(|code| !(1..=255).contains(code)))
    {
        return Err(invalid("invalid retry policy"));
    }
    if let Some(checkpoint) = &task.checkpoint
        && (!safe_relative(&checkpoint.path)
            || checkpoint.path.len() > 1024
            || !(100..=3_600_000).contains(&checkpoint.interval_ms)
            || !identifier(&checkpoint.format)
            || checkpoint.resume_argv.is_empty()
            || checkpoint.resume_argv[0].is_empty()
            || checkpoint.resume_argv.len() > 128
            || checkpoint
                .resume_argv
                .iter()
                .map(String::len)
                .sum::<usize>()
                > 16 * 1024
            || checkpoint.resume_argv.iter().any(|arg| arg.contains('\0'))
            || !checkpoint
                .resume_argv
                .iter()
                .any(|arg| arg.contains("{checkpoint}")))
    {
        return Err(invalid(
            "invalid checkpoint path, format, interval, or resume command",
        ));
    }
    let mut paths = BTreeSet::new();
    if !task
        .inputs
        .iter()
        .map(|input| input.path.as_str())
        .chain(task.outputs.iter().map(|output| output.path.as_str()))
        .chain(task.checkpoint.iter().map(|spec| spec.path.as_str()))
        .all(|path| paths.insert(path))
    {
        return Err(invalid("artifact paths must be unique"));
    }
    if paths.iter().any(|path| {
        Path::new(path)
            .ancestors()
            .skip(1)
            .any(|parent| parent.to_str().is_some_and(|parent| paths.contains(parent)))
    }) {
        return Err(invalid("artifact paths must not overlap"));
    }
    Ok(())
}

fn safe_relative(value: &str) -> bool {
    mesh_artifact::validate_relative(Path::new(value)).is_ok()
}

fn verify_artifact(store: &ArtifactStore, expected: &StoredDescriptor) -> Checked<()> {
    store
        .verify(expected.digest, expected.size)
        .map_err(artifact_error)
}

fn require_artifact(
    store: &ArtifactStore,
    expected: &StoredDescriptor,
) -> Checked<StoredDescriptor> {
    store
        .descriptor(expected.digest)
        .filter(|stored| stored.size == expected.size)
        .ok_or_else(|| {
            status(
                Code::FailedPrecondition,
                "referenced artifact is missing or has a different size",
            )
        })
}

fn validate_cache_inventory(inventory: Option<&ArtifactCacheInventory>) -> Checked<()> {
    let Some(inventory) = inventory else {
        return Ok(());
    };
    if inventory.artifacts.len() > 1024
        || inventory.pinned_bytes > inventory.used_bytes
        || inventory
            .capacity_bytes
            .is_some_and(|capacity| inventory.used_bytes > capacity)
        || inventory
            .artifacts
            .iter()
            .any(|descriptor| from_wire_descriptor(descriptor).is_err())
    {
        return Err(invalid("invalid artifact cache inventory"));
    }
    Ok(())
}

fn valid_json(bytes: &[u8]) -> bool {
    bytes.is_empty()
        || (bytes.len() <= 64 * 1024
            && serde_json::from_slice::<serde_json::Value>(bytes)
                .is_ok_and(|json| json.is_object()))
}

fn identifier(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn page_limit(limit: u32) -> Checked<u32> {
    match limit {
        0 => Ok(50),
        1..=100 => Ok(limit),
        _ => Err(invalid("page limit must be at most 100")),
    }
}

fn checked_id(id: u64) -> Checked<i64> {
    if (1..=i64::MAX as u64).contains(&id) {
        return Ok(id as i64);
    }
    Err(invalid("invalid job ID"))
}

fn invalid(message: &'static str) -> Status {
    status(Code::InvalidArgument, message)
}

fn internal(error: impl std::fmt::Display) -> Status {
    tracing::warn!("mesh controller: {error}");
    status(Code::Internal, "controller operation failed")
}

fn status(code: Code, message: &'static str) -> Status {
    let details = ControllerError {
        grpc_code: code as i32,
        message: message.into(),
    };
    Status::with_details(code, message, details.encode_to_vec().into())
}

fn validate_telemetry(bytes: &[u8]) -> Checked<()> {
    if bytes.is_empty() {
        return Ok(());
    }
    if bytes.len() > 64 * 1024 {
        return Err(invalid("telemetry exceeds 64 KiB"));
    }
    let telemetry: mesh_hardware::Telemetry =
        serde_json::from_slice(bytes).map_err(|_| invalid("invalid telemetry JSON"))?;
    telemetry
        .validate()
        .map_err(|_| invalid("invalid telemetry readings"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authenticated;

    fn controller(directory: &Path) -> Controller {
        Controller {
            store: Arc::new(Mutex::new(Store::open(&directory.join("mesh.db")).unwrap())),
            artifacts: ArtifactStore::open(directory.join("artifacts"), None).unwrap(),
            artifact_bytes_sent: Arc::new(AtomicU64::new(0)),
            artifact_bytes_received: Arc::new(AtomicU64::new(0)),
            database_slot: Arc::new(Semaphore::new(1)),
            worker_token: Token::parse(&"ab".repeat(32)).unwrap(),
            operator_token: Token::parse(&"cd".repeat(32)).unwrap(),
            ttl_ms: 60_000,
            security: Security::legacy(
                &Token::parse(&"ab".repeat(32)).unwrap(),
                &Token::parse(&"cd".repeat(32)).unwrap(),
            ),
            transfers: Arc::new(Semaphore::new(8)),
            max_artifact_bytes: 1024 * 1024,
        }
    }

    #[tokio::test]
    async fn monitoring_checks_roles_query_bounds_configuration_and_log_limits() {
        let directory = tempfile::tempdir().unwrap();
        let service = controller(directory.path());
        let request = MonitorRequest {
            topic: "status".into(),
            limit: 1,
            ..Default::default()
        };
        assert_eq!(
            service
                .monitor(authenticated(&service.worker_token, request.clone()))
                .await
                .unwrap_err()
                .code(),
            Code::Unauthenticated
        );
        let mut invalid = request.clone();
        invalid.limit = 201;
        assert_eq!(
            service
                .monitor(authenticated(&service.operator_token, invalid))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        let mut invalid = request.clone();
        invalid.topic = "unknown".into();
        assert_eq!(
            service
                .monitor(authenticated(&service.operator_token, invalid))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        let response = service
            .monitor(authenticated(&service.operator_token, request))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&response.json).unwrap()["total_workers"],
            0
        );
        assert_eq!(
            service
                .configure_monitoring(authenticated(
                    &service.operator_token,
                    MonitorConfiguration {
                        json: br#"{"max_events":0,"log_jobs":0,"retention_ms":0}"#.to_vec()
                    }
                ))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        let update = LiveLogUpdate {
            credentials: Some(WorkerCredentials {
                key: vec![1; 32],
                session: vec![2; 16],
            }),
            job_id: 1,
            attempt: 1,
            execution_id: vec![3; 16],
            logs: Some(JobLogs {
                stdout: vec![0; MAX_LOG_BYTES + 1],
                ..Default::default()
            }),
        };
        assert_eq!(
            service
                .publish_logs(authenticated(&service.worker_token, update))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }

    #[test]
    fn runtime_telemetry_rejects_invalid_or_oversized_records_and_accepts_legacy_absence() {
        assert!(validate_telemetry(&[]).is_ok());
        assert!(validate_telemetry(b"{}").is_err());
        assert!(validate_telemetry(&vec![b' '; 65 * 1024]).is_err());
        let mut t = mesh_hardware::Telemetry::default();
        assert!(validate_telemetry(&serde_json::to_vec(&t).unwrap()).is_ok());
        t.cpu_utilization_percent = mesh_hardware::Reading::measured(101.0, "invalid counter");
        assert!(validate_telemetry(&serde_json::to_vec(&t).unwrap()).is_err());
    }

    #[tokio::test]
    async fn result_commit_requires_verified_complete_objects_across_controller_restarts() {
        let directory = tempfile::tempdir().unwrap();
        let service = controller(directory.path());
        let worker_token = service.worker_token.clone();
        let operator_token = service.operator_token.clone();
        let credentials = Some(WorkerCredentials {
            key: vec![1; 32],
            session: vec![2; 16],
        });
        service
            .register(authenticated(
                &worker_token,
                RegisterRequest {
                    credentials: credentials.clone(),
                    recovery_protocol: 1,
                    capabilities: Some(Capabilities {
                        os: "linux".into(),
                        arch: "x86_64".into(),
                        cpu_parallelism: 1,
                        cache: Some(ArtifactCacheInventory::default()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        let job = service
            .submit(authenticated(
                &operator_token,
                SubmitRequest {
                    task: Some(Task {
                        argv: vec!["program".into()],
                        max_attempts: 1,
                        outputs: vec![ArtifactOutput {
                            path: "data.bin".into(),
                            kind: ArtifactKind::Output as i32,
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let assignment = service
            .acquire(authenticated(
                &worker_token,
                AcquireRequest {
                    credentials: credentials.clone(),
                    multi_slot: true,
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .task
            .unwrap();

        let bytes = b"verified result";
        let (digest, size) = Digest::hash_reader(bytes.as_slice()).unwrap();
        let expected = StoredDescriptor {
            digest,
            size,
            kind: StoredKind::Output,
        };
        let mut partial = service.artifacts.begin(expected.clone()).unwrap();
        partial
            .write_chunk(0, &bytes[..4], StoredCompression::None)
            .unwrap();
        drop(partial);
        let report = ReportRequest {
            credentials,
            job_id: job.id,
            attempt: assignment.attempt,
            execution_id: assignment.execution_id,
            result: Some(ResultSummary {
                exit_code: Some(0),
                ..Default::default()
            }),
            logs: Some(JobLogs::default()),
            outputs: vec![CollectedArtifact {
                path: "data.bin".into(),
                artifact: Some(to_wire_descriptor(&expected)),
            }],
            ..Default::default()
        };
        assert_eq!(
            service
                .report(authenticated(&worker_token, report.clone()))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        drop(service);

        let service = controller(directory.path());
        let mut partial = service.artifacts.begin(expected).unwrap();
        assert_eq!(partial.offset(), 4);
        partial
            .write_chunk(4, &bytes[4..], StoredCompression::None)
            .unwrap();
        partial.finish().unwrap();

        let object_name = hex::encode(digest.as_bytes());
        let file = service
            .artifacts
            .root()
            .join("objects")
            .join(&object_name[..2])
            .join(object_name);
        std::fs::write(&file, vec![0x42; bytes.len()]).unwrap();
        assert_eq!(
            service
                .report(authenticated(&worker_token, report.clone()))
                .await
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
        let request = || authenticated(&operator_token, JobRequest { job_id: job.id });
        assert_eq!(
            service.get_job(request()).await.unwrap().get_ref().state,
            JobState::Running as i32
        );
        std::fs::write(file, bytes).unwrap();
        service
            .report(authenticated(&worker_token, report.clone()))
            .await
            .unwrap();
        drop(service);

        let service = controller(directory.path());
        service
            .report(authenticated(&worker_token, report.clone()))
            .await
            .unwrap();
        let mut conflict = report;
        conflict.result.as_mut().unwrap().exit_code = Some(7);
        assert_eq!(
            service
                .report(authenticated(&worker_token, conflict))
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
        let accepted = service.get_job(request()).await.unwrap().into_inner();
        assert_eq!(accepted.state, JobState::Succeeded as i32);
        assert_eq!(
            accepted.outputs[0].artifact.as_ref().unwrap().digest,
            digest.to_string()
        );
    }
}
