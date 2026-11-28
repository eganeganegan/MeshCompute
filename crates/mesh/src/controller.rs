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
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc},
};
use tokio_stream::{
    Stream,
    wrappers::{ReceiverStream, TcpListenerStream},
};
use tonic::{
    Code, Request, Response, Status,
    transport::{Identity, Server, ServerTlsConfig},
};

use crate::{
    MAX_LOG_BYTES, Token, resources, shutdown,
    store::{Error, Store},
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
    worker_token: Token,
    operator_token: Token,
    ttl_ms: u32,
}

pub struct Options {
    pub address: SocketAddr,
    pub database: PathBuf,
    pub artifact_store: PathBuf,
    pub tls: Option<(PathBuf, PathBuf)>,
    pub lease_secs: u32,
}

pub async fn start(options: Options) -> Result<()> {
    use std::io::Write;

    let worker_token = Token::from_env("MESH_WORKER_TOKEN")?;
    let operator_token = Token::from_env("MESH_OPERATOR_TOKEN")?;
    anyhow::ensure!(
        worker_token != operator_token,
        "operator and worker tokens must differ"
    );
    let database = options.database;
    let artifacts_path = options.artifact_store;
    let (store, artifacts) = tokio::task::spawn_blocking(move || {
        Ok::<_, anyhow::Error>((
            Store::open(&database)?,
            ArtifactStore::open(artifacts_path, None)?,
        ))
    })
    .await??;
    let service = Controller {
        store: Arc::new(Mutex::new(store)),
        artifacts,
        artifact_bytes_sent: Arc::new(AtomicU64::new(0)),
        artifact_bytes_received: Arc::new(AtomicU64::new(0)),
        database_slot: Arc::new(Semaphore::new(1)),
        worker_token,
        operator_token,
        ttl_ms: options.lease_secs * 1000,
    };

    let mut server = Server::builder().concurrency_limit_per_connection(16);
    let scheme = if let Some((cert, key)) = options.tls {
        let identity = Identity::from_pem(std::fs::read(cert)?, std::fs::read(key)?);
        server = server.tls_config(ServerTlsConfig::new().identity(identity))?;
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
                eprintln!("mesh controller: maintenance: {}", error.message());
            }
            if tokio::time::Instant::now() >= garbage_at {
                garbage_at += Duration::from_secs(300);
                let artifacts = maintenance.artifacts.clone();
                tokio::task::spawn_blocking(move || {
                    if let Err(error) = artifacts.collect_garbage() {
                        eprintln!("mesh controller: artifact cleanup: {error}");
                    }
                });
            }
        }
    });

    let result = server
        .add_service(
            WorkerServiceServer::new(service.clone()).max_decoding_message_size(256 * 1024),
        )
        .add_service(
            OperatorServiceServer::new(service.clone()).max_decoding_message_size(64 * 1024),
        )
        .add_service(
            ArtifactServiceServer::new(service)
                .max_decoding_message_size(1024 * 1024)
                .max_encoding_message_size(1024 * 1024),
        )
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown())
        .await;
    caretaker.abort();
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

    fn lease(&self, id: String, cancellations: Vec<Attempt>) -> Lease {
        Lease {
            worker_id: id,
            valid_for_ms: self.ttl_ms,
            heartbeat_every_ms: (self.ttl_ms / 4).min(1000),
            cancel_requested: !cancellations.is_empty(),
            cancellations,
        }
    }
}

#[tonic::async_trait]
impl WorkerService for Controller {
    async fn register(&self, request: Request<RegisterRequest>) -> Reply<Lease> {
        let request = authorize(request, &self.worker_token)?;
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
        let ttl = i64::from(self.ttl_ms);
        let cancel = self
            .db(move |store, now| {
                store.register(now, ttl, &worker_id, &session, &request.name, &caps)
            })
            .await?;
        Ok(Response::new(self.lease(id, cancel)))
    }

    async fn heartbeat(&self, request: Request<HeartbeatRequest>) -> Reply<Lease> {
        let request = authorize(request, &self.worker_token)?;
        validate_cache_inventory(request.cache.as_ref())?;
        let (id, session) = credentials(request.credentials)?;
        let worker_id = id.clone();
        let ttl = i64::from(self.ttl_ms);
        let cancel = self
            .db(move |store, now| store.heartbeat(now, ttl, &worker_id, &session, request.cache))
            .await?;
        Ok(Response::new(self.lease(id, cancel)))
    }

    async fn acquire(&self, request: Request<AcquireRequest>) -> Reply<Assignment> {
        let request = authorize(request, &self.worker_token)?;
        if request.known.len() > 2 * resources::MAX_SLOTS as usize {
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
        let request = authorize(request, &self.worker_token)?;
        if request.data.len() > 128 * 1024 {
            return Err(invalid("calibration payload exceeds 128 KiB"));
        }
        Ok(Response::new(ProbeResponse { data: request.data }))
    }

    async fn report(&self, request: Request<ReportRequest>) -> Reply<Ack> {
        let mut request = authorize(request, &self.worker_token)?;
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
            || result.error.len() > 2048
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
            let store = self.artifacts.clone();
            tokio::task::spawn_blocking(move || {
                for descriptor in descriptors {
                    require_artifact(&store, &descriptor)?;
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

    async fn disconnect(&self, request: Request<DisconnectRequest>) -> Reply<Ack> {
        let (id, session) = credentials(authorize(request, &self.worker_token)?.credentials)?;
        self.db(move |store, now| store.disconnect(now, &id, &session))
            .await?;
        Ok(Response::new(Ack {}))
    }
}

#[tonic::async_trait]
impl OperatorService for Controller {
    async fn features(&self, request: Request<Ack>) -> Reply<ControllerFeatures> {
        authorize(request, &self.operator_token)?;
        Ok(Response::new(ControllerFeatures {
            resource_protocol: 1,
            artifact_protocol: 1,
        }))
    }

    async fn submit(&self, request: Request<SubmitRequest>) -> Reply<Job> {
        let request = authorize(request, &self.operator_token)?;
        let mut task = request.task.ok_or_else(|| invalid("task is required"))?;
        if let Some(platform) = &mut task.platform {
            platform.arch = resources::canonical_arch(&platform.arch).to_string();
        }
        validate_task(&task)?;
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
        let request = authorize(request, &self.operator_token)?;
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
        let id = checked_id(authorize(request, &self.operator_token)?.job_id)?;
        Ok(Response::new(
            self.db(move |store, now| store.get(now, id)).await?,
        ))
    }

    async fn logs(&self, request: Request<JobRequest>) -> Reply<JobLogs> {
        let id = checked_id(authorize(request, &self.operator_token)?.job_id)?;
        Ok(Response::new(
            self.db(move |store, now| store.logs(now, id)).await?,
        ))
    }

    async fn cancel(&self, request: Request<JobRequest>) -> Reply<Job> {
        let id = checked_id(authorize(request, &self.operator_token)?.job_id)?;
        Ok(Response::new(
            self.db(move |store, now| store.cancel(now, id)).await?,
        ))
    }

    async fn list_workers(&self, request: Request<ListWorkersRequest>) -> Reply<WorkerList> {
        let request = authorize(request, &self.operator_token)?;
        let limit = page_limit(request.limit)?;
        if !request.after_id.is_empty() && !identifier(&request.after_id) {
            return Err(invalid("invalid worker cursor"));
        }
        let workers = self
            .db(move |store, now| store.workers(now, limit, &request.after_id))
            .await?;
        Ok(Response::new(WorkerList { workers }))
    }
}

#[tonic::async_trait]
impl ArtifactService for Controller {
    type DownloadStream =
        Pin<Box<dyn Stream<Item = std::result::Result<ArtifactChunk, Status>> + Send>>;

    async fn status(&self, request: Request<ArtifactRequest>) -> Reply<ArtifactStatus> {
        authorize_artifact(&request, &self.worker_token, &self.operator_token)?;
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
        authorize_artifact(&request, &self.worker_token, &self.operator_token)?;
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
            let mut writer = store.begin(expected).map_err(artifact_error)?;
            if writer.is_complete() {
                return Ok(expected_descriptor);
            }
            while let Some(chunk) = receiver.blocking_recv() {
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
            writer.finish().map_err(artifact_error)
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
        authorize_artifact(&request, &self.worker_token, &self.operator_token)?;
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
                                if sender.blocking_send(Ok(message)).is_err() {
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
                let _ = sender.blocking_send(Err(error));
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    async fn inventory(&self, request: Request<Ack>) -> Reply<ArtifactCacheInventory> {
        authorize_artifact(&request, &self.worker_token, &self.operator_token)?;
        let store = self.artifacts.clone();
        let sent = self.artifact_bytes_sent.load(Ordering::Relaxed);
        let received = self.artifact_bytes_received.load(Ordering::Relaxed);
        let mut inventory =
            tokio::task::spawn_blocking(move || to_wire_inventory(store.inventory()))
                .await
                .map_err(internal)?;
        inventory.network_bytes_sent = sent;
        inventory.network_bytes_received = received;
        Ok(Response::new(inventory))
    }
}

fn authorize_artifact<T>(request: &Request<T>, worker: &Token, operator: &Token) -> Checked<()> {
    let provided = request
        .metadata()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let valid = provided.is_some_and(|value| {
        bool::from(value.as_bytes().ct_eq(worker.encoded().as_bytes()))
            || bool::from(value.as_bytes().ct_eq(operator.encoded().as_bytes()))
    });
    valid
        .then_some(())
        .ok_or_else(|| status(Code::Unauthenticated, "invalid role token"))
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
        _ => Code::Internal,
    };
    eprintln!("mesh controller: artifact store: {error}");
    Status::new(code, error.to_string())
}

fn authorize<T>(request: Request<T>, token: &Token) -> Checked<T> {
    let valid = request
        .metadata()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|value| value.as_bytes().ct_eq(token.encoded().as_bytes()).into());
    if !valid {
        return Err(status(Code::Unauthenticated, "invalid role token"));
    }
    Ok(request.into_inner())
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
    let mut paths = BTreeSet::new();
    if !task
        .inputs
        .iter()
        .map(|input| input.path.as_str())
        .chain(task.outputs.iter().map(|output| output.path.as_str()))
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
    eprintln!("mesh controller: {error}");
    status(Code::Internal, "controller operation failed")
}

fn status(code: Code, message: &'static str) -> Status {
    let details = ControllerError {
        grpc_code: code as i32,
        message: message.into(),
    };
    Status::with_details(code, message, details.encode_to_vec().into())
}
