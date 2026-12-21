use std::{
    collections::BTreeMap,
    fs::OpenOptions,
    future::Future,
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result};
use mesh_artifact::{
    ArtifactKind as StoredKind, Compression, Descriptor as StoredDescriptor, DirectoryManifest,
    InputSpec, OutputSpec, StagingArea, Store as ArtifactStore,
};
use mesh_hardware::{Calibration, Hardware};
use mesh_protocol::v1::{
    artifact_service_client::ArtifactServiceClient, worker_service_client::WorkerServiceClient, *,
};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep},
};
use tonic::{Code, Status, transport::Channel};

use crate::{
    Token, artifact_transfer, authenticated, channel, enforcement, execution, random, resources,
    rpc, shutdown, worker_id,
};

const INITIAL_DELAY: Duration = Duration::from_millis(250);
const LEASE_MARGIN: Duration = Duration::from_millis(500);

mod checkpoint;

use checkpoint::{publish_checkpoints, resume_from_checkpoint};
use execution::Deadline;

pub struct Options {
    pub address: String,
    pub ca: Option<PathBuf>,
    pub name: String,
    pub identity: Option<PathBuf>,
    pub execution_policy: Option<PathBuf>,
    pub cpu_slots: Option<u32>,
    pub memory_bytes: Option<u64>,
    pub max_concurrency: u32,
    pub gpu_devices: Option<Vec<String>>,
    pub gpu_memory_bytes: Option<u64>,
    pub labels: Vec<String>,
    pub exclusive: Vec<String>,
    pub executables: Vec<String>,
    pub benchmark: bool,
    pub cgroup_root: Option<PathBuf>,
    pub cache_dir: PathBuf,
    pub cache_capacity: u64,
    pub artifact_compression: Compression,
    pub drain_grace: Duration,
    pub drain_battery_percent: Option<u8>,
}

struct Worker {
    client: WorkerServiceClient<Channel>,
    artifacts: ArtifactServiceClient<Channel>,
    cache: ArtifactStore,
    compression: Compression,
    token: Token,
    registration: RegisterRequest,
    registered: bool,
    execution_policy: crate::security::ExecutionPolicy,
    program_hashes: BTreeMap<String, String>,
    running: BTreeMap<(u64, u32), Running>,
    pending: BTreeMap<(u64, u32), ReportRequest>,
    reporting: Option<InFlightReport>,
    max_concurrency: usize,
    cgroup_root: Option<PathBuf>,
    calibration: Option<Calibration>,
    activity: Arc<artifact_transfer::Activity>,
    network: Option<(u64, u64)>,
    garbage_at: Instant,
    stopping: bool,
    drain_grace: Duration,
    drain_battery_percent: Option<u8>,
    battery_stop_at: Option<Instant>,
    sample_power_at: Instant,
    telemetry_sampler: Arc<std::sync::Mutex<mesh_hardware::TelemetrySampler>>,
}

struct InFlightReport {
    key: (u64, u32),
    response: JoinHandle<std::result::Result<Ack, Status>>,
}

struct Running {
    lease: watch::Sender<Option<Deadline>>,
    execution_id: Vec<u8>,
    process: JoinHandle<ReportRequest>,
    max_until: Instant,
}

fn program_digest(path: &str) -> Option<String> {
    use sha2::{Digest, Sha256};
    let mut file = std::fs::File::open(path).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut hash = Sha256::new();
    std::io::copy(&mut file, &mut hash).ok()?;
    Some(hex::encode(hash.finalize()))
}

pub async fn start(options: Options) -> Result<()> {
    let token = Token::from_env("MESH_WORKER_TOKEN")?;
    anyhow::ensure!(
        !options.address.starts_with("https://")
            || (options.execution_policy.is_some() && options.identity.is_some()),
        "HTTPS workers require --execution-policy and a persistent --identity"
    );
    let identity = options.identity.clone();
    let policy = options.execution_policy.clone();
    let (key, execution_policy) = tokio::task::spawn_blocking(move || -> Result<_> {
        let key = match identity {
            Some(path) => identity_key(&path)?,
            None => random()?,
        };
        let policy = match policy {
            Some(path) => crate::security::ExecutionPolicy::read(&path)?,
            None => crate::security::ExecutionPolicy::trusted_local(),
        };
        Ok((key, policy))
    })
    .await??;
    let directory = std::env::current_dir()?;
    let benchmark = options.benchmark;
    let cgroup = options.cgroup_root.clone();
    let executables = options.executables.clone();
    let probe_policy = execution_policy.clone();
    let (hardware, calibration, programs) = tokio::task::spawn_blocking(move || -> Result<_> {
        if let Some(root) = &cgroup {
            enforcement::validate(root).context("validating delegated cgroup root")?;
        }
        let inventory = Hardware::discover_in(&directory, &executables)
            .context("discovering worker hardware")?;
        let calibration = benchmark.then(|| mesh_hardware::calibrate(&directory));
        let mut programs = BTreeMap::new();
        for exe in &inventory.executables {
            let allowed = probe_policy.permits(&AssignedTask {
                argv: vec![exe.path.clone()],
                ..Default::default()
            });
            let digest =
                (allowed && executables.contains(&exe.name) && Path::new(&exe.path).is_absolute())
                    .then(|| program_digest(&exe.path))
                    .flatten();
            // Resource labels survive controller restart and apply to every acquisition.
            let pin = digest.as_ref().map(|hash| {
                use sha2::{Digest, Sha256};
                let id = worker_id(&key);
                let platform = format!("{}:{}", inventory.os, inventory.arch);
                let identity = format!("{id}:{platform}:{}:{hash}", exe.path);
                hex::encode(Sha256::digest(identity))
            });
            let program = serde_json::json!({
                "path": exe.path, "allowed": allowed, "sha256": digest,
                "pin": pin, "backend": "native", "version": null
            });
            programs.insert(exe.name.clone(), program);
        }
        Ok((inventory, calibration, programs))
    })
    .await??;
    let mut caps = capabilities(&hardware, &options)?;
    let mut inventory: serde_json::Value = serde_json::from_slice(&caps.inventory_json)?;
    let capacity = caps.capacity.as_mut().expect("local capacity");
    for pin in programs.values().filter_map(|entry| entry["pin"].as_str()) {
        if !capacity.labels.iter().any(|label| label == pin) {
            capacity.labels.push(pin.into());
        }
    }
    let program_hashes = programs
        .values()
        .filter_map(|entry| {
            Some((
                entry["path"].as_str()?.to_owned(),
                entry["sha256"].as_str()?.to_owned(),
            ))
        })
        .collect();
    inventory["programs"] = serde_json::to_value(programs)?;
    caps.inventory_json = serde_json::to_vec(&inventory)?;
    anyhow::ensure!(
        caps.inventory_json.len() <= 65536 && resources::valid_capacity(&caps),
        "too many probes or labels"
    );
    let cache_path = options.cache_dir.clone();
    let cache_capacity = options.cache_capacity;
    let cache =
        tokio::task::spawn_blocking(move || ArtifactStore::open(cache_path, Some(cache_capacity)))
            .await??;
    let max_concurrency = options.max_concurrency as usize;
    let transport = channel(&options.address, options.ca.as_deref()).await?;
    let mut worker = Worker {
        client: WorkerServiceClient::new(transport)
            .max_decoding_message_size(16 * 1024 * 1024)
            .max_encoding_message_size(256 * 1024),
        artifacts: ArtifactServiceClient::new(
            channel(&options.address, options.ca.as_deref()).await?,
        )
        .max_decoding_message_size(1024 * 1024)
        .max_encoding_message_size(1024 * 1024),
        cache,
        compression: options.artifact_compression,
        token,
        registration: RegisterRequest {
            credentials: Some(WorkerCredentials {
                key: key.to_vec(),
                session: random::<16>()?.to_vec(),
            }),
            name: options.name,
            capabilities: Some(caps),
            recovery_protocol: 1,
        },
        registered: false,
        execution_policy,
        program_hashes,
        running: BTreeMap::new(),
        pending: BTreeMap::new(),
        reporting: None,
        max_concurrency,
        cgroup_root: options.cgroup_root,
        calibration,
        activity: Arc::default(),
        network: None,
        garbage_at: Instant::now() + Duration::from_secs(300),
        stopping: false,
        drain_grace: options.drain_grace,
        drain_battery_percent: options.drain_battery_percent,
        battery_stop_at: None,
        sample_power_at: Instant::now(),
        telemetry_sampler: Arc::default(),
    };

    let stop = shutdown();
    tokio::pin!(stop);
    let mut delay = Duration::ZERO;
    let mut backoff = INITIAL_DELAY;
    let mut stop_at = None;
    let outcome = loop {
        if let Some(deadline) = stop_at {
            if worker.running.is_empty() && worker.pending.is_empty() {
                break Ok(());
            }
            if Instant::now() >= deadline {
                worker.stop_running();
            }
            if Instant::now() >= deadline + Duration::from_secs(3) {
                break Ok(());
            }
        }
        let step = tokio::select! {
            () = &mut stop, if stop_at.is_none() => {
                worker.stopping = true;
                stop_at = Some(Instant::now() + worker.drain_grace);
                delay = Duration::ZERO;
                continue;
            }
            step = async { sleep(delay).await; worker.step().await } => step,
        };
        match step {
            Ok(next) => {
                delay = next;
                backoff = INITIAL_DELAY;
            }
            Err(error)
                if matches!(
                    error.code(),
                    Code::Unauthenticated
                        | Code::PermissionDenied
                        | Code::InvalidArgument
                        | Code::Unimplemented
                ) =>
            {
                break Err(error.into());
            }
            Err(error) => {
                if error.code() == Code::FailedPrecondition {
                    worker.stop_running();
                    worker.registered = false;
                    worker
                        .registration
                        .credentials
                        .as_mut()
                        .expect("local credentials")
                        .session = random::<16>()?.to_vec();
                }
                delay = backoff;
                backoff = (backoff * 2).min(Duration::from_secs(2));
            }
        }
    };
    worker.stop_running();
    if let Some(reporting) = worker.reporting.take() {
        reporting.response.abort();
    }
    for running in worker.running.into_values() {
        let mut process = running.process;
        if tokio::time::timeout(Duration::from_secs(1), &mut process)
            .await
            .is_err()
        {
            process.abort();
        }
    }
    let request = DisconnectRequest {
        credentials: worker.registration.credentials.clone(),
    };
    let _ = rpc(worker
        .client
        .disconnect(authenticated(&worker.token, request)))
    .await;
    outcome
}

impl Worker {
    #[allow(clippy::result_large_err)]
    async fn step(&mut self) -> std::result::Result<Duration, Status> {
        self.sample_power().await;
        let credentials = self.registration.credentials.clone();
        let known = self
            .running
            .keys()
            .chain(self.pending.keys())
            .map(|&(job_id, attempt)| Attempt { job_id, attempt })
            .collect::<Vec<_>>();
        if self.network.is_none() && !self.registered {
            self.network = Some(self.network_calibration().await.unwrap_or_default());
        }
        if Instant::now() >= self.garbage_at {
            self.garbage_at += Duration::from_secs(300);
            let cache = self.cache.clone();
            tokio::task::spawn_blocking(move || {
                if let Err(error) = cache.collect_garbage() {
                    tracing::warn!("mesh worker: artifact cleanup: {error}");
                }
            });
        }
        let mut cache = tokio::task::spawn_blocking({
            let cache = self.cache.clone();
            move || artifact_transfer::to_wire_inventory(cache.inventory_limit(1024))
        })
        .await
        .map_err(|_| Status::internal("reading cache inventory"))?;
        cache.active_transfer_bytes = self.activity.bytes.load(Ordering::Relaxed);
        cache.active_transfers = self.activity.count.load(Ordering::Relaxed);
        cache.network_bytes_received = self.activity.received.load(Ordering::Relaxed);
        if let Some((bandwidth, latency)) = self.network.filter(|(bandwidth, _)| *bandwidth > 0) {
            cache.bandwidth_bytes_per_second = Some(bandwidth);
            cache.latency_ms = Some(latency);
        }
        if let Some(mut measurement) = self.calibration.take() {
            measurement.network_echo_bytes_per_second = cache
                .bandwidth_bytes_per_second
                .map(|value| 2.0 * value as f64);
            self.registration
                .capabilities
                .as_mut()
                .expect("local capabilities")
                .calibration_json = serde_json::to_vec(&measurement)
                .map_err(|_| Status::internal("serializing calibration"))?;
        }
        let now = Instant::now();
        let wall = SystemTime::now();
        let lease = if self.registered {
            rpc(self.client.heartbeat(authenticated(
                &self.token,
                HeartbeatRequest {
                    credentials: credentials.clone(),
                    cache: Some(cache),
                    known: known.clone(),
                    draining: self.stopping || self.battery_stop_at.is_some(),
                    telemetry_json: self
                        .registration
                        .capabilities
                        .as_ref()
                        .expect("local capabilities")
                        .telemetry_json
                        .clone(),
                },
            )))
            .await?
        } else {
            self.registration
                .capabilities
                .as_mut()
                .expect("local capabilities")
                .cache = Some(cache);
            let lease = rpc(self
                .client
                .register(authenticated(&self.token, self.registration.clone())))
            .await?;
            let expected_id = worker_id(&credentials.as_ref().expect("local credentials").key);
            if lease.worker_id != expected_id {
                return Err(Status::invalid_argument(
                    "controller returned an unexpected worker ID",
                ));
            }
            self.registered = true;
            tracing::info!(event="worker_registered",worker_id=%lease.worker_id);
            lease
        };

        let ttl = Duration::from_millis(lease.valid_for_ms.into());
        let heartbeat = Duration::from_millis(lease.heartbeat_every_ms.into());
        if ttl <= LEASE_MARGIN || heartbeat.is_zero() || heartbeat >= ttl - LEASE_MARGIN {
            return Err(Status::invalid_argument(
                "invalid lease returned by controller",
            ));
        }

        let mut finished = Vec::new();
        let legacy_cancellation =
            lease.cancellations.is_empty() && lease.cancel_requested && self.running.len() == 1;
        for (&key, running) in &self.running {
            if now >= running.max_until
                || running.lease.borrow().is_some_and(Deadline::expired)
                || (lease.recovery_protocol >= 1
                    && !lease.active.iter().any(|a| (a.job_id, a.attempt) == key))
                || legacy_cancellation
                || lease
                    .cancellations
                    .iter()
                    .any(|attempt| (attempt.job_id, attempt.attempt) == key)
            {
                running.lease.send_replace(None);
            } else if running.lease.borrow().is_some() {
                running.lease.send_replace(Some(Deadline::new(
                    now,
                    wall,
                    (ttl - LEASE_MARGIN).min(running.max_until.saturating_duration_since(now)),
                )));
            }
            if running.process.is_finished() {
                finished.push(key);
            }
        }
        for key in finished {
            let running = self.running.remove(&key).expect("finished assignment");
            let mut report = running.process.await.unwrap_or_else(|error| {
                failed_report(
                    key,
                    &format!("execution task stopped: {error}"),
                    FailureClass::WorkerError,
                )
            });
            report.execution_id = running.execution_id;
            report.credentials = credentials.clone();
            self.pending.insert(key, report);
        }

        let next_report = self
            .reporting
            .as_ref()
            .map(|report| report.key)
            .or_else(|| self.pending.first_key_value().map(|(key, _)| *key));
        if let Some(key) = next_report {
            let report = self.pending.get(&key).expect("pending report");
            let reporting = self.reporting.get_or_insert_with(|| {
                let mut client = self.client.clone();
                let request = authenticated(&self.token, report.clone());
                InFlightReport {
                    key,
                    response: tokio::spawn(async move {
                        verification_rpc(client.report(request)).await
                    }),
                }
            });
            if !reporting.response.is_finished() {
                return Ok(INITIAL_DELAY.min(heartbeat));
            }
            let sent = self
                .reporting
                .take()
                .expect("finished report")
                .response
                .await
                .map_err(|_| Status::internal("report task stopped"))?;
            match sent {
                Ok(_) => {}
                Err(error) if error.code() == Code::FailedPrecondition => {}
                Err(error)
                    if matches!(error.code(), Code::DataLoss | Code::NotFound)
                        && (!report.outputs.is_empty()
                            || report.execution_metadata.is_some()
                            || report.result_manifest.is_some()) =>
                {
                    let mut report = report.clone();
                    report.outputs.clear();
                    report.execution_metadata = None;
                    report.result_manifest = None;
                    append_error(
                        &mut report,
                        "controller could not verify published results",
                        FailureClass::Integrity,
                    );
                    self.pending.insert(key, report);
                    return Ok(INITIAL_DELAY.min(heartbeat));
                }
                Err(error) => return Err(error),
            }
            self.pending.remove(&key);
            return Ok(INITIAL_DELAY.min(heartbeat));
        }

        let draining = self
            .running
            .values()
            .any(|job| job.lease.borrow().is_none());
        if !draining
            && !self.stopping
            && self.battery_stop_at.is_none()
            && !lease.draining
            && self.running.len() < self.max_concurrency
        {
            let request = AcquireRequest {
                credentials: credentials.clone(),
                known,
                multi_slot: true,
            };
            let acquire_now = Instant::now();
            let acquire_wall = SystemTime::now();
            let assignment = rpc(self.client.acquire(authenticated(&self.token, request))).await?;
            if let Some(task) = assignment.task {
                if task.argv.first().is_none_or(String::is_empty)
                    || (lease.recovery_protocol >= 1 && task.execution_id.len() != 16)
                {
                    return Err(Status::invalid_argument(
                        "controller returned an invalid assignment",
                    ));
                }
                let key = (task.job_id, task.attempt);
                if !self.execution_policy.permits(&task) {
                    let mut report = failed_report(
                        key,
                        "worker execution policy denied the command or resume command",
                        FailureClass::WorkerError,
                    );
                    report.execution_id = task.execution_id;
                    report.credentials = credentials.clone();
                    self.pending.insert(key, report);
                    return Ok(INITIAL_DELAY.min(heartbeat));
                }
                let max_until =
                    acquire_now + Duration::from_secs(self.execution_policy.max_task_seconds);
                let deadline = Deadline::new(
                    acquire_now,
                    acquire_wall,
                    Duration::from_millis(if lease.recovery_protocol >= 1 {
                        task.valid_for_ms.into()
                    } else {
                        lease.valid_for_ms.into()
                    })
                    .saturating_sub(LEASE_MARGIN)
                    .min(max_until.saturating_duration_since(acquire_now)),
                );
                if let std::collections::btree_map::Entry::Vacant(entry) = self.running.entry(key) {
                    let (lease, receiver) = watch::channel(Some(deadline));
                    let execution_id = task.execution_id.clone();
                    let process = tokio::spawn(execute_assignment(
                        self.program_hashes.get(&task.argv[0]).cloned(),
                        task,
                        receiver,
                        self.cgroup_root.clone(),
                        Transfer {
                            cache: self.cache.clone(),
                            artifacts: self.artifacts.clone(),
                            token: self.token.clone(),
                            compression: self.compression,
                            activity: self.activity.clone(),
                        },
                        self.client.clone(),
                        credentials,
                    ));
                    entry.insert(Running {
                        lease,
                        process,
                        execution_id,
                        max_until,
                    });
                    return Ok(INITIAL_DELAY.min(heartbeat));
                }
            }
        }
        Ok(heartbeat)
    }

    async fn sample_power(&mut self) {
        let now = Instant::now();
        if now >= self.sample_power_at {
            self.sample_power_at = now + Duration::from_secs(2);
            let sampler = self.telemetry_sampler.clone();
            let sample =
                tokio::task::spawn_blocking(move || sampler.lock().ok().map(|mut s| s.sample()))
                    .await;
            if let Ok(Some(sample)) = sample {
                if let Ok(bytes) = serde_json::to_vec(&sample)
                    && bytes.len() <= 64 * 1024
                {
                    self.registration
                        .capabilities
                        .as_mut()
                        .expect("local capabilities")
                        .telemetry_json = bytes;
                }
                let Some(threshold) = self.drain_battery_percent else {
                    return;
                };
                let power = mesh_hardware::Power {
                    source: sample.power_source.value.map(|v| {
                        match v {
                            mesh_hardware::PowerSource::Ac => "ac",
                            mesh_hardware::PowerSource::Battery => "battery",
                            mesh_hardware::PowerSource::Ups => "ups",
                        }
                        .into()
                    }),
                    battery_percent: sample.battery_percent.value.map(|v| v as f32),
                };
                if power.source.as_deref() == Some("ac") {
                    self.battery_stop_at = None;
                } else if power.source.as_deref() == Some("battery") {
                    if power
                        .battery_percent
                        .is_some_and(|percent| percent <= f32::from(threshold))
                    {
                        self.battery_stop_at.get_or_insert(now + self.drain_grace);
                    } else if power
                        .battery_percent
                        .is_some_and(|percent| percent > f32::from(threshold) + 5.0)
                    {
                        self.battery_stop_at = None;
                    }
                }
            }
        }
        if self.battery_stop_at.is_some_and(|deadline| now >= deadline) {
            self.stop_running();
        }
    }

    async fn network_calibration(&mut self) -> Option<(u64, u64)> {
        const LENGTH: usize = 128 * 1024;
        const SAMPLES: usize = 4;
        let payload = vec![0xAB; LENGTH];
        // Warm the connection so TLS and connection setup do not dominate the sample.
        rpc(self
            .client
            .probe(authenticated(&self.token, ProbeRequest { data: vec![0] })))
        .await
        .ok()?;
        let latency_started = Instant::now();
        rpc(self.client.probe(authenticated(
            &self.token,
            ProbeRequest { data: Vec::new() },
        )))
        .await
        .ok()?;
        let latency = latency_started.elapsed().as_micros().div_ceil(1000) as u64;
        let started = Instant::now();
        for _ in 0..SAMPLES {
            let request = authenticated(
                &self.token,
                ProbeRequest {
                    data: payload.clone(),
                },
            );
            let reply = rpc(self.client.probe(request)).await.ok()?;
            if reply.data != payload {
                return None;
            }
        }
        Some((
            ((LENGTH * SAMPLES) as f64 / started.elapsed().as_secs_f64().max(1e-9)) as u64,
            latency,
        ))
    }

    fn stop_running(&self) {
        for running in self.running.values() {
            running.lease.send_replace(None);
        }
    }
}

#[derive(Clone)]
struct Transfer {
    cache: ArtifactStore,
    artifacts: ArtifactServiceClient<Channel>,
    token: Token,
    compression: Compression,
    activity: Arc<artifact_transfer::Activity>,
}

impl Transfer {
    async fn download(
        &self,
        descriptor: StoredDescriptor,
        lease: &watch::Receiver<Option<Deadline>>,
    ) -> Result<(mesh_artifact::Pin, bool)> {
        retry_transfer(lease.clone(), || {
            let mut artifacts = self.artifacts.clone();
            let descriptor = descriptor.clone();
            async move {
                artifact_transfer::download_cached(
                    &mut artifacts,
                    &self.token,
                    self.cache.clone(),
                    descriptor,
                    self.compression,
                    &self.activity,
                )
                .await
            }
        })
        .await
    }

    async fn publish(
        &self,
        store: ArtifactStore,
        descriptor: StoredDescriptor,
        lease: &watch::Receiver<Option<Deadline>>,
    ) -> Result<ArtifactDescriptor> {
        retry_transfer(lease.clone(), || {
            let mut artifacts = self.artifacts.clone();
            let store = store.clone();
            let descriptor = descriptor.clone();
            async move {
                publish_output(
                    &mut artifacts,
                    &self.token,
                    store,
                    descriptor,
                    self.compression,
                )
                .await
            }
        })
        .await
    }

    async fn publish_json(
        &self,
        store: ArtifactStore,
        document: serde_json::Value,
        kind: StoredKind,
        lease: &watch::Receiver<Option<Deadline>>,
    ) -> Result<ArtifactDescriptor> {
        let descriptor = tokio::task::spawn_blocking({
            let store = store.clone();
            move || -> Result<_> { Ok(store.ingest_bytes(&serde_json::to_vec(&document)?, kind)?) }
        })
        .await??;
        self.publish(store, descriptor, lease).await
    }
}

async fn retry_transfer<T, F: Future<Output = Result<T>>>(
    mut lease: watch::Receiver<Option<Deadline>>,
    mut operation: impl FnMut() -> F,
) -> Result<T> {
    let transfer = async {
        let mut delay = INITIAL_DELAY;
        loop {
            match operation().await {
                Err(error) if transient_transfer(&error) => {
                    sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(2));
                }
                result => return result,
            }
        }
    };
    tokio::select! {
        biased;
        () = execution::wait_for_stop(&mut lease) => Err(std::io::Error::from(std::io::ErrorKind::Interrupted).into()),
        result = transfer => result,
    }
}

#[allow(clippy::result_large_err)]
async fn verification_rpc<T>(
    operation: impl Future<Output = std::result::Result<tonic::Response<T>, Status>>,
) -> std::result::Result<T, Status> {
    tokio::time::timeout(Duration::from_secs(120), operation)
        .await
        .map_err(|_| Status::deadline_exceeded("artifact verification did not respond in time"))?
        .map(tonic::Response::into_inner)
}

fn transient_transfer(error: &anyhow::Error) -> bool {
    error.downcast_ref::<Status>().is_some_and(|status| {
        matches!(
            status.code(),
            Code::Unavailable | Code::DeadlineExceeded | Code::Aborted | Code::Cancelled
        )
    }) || error.is::<tokio::time::error::Elapsed>()
        || error.downcast_ref::<std::io::Error>().is_some_and(|error| {
            matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::TimedOut
            )
        })
}

fn transfer_failure(error: &anyhow::Error) -> FailureClass {
    if error
        .downcast_ref::<Status>()
        .is_some_and(|status| matches!(status.code(), Code::DataLoss | Code::NotFound))
        || error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::InvalidData)
    {
        FailureClass::Integrity
    } else if error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|error| error.kind() == std::io::ErrorKind::Interrupted)
    {
        FailureClass::Interrupted
    } else {
        FailureClass::Transfer
    }
}

#[tracing::instrument(skip_all, fields(job_id=task.job_id, attempt=task.attempt, execution_id=%hex::encode(&task.execution_id)))]
async fn execute_assignment(
    expected_hash: Option<String>,
    mut task: AssignedTask,
    lease: watch::Receiver<Option<Deadline>>,
    cgroup_root: Option<PathBuf>,
    transfer: Transfer,
    control: WorkerServiceClient<Channel>,
    credentials: Option<WorkerCredentials>,
) -> ReportRequest {
    let started = Instant::now();
    let key = (task.job_id, task.attempt);
    if let Some(expected) = expected_hash {
        let path = task.argv[0].clone();
        if tokio::task::spawn_blocking(move || program_digest(&path))
            .await
            .ok()
            .flatten()
            != Some(expected)
        {
            return failed_report(
                key,
                "probed executable changed; restart worker and recheck",
                FailureClass::Integrity,
            );
        }
    }
    let inputs = task.inputs.clone();
    let outputs = task.outputs.clone();
    if task.cancel_requested {
        return failed_report(
            key,
            "assignment stopped before staging",
            FailureClass::Interrupted,
        );
    }
    let mut pins = Vec::new();
    let mut input_hits = 0u64;
    let mut input_misses = 0u64;

    for input in &inputs {
        let Some(wire) = input.artifact.as_ref() else {
            return failed_report(
                key,
                "input artifact descriptor is missing",
                FailureClass::Integrity,
            );
        };
        let descriptor = match artifact_transfer::from_wire_descriptor(wire) {
            Ok(descriptor) => descriptor,
            Err(error) => {
                return failed_report(
                    key,
                    &format!("invalid input artifact: {error}"),
                    FailureClass::Integrity,
                );
            }
        };
        match transfer.download(descriptor.clone(), &lease).await {
            Ok((pin, hit)) => {
                pins.push(pin);
                input_hits += u64::from(hit);
                input_misses += u64::from(!hit);
            }
            Err(error) => {
                return failed_report(
                    key,
                    &format!("staging input {}: {error:#}", descriptor.digest),
                    transfer_failure(&error),
                );
            }
        }
        if descriptor.kind == StoredKind::DirectoryManifest {
            let store = transfer.cache.clone();
            let digest = descriptor.digest;
            let manifest =
                tokio::task::spawn_blocking(move || DirectoryManifest::read(&store, digest)).await;
            let manifest = match manifest {
                Ok(Ok(manifest)) => manifest,
                Ok(Err(error)) => {
                    return failed_report(
                        key,
                        &format!("reading directory manifest: {error:#}"),
                        FailureClass::Integrity,
                    );
                }
                Err(error) => {
                    return failed_report(
                        key,
                        &format!("reading directory manifest: {error}"),
                        FailureClass::WorkerError,
                    );
                }
            };
            for entry in manifest.entries {
                let child = StoredDescriptor {
                    digest: entry.digest,
                    size: entry.size,
                    kind: StoredKind::Output,
                };
                match transfer.download(child, &lease).await {
                    Ok((pin, hit)) => {
                        pins.push(pin);
                        input_hits += u64::from(hit);
                        input_misses += u64::from(!hit);
                    }
                    Err(error) => {
                        return failed_report(
                            key,
                            &format!("staging directory member: {error:#}"),
                            transfer_failure(&error),
                        );
                    }
                }
            }
        }
    }

    let stage_cache = transfer.cache.clone();
    let stage_inputs = inputs.clone();
    let staged = tokio::task::spawn_blocking(move || -> Result<StagingArea> {
        let mut area = StagingArea::create(stage_cache, &format!("job-{}-{}", key.0, key.1))?;
        for input in stage_inputs {
            let descriptor = artifact_transfer::from_wire_descriptor(
                input
                    .artifact
                    .as_ref()
                    .context("input descriptor is missing")?,
            )?;
            area.stage(&InputSpec {
                digest: descriptor.digest,
                target: input.path.into(),
                executable: input.executable,
                directory: descriptor.kind == StoredKind::DirectoryManifest,
            })?;
        }
        Ok(area)
    })
    .await;
    let mut staging = match staged {
        Ok(Ok(staging)) => staging,
        Ok(Err(error)) => {
            return failed_report(
                key,
                &format!("creating isolated work directory: {error:#}"),
                FailureClass::WorkerError,
            );
        }
        Err(error) => {
            return failed_report(
                key,
                &format!("creating isolated work directory: {error}"),
                FailureClass::WorkerError,
            );
        }
    };
    if inputs.is_empty() && outputs.is_empty() && task.checkpoint.is_none() {
        let workdir = staging.path().to_path_buf();
        let report = execute_monitored(
            task,
            lease,
            cgroup_root,
            Some(workdir),
            control,
            credentials,
            transfer.token.clone(),
        )
        .await;
        // Native tasks can leave large directory trees. Keep cleanup off the
        // worker's single-thread async executor so heartbeats continue.
        let _ = tokio::task::spawn_blocking(move || drop(staging)).await;
        return report;
    }
    let policy = task.checkpoint.take();
    let mut resumed = None;
    if let Some(policy) = &policy {
        match resume_from_checkpoint(staging, policy, &task.checkpoints, &transfer, &lease).await {
            Ok((area, checkpoint)) => {
                staging = area;
                if checkpoint.is_some() {
                    task.argv = policy
                        .resume_argv
                        .iter()
                        .map(|arg| arg.replace("{checkpoint}", &policy.path))
                        .collect();
                }
                resumed = checkpoint;
            }
            Err(error) => {
                return failed_report(
                    key,
                    &format!("staging checkpoint: {error:#}"),
                    transfer_failure(&error),
                );
            }
        }
    }
    let staging_ms = started.elapsed().as_millis() as u64;
    drop(pins);
    let workdir = staging.path().to_path_buf();
    let staging = Arc::new(staging);
    let output_root = transfer.cache.root().join("work");
    let publisher = tokio::task::spawn_blocking(move || -> Result<_> {
        let directory = tempfile::tempdir_in(output_root)?;
        let store = ArtifactStore::open(directory.path(), None)?;
        Ok((directory, store))
    })
    .await;
    let (_output_directory, output_store) = match publisher {
        Ok(Ok(publisher)) => publisher,
        Ok(Err(error)) => {
            return failed_report(
                key,
                &format!("opening output store: {error:#}"),
                FailureClass::WorkerError,
            );
        }
        Err(error) => {
            return failed_report(
                key,
                &format!("output store task stopped: {error}"),
                FailureClass::WorkerError,
            );
        }
    };
    let execution_id = task.execution_id.clone();
    let execute = execute_monitored(
        task,
        lease.clone(),
        cgroup_root,
        Some(workdir),
        control.clone(),
        credentials.clone(),
        transfer.token.clone(),
    );
    let mut report = if let Some(policy) = policy {
        let checkpoint = PublishCheckpointRequest {
            credentials,
            job_id: key.0,
            attempt: key.1,
            execution_id: execution_id.clone(),
            ..Default::default()
        };
        tokio::select! {
            report = execute => report,
            () = publish_checkpoints(policy, checkpoint, resumed.clone(), staging.clone(),
                &transfer, control, &lease) => unreachable!("checkpoint loop"),
        }
    } else {
        execute.await
    };
    if lease.borrow().is_none_or(Deadline::expired) || (outputs.is_empty() && inputs.is_empty()) {
        return report;
    }
    let collector = output_store.clone();
    let collected = tokio::task::spawn_blocking(
        move || -> (Vec<(String, StoredDescriptor)>, Option<String>) {
            let mut collected = Vec::new();
            for output in outputs {
                let kind = match ArtifactKind::try_from(output.kind).unwrap_or_default() {
                    ArtifactKind::Output => StoredKind::Output,
                    ArtifactKind::Checkpoint => StoredKind::Checkpoint,
                    ArtifactKind::WorkflowMetadata => StoredKind::WorkflowMetadata,
                    _ => {
                        return (
                            collected,
                            Some(format!(
                                "unsupported declared output kind for {}",
                                output.path
                            )),
                        );
                    }
                };
                match staging.collect_into(
                    &OutputSpec {
                        path: output.path.clone().into(),
                        kind,
                    },
                    &collector,
                ) {
                    Ok(descriptor) => collected.push((output.path, descriptor)),
                    Err(error) => {
                        return (
                            collected,
                            Some(format!("collecting output {}: {error}", output.path)),
                        );
                    }
                }
            }
            (collected, None)
        },
    )
    .await;
    let (collected, collection_error) = match collected {
        Ok(result) => result,
        Err(error) => (
            Vec::new(),
            Some(format!("output collection task stopped: {error}")),
        ),
    };
    if let Some(error) = collection_error {
        append_error(&mut report, &error, FailureClass::WorkerError);
    }

    for (path, descriptor) in collected {
        match transfer
            .publish(output_store.clone(), descriptor, &lease)
            .await
        {
            Ok(wire) => report.outputs.push(CollectedArtifact {
                path,
                artifact: Some(wire),
            }),
            Err(error) => append_error(
                &mut report,
                &format!("publishing output {path}: {error:#}"),
                transfer_failure(&error),
            ),
        }
    }

    let metadata = serde_json::json!({
        "version": 1,
        "job_id": key.0,
        "attempt": key.1,
        "execution_id": hex::encode(&execution_id),
        "resumed_checkpoint": resumed,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "staging_ms": staging_ms,
        "elapsed_ms": started.elapsed().as_millis() as u64,
        "cache_hits": input_hits,
        "cache_misses": input_misses,
    });
    match transfer
        .publish_json(
            output_store.clone(),
            metadata,
            StoredKind::WorkflowMetadata,
            &lease,
        )
        .await
    {
        Ok(descriptor) => report.execution_metadata = Some(descriptor),
        Err(error) => append_error(
            &mut report,
            &format!("publishing execution metadata: {error:#}"),
            transfer_failure(&error),
        ),
    }
    let result = report.result.as_ref().expect("local execution result");
    let result_manifest = serde_json::json!({
        "version": 1,
        "job_id": key.0,
        "attempt": key.1,
        "execution_id": hex::encode(&execution_id),
        "execution_metadata": report.execution_metadata.as_ref().map(|descriptor| &descriptor.digest),
        "result": {
            "exit_code": result.exit_code,
            "signal": result.signal,
            "duration_ms": result.duration_ms,
            "error": result.error,
        },
        "outputs": report.outputs.iter().map(|output| {
            let artifact = output.artifact.as_ref();
            serde_json::json!({
                "path": output.path,
                "artifact": artifact.map(|value| serde_json::json!({
                    "digest": value.digest,
                    "size": value.size,
                    "kind": value.kind,
                })),
            })
        }).collect::<Vec<_>>(),
    });
    match transfer
        .publish_json(
            output_store,
            result_manifest,
            StoredKind::TaskResultManifest,
            &lease,
        )
        .await
    {
        Ok(descriptor) => report.result_manifest = Some(descriptor),
        Err(error) => append_error(
            &mut report,
            &format!("publishing result manifest: {error:#}"),
            transfer_failure(&error),
        ),
    }
    report
}

async fn publish_output(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    store: ArtifactStore,
    descriptor: StoredDescriptor,
    compression: Compression,
) -> Result<ArtifactDescriptor> {
    if descriptor.kind == StoredKind::DirectoryManifest {
        let members = tokio::task::spawn_blocking({
            let store = store.clone();
            let digest = descriptor.digest;
            move || DirectoryManifest::read(&store, digest)
        })
        .await??;
        for entry in members.entries {
            let member = StoredDescriptor {
                digest: entry.digest,
                size: entry.size,
                kind: StoredKind::Output,
            };
            artifact_transfer::upload_cached(client, token, store.clone(), member, compression)
                .await?;
        }
    }
    artifact_transfer::upload_cached(client, token, store, descriptor, compression).await
}

fn failed_report(key: (u64, u32), error: &str, class: FailureClass) -> ReportRequest {
    let mut message = error.to_owned();
    truncate_error(&mut message);
    ReportRequest {
        job_id: key.0,
        attempt: key.1,
        result: Some(ResultSummary {
            error: message,
            failure: class as i32,
            ..Default::default()
        }),
        logs: Some(JobLogs::default()),
        ..Default::default()
    }
}

fn append_error(report: &mut ReportRequest, error: &str, class: FailureClass) {
    let result = report.result.get_or_insert_with(ResultSummary::default);
    if result.error.is_empty() && result.exit_code == Some(0) {
        result.failure = class as i32;
    }
    if !result.error.is_empty() {
        result.error.push_str("; ");
    }
    result.error.push_str(error);
    truncate_error(&mut result.error);
}

fn truncate_error(error: &mut String) {
    let mut end = error.len().min(2048);
    while !error.is_char_boundary(end) {
        end -= 1;
    }
    error.truncate(end);
}

fn capabilities(hardware: &Hardware, options: &Options) -> Result<Capabilities> {
    use anyhow::ensure;

    let parallelism: u32 = hardware.cpu_parallelism.get().try_into()?;
    let slots = options.cpu_slots.unwrap_or(parallelism);
    ensure!(
        slots > 0 && slots <= parallelism,
        "CPU slots must be within detected parallelism ({parallelism})"
    );
    ensure!(
        (1..=slots.min(resources::MAX_SLOTS)).contains(&options.max_concurrency),
        "maximum concurrency must be between 1 and {}",
        slots.min(resources::MAX_SLOTS)
    );
    if let Some(memory) = options.memory_bytes {
        ensure!(
            hardware
                .memory_limit_bytes
                .is_some_and(|limit| memory <= limit),
            "configured memory capacity exceeds the detected limit or the limit is unknown"
        );
    }
    let mut gpus: Vec<_> = hardware
        .gpus
        .iter()
        .flatten()
        .filter_map(|gpu| {
            let memory = gpu.memory_budget_bytes.or(gpu.memory_bytes);
            Some(GpuDevice {
                id: gpu.id.clone(),
                backend: gpu.backend.clone()?,
                selector: gpu.selector.clone()?,
                memory_bytes: memory
                    .map(|value| value.min(options.gpu_memory_bytes.unwrap_or(u64::MAX))),
                shares_host_memory: gpu.unified_memory != Some(false),
            })
        })
        .take(resources::MAX_SLOTS as usize)
        .collect();
    if let Some(allowed) = &options.gpu_devices {
        ensure!(
            allowed
                .iter()
                .all(|id| gpus.iter().any(|gpu| gpu.id == *id)),
            "--gpu-devices contains a device without a verified backend"
        );
        gpus.retain(|gpu| allowed.contains(&gpu.id));
    }
    let mut inventory = serde_json::to_value(hardware)?;
    inventory["schema_version"] = 1.into();
    let caps = Capabilities {
        os: hardware.os.into(),
        arch: hardware.arch.into(),
        cpu_parallelism: parallelism,
        system_memory_bytes: hardware.system_memory_bytes,
        inventory_json: serde_json::to_vec(&inventory)?,
        calibration_json: Vec::new(),
        cache: None,
        telemetry_json: Vec::new(),
        capacity: Some(ResourceCapacity {
            max_concurrency: options.max_concurrency,
            cpu_slots: slots,
            memory_bytes: options.memory_bytes.or(hardware.available_memory_bytes),
            gpus,
            executables: hardware
                .executables
                .iter()
                .map(|executable| executable.name.clone())
                .collect(),
            labels: options.labels.clone(),
            exclusive: options.exclusive.clone(),
            cgroup_enforcement: options.cgroup_root.is_some(),
        }),
    };
    ensure!(
        resources::valid_capacity(&caps),
        "invalid worker resource capacity, capabilities, or labels"
    );
    ensure!(
        caps.inventory_json.len() <= 64 * 1024,
        "hardware inventory exceeds the 64 KiB registration limit"
    );
    Ok(caps)
}

fn identity_key(path: &Path) -> Result<[u8; 32]> {
    let attempt = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path);
    match attempt {
        Ok(mut file) => {
            let key = random()?;
            file.write_all(&key)?;
            file.sync_all()?;
            Ok(key)
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let mut file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(path)?;
            let metadata = file.metadata()?;
            anyhow::ensure!(
                metadata.is_file()
                    && metadata.len() == 32
                    && metadata.permissions().mode() & 0o077 == 0,
                "{} must be a private 32-byte worker identity file",
                path.display()
            );
            use std::io::Read;
            let mut key = [0; 32];
            file.read_exact(&mut key)?;
            Ok(key)
        }
        Err(error) => {
            Err(error).with_context(|| format!("opening worker identity {}", path.display()))
        }
    }
}

// One latest prefix per active task, at most once per second. Reporting is best
// effort and never shares the lease/heartbeat path or waits for a log consumer.
#[allow(clippy::too_many_arguments)]
async fn execute_monitored(
    task: AssignedTask,
    lease: watch::Receiver<Option<Deadline>>,
    cgroup: Option<PathBuf>,
    directory: Option<PathBuf>,
    mut client: WorkerServiceClient<Channel>,
    credentials: Option<WorkerCredentials>,
    token: Token,
) -> ReportRequest {
    let live = Arc::new(std::sync::Mutex::new(JobLogs::default()));
    let source = live.clone();
    let request = LiveLogUpdate {
        credentials,
        job_id: task.job_id,
        attempt: task.attempt,
        execution_id: task.execution_id.clone(),
        logs: None,
    };
    let publisher = tokio::spawn(async move {
        let mut last = JobLogs::default();
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            let logs = source.lock().ok().map(|l| l.clone()).unwrap_or_default();
            if logs == last {
                continue;
            }
            let mut update = request.clone();
            update.logs = Some(logs.clone());
            match tokio::time::timeout(
                Duration::from_millis(500),
                rpc(client.publish_logs(authenticated(&token, update))),
            )
            .await
            {
                Ok(Ok(_)) => last = logs,
                Ok(Err(e)) if e.code() == Code::Unimplemented => break,
                _ => {}
            }
        }
    });
    struct AbortOnDrop(JoinHandle<()>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _publisher = AbortOnDrop(publisher);
    execution::execute(task, lease, cgroup, directory, Some(live)).await
}
