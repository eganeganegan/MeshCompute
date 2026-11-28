use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::Duration,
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

pub struct Options {
    pub address: String,
    pub ca: Option<PathBuf>,
    pub name: String,
    pub identity: Option<PathBuf>,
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
}

struct Worker {
    client: WorkerServiceClient<Channel>,
    artifacts: ArtifactServiceClient<Channel>,
    cache: ArtifactStore,
    compression: Compression,
    token: Token,
    registration: RegisterRequest,
    registered: bool,
    running: BTreeMap<(u64, u32), Running>,
    pending: BTreeMap<(u64, u32), ReportRequest>,
    max_concurrency: usize,
    cgroup_root: Option<PathBuf>,
    calibration: Option<Calibration>,
    activity: Arc<artifact_transfer::Activity>,
    network: Option<(u64, u64)>,
    garbage_at: Instant,
}

struct Running {
    lease: watch::Sender<Option<Instant>>,
    process: JoinHandle<ReportRequest>,
}

pub async fn start(options: Options) -> Result<()> {
    let token = Token::from_env("MESH_WORKER_TOKEN")?;
    let key = match options.identity.as_deref() {
        Some(path) => identity_key(path)?,
        None => random()?,
    };
    let directory = std::env::current_dir()?;
    let benchmark = options.benchmark;
    let cgroup = options.cgroup_root.clone();
    let executables = options.executables.clone();
    let (hardware, calibration) = tokio::task::spawn_blocking(move || -> Result<_> {
        if let Some(root) = &cgroup {
            enforcement::validate(root).context("validating delegated cgroup root")?;
        }
        let inventory = Hardware::discover_in(&directory, &executables)
            .context("discovering worker hardware")?;
        let calibration = benchmark.then(|| mesh_hardware::calibrate(&directory));
        Ok((inventory, calibration))
    })
    .await??;
    let caps = capabilities(&hardware, &options)?;
    let cache_path = options.cache_dir.clone();
    let cache_capacity = options.cache_capacity;
    let cache =
        tokio::task::spawn_blocking(move || ArtifactStore::open(cache_path, Some(cache_capacity)))
            .await??;
    let max_concurrency = options.max_concurrency as usize;
    let transport = channel(&options.address, options.ca.as_deref())?;
    let mut worker = Worker {
        client: WorkerServiceClient::new(transport),
        artifacts: ArtifactServiceClient::new(channel(&options.address, options.ca.as_deref())?)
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
        },
        registered: false,
        running: BTreeMap::new(),
        pending: BTreeMap::new(),
        max_concurrency,
        cgroup_root: options.cgroup_root,
        calibration,
        activity: Arc::default(),
        network: None,
        garbage_at: Instant::now() + Duration::from_secs(300),
    };

    let stop = shutdown();
    tokio::pin!(stop);
    let mut delay = Duration::ZERO;
    let mut backoff = INITIAL_DELAY;
    let outcome = loop {
        tokio::select! {
            () = &mut stop => break Ok(()),
            () = sleep(delay) => {},
        }
        let step = tokio::select! {
            () = &mut stop => break Ok(()),
            step = worker.step() => step,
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
                }
                delay = backoff;
                backoff = (backoff * 2).min(Duration::from_secs(2));
            }
        }
    };
    worker.stop_running();
    for running in worker.running.into_values() {
        let _ = running.process.await;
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
        let credentials = self.registration.credentials.clone();
        if self.network.is_none() && !self.registered {
            self.network = Some(self.network_calibration().await.unwrap_or_default());
        }
        if Instant::now() >= self.garbage_at {
            self.garbage_at += Duration::from_secs(300);
            let cache = self.cache.clone();
            tokio::task::spawn_blocking(move || {
                if let Err(error) = cache.collect_garbage() {
                    eprintln!("mesh worker: artifact cleanup: {error}");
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
        let lease = if self.registered {
            rpc(self.client.heartbeat(authenticated(
                &self.token,
                HeartbeatRequest {
                    credentials: credentials.clone(),
                    cache: Some(cache),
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
            eprintln!("mesh worker: registered {}", lease.worker_id);
            lease
        };

        let ttl = Duration::from_millis(lease.valid_for_ms.into());
        let heartbeat = Duration::from_millis(lease.heartbeat_every_ms.into());
        if ttl <= LEASE_MARGIN || heartbeat.is_zero() || heartbeat >= ttl - LEASE_MARGIN {
            return Err(Status::invalid_argument(
                "invalid lease returned by controller",
            ));
        }
        let deadline = now + ttl - LEASE_MARGIN;

        let mut finished = Vec::new();
        let legacy_cancellation =
            lease.cancellations.is_empty() && lease.cancel_requested && self.running.len() == 1;
        for (&key, running) in &self.running {
            if legacy_cancellation
                || lease
                    .cancellations
                    .iter()
                    .any(|attempt| (attempt.job_id, attempt.attempt) == key)
            {
                running.lease.send_replace(None);
            } else if running.lease.borrow().is_some() {
                running.lease.send_replace(Some(deadline));
            }
            if running.process.is_finished() {
                finished.push(key);
            }
        }
        for key in finished {
            let running = self.running.remove(&key).expect("finished assignment");
            let mut report = running.process.await.unwrap_or_else(|error| ReportRequest {
                job_id: key.0,
                attempt: key.1,
                result: Some(ResultSummary {
                    error: format!("execution task stopped: {error}"),
                    ..Default::default()
                }),
                logs: Some(JobLogs::default()),
                credentials: None,
                outputs: Vec::new(),
                execution_metadata: None,
                result_manifest: None,
            });
            report.credentials = credentials.clone();
            self.pending.insert(key, report);
        }

        if let Some((&key, report)) = self.pending.first_key_value() {
            match rpc(self
                .client
                .report(authenticated(&self.token, report.clone())))
            .await
            {
                Ok(_) => {}
                Err(error) if error.code() == Code::FailedPrecondition => {}
                Err(error) => return Err(error),
            }
            self.pending.remove(&key);
            return Ok(INITIAL_DELAY.min(heartbeat));
        }

        let draining = self
            .running
            .values()
            .any(|job| job.lease.borrow().is_none());
        if !draining && self.running.len() < self.max_concurrency {
            let known = self
                .running
                .keys()
                .map(|&(job_id, attempt)| Attempt { job_id, attempt })
                .collect();
            let request = AcquireRequest {
                credentials,
                known,
                multi_slot: true,
            };
            let assignment = rpc(self.client.acquire(authenticated(&self.token, request))).await?;
            if let Some(task) = assignment.task {
                if task.argv.first().is_none_or(String::is_empty) {
                    return Err(Status::invalid_argument(
                        "controller returned an empty command",
                    ));
                }
                let key = (task.job_id, task.attempt);
                if let std::collections::btree_map::Entry::Vacant(entry) = self.running.entry(key) {
                    let (lease, receiver) = watch::channel(Some(deadline));
                    let process = tokio::spawn(execute_assignment(
                        task,
                        receiver,
                        self.cgroup_root.clone(),
                        self.cache.clone(),
                        self.artifacts.clone(),
                        self.token.clone(),
                        self.compression,
                        self.activity.clone(),
                    ));
                    entry.insert(Running { lease, process });
                    return Ok(INITIAL_DELAY.min(heartbeat));
                }
            }
        }
        Ok(heartbeat)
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

#[allow(clippy::too_many_arguments)]
async fn execute_assignment(
    task: AssignedTask,
    mut lease: watch::Receiver<Option<Instant>>,
    cgroup_root: Option<PathBuf>,
    cache: ArtifactStore,
    mut artifacts: ArtifactServiceClient<Channel>,
    token: Token,
    compression: Compression,
    activity: Arc<artifact_transfer::Activity>,
) -> ReportRequest {
    let started = Instant::now();
    let key = (task.job_id, task.attempt);
    let inputs = task.inputs.clone();
    let outputs = task.outputs.clone();
    if inputs.is_empty() && outputs.is_empty() {
        return execution::execute(task, lease, cgroup_root, None).await;
    }
    if task.cancel_requested {
        return failed_report(key, "assignment stopped before staging");
    }
    let mut pins = Vec::new();
    let mut input_hits = 0u64;
    let mut input_misses = 0u64;

    for input in &inputs {
        let Some(wire) = input.artifact.as_ref() else {
            return failed_report(key, "input artifact descriptor is missing");
        };
        let descriptor = match artifact_transfer::from_wire_descriptor(wire) {
            Ok(descriptor) => descriptor,
            Err(error) => return failed_report(key, &format!("invalid input artifact: {error}")),
        };
        let download = artifact_transfer::download_cached(
            &mut artifacts,
            &token,
            cache.clone(),
            descriptor.clone(),
            compression,
            &activity,
        );
        match tokio::select! {
            () = execution::wait_for_stop(&mut lease) => return failed_report(key, "assignment stopped during staging"),
            result = download => result,
        } {
            Ok((pin, hit)) => {
                pins.push(pin);
                input_hits += u64::from(hit);
                input_misses += u64::from(!hit);
            }
            Err(error) => {
                return failed_report(
                    key,
                    &format!("staging input {}: {error:#}", descriptor.digest),
                );
            }
        }
        if descriptor.kind == StoredKind::DirectoryManifest {
            let store = cache.clone();
            let digest = descriptor.digest;
            let manifest =
                tokio::task::spawn_blocking(move || DirectoryManifest::read(&store, digest)).await;
            let manifest = match manifest {
                Ok(Ok(manifest)) => manifest,
                Ok(Err(error)) => {
                    return failed_report(key, &format!("reading directory manifest: {error:#}"));
                }
                Err(error) => {
                    return failed_report(key, &format!("reading directory manifest: {error}"));
                }
            };
            for entry in manifest.entries {
                let child = StoredDescriptor {
                    digest: entry.digest,
                    size: entry.size,
                    kind: StoredKind::Output,
                };
                let download = artifact_transfer::download_cached(
                    &mut artifacts,
                    &token,
                    cache.clone(),
                    child,
                    compression,
                    &activity,
                );
                match tokio::select! {
                    () = execution::wait_for_stop(&mut lease) => return failed_report(key, "assignment stopped during staging"),
                    result = download => result,
                } {
                    Ok((pin, hit)) => {
                        pins.push(pin);
                        input_hits += u64::from(hit);
                        input_misses += u64::from(!hit);
                    }
                    Err(error) => {
                        return failed_report(key, &format!("staging directory member: {error:#}"));
                    }
                }
            }
        }
    }

    let stage_cache = cache.clone();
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
    let staging = match staged {
        Ok(Ok(staging)) => staging,
        Ok(Err(error)) => {
            return failed_report(key, &format!("creating isolated work directory: {error:#}"));
        }
        Err(error) => {
            return failed_report(key, &format!("creating isolated work directory: {error}"));
        }
    };
    let staging_ms = started.elapsed().as_millis() as u64;
    drop(pins);
    let workdir = staging.path().to_path_buf();
    let mut report = execution::execute(task, lease, cgroup_root, Some(workdir)).await;

    let output_root = cache.root().join("work");
    let publisher = tokio::task::spawn_blocking(move || -> Result<_> {
        let directory = tempfile::tempdir_in(output_root)?;
        let store = ArtifactStore::open(directory.path(), None)?;
        Ok((directory, store))
    })
    .await;
    let (_output_directory, output_store) = match publisher {
        Ok(Ok(publisher)) => publisher,
        Ok(Err(error)) => {
            append_error(&mut report, &format!("opening output store: {error:#}"));
            return report;
        }
        Err(error) => {
            append_error(&mut report, &format!("output store task stopped: {error}"));
            return report;
        }
    };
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
        append_error(&mut report, &error);
    }

    for (path, descriptor) in collected {
        match publish_output(
            &mut artifacts,
            &token,
            output_store.clone(),
            descriptor,
            compression,
        )
        .await
        {
            Ok(wire) => report.outputs.push(CollectedArtifact {
                path,
                artifact: Some(wire),
            }),
            Err(error) => {
                append_error(&mut report, &format!("publishing output {path}: {error:#}"))
            }
        }
    }

    let metadata = serde_json::json!({
        "version": 1,
        "job_id": key.0,
        "attempt": key.1,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "staging_ms": staging_ms,
        "elapsed_ms": started.elapsed().as_millis() as u64,
        "cache_hits": input_hits,
        "cache_misses": input_misses,
    });
    match publish_json(
        &mut artifacts,
        &token,
        output_store.clone(),
        metadata,
        StoredKind::WorkflowMetadata,
        compression,
    )
    .await
    {
        Ok(descriptor) => report.execution_metadata = Some(descriptor),
        Err(error) => append_error(
            &mut report,
            &format!("publishing execution metadata: {error:#}"),
        ),
    }
    let result = report.result.as_ref().expect("local execution result");
    let result_manifest = serde_json::json!({
        "version": 1,
        "job_id": key.0,
        "attempt": key.1,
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
    match publish_json(
        &mut artifacts,
        &token,
        output_store,
        result_manifest,
        StoredKind::TaskResultManifest,
        compression,
    )
    .await
    {
        Ok(descriptor) => report.result_manifest = Some(descriptor),
        Err(error) => append_error(
            &mut report,
            &format!("publishing result manifest: {error:#}"),
        ),
    }
    report
}

async fn publish_json(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    store: ArtifactStore,
    document: serde_json::Value,
    kind: StoredKind,
    compression: Compression,
) -> Result<ArtifactDescriptor> {
    let descriptor = tokio::task::spawn_blocking({
        let store = store.clone();
        move || -> Result<_> { Ok(store.ingest_bytes(&serde_json::to_vec(&document)?, kind)?) }
    })
    .await??;
    artifact_transfer::upload_cached(client, token, store, descriptor, compression).await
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

fn failed_report(key: (u64, u32), error: &str) -> ReportRequest {
    let mut message = error.to_owned();
    truncate_error(&mut message);
    ReportRequest {
        job_id: key.0,
        attempt: key.1,
        result: Some(ResultSummary {
            error: message,
            ..Default::default()
        }),
        logs: Some(JobLogs::default()),
        ..Default::default()
    }
}

fn append_error(report: &mut ReportRequest, error: &str) {
    let result = report.result.get_or_insert_with(ResultSummary::default);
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
            let metadata = fs::metadata(path)?;
            anyhow::ensure!(
                metadata.is_file()
                    && metadata.len() == 32
                    && metadata.permissions().mode() & 0o077 == 0,
                "{} must be a private 32-byte worker identity file",
                path.display()
            );
            fs::read(path)?
                .try_into()
                .map_err(|_| anyhow::anyhow!("worker identity changed while reading"))
        }
        Err(error) => {
            Err(error).with_context(|| format!("opening worker identity {}", path.display()))
        }
    }
}
