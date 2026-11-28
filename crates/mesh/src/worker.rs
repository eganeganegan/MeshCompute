use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use mesh_hardware::{Calibration, Hardware};
use mesh_protocol::v1::{worker_service_client::WorkerServiceClient, *};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep},
};
use tonic::{Code, Status, transport::Channel};

use crate::{
    Token, authenticated, channel, enforcement, execution, random, resources, rpc, shutdown,
    worker_id,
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
}

struct Worker {
    client: WorkerServiceClient<Channel>,
    token: Token,
    registration: RegisterRequest,
    registered: bool,
    running: BTreeMap<(u64, u32), Running>,
    pending: BTreeMap<(u64, u32), ReportRequest>,
    max_concurrency: usize,
    cgroup_root: Option<PathBuf>,
    calibration: Option<Calibration>,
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
    let max_concurrency = options.max_concurrency as usize;
    let mut worker = Worker {
        client: WorkerServiceClient::new(channel(&options.address, options.ca.as_deref())?),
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
        if let Some(mut measurement) = self.calibration.take() {
            measurement.network_echo_bytes_per_second = self.network_calibration().await;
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
                },
            )))
            .await?
        } else {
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
                    let process =
                        tokio::spawn(execution::execute(task, receiver, self.cgroup_root.clone()));
                    entry.insert(Running { lease, process });
                    return Ok(INITIAL_DELAY.min(heartbeat));
                }
            }
        }
        Ok(heartbeat)
    }

    async fn network_calibration(&mut self) -> Option<f64> {
        const LENGTH: usize = 128 * 1024;
        const SAMPLES: usize = 4;
        let payload = vec![0xAB; LENGTH];
        // Warm the connection so TLS and connection setup do not dominate the sample.
        rpc(self
            .client
            .probe(authenticated(&self.token, ProbeRequest { data: vec![0] })))
        .await
        .ok()?;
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
        Some((2 * LENGTH * SAMPLES) as f64 / started.elapsed().as_secs_f64().max(1e-9))
    }

    fn stop_running(&self) {
        for running in self.running.values() {
            running.lease.send_replace(None);
        }
    }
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
