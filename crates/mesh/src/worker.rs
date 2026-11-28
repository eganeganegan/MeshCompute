use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use mesh_hardware::Hardware;
use mesh_protocol::v1::{worker_service_client::WorkerServiceClient, *};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep},
};
use tonic::{Code, Status, transport::Channel};

use crate::{Token, authenticated, channel, execution, random, rpc, shutdown, worker_id};

const INITIAL_DELAY: Duration = Duration::from_millis(250);
const LEASE_MARGIN: Duration = Duration::from_millis(500);

pub struct Options {
    pub address: String,
    pub ca: Option<PathBuf>,
    pub name: String,
    pub identity: Option<PathBuf>,
}

struct Worker {
    client: WorkerServiceClient<Channel>,
    token: Token,
    registration: RegisterRequest,
    registered: bool,
    running: Option<Running>,
    pending: Option<ReportRequest>,
}

struct Running {
    lease: watch::Sender<Option<Instant>>,
    process: JoinHandle<ReportRequest>,
}

pub async fn start(options: Options) -> Result<()> {
    let token = Token::from_env("MESH_WORKER_TOKEN")?;
    let key = match options.identity {
        Some(path) => identity_key(&path)?,
        None => random()?,
    };
    let hardware = Hardware::discover().context("discovering worker hardware")?;
    let mut worker = Worker {
        client: WorkerServiceClient::new(channel(&options.address, options.ca.as_deref())?),
        token,
        registration: RegisterRequest {
            credentials: Some(WorkerCredentials {
                key: key.to_vec(),
                session: random::<16>()?.to_vec(),
            }),
            name: options.name,
            capabilities: Some(Capabilities {
                os: hardware.os.into(),
                arch: hardware.arch.into(),
                cpu_parallelism: hardware.cpu_parallelism.get().try_into()?,
                system_memory_bytes: hardware.system_memory_bytes,
            }),
        },
        registered: false,
        running: None,
        pending: None,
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
    if let Some(running) = worker.running.take() {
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

        if let Some(running) = &self.running {
            if lease.cancel_requested {
                self.stop_running();
            } else if running.lease.borrow().is_some() {
                running.lease.send_replace(Some(deadline));
            }
            if running.process.is_finished() {
                let running = self.running.take().expect("running process");
                let mut report = running
                    .process
                    .await
                    .map_err(|error| Status::internal(error.to_string()))?;
                report.credentials = credentials.clone();
                self.pending = Some(report);
            }
        }

        if let Some(report) = &self.pending {
            match rpc(self
                .client
                .report(authenticated(&self.token, report.clone())))
            .await
            {
                Ok(_) => self.pending = None,
                Err(error) if error.code() == Code::FailedPrecondition => {
                    self.pending = None;
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        } else if self.running.is_none() {
            let request = AcquireRequest { credentials };
            let assignment = rpc(self.client.acquire(authenticated(&self.token, request))).await?;
            if let Some(task) = assignment.task {
                if task.argv.first().is_none_or(String::is_empty) {
                    return Err(Status::invalid_argument(
                        "controller returned an empty command",
                    ));
                }
                let (lease, receiver) = watch::channel(Some(deadline));
                let process = tokio::spawn(execution::execute(task, receiver));
                self.running = Some(Running { lease, process });
            }
        }
        Ok(heartbeat)
    }

    fn stop_running(&self) {
        if let Some(running) = &self.running {
            running.lease.send_replace(None);
        }
    }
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
