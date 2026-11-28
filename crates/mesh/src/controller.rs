// Tonic server traits and wire errors use tonic::Status directly.
#![allow(clippy::result_large_err)]

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use mesh_protocol::v1::{
    operator_service_server::{OperatorService, OperatorServiceServer},
    worker_service_server::{WorkerService, WorkerServiceServer},
    *,
};
use prost::Message;
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::Semaphore};
use tokio_stream::wrappers::TcpListenerStream;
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
    database_slot: Arc<Semaphore>,
    worker_token: Token,
    operator_token: Token,
    ttl_ms: u32,
}

pub struct Options {
    pub address: SocketAddr,
    pub database: PathBuf,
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
    let store = tokio::task::spawn_blocking(move || Store::open(&database)).await??;
    let service = Controller {
        store: Arc::new(Mutex::new(store)),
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
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            if let Err(error) = maintenance.db(|store, now| store.maintain(now)).await {
                eprintln!("mesh controller: maintenance: {}", error.message());
            }
        }
    });

    let result = server
        .add_service(
            WorkerServiceServer::new(service.clone()).max_decoding_message_size(256 * 1024),
        )
        .add_service(OperatorServiceServer::new(service).max_decoding_message_size(64 * 1024))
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
        let (id, session) = credentials(authorize(request, &self.worker_token)?.credentials)?;
        let worker_id = id.clone();
        let ttl = i64::from(self.ttl_ms);
        let cancel = self
            .db(move |store, now| store.heartbeat(now, ttl, &worker_id, &session))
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
        {
            return Err(invalid("invalid result summary, attempt, or log size"));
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
        }))
    }

    async fn submit(&self, request: Request<SubmitRequest>) -> Reply<Job> {
        let request = authorize(request, &self.operator_token)?;
        let mut task = request.task.ok_or_else(|| invalid("task is required"))?;
        if let Some(platform) = &mut task.platform {
            platform.arch = resources::canonical_arch(&platform.arch).to_string();
        }
        validate_task(&task)?;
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
