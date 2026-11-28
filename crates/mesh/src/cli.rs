use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use mesh_protocol::v1::{operator_service_client::OperatorServiceClient, *};
use mesh_scheduler::{Algorithm, ArrayItem, LazyTaskArray, SimulationConfig, Workload, simulate};
use serde_json::{Value, json};
use tonic::Code;

use crate::{Token, authenticated, channel, controller, random, resources, rpc, worker};

const DEFAULT_CONTROLLER: &str = "http://127.0.0.1:50051";
const HELP: &str = "Usage:
  mesh controller start [--listen IP:PORT] [--db PATH] [--lease-secs SECONDS]
      [--tls-cert PEM --tls-key PEM]
  mesh worker start [--controller URL] [--ca PEM] [--name NAME] [--identity PATH]
      [--cpu-slots N] [--memory-limit SIZE] [--max-concurrency N]
      [--gpu-devices LIST] [--gpu-memory-limit SIZE]
      [--labels LIST] [--exclusive LIST] [--probe-executables LIST]
      [--benchmark | --no-benchmark] [--cgroup-root PATH]
  mesh nodes [--after WORKER_ID] [--limit COUNT]
  mesh submit [--os OS] [--arch ARCH] [--any-platform] [--attempts COUNT]
      [--cpus N] [--mem SIZE] [--gpu N] [--gpu-mem SIZE] [--backend NAME]
      [--requires LIST] [--labels LIST] [--exclusive LIST] [--request-id HEX]
      -- COMMAND [ARG ...]
  mesh submit --array INPUT... [--array-concurrency N] [--array-queue N]
      [task options] -- COMMAND ['{input}' ...]
  mesh jobs [--before JOB_ID] [--limit COUNT]
  mesh inspect JOB_ID
  mesh logs JOB_ID
  mesh cancel JOB_ID
  mesh scheduler simulate [--policy NAME] [--seed N] [--workload-seed N] [--tasks N]
  mesh scheduler compare [--seed N] [--workload-seed N] [--tasks N]

Operator commands also accept --controller URL and --ca PEM. They default to
MESH_CONTROLLER and MESH_CA. Set MESH_OPERATOR_TOKEN for operator commands
and MESH_WORKER_TOKEN for workers. The controller needs both role tokens.";

pub async fn run() -> Result<()> {
    let mut args = env::args_os()
        .skip(1)
        .map(|arg| {
            arg.into_string()
                .map_err(|_| anyhow::anyhow!("arguments must be valid UTF-8"))
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter();

    match args.next().as_deref() {
        Some("controller") => {
            ensure!(
                args.next().as_deref() == Some("start"),
                "expected mesh controller start"
            );
            let mut options = Options::parse(args, false)?;
            let address = options
                .take("--listen")
                .unwrap_or_else(|| "127.0.0.1:50051".into())
                .parse()
                .context("--listen must be an IP address and port")?;
            let database = options
                .take("--db")
                .unwrap_or_else(|| "mesh.db".into())
                .into();
            let lease_secs = options.number("--lease-secs", 8u32)?;
            ensure!(
                (4..=300).contains(&lease_secs),
                "--lease-secs must be between 4 and 300"
            );
            let tls = match (options.path("--tls-cert"), options.path("--tls-key")) {
                (Some(cert), Some(key)) => Some((cert, key)),
                (None, None) => None,
                _ => bail!("provide both --tls-cert and --tls-key"),
            };
            options.done()?;
            controller::start(controller::Options {
                address,
                database,
                tls,
                lease_secs,
            })
            .await
        }
        Some("worker") => {
            ensure!(
                args.next().as_deref() == Some("start"),
                "expected mesh worker start"
            );
            let mut options = Options::parse(args, false)?;
            let (address, ca) = connection(&mut options);
            let name = options.take("--name").unwrap_or_default();
            let identity = options.path("--identity");
            let benchmark = options.take("--benchmark").is_some();
            let no_benchmark = options.take("--no-benchmark").is_some();
            ensure!(
                !(benchmark && no_benchmark),
                "choose either --benchmark or --no-benchmark"
            );
            let gpu_devices = match options.take("--gpu-devices") {
                Some(value) if value == "none" => Some(Vec::new()),
                Some(value) => Some(parse_list("--gpu-devices", &value)?),
                None => None,
            };
            let worker_options = worker::Options {
                address,
                ca,
                name,
                identity,
                benchmark,
                cpu_slots: options
                    .take("--cpu-slots")
                    .map(|value| value.parse().context("invalid --cpu-slots"))
                    .transpose()?,
                memory_bytes: options.bytes("--memory-limit")?,
                max_concurrency: options.number("--max-concurrency", 1)?,
                gpu_devices,
                gpu_memory_bytes: options.bytes("--gpu-memory-limit")?,
                labels: options.list("--labels")?,
                exclusive: options.list("--exclusive")?,
                executables: options.list("--probe-executables")?,
                cgroup_root: options.path("--cgroup-root"),
            };
            options.done()?;
            worker::start(worker_options).await
        }
        Some("scheduler") => scheduler(args),
        Some("--version" | "-V") => {
            ensure!(args.next().is_none(), "--version takes no arguments");
            println!("mesh {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some("--help" | "-h") | None => {
            println!("{HELP}");
            Ok(())
        }
        Some(command @ ("nodes" | "submit" | "jobs" | "inspect" | "logs" | "cancel")) => {
            operator(command, args).await
        }
        Some(command) => bail!("unknown command {command:?}. See mesh --help"),
    }
}

fn scheduler(mut args: std::vec::IntoIter<String>) -> Result<()> {
    let command = args
        .next()
        .context("expected scheduler simulate or compare")?;
    ensure!(
        matches!(command.as_str(), "simulate" | "compare"),
        "expected scheduler simulate or compare"
    );
    let mut options = Options::parse(args, false)?;
    let seed = options.number("--seed", 7u64)?;
    let workload_seed = options.number("--workload-seed", 1u64)?;
    let task_count = options.number("--tasks", 100u64)?;
    ensure!(
        (1..=1_000_000).contains(&task_count),
        "--tasks must be between 1 and 1000000"
    );
    let selected = options.take("--policy");
    options.done()?;
    let workload = Workload::standard(workload_seed, task_count);
    let config = SimulationConfig {
        seed,
        ..SimulationConfig::default()
    };
    let reports = if command == "compare" {
        Algorithm::ALL
            .into_iter()
            .map(|policy| simulate(&workload, policy, &config))
            .collect::<Vec<_>>()
    } else {
        let policy = selected
            .as_deref()
            .unwrap_or("fifo")
            .parse::<Algorithm>()
            .map_err(anyhow::Error::msg)?;
        vec![simulate(&workload, policy, &config)]
    };
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer_pretty(&mut stdout, &reports)?;
    stdout.write_all(b"\n")?;
    Ok(())
}

async fn operator(command: &str, mut args: std::vec::IntoIter<String>) -> Result<()> {
    let id = match command {
        "inspect" | "logs" | "cancel" => Some(
            args.next()
                .context("missing job ID")?
                .parse::<u64>()
                .context("invalid job ID")?,
        ),
        _ => None,
    };
    let mut options = Options::parse(args, command == "submit")?;
    let (address, ca) = connection(&mut options);
    let token = Token::from_env("MESH_OPERATOR_TOKEN")?;
    let mut client = OperatorServiceClient::new(channel(&address, ca.as_deref())?)
        .max_decoding_message_size(16 * 1024 * 1024);
    let value = match command {
        "nodes" => {
            let request = ListWorkersRequest {
                limit: options.number("--limit", 0)?,
                after_id: options.take("--after").unwrap_or_default(),
            };
            options.done()?;
            let response = rpc(client.list_workers(authenticated(&token, request))).await?;
            json!(
                response
                    .workers
                    .into_iter()
                    .map(worker_json)
                    .collect::<Vec<_>>()
            )
        }
        "jobs" => {
            let request = ListJobsRequest {
                limit: options.number("--limit", 0)?,
                before_id: options.number("--before", 0)?,
            };
            options.done()?;
            let response = rpc(client.list_jobs(authenticated(&token, request))).await?;
            json!(response.jobs.into_iter().map(job_json).collect::<Vec<_>>())
        }
        "submit" => {
            let array_patterns = options
                .take("--array")
                .map(|value| value.split('\u{1f}').map(str::to_owned).collect::<Vec<_>>());
            let array_concurrency = options.number("--array-concurrency", 32usize)?;
            let array_queue = options.number("--array-queue", array_concurrency)?;
            ensure!(
                array_concurrency > 0,
                "--array-concurrency must be positive"
            );
            ensure!(array_queue > 0, "--array-queue must be positive");
            let any_platform = options.take("--any-platform").is_some();
            let os = options.take("--os");
            let arch = options.take("--arch");
            ensure!(
                !any_platform || (os.is_none() && arch.is_none()),
                "--any-platform cannot be used with --os or --arch"
            );
            let platform = if any_platform {
                None
            } else if os.is_none() && arch.is_none() {
                Some(Platform {
                    os: env::consts::OS.into(),
                    arch: env::consts::ARCH.into(),
                })
            } else {
                Some(Platform {
                    os: os.unwrap_or_default(),
                    arch: arch
                        .as_deref()
                        .map(resources::canonical_arch)
                        .unwrap_or_default()
                        .into(),
                })
            };
            let resources = resource_request(&mut options)?;
            let explicit_request_id = options.take("--request-id");
            ensure!(
                array_patterns.is_none() || explicit_request_id.is_none(),
                "--request-id cannot identify multiple array tasks"
            );
            let request_id = match explicit_request_id {
                Some(value) => {
                    let bytes = hex::decode(value).context("--request-id must be hexadecimal")?;
                    ensure!(bytes.len() == 16, "--request-id must represent 16 bytes");
                    bytes
                }
                None => random::<16>()?.to_vec(),
            };
            let task = Task {
                argv: options
                    .argv
                    .take()
                    .context("use -- before the command to submit")?,
                platform,
                max_attempts: options.number("--attempts", 1)?,
                resources,
            };
            options.done()?;
            ensure!(!task.argv.is_empty(), "missing command after --");
            if let Some(patterns) = array_patterns {
                ensure!(
                    task.argv.iter().any(|arg| arg.contains("{input}")),
                    "array command must contain an {{input}} placeholder"
                );
                let inputs = expand_array_inputs(&patterns)?;
                ensure!(!inputs.is_empty(), "array input pattern matched no files");
                return submit_array(
                    &mut client,
                    &token,
                    task,
                    inputs,
                    array_queue,
                    array_concurrency,
                )
                .await;
            }
            if task.resources.is_some() {
                let features = rpc(client.features(authenticated(&token, Ack {})))
                    .await
                    .context("checking controller resource protocol")?;
                ensure!(
                    features.resource_protocol >= 1,
                    "controller does not support resource reservations"
                );
            }
            let request = SubmitRequest {
                task: Some(task),
                request_id,
            };
            let first = rpc(client.submit(authenticated(&token, request.clone()))).await;
            let job = match first {
                Err(error)
                    if matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded) =>
                {
                    rpc(client.submit(authenticated(&token, request))).await
                }
                result => result,
            }?;
            job_json(job)
        }
        "inspect" | "logs" | "cancel" => {
            options.done()?;
            let request = authenticated(
                &token,
                JobRequest {
                    job_id: id.expect("parsed job ID"),
                },
            );
            match command {
                "inspect" => job_json(rpc(client.get_job(request)).await?),
                "cancel" => job_json(rpc(client.cancel(request)).await?),
                "logs" => {
                    let logs = rpc(client.logs(request)).await?;
                    let mut stdout = std::io::stdout().lock();
                    stdout.write_all(&logs.stdout)?;
                    stdout.flush()?;
                    let mut stderr = std::io::stderr().lock();
                    stderr.write_all(&logs.stderr)?;
                    if logs.stdout_truncated || logs.stderr_truncated {
                        writeln!(
                            stderr,
                            "\nmesh: output truncated (stdout={}, stderr={})",
                            logs.stdout_truncated, logs.stderr_truncated
                        )?;
                    }
                    stderr.flush()?;
                    return Ok(());
                }
                _ => unreachable!(),
            }
        }
        _ => unreachable!(),
    };
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(&mut stdout, &value)?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}

async fn submit_array(
    client: &mut OperatorServiceClient<tonic::transport::Channel>,
    token: &Token,
    mut template: Task,
    inputs: Vec<String>,
    queue_bound: usize,
    concurrency: usize,
) -> Result<()> {
    if template.resources.is_some() {
        let features = rpc(client.features(authenticated(token, Ack {}))).await?;
        ensure!(
            features.resource_protocol >= 1,
            "controller does not support resource reservations"
        );
    }
    let attempts = template.max_attempts;
    ensure!(
        (1..=5).contains(&attempts),
        "--attempts must be between 1 and 5"
    );
    template.max_attempts = 1;
    let total = inputs.len() as u64;
    let limit = concurrency.min(queue_bound);
    let mut array = LazyTaskArray::new(inputs.into_iter(), total, limit, limit, attempts);
    let mut active = BTreeMap::<u64, (ArrayItem, u64)>::new();
    let mut histories = BTreeMap::<u64, Vec<Value>>::new();
    let mut results = Vec::new();
    while !array.is_finished() {
        for item in array.fill() {
            let mut task = template.clone();
            for argument in &mut task.argv {
                *argument = argument.replace("{input}", &item.input);
            }
            let request = SubmitRequest {
                task: Some(task),
                request_id: random::<16>()?.to_vec(),
            };
            let first = rpc(client.submit(authenticated(token, request.clone()))).await;
            let job = match first {
                Err(error)
                    if matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded) =>
                {
                    rpc(client.submit(authenticated(token, request))).await
                }
                result => result,
            }?;
            active.insert(item.index, (item, job.id));
        }
        if active.is_empty() {
            continue;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut terminal = Vec::new();
        for (&index, (item, job_id)) in &active {
            let job =
                rpc(client.get_job(authenticated(token, JobRequest { job_id: *job_id }))).await?;
            let state = JobState::try_from(job.state).unwrap_or_default();
            if matches!(
                state,
                JobState::Succeeded | JobState::Failed | JobState::Cancelled | JobState::Lost
            ) {
                terminal.push((index, item.clone(), job, state == JobState::Succeeded));
            }
        }
        for (index, item, job, success) in terminal {
            active.remove(&index);
            let state = JobState::try_from(job.state).unwrap_or_default();
            histories.entry(index).or_default().push(json!({
                "attempt": item.attempt,
                "job_id": job.id,
                "state": state.as_str_name().trim_start_matches("JOB_STATE_").to_ascii_lowercase(),
                "result": job.result.map(|result| json!({ "exit_code": result.exit_code, "signal": result.signal, "duration_ms": result.duration_ms, "error": result.error })),
            }));
            let retrying = array.complete(index, success);
            if !retrying {
                results.push(json!({
                    "index": index, "input": item.input, "attempts": item.attempt,
                    "state": state.as_str_name().trim_start_matches("JOB_STATE_").to_ascii_lowercase(),
                    "jobs": histories.remove(&index).unwrap_or_default(),
                }));
            }
            let progress = array.progress();
            eprintln!(
                "mesh array: {}/{} complete ({} failed, {} running, {} retries)",
                progress.succeeded + progress.failed,
                progress.total,
                progress.failed,
                progress.running,
                progress.retries
            );
        }
    }
    results.sort_by_key(|value| value["index"].as_u64().unwrap_or_default());
    let progress = array.progress();
    let output = json!({ "array": { "total": progress.total, "succeeded": progress.succeeded, "failed": progress.failed, "retries": progress.retries }, "tasks": results });
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(&mut stdout, &output)?;
    stdout.write_all(b"\n")?;
    Ok(())
}

fn expand_array_inputs(patterns: &[String]) -> Result<Vec<String>> {
    let mut inputs = BTreeSet::new();
    for pattern in patterns {
        if !pattern.contains(['*', '?']) {
            ensure!(
                Path::new(pattern).exists(),
                "array input does not exist: {pattern}"
            );
            inputs.insert(pattern.clone());
            continue;
        }
        let path = Path::new(pattern);
        let directory = path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let file_pattern = path
            .file_name()
            .and_then(|name| name.to_str())
            .context("array pattern must end in a UTF-8 filename pattern")?;
        for entry in std::fs::read_dir(directory)
            .with_context(|| format!("reading array input directory {}", directory.display()))?
        {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if entry.file_type()?.is_file()
                && wildcard_match(file_pattern.as_bytes(), name.as_bytes())
            {
                inputs.insert(entry.path().to_string_lossy().into_owned());
            }
        }
    }
    Ok(inputs.into_iter().collect())
}

fn wildcard_match(pattern: &[u8], value: &[u8]) -> bool {
    let (mut p, mut v, mut star, mut checkpoint) = (0, 0, None, 0);
    while v < value.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == value[v]) {
            p += 1;
            v += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star = Some(p);
            p += 1;
            checkpoint = v;
        } else if let Some(star_position) = star {
            p = star_position + 1;
            checkpoint += 1;
            v = checkpoint;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

fn connection(options: &mut Options) -> (String, Option<PathBuf>) {
    let address = options
        .take("--controller")
        .or_else(|| env::var("MESH_CONTROLLER").ok())
        .unwrap_or_else(|| DEFAULT_CONTROLLER.into());
    let ca = options
        .path("--ca")
        .or_else(|| env::var_os("MESH_CA").map(PathBuf::from));
    (address, ca)
}

fn job_json(job: Job) -> Value {
    let state = JobState::try_from(job.state).unwrap_or_default();
    let state = state
        .as_str_name()
        .trim_start_matches("JOB_STATE_")
        .to_ascii_lowercase();
    json!({
        "id": job.id, "state": state, "attempt": job.attempt,
        "worker_id": (!job.worker_id.is_empty()).then_some(job.worker_id),
        "submitted_at_ms": job.submitted_at_ms, "reason": job.reason,
        "reservation": job.reservation.map(|r| json!({
            "cpus": r.cpus, "memory_bytes": r.memory_bytes, "host_memory_bytes": r.host_memory_bytes,
            "gpu_memory_bytes": r.gpu_memory_bytes, "gpu_devices": r.gpus.iter().map(gpu_json).collect::<Vec<_>>(),
            "exclusive": r.exclusive,
        })),
        "task": job.task.map(|task| json!({
            "argv": task.argv, "max_attempts": task.max_attempts,
            "platform": task.platform.map(|platform| json!({
                "os": (!platform.os.is_empty()).then_some(platform.os),
                "arch": (!platform.arch.is_empty()).then_some(platform.arch),
            })),
            "resources": task.resources.map(|r| json!({
                "cpus": r.cpus.max(1), "memory_bytes": r.memory_bytes, "gpu_count": r.gpu_count,
                "gpu_memory_bytes": r.gpu_memory_bytes, "backend": r.backend,
                "requires": r.requires, "labels": r.labels, "exclusive": r.exclusive,
            })),
        })),
        "result": job.result.map(|result| json!({
            "exit_code": result.exit_code, "signal": result.signal,
            "duration_ms": result.duration_ms, "error": result.error,
        })),
    })
}

fn worker_json(worker: Worker) -> Value {
    json!({
        "id": worker.id, "name": worker.name, "online": worker.online,
        "last_seen_at_ms": worker.last_seen_at_ms,
        "capabilities": worker.capabilities.map(|caps| json!({
            "os": caps.os, "arch": caps.arch, "cpu_parallelism": caps.cpu_parallelism,
            "system_memory_bytes": caps.system_memory_bytes,
            "hardware": serde_json::from_slice::<Value>(&caps.inventory_json).ok(),
            "calibration": serde_json::from_slice::<Value>(&caps.calibration_json).ok(),
            "capacity": caps.capacity.map(|c| json!({
                "cpu_slots": c.cpu_slots, "memory_bytes": c.memory_bytes,
                "max_concurrency": c.max_concurrency, "gpu_devices": c.gpus.iter().map(gpu_json).collect::<Vec<_>>(),
                "executables": c.executables, "labels": c.labels, "exclusive": c.exclusive,
                "cgroup_enforcement": c.cgroup_enforcement,
            })),
        })),
    })
}

fn gpu_json(gpu: &GpuDevice) -> Value {
    json!({
        "id": gpu.id, "backend": gpu.backend, "selector": gpu.selector,
        "memory_bytes": gpu.memory_bytes, "shares_host_memory": gpu.shares_host_memory,
    })
}

fn resource_request(options: &mut Options) -> Result<Option<ResourceRequest>> {
    let flags = [
        "--cpus",
        "--mem",
        "--gpu",
        "--gpu-mem",
        "--backend",
        "--requires",
        "--labels",
        "--exclusive",
    ];
    if !flags.iter().any(|flag| options.flags.contains_key(*flag)) {
        return Ok(None);
    }

    let cpus = options.number("--cpus", 1)?;
    ensure!(cpus > 0, "--cpus must be positive");
    let request = ResourceRequest {
        cpus,
        memory_bytes: options.bytes("--mem")?.unwrap_or_default(),
        gpu_count: options.number("--gpu", 0)?,
        gpu_memory_bytes: options.bytes("--gpu-mem")?.unwrap_or_default(),
        backend: options.take("--backend").unwrap_or_else(|| "native".into()),
        requires: options.list("--requires")?,
        labels: options.list("--labels")?,
        exclusive: options.list("--exclusive")?,
    };
    ensure!(
        resources::valid_request(&request),
        "invalid resource request"
    );
    Ok(Some(request))
}

fn parse_list(key: &str, value: &str) -> Result<Vec<String>> {
    let values: Vec<_> = value.split(',').map(str::to_owned).collect();
    ensure!(
        values.iter().all(|value| resources::label(value)),
        "invalid {key} list"
    );
    ensure!(
        values
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            == values.len(),
        "duplicate item in {key} list"
    );
    Ok(values)
}

fn parse_bytes(value: &str) -> Result<u64> {
    let suffix_start = value
        .find(|character: char| !character.is_ascii_digit())
        .unwrap_or(value.len());
    let (amount, suffix) = value.split_at(suffix_start);
    let amount: u64 = amount
        .parse()
        .context("memory size must start with a non-negative integer")?;
    let power = match suffix.to_ascii_uppercase().as_str() {
        "" | "B" => 0,
        "K" | "KB" | "KIB" => 1,
        "M" | "MB" | "MIB" => 2,
        "G" | "GB" | "GIB" => 3,
        "T" | "TB" | "TIB" => 4,
        _ => bail!("unsupported size unit {suffix:?}"),
    };
    amount
        .checked_mul(1024u64.pow(power))
        .context("memory size overflows 64 bits")
}

#[derive(Default)]
struct Options {
    flags: BTreeMap<String, String>,
    argv: Option<Vec<String>>,
}

impl Options {
    fn parse(args: std::vec::IntoIter<String>, submission: bool) -> Result<Self> {
        let mut args = args.peekable();
        let mut options = Self::default();
        while let Some(flag) = args.next() {
            if flag == "--" && submission {
                options.argv = Some(args.collect());
                break;
            }
            ensure!(
                flag.starts_with("--") && flag.len() > 2,
                "unexpected argument {flag:?}"
            );
            let value = if flag == "--array" && submission {
                let mut values = Vec::new();
                while args.peek().is_some_and(|arg| !arg.starts_with("--")) {
                    values.push(args.next().expect("peeked argument"));
                }
                ensure!(!values.is_empty(), "missing value for --array");
                values.join("\u{1f}")
            } else if (flag == "--any-platform" && submission)
                || matches!(flag.as_str(), "--benchmark" | "--no-benchmark")
            {
                String::new()
            } else {
                args.next()
                    .filter(|arg| !arg.starts_with("--"))
                    .with_context(|| format!("missing value for {flag}"))?
            };
            ensure!(
                !options.flags.contains_key(&flag),
                "duplicate option {flag}"
            );
            options.flags.insert(flag, value);
        }
        Ok(options)
    }

    fn take(&mut self, key: &str) -> Option<String> {
        self.flags.remove(key)
    }

    fn path(&mut self, key: &str) -> Option<PathBuf> {
        self.take(key).map(PathBuf::from)
    }

    fn number<N: std::str::FromStr>(&mut self, key: &str, default: N) -> Result<N> {
        match self.take(key) {
            Some(value) => value
                .parse()
                .map_err(|_| anyhow::anyhow!("invalid number for {key}")),
            None => Ok(default),
        }
    }

    fn bytes(&mut self, key: &str) -> Result<Option<u64>> {
        self.take(key)
            .map(|value| parse_bytes(&value).with_context(|| format!("invalid {key}")))
            .transpose()
    }

    fn list(&mut self, key: &str) -> Result<Vec<String>> {
        let Some(values) = self.take(key) else {
            return Ok(Vec::new());
        };
        parse_list(key, &values)
    }

    fn done(self) -> Result<()> {
        if let Some((option, _)) = self.flags.first_key_value() {
            bail!("unknown option {option}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_memory_requests_and_rejects_overflow() {
        assert_eq!(parse_bytes("8G").unwrap(), 8 * 1024u64.pow(3));
        assert_eq!(parse_bytes("16KiB").unwrap(), 16384);
        assert!(parse_bytes("18446744073709551615G").is_err());
        assert!(parse_bytes("1.5G").is_err());
    }

    #[test]
    fn wildcard_matching_is_deterministic_and_does_not_cross_separators() {
        assert!(wildcard_match(b"*.dat", b"input.dat"));
        assert!(wildcard_match(b"in??t.*", b"input.dat"));
        assert!(!wildcard_match(b"*.dat", b"input.txt"));
    }

    #[test]
    fn array_option_accepts_shell_expanded_inputs() {
        let args = vec![
            "--array".into(),
            "a.dat".into(),
            "b.dat".into(),
            "--attempts".into(),
            "2".into(),
            "--".into(),
            "program".into(),
            "{input}".into(),
        ];
        let mut options = Options::parse(args.into_iter(), true).unwrap();
        assert_eq!(options.take("--array").unwrap(), "a.dat\u{1f}b.dat");
        assert_eq!(options.argv.unwrap(), ["program", "{input}"]);
    }
}
