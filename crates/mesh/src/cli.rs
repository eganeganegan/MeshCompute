use std::{collections::BTreeMap, env, io::Write, path::PathBuf};

use anyhow::{Context, Result, bail, ensure};
use mesh_protocol::v1::{operator_service_client::OperatorServiceClient, *};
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
  mesh jobs [--before JOB_ID] [--limit COUNT]
  mesh inspect JOB_ID
  mesh logs JOB_ID
  mesh cancel JOB_ID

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
            let request_id = match options.take("--request-id") {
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
    fn parse(mut args: std::vec::IntoIter<String>, submission: bool) -> Result<Self> {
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
            let value = if (flag == "--any-platform" && submission)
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
}
