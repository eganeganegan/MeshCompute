use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use mesh_artifact::{ArtifactKind as StoredKind, Compression as StoredCompression, Digest};
use mesh_protocol::v1::{operator_service_client::OperatorServiceClient, *};
use mesh_scheduler::{
    Algorithm, ArrayItem, EvaluationDataset, LazyTaskArray, SimulationConfig, Workload,
    evaluate_dataset, simulate,
};
use serde_json::{Value, json};
use tonic::Code;

use crate::artifact_transfer;
use crate::{Token, authenticated, channel, controller, random, resources, rpc, worker};

const DEFAULT_CONTROLLER: &str = "http://127.0.0.1:50051";
const HELP: &str = "Usage:
  mesh monitor --help  (runtime monitoring, JSON, administration, optional web/TUI)
  mesh controller start [--listen IP:PORT] [--db PATH] [--artifact-store PATH] [--lease-secs SECONDS]
      [--tls-cert PEM --tls-key PEM] [--scheduling-config PATH]
  mesh worker start [--controller URL] [--ca PEM] [--name NAME] [--identity PATH]
      [--cpu-slots N] [--memory-limit SIZE] [--max-concurrency N]
      [--gpu-devices LIST] [--gpu-memory-limit SIZE]
      [--labels LIST] [--exclusive LIST] [--probe-executables LIST]
      [--benchmark | --no-benchmark] [--cgroup-root PATH]
      [--cache-dir PATH] [--cache-capacity SIZE] [--artifact-compression none|rle]
      [--drain-grace-secs N] [--drain-battery-percent N]
  mesh nodes [--after WORKER_ID] [--limit COUNT]
  mesh worker drain|restore|remove WORKER_ID [--controller URL] [--ca PEM]
  mesh submit [--os OS] [--arch ARCH] [--any-platform] [--attempts COUNT]
      [--cpus N] [--mem SIZE] [--gpu N] [--gpu-mem SIZE] [--backend NAME]
      [--requires LIST] [--labels LIST] [--exclusive LIST] [--request-id HEX]
      [--input DIGEST=PATH,...] [--output PATH,...]
      [--retry-worker-errors] [--retry-exit-codes LIST] [--retry-initial-ms N] [--retry-max-ms N]
      [--checkpoint PATH --checkpoint-format ID --resume-argv JSON]
      [--checkpoint-interval-ms N] [--checkpoint-portable]
      -- COMMAND [ARG ...]
  mesh submit --array INPUT... [--array-concurrency N] [--array-queue N]
      [task options] -- COMMAND ['{input}' ...]
  mesh jobs [--before JOB_ID] [--limit COUNT]
  mesh inspect JOB_ID
  mesh logs JOB_ID
  mesh cancel JOB_ID
  mesh artifact put PATH [--kind KIND] [--compression none|rle]
  mesh artifact get DIGEST --output PATH [--compression none|rle]
  mesh artifact status DIGEST
  mesh artifact inventory
  mesh scheduler simulate [--policy NAME] [--seed N] [--workload-seed N] [--tasks N]
  mesh scheduler compare [--seed N] [--workload-seed N] [--tasks N]
  mesh scheduler energy-evaluate [--dataset synthetic|PATH] [--workload-seed N] [--tasks N]
  mesh scheduler evaluate [--dataset synthetic|PATH] [--workload-seed N] [--tasks N]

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
            let artifact_store = options
                .path("--artifact-store")
                .unwrap_or_else(|| PathBuf::from("mesh-artifacts"));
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
            let scheduling = options
                .path("--scheduling-config")
                .map(|path| -> Result<mesh_scheduler::EnergyConfig> {
                    let config: mesh_scheduler::EnergyConfig = serde_json::from_slice(
                        &fs::read(&path).with_context(|| format!("reading {}", path.display()))?,
                    )?;
                    config.validate().map_err(anyhow::Error::msg)?;
                    Ok(config)
                })
                .transpose()?;
            options.done()?;
            controller::start(controller::Options {
                address,
                database,
                artifact_store,
                tls,
                lease_secs,
                scheduling,
            })
            .await
        }
        Some("worker") => {
            match args.next().as_deref() {
                Some("start") => {}
                Some("drain") => return worker_mode(WorkerMode::Draining, args).await,
                Some("restore") => return worker_mode(WorkerMode::Enabled, args).await,
                Some("remove") => return worker_mode(WorkerMode::Removed, args).await,
                _ => bail!("expected mesh worker start, drain, restore, or remove"),
            }
            let mut options = Options::parse(args, false)?;
            let (address, ca) = connection(&mut options);
            let name = options.take("--name").unwrap_or_default();
            let default_cache =
                PathBuf::from(".mesh-cache").join(crate::worker_id(name.as_bytes()));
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
            let drain_grace = options.number("--drain-grace-secs", 30u64)?;
            ensure!(
                drain_grace <= 86_400,
                "--drain-grace-secs must be at most 86400"
            );
            let drain_battery_percent = options
                .take("--drain-battery-percent")
                .map(|value| {
                    value
                        .parse::<u8>()
                        .context("invalid --drain-battery-percent")
                })
                .transpose()?;
            ensure!(
                drain_battery_percent.is_none_or(|value| (1..=95).contains(&value)),
                "--drain-battery-percent must be between 1 and 95"
            );
            let worker_options = worker::Options {
                address,
                ca,
                name,
                identity,
                benchmark,
                drain_grace: Duration::from_secs(drain_grace),
                drain_battery_percent,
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
                cache_dir: options.path("--cache-dir").unwrap_or(default_cache),
                cache_capacity: options
                    .bytes("--cache-capacity")?
                    .unwrap_or(20 * 1024 * 1024 * 1024),
                artifact_compression: parse_compression(
                    options
                        .take("--artifact-compression")
                        .as_deref()
                        .unwrap_or("none"),
                )?,
            };
            options.done()?;
            worker::start(worker_options).await
        }
        Some("monitor") => crate::monitor::run(args.collect()).await,
        Some("scheduler") => scheduler(args),
        Some("artifact") => artifact_command(args).await,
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

async fn artifact_command(mut args: std::vec::IntoIter<String>) -> Result<()> {
    use mesh_protocol::v1::artifact_service_client::ArtifactServiceClient;

    let command = args
        .next()
        .context("expected artifact put, get, status, or inventory")?;
    ensure!(
        matches!(command.as_str(), "put" | "get" | "status" | "inventory"),
        "unknown artifact command"
    );
    let subject = if command == "inventory" {
        None
    } else {
        Some(
            args.next()
                .context("artifact command requires a path or digest")?,
        )
    };
    let mut options = Options::parse(args, false)?;
    let (address, ca) = connection(&mut options);
    let compression =
        parse_compression(options.take("--compression").as_deref().unwrap_or("none"))?;
    let token = Token::from_env("MESH_OPERATOR_TOKEN")?;
    let mut client = ArtifactServiceClient::new(channel(&address, ca.as_deref())?)
        .max_decoding_message_size(1024 * 1024)
        .max_encoding_message_size(1024 * 1024);
    let value = match command.as_str() {
        "put" => {
            let kind = parse_artifact_kind(options.take("--kind").as_deref().unwrap_or("input"))?;
            options.done()?;
            let path = Path::new(subject.as_deref().expect("put subject"));
            let descriptor = if path.is_dir() {
                ensure!(
                    kind == StoredKind::Input || kind == StoredKind::DirectoryManifest,
                    "directory uploads use directory-manifest kind"
                );
                artifact_transfer::upload_directory(&mut client, &token, path, compression).await?
            } else {
                artifact_transfer::upload_file(&mut client, &token, path, kind, compression).await?
            };
            artifact_json(&descriptor)
        }
        "get" => {
            let destination = options
                .path("--output")
                .context("artifact get requires --output PATH")?;
            options.done()?;
            let digest: Digest = subject
                .as_deref()
                .expect("get subject")
                .parse()
                .map_err(anyhow::Error::msg)?;
            let descriptor = artifact_transfer::download_file(
                &mut client,
                &token,
                digest,
                &destination,
                compression,
            )
            .await?;
            artifact_json(&artifact_transfer::to_wire_descriptor(&descriptor))
        }
        "status" => {
            options.done()?;
            let status = rpc(client.status(authenticated(
                &token,
                ArtifactRequest {
                    digest: subject.expect("status subject"),
                },
            )))
            .await?;
            json!({
                "complete": status.complete,
                "committed_size": status.committed_size,
                "artifact": status.artifact.as_ref().map(artifact_json),
            })
        }
        "inventory" => {
            options.done()?;
            let inventory = rpc(client.inventory(authenticated(&token, Ack {}))).await?;
            json!({
                "capacity_bytes": inventory.capacity_bytes,
                "used_bytes": inventory.used_bytes,
                "pinned_bytes": inventory.pinned_bytes,
                "artifacts": inventory.artifacts.iter().map(artifact_json).collect::<Vec<_>>(),
                "metrics": {
                    "bytes_read": inventory.bytes_read, "bytes_written": inventory.bytes_written,
                    "cache_hits": inventory.cache_hits, "cache_misses": inventory.cache_misses,
                    "evictions": inventory.evictions, "integrity_failures": inventory.integrity_failures,
                    "network_bytes_sent": inventory.network_bytes_sent,
                    "network_bytes_received": inventory.network_bytes_received,
                },
            })
        }
        _ => unreachable!(),
    };
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(&mut stdout, &value)?;
    stdout.write_all(b"\n")?;
    Ok(())
}

fn parse_compression(value: &str) -> Result<StoredCompression> {
    match value {
        "none" => Ok(StoredCompression::None),
        "rle" => Ok(StoredCompression::Rle),
        _ => bail!("compression must be none or rle"),
    }
}

fn parse_artifact_kind(value: &str) -> Result<StoredKind> {
    match value {
        "input" => Ok(StoredKind::Input),
        "output" => Ok(StoredKind::Output),
        "directory-manifest" => Ok(StoredKind::DirectoryManifest),
        "executable" => Ok(StoredKind::Executable),
        "workflow-metadata" => Ok(StoredKind::WorkflowMetadata),
        "checkpoint" => Ok(StoredKind::Checkpoint),
        "task-result-manifest" => Ok(StoredKind::TaskResultManifest),
        _ => bail!("unknown artifact kind {value:?}"),
    }
}

fn artifact_json(descriptor: &ArtifactDescriptor) -> Value {
    let kind = ArtifactKind::try_from(descriptor.kind)
        .unwrap_or_default()
        .as_str_name()
        .trim_start_matches("ARTIFACT_KIND_")
        .to_ascii_lowercase()
        .replace('_', "-");
    json!({ "digest": descriptor.digest, "size": descriptor.size, "kind": kind })
}

fn scheduler(mut args: std::vec::IntoIter<String>) -> Result<()> {
    let command = args
        .next()
        .context("expected scheduler simulate, compare, evaluate, or energy-evaluate")?;
    ensure!(
        matches!(
            command.as_str(),
            "simulate" | "compare" | "evaluate" | "energy-evaluate"
        ),
        "expected scheduler simulate, compare, evaluate, or energy-evaluate"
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
    let dataset_path = options.take("--dataset");
    options.done()?;
    if command == "energy-evaluate" {
        ensure!(
            selected.is_none(),
            "--policy is not used by energy-evaluate"
        );
        let dataset = match dataset_path.as_deref().unwrap_or("synthetic") {
            "synthetic" => mesh_scheduler::EnergyDataset::synthetic(task_count, workload_seed),
            path => serde_json::from_slice(
                &fs::read(path).with_context(|| format!("reading energy dataset {path:?}"))?,
            )?,
        };
        let reports = mesh_scheduler::evaluate_energy(&dataset).map_err(anyhow::Error::msg)?;
        let mut stdout = std::io::stdout().lock();
        serde_json::to_writer_pretty(&mut stdout, &reports)?;
        stdout.write_all(b"\n")?;
        return Ok(());
    }
    if command == "evaluate" {
        ensure!(
            selected.is_none(),
            "--policy is not used by scheduler evaluate"
        );
        let dataset = match dataset_path.as_deref().unwrap_or("synthetic") {
            "synthetic" => EvaluationDataset::synthetic(workload_seed, task_count),
            path => serde_json::from_slice(
                &fs::read(path)
                    .with_context(|| format!("reading performance evaluation dataset {path:?}"))?,
            )
            .with_context(|| format!("decoding performance evaluation dataset {path:?}"))?,
        };
        let reports = evaluate_dataset(&dataset).map_err(anyhow::Error::msg)?;
        let mut stdout = std::io::stdout().lock();
        serde_json::to_writer_pretty(&mut stdout, &reports)?;
        stdout.write_all(b"\n")?;
        return Ok(());
    }
    ensure!(
        dataset_path.is_none(),
        "--dataset is only used by scheduler evaluate"
    );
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

async fn worker_mode(mode: WorkerMode, mut args: std::vec::IntoIter<String>) -> Result<()> {
    let worker_id = args.next().context("missing worker ID")?;
    let mut options = Options::parse(args, false)?;
    let (address, ca) = connection(&mut options);
    options.done()?;
    let token = Token::from_env("MESH_OPERATOR_TOKEN")?;
    let mut client = OperatorServiceClient::new(channel(&address, ca.as_deref())?);
    let request = SetWorkerModeRequest {
        worker_id,
        mode: mode as i32,
    };
    let worker = rpc(client.set_worker_mode(authenticated(&token, request))).await?;
    println!("{}", worker_json(worker));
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
            let input_specs = options.take("--input");
            let output_specs = options.take("--output");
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
            let mut inputs = Vec::new();
            if let Some(specifications) = input_specs {
                use mesh_protocol::v1::artifact_service_client::ArtifactServiceClient;
                let mut artifacts = ArtifactServiceClient::new(channel(&address, ca.as_deref())?)
                    .max_decoding_message_size(1024 * 1024);
                for specification in specifications.split(',') {
                    let (digest, path) = specification
                        .split_once('=')
                        .context("--input entries must use DIGEST=PATH")?;
                    ensure!(!path.is_empty(), "--input target path must not be empty");
                    let status = rpc(artifacts.status(authenticated(
                        &token,
                        ArtifactRequest {
                            digest: digest.to_owned(),
                        },
                    )))
                    .await?;
                    ensure!(
                        status.complete,
                        "input artifact {digest} is incomplete or missing"
                    );
                    let artifact = status
                        .artifact
                        .context("input artifact descriptor is missing")?;
                    let executable = artifact.kind == ArtifactKind::Executable as i32;
                    inputs.push(ArtifactInput {
                        artifact: Some(artifact),
                        path: path.to_owned(),
                        executable,
                    });
                }
            }
            let outputs = output_specs
                .map(|specifications| {
                    specifications
                        .split(',')
                        .map(|path| {
                            ensure!(!path.is_empty(), "--output path must not be empty");
                            Ok(ArtifactOutput {
                                path: path.to_owned(),
                                kind: ArtifactKind::Output as i32,
                            })
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();
            let (retry, checkpoint) = recovery_options(&mut options)?;
            let task = Task {
                argv: options
                    .argv
                    .take()
                    .context("use -- before the command to submit")?,
                platform,
                max_attempts: options.number("--attempts", 1)?,
                resources,
                inputs,
                outputs,
                staging_objects: Vec::new(),
                retry,
                checkpoint,
            };
            options.done()?;
            ensure!(!task.argv.is_empty(), "missing command after --");
            let uses_artifacts =
                !task.inputs.is_empty() || !task.outputs.is_empty() || task.checkpoint.is_some();
            let uses_recovery = task.retry.is_some() || task.checkpoint.is_some();
            if task.resources.is_some() || uses_artifacts || uses_recovery {
                let features = rpc(client.features(authenticated(&token, Ack {})))
                    .await
                    .context("checking controller features")?;
                ensure!(
                    task.resources.is_none() || features.resource_protocol >= 1,
                    "controller does not support resource reservations"
                );
                ensure!(
                    !uses_artifacts || features.artifact_protocol >= 1,
                    "controller does not support artifact staging"
                );
                ensure!(
                    !uses_recovery || features.recovery_protocol >= 1,
                    "controller does not support retry policies or checkpointing"
                );
            }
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
    let attempts = template.max_attempts;
    ensure!(
        (1..=5).contains(&attempts),
        "--attempts must be between 1 and 5"
    );
    let controller_retries = template.checkpoint.is_some() || template.retry.is_some();
    let attempts = if controller_retries {
        1
    } else {
        template.max_attempts = 1;
        attempts
    };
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
            if let Some(checkpoint) = &mut task.checkpoint {
                for argument in &mut checkpoint.resume_argv {
                    *argument = argument.replace("{input}", &item.input);
                }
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
            let execution_attempt = if controller_retries {
                job.attempt
            } else {
                item.attempt
            };
            histories.entry(index).or_default().push(json!({
                "attempt": execution_attempt,
                "job_id": job.id,
                "state": state.as_str_name().trim_start_matches("JOB_STATE_").to_ascii_lowercase(),
                "result": job.result.map(|result| json!({ "exit_code": result.exit_code, "signal": result.signal, "duration_ms": result.duration_ms, "error": result.error })),
            }));
            let retrying = array.complete(index, success);
            if !retrying {
                results.push(json!({
                    "index": index, "input": item.input, "attempts": execution_attempt,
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
        "execution_id": (!job.execution_id.is_empty()).then(|| hex::encode(&job.execution_id)),
        "retry_at_ms": (job.retry_at_ms != 0).then_some(job.retry_at_ms),
        "last_failure": failure_json(job.last_failure),
        "latest_checkpoint": job.latest_checkpoint.map(|checkpoint| json!({
            "attempt": checkpoint.attempt, "sequence": checkpoint.sequence,
            "published_at_ms": checkpoint.published_at_ms, "artifact": checkpoint.artifact.as_ref().map(artifact_json),
        })),
        "reservation": job.reservation.map(|r| json!({
            "cpus": r.cpus, "memory_bytes": r.memory_bytes, "host_memory_bytes": r.host_memory_bytes,
            "gpu_memory_bytes": r.gpu_memory_bytes, "gpu_devices": r.gpus.iter().map(gpu_json).collect::<Vec<_>>(),
            "exclusive": r.exclusive,
        })),
        "task": job.task.map(|task| json!({
            "argv": task.argv, "max_attempts": task.max_attempts,
            "retry": task.retry.map(|r| json!({
                "initial_backoff_ms": r.initial_backoff_ms, "max_backoff_ms": r.max_backoff_ms,
                "retry_worker_errors": r.retry_worker_errors, "retry_exit_codes": r.retry_exit_codes,
            })),
            "checkpoint": task.checkpoint.map(|p| json!({
                "path": p.path, "interval_ms": p.interval_ms, "resume_argv": p.resume_argv,
                "format": p.format, "portable": p.portable,
            })),
            "platform": task.platform.map(|platform| json!({
                "os": (!platform.os.is_empty()).then_some(platform.os),
                "arch": (!platform.arch.is_empty()).then_some(platform.arch),
            })),
            "resources": task.resources.map(|r| json!({
                "cpus": r.cpus.max(1), "memory_bytes": r.memory_bytes, "gpu_count": r.gpu_count,
                "gpu_memory_bytes": r.gpu_memory_bytes, "backend": r.backend,
                "requires": r.requires, "labels": r.labels, "exclusive": r.exclusive,
            })),
            "inputs": task.inputs.iter().map(|input| json!({
                "path": input.path, "executable": input.executable,
                "artifact": input.artifact.as_ref().map(artifact_json),
            })).collect::<Vec<_>>(),
            "outputs": task.outputs.iter().map(|output| json!({
                "path": output.path,
                "kind": ArtifactKind::try_from(output.kind).unwrap_or_default().as_str_name()
                    .trim_start_matches("ARTIFACT_KIND_").to_ascii_lowercase().replace('_', "-"),
            })).collect::<Vec<_>>(),
        })),
        "result": job.result.map(|result| json!({
            "exit_code": result.exit_code, "signal": result.signal,
            "duration_ms": result.duration_ms, "error": result.error,
        })),
        "outputs": job.outputs.iter().map(|output| json!({
            "path": output.path,
            "artifact": output.artifact.as_ref().map(artifact_json),
        })).collect::<Vec<_>>(),
        "execution_metadata": job.execution_metadata.as_ref().map(artifact_json),
        "result_manifest": job.result_manifest.as_ref().map(artifact_json),
    })
}

fn failure_json(value: i32) -> Option<String> {
    let failure = FailureClass::try_from(value).unwrap_or_default();
    (failure != FailureClass::Unspecified).then(|| {
        failure
            .as_str_name()
            .trim_start_matches("FAILURE_CLASS_")
            .to_ascii_lowercase()
    })
}

fn worker_json(worker: Worker) -> Value {
    json!({
        "id": worker.id, "name": worker.name, "online": worker.online,
        "last_seen_at_ms": worker.last_seen_at_ms, "active_attempts": worker.active_attempts,
        "health": WorkerHealth::try_from(worker.health).unwrap_or_default().as_str_name()
            .trim_start_matches("WORKER_HEALTH_").to_ascii_lowercase(),
        "mode": WorkerMode::try_from(worker.mode).unwrap_or_default().as_str_name()
            .trim_start_matches("WORKER_MODE_").to_ascii_lowercase(),
        "capabilities": worker.capabilities.map(|caps| json!({
            "os": caps.os, "arch": caps.arch, "cpu_parallelism": caps.cpu_parallelism,
            "system_memory_bytes": caps.system_memory_bytes,
            "hardware": serde_json::from_slice::<Value>(&caps.inventory_json).ok(),
            "calibration": serde_json::from_slice::<Value>(&caps.calibration_json).ok(),
            "telemetry": serde_json::from_slice::<Value>(&caps.telemetry_json).ok(),
            "cache": caps.cache.map(|cache| json!({
                "capacity_bytes": cache.capacity_bytes, "used_bytes": cache.used_bytes,
                "pinned_bytes": cache.pinned_bytes,
                "artifacts": cache.artifacts.iter().map(artifact_json).collect::<Vec<_>>(),
                "bytes_read": cache.bytes_read, "bytes_written": cache.bytes_written,
                "cache_hits": cache.cache_hits, "cache_misses": cache.cache_misses,
                "evictions": cache.evictions, "integrity_failures": cache.integrity_failures,
                "active_transfers": cache.active_transfers,
                "active_transfer_bytes": cache.active_transfer_bytes,
                "bandwidth_bytes_per_second": cache.bandwidth_bytes_per_second,
                "latency_ms": cache.latency_ms,
                "network_bytes_sent": cache.network_bytes_sent,
                "network_bytes_received": cache.network_bytes_received,
            })),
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

fn recovery_options(
    options: &mut Options,
) -> Result<(Option<RetryPolicy>, Option<CheckpointPolicy>)> {
    let retry = [
        "--retry-worker-errors",
        "--retry-exit-codes",
        "--retry-initial-ms",
        "--retry-max-ms",
    ]
    .iter()
    .any(|flag| options.flags.contains_key(*flag))
    .then(|| -> Result<_> {
        let retry_exit_codes = options
            .list("--retry-exit-codes")?
            .iter()
            .map(|code| {
                code.parse::<i32>()
                    .context("invalid --retry-exit-codes value")
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RetryPolicy {
            initial_backoff_ms: options.number("--retry-initial-ms", 1000)?,
            max_backoff_ms: options.number("--retry-max-ms", 30_000)?,
            retry_worker_errors: options.take("--retry-worker-errors").is_some(),
            retry_exit_codes,
        })
    })
    .transpose()?;
    let checkpoint = options
        .take("--checkpoint")
        .map(|path| -> Result<_> {
            let format = options
                .take("--checkpoint-format")
                .context("--checkpoint requires --checkpoint-format")?;
            let argv = options
                .take("--resume-argv")
                .context("--checkpoint requires --resume-argv")?;
            let resume_argv = serde_json::from_str(&argv)
                .context("--resume-argv must be a JSON array of strings")?;
            Ok(CheckpointPolicy {
                path,
                interval_ms: options.number("--checkpoint-interval-ms", 30_000)?,
                resume_argv,
                format,
                portable: options.take("--checkpoint-portable").is_some(),
            })
        })
        .transpose()?;
    Ok((retry, checkpoint))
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
            } else if (submission
                && matches!(
                    flag.as_str(),
                    "--any-platform" | "--retry-worker-errors" | "--checkpoint-portable"
                ))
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
