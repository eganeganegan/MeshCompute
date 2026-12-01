//! Monitoring v1: real runtime records with bounded pagination and explicit gaps.
use crate::{Token, authenticated, channel, rpc};
use anyhow::{Context, Result, bail, ensure};
use mesh_protocol::v1::{
    artifact_service_client::ArtifactServiceClient, operator_service_client::OperatorServiceClient,
    *,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};
use tonic::transport::Channel;
#[cfg(feature = "tui")]
mod tui;
#[cfg(feature = "web")]
mod web;

pub const TOPICS: &[&str] = &[
    "status",
    "workers",
    "worker",
    "queue",
    "history",
    "trace",
    "resources",
    "performance",
    "explain",
    "config",
];
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub max_events: u32,
    pub log_jobs: u32,
    pub retention_ms: u64,
}
impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (64..=65536).contains(&self.max_events),
            "max_events must be 64..65536"
        );
        ensure!(
            (1..=4096).contains(&self.log_jobs),
            "log_jobs must be 1..4096"
        );
        ensure!(
            (60_000..=604_800_000).contains(&self.retention_ms),
            "retention_ms must be 60000..604800000"
        );
        Ok(())
    }
}
pub fn state_name(state: i32) -> String {
    JobState::try_from(state)
        .unwrap_or_default()
        .as_str_name()
        .trim_start_matches("JOB_STATE_")
        .to_ascii_lowercase()
}
fn json_bytes(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}
pub fn worker_view(w: Worker, now: i64) -> Value {
    let caps = w.capabilities.unwrap_or_default();
    let telemetry = json_bytes(&caps.telemetry_json);
    let sampled = telemetry["sampled_at_unix_ms"].as_u64();
    let stale = sampled
        .is_none_or(|t| t > now.max(0) as u64 || (now.max(0) as u64).saturating_sub(t) > 10_000);
    json!({"id":w.id,"name":w.name,"online":w.online,"last_seen_at_ms":w.last_seen_at_ms,"active_attempts":w.active_attempts,"mode":WorkerMode::try_from(w.mode).unwrap_or_default().as_str_name().trim_start_matches("WORKER_MODE_").to_ascii_lowercase(),"health":WorkerHealth::try_from(w.health).unwrap_or_default().as_str_name().trim_start_matches("WORKER_HEALTH_").to_ascii_lowercase(),"os":caps.os,"arch":caps.arch,"cpu_parallelism":caps.cpu_parallelism,"system_memory_bytes":caps.system_memory_bytes,"capacity":caps.capacity.map(|c|json!({"cpu_slots":c.cpu_slots,"memory_bytes":c.memory_bytes,"max_concurrency":c.max_concurrency,"gpus":c.gpus.iter().map(|g|json!({"id":g.id,"backend":g.backend,"memory_bytes":g.memory_bytes})).collect::<Vec<_>>(),"labels":c.labels})),"telemetry":telemetry,"telemetry_stale":stale,"calibration":json_bytes(&caps.calibration_json),"cache":caps.cache.map(|c|json!({"capacity_bytes":c.capacity_bytes,"used_bytes":c.used_bytes,"pinned_bytes":c.pinned_bytes,"cache_hits":c.cache_hits,"cache_misses":c.cache_misses,"evictions":c.evictions,"active_transfers":c.active_transfers,"network_bytes_sent":c.network_bytes_sent,"network_bytes_received":c.network_bytes_received,"bandwidth_bytes_per_second":c.bandwidth_bytes_per_second,"latency_ms":c.latency_ms})),"network_topology":{"available":false,"reason":"worker peer links are not reported by the controller"}})
}
pub fn job_view(j: Job) -> Value {
    json!({"id":j.id,"state":state_name(j.state),"attempt":j.attempt,"worker_id":j.worker_id,"submitted_at_ms":j.submitted_at_ms,"execution_id":hex::encode(j.execution_id),"reason":j.reason,"retry_at_ms":j.retry_at_ms,"argv":j.task.as_ref().map(|t|&t.argv),"reservation":j.reservation.map(|r|json!({"cpus":r.cpus,"memory_bytes":r.memory_bytes,"host_memory_bytes":r.host_memory_bytes,"gpu_memory_bytes":r.gpu_memory_bytes})),"result":j.result.map(|r|json!({"exit_code":r.exit_code,"signal":r.signal,"duration_ms":r.duration_ms,"error":r.error})),"outputs":j.outputs.iter().map(|o|json!({"path":o.path,"artifact":o.artifact.as_ref().map(|a|json!({"digest":a.digest,"size":a.size,"kind":a.kind}))})).collect::<Vec<_>>()})
}
#[derive(Clone)]
struct Client {
    channel: Channel,
    token: Token,
}
impl Client {
    async fn fetch(&self, request: MonitorRequest) -> Result<Value> {
        let response = rpc(OperatorServiceClient::new(self.channel.clone())
            .max_decoding_message_size(5 * 1024 * 1024)
            .monitor(authenticated(&self.token, request)))
        .await?;
        Ok(serde_json::from_slice(&response.json)?)
    }
    async fn logs(&self, id: u64) -> Result<Value> {
        let result = rpc(OperatorServiceClient::new(self.channel.clone())
            .logs(authenticated(&self.token, JobRequest { job_id: id })))
        .await;
        match result {
            Ok(l) => Ok(
                json!({"job_id":id,"available":true,"stdout":String::from_utf8_lossy(&l.stdout),"stderr":String::from_utf8_lossy(&l.stderr),"stdout_truncated":l.stdout_truncated,"stderr_truncated":l.stderr_truncated,"encoding":"UTF-8 with replacement; use mesh logs for original bytes"}),
            ),
            Err(e) if e.code() == tonic::Code::FailedPrecondition => Ok(
                json!({"job_id":id,"available":false,"reason":"no live or retained logs; worker may be legacy, silent, or logs expired"}),
            ),
            Err(e) => Err(e.into()),
        }
    }
    async fn mode(&self, id: String, mode: WorkerMode) -> Result<Value> {
        let w = rpc(
            OperatorServiceClient::new(self.channel.clone()).set_worker_mode(authenticated(
                &self.token,
                SetWorkerModeRequest {
                    worker_id: id,
                    mode: mode as i32,
                },
            )),
        )
        .await?;
        Ok(worker_view(w, now_ms() as i64))
    }
    async fn configure(&self, config: Config) -> Result<Value> {
        config.validate()?;
        let r = rpc(
            OperatorServiceClient::new(self.channel.clone()).configure_monitoring(authenticated(
                &self.token,
                MonitorConfiguration {
                    json: serde_json::to_vec(&config)?,
                },
            )),
        )
        .await?;
        Ok(serde_json::from_slice(&r.json)?)
    }
}
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
fn print_json(v: &Value) -> Result<()> {
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    serde_json::to_writer(&mut out, v)?;
    out.write_all(b"\n")?;
    Ok(())
}

pub async fn run(mut args: Vec<String>) -> Result<()> {
    if args.is_empty() || matches!(args[0].as_str(), "--help" | "-h") {
        println!(
            "Usage: mesh monitor COMMAND [SUBJECT] [OPTIONS]\nCommands: status, workers, worker ID, queue, history, trace JOB_ID, logs JOB_ID,\n  resources, artifacts, artifact DIGEST, workflow, performance, explain JOB_ID,\n  drain ID, restore ID, config, metrics, web, tui\nOptions: --json (default), --controller URL, --ca PEM, --limit 1..200,\n  --after-event ID, --before-job ID, --after-worker ID, --follow, --interval-ms 1000..60000\nconfig: --set PATH (JSON: max_events, log_jobs, retention_ms)\nworkflow: --run-dir PATH --definition WORKFLOW.yaml\nweb: --listen 127.0.0.1:8080 [--workflow-run PATH --workflow-definition PATH]\n  [--benchmark-results PATH]; APIs require the operator bearer token.\nBuild optional interfaces with --features web,tui; OTLP traces with --features otel."
        );
        return Ok(());
    }
    let command = args.remove(0);
    let subject = if args.first().is_some_and(|a| !a.starts_with("--")) {
        Some(args.remove(0))
    } else {
        None
    };
    let mut options = BTreeMap::new();
    let mut it = args.into_iter();
    while let Some(flag) = it.next() {
        ensure!(flag.starts_with("--"), "unexpected argument {flag}");
        let value = if matches!(flag.as_str(), "--json" | "--follow") {
            String::new()
        } else {
            it.next()
                .filter(|v| !v.starts_with("--"))
                .context("option requires a value")?
        };
        ensure!(
            options.insert(flag.clone(), value).is_none(),
            "duplicate option {flag}"
        );
    }
    options.remove("--json");
    let address = options
        .remove("--controller")
        .or_else(|| std::env::var("MESH_CONTROLLER").ok())
        .unwrap_or_else(|| "http://127.0.0.1:50051".into());
    let ca = options
        .remove("--ca")
        .or_else(|| std::env::var("MESH_CA").ok())
        .map(PathBuf::from);
    let limit = options
        .remove("--limit")
        .map(|v| v.parse::<u32>())
        .transpose()?
        .unwrap_or(100);
    ensure!((1..=200).contains(&limit), "limit must be 1..200");
    let interval = options
        .remove("--interval-ms")
        .map(|v| v.parse::<u64>())
        .transpose()?
        .unwrap_or(2000);
    ensure!(
        (1000..=60000).contains(&interval),
        "interval must be 1000..60000 ms"
    );
    let after_event_id = options
        .remove("--after-event")
        .map(|v| v.parse())
        .transpose()?
        .unwrap_or(0);
    let before_job_id = options
        .remove("--before-job")
        .map(|v| v.parse())
        .transpose()?
        .unwrap_or(0);
    let after_worker = options.remove("--after-worker").unwrap_or_default();
    let follow = options.remove("--follow").is_some();
    ensure!(
        !follow || matches!(command.as_str(), "logs" | "history"),
        "--follow is supported for logs and history"
    );
    if command == "workflow" {
        ensure!(
            subject.is_none(),
            "workflow takes --run-dir and --definition"
        );
        let run = options
            .remove("--run-dir")
            .context("workflow needs --run-dir")?;
        let def = options
            .remove("--definition")
            .context("workflow needs --definition")?;
        ensure!(options.is_empty(), "unknown options: {options:?}");
        return print_json(&tokio::task::spawn_blocking(move || workflow(&run, &def)).await??);
    }
    let client = Client {
        channel: channel(&address, ca.as_deref())?,
        token: Token::from_env("MESH_OPERATOR_TOKEN")?,
    };
    if matches!(command.as_str(), "web" | "tui") {
        ensure!(subject.is_none(), "unexpected subject");
        #[cfg(feature = "web")]
        if command == "web" {
            return web::serve(client, options, limit, interval).await;
        }
        #[cfg(feature = "tui")]
        if command == "tui" {
            ensure!(options.is_empty(), "unknown options: {options:?}");
            return tui::run(client, limit, interval).await;
        }
        bail!("{command} requires a build with --features {command}");
    }
    let set = options.remove("--set");
    ensure!(
        set.is_none() || command == "config",
        "--set requires config"
    );
    ensure!(options.is_empty(), "unknown options: {options:?}");
    if let Some(path) = set {
        ensure!(subject.is_none(), "config --set takes no subject");
        let config = tokio::task::spawn_blocking(move || -> Result<Config> {
            Ok(serde_json::from_slice(&std::fs::read(path)?)?)
        })
        .await??;
        return print_json(&client.configure(config).await?);
    }
    if matches!(command.as_str(), "drain" | "restore") {
        return print_json(
            &client
                .mode(
                    subject.context("worker ID required")?,
                    if command == "drain" {
                        WorkerMode::Draining
                    } else {
                        WorkerMode::Enabled
                    },
                )
                .await?,
        );
    }
    if command == "artifacts" {
        ensure!(subject.is_none(), "artifacts takes no subject");
        let c = rpc(ArtifactServiceClient::new(client.channel)
            .inventory(authenticated(&client.token, Ack {})))
        .await?;
        return print_json(
            &json!({"used_bytes":c.used_bytes,"capacity_bytes":c.capacity_bytes,"pinned_bytes":c.pinned_bytes,"cache_hits":c.cache_hits,"cache_misses":c.cache_misses,"network_bytes_sent":c.network_bytes_sent,"network_bytes_received":c.network_bytes_received,"artifacts":c.artifacts.iter().map(|a|json!({"digest":a.digest,"size":a.size,"kind":a.kind})).collect::<Vec<_>>() }),
        );
    }
    if command == "artifact" {
        let c = rpc(
            ArtifactServiceClient::new(client.channel).status(authenticated(
                &client.token,
                ArtifactRequest {
                    digest: subject.context("digest required")?,
                },
            )),
        )
        .await?;
        return print_json(
            &json!({"complete":c.complete,"committed_size":c.committed_size,"artifact":c.artifact.map(|a|json!({"digest":a.digest,"size":a.size,"kind":a.kind}))}),
        );
    }
    let job_id = if matches!(command.as_str(), "trace" | "explain" | "logs") {
        subject
            .as_ref()
            .context("job ID required")?
            .parse::<u64>()?
    } else {
        0
    };
    ensure!(
        job_id > 0 || !matches!(command.as_str(), "trace" | "explain" | "logs"),
        "job ID must be positive"
    );
    ensure!(
        subject.is_none() || job_id > 0 || command == "worker",
        "unexpected subject"
    );
    ensure!(
        TOPICS.contains(&command.as_str()) || matches!(command.as_str(), "logs" | "metrics"),
        "unknown monitor command {command}"
    );
    let mut request = MonitorRequest {
        topic: if matches!(command.as_str(), "logs" | "metrics") {
            "status".into()
        } else {
            command.clone()
        },
        job_id,
        worker_id: if command == "worker" {
            subject.context("worker ID required")?
        } else {
            after_worker
        },
        limit,
        after_event_id,
        before_job_id,
    };
    let mut previous = Value::Null;
    loop {
        let value = if command == "logs" {
            client.logs(job_id).await?
        } else {
            client.fetch(request.clone()).await?
        };
        if (!follow || value != previous)
            && (command != "history"
                || !follow
                || previous.is_null()
                || value["events"].as_array().is_some_and(|e| !e.is_empty())
                || value["paging"]["event_gap"] == true)
        {
            if command == "metrics" {
                print!("{}", metrics(&value));
            } else {
                print_json(&value)?;
            }
            previous = value.clone();
        }
        if !follow {
            break;
        }
        if command == "history" {
            if let Some(id) = value["events"]
                .as_array()
                .and_then(|e| e.last())
                .and_then(|e| e["id"].as_u64())
            {
                request.after_event_id = id;
            } else if value["paging"]["event_gap"] == true {
                request.after_event_id = value["paging"]["event_cursor"]
                    .as_u64()
                    .unwrap_or(request.after_event_id);
            }
        }
        if command == "logs" {
            let status = client
                .fetch(MonitorRequest {
                    topic: "trace".into(),
                    job_id,
                    limit: 1,
                    ..Default::default()
                })
                .await?;
            if status["jobs"][0]["state"]
                .as_str()
                .is_some_and(|s| matches!(s, "succeeded" | "failed" | "cancelled" | "lost"))
            {
                let final_logs = client.logs(job_id).await?;
                if final_logs != previous {
                    print_json(&final_logs)?;
                }
                break;
            }
        }
        tokio::select! {()=crate::shutdown()=>break,()=tokio::time::sleep(Duration::from_millis(interval))=>{}}
    }
    Ok(())
}

fn workflow(run: &str, definition: &str) -> Result<Value> {
    let plan = mesh_workflow::validate_workflow(std::path::Path::new(definition))?;
    let state = mesh_workflow::WorkflowRunState::load(std::path::Path::new(run))?;
    ensure!(
        state.workflow_hash == plan.workflow_hash,
        "workflow definition does not match run"
    );
    ensure!(
        plan.tasks.len() <= 4096,
        "dashboard workflow exceeds 4096 nodes"
    );
    Ok(
        json!({"available":true,"scope":"local workflow engine","state":state,"nodes":plan.tasks.iter().map(|(id,t)|json!({"id":id,"dependencies":t.dependencies})).collect::<Vec<_>>(),"topological_order":plan.topological_order}),
    )
}

pub fn metrics(v: &Value) -> String {
    use std::fmt::Write;
    let mut out = String::from(
        "# HELP mesh_monitor_sample_timestamp_seconds Controller sample time.\n# TYPE mesh_monitor_sample_timestamp_seconds gauge\n",
    );
    let _ = writeln!(
        out,
        "mesh_monitor_sample_timestamp_seconds {}",
        v["sampled_at_ms"].as_f64().unwrap_or(0.0) / 1000.0
    );
    let _ = writeln!(
        out,
        "# TYPE mesh_workers gauge\nmesh_workers {}\n# TYPE mesh_workers_online gauge\nmesh_workers_online {}",
        v["total_workers"], v["online_workers"]
    );
    out.push_str("# TYPE mesh_jobs gauge\n");
    for state in [
        "queued",
        "running",
        "cancelling",
        "succeeded",
        "failed",
        "cancelled",
        "lost",
    ] {
        let _ = writeln!(
            out,
            "mesh_jobs{{state=\"{state}\"}} {}",
            v["jobs_by_state"][state].as_u64().unwrap_or(0)
        );
    }
    for (key, name) in [
        (
            "cpu_utilization_percent",
            "mesh_worker_cpu_utilization_percent",
        ),
        (
            "memory_pressure_percent",
            "mesh_worker_memory_pressure_percent",
        ),
    ] {
        let _ = writeln!(out, "# TYPE {name} gauge");
        if let Some(workers) = v["workers"].as_array() {
            for w in workers {
                if w["telemetry_stale"] == false && w["online"] == true {
                    if let (Some(id), Some(value)) =
                        (w["id"].as_str(), w["telemetry"][key]["value"].as_f64())
                    {
                        let _ =
                            writeln!(out, "{name}{{worker_id=\"{}\"}} {value}", escape_label(id));
                    }
                }
            }
        }
    }
    let _ = writeln!(
        out,
        "# TYPE mesh_monitor_workers_truncated gauge\nmesh_monitor_workers_truncated {}",
        u8::from(v["paging"]["workers_truncated"] == true)
    );
    for (key, name, kind) in [
        ("reserved_cpus", "mesh_worker_reserved_cpus", "gauge"),
        (
            "reserved_host_memory_bytes",
            "mesh_worker_reserved_host_memory_bytes",
            "gauge",
        ),
        ("cache.used_bytes", "mesh_worker_cache_used_bytes", "gauge"),
        (
            "cache.capacity_bytes",
            "mesh_worker_cache_capacity_bytes",
            "gauge",
        ),
        (
            "cache.cache_hits",
            "mesh_worker_cache_hits_total",
            "counter",
        ),
        (
            "cache.cache_misses",
            "mesh_worker_cache_misses_total",
            "counter",
        ),
        (
            "cache.evictions",
            "mesh_worker_cache_evictions_total",
            "counter",
        ),
        (
            "cache.network_bytes_sent",
            "mesh_worker_network_sent_bytes_total",
            "counter",
        ),
        (
            "cache.network_bytes_received",
            "mesh_worker_network_received_bytes_total",
            "counter",
        ),
        (
            "cache.active_transfers",
            "mesh_worker_active_transfers",
            "gauge",
        ),
    ] {
        let _ = writeln!(out, "# TYPE {name} {kind}");
        if let Some(workers) = v["workers"].as_array() {
            for w in workers {
                let mut reading = w;
                for part in key.split('.') {
                    reading = &reading[part];
                }
                if let (Some(id), Some(number)) = (w["id"].as_str(), reading.as_u64()) {
                    let _ = writeln!(out, "{name}{{worker_id=\"{}\"}} {number}", escape_label(id));
                }
            }
        }
    }
    for (key, name) in [
        ("temperature_celsius", "mesh_worker_temperature_celsius"),
        (
            "gpu_utilization_percent",
            "mesh_worker_gpu_utilization_percent",
        ),
        ("power_watts", "mesh_worker_power_watts"),
    ] {
        let _ = writeln!(out, "# TYPE {name} gauge");
        if let Some(workers) = v["workers"].as_array() {
            for w in workers {
                if w["online"] != true || w["telemetry_stale"] != false {
                    continue;
                }
                if let (Some(id), Some(sensors)) =
                    (w["id"].as_str(), w["telemetry"][key]["value"].as_array())
                {
                    for sensor in sensors {
                        if let (Some(domain), Some(number)) =
                            (sensor["id"].as_str(), sensor["value"].as_f64())
                        {
                            let _ = writeln!(
                                out,
                                "{name}{{worker_id=\"{}\",sensor_id=\"{}\"}} {number}",
                                escape_label(id),
                                escape_label(domain)
                            );
                        }
                    }
                }
            }
        }
    }
    out
}
fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_stale_and_offline_telemetry_are_not_exported_as_zero() {
        let mut v = json!({"sampled_at_ms":1000,"total_workers":3,"online_workers":2,"jobs_by_state":{},"workers":[{"id":"unknown","online":true,"telemetry_stale":false,"telemetry":null},{"id":"stale","online":true,"telemetry_stale":true,"telemetry":{"cpu_utilization_percent":{"value":80}}},{"id":"offline","online":false,"telemetry_stale":false,"telemetry":{"cpu_utilization_percent":{"value":20}}}]});
        assert!(!metrics(&v).contains("worker_id="));
        v["workers"].as_array_mut().unwrap().push(json!({"id":"actual","online":true,"telemetry_stale":false,"telemetry":{"cpu_utilization_percent":{"value":0}}}));
        assert!(
            metrics(&v).contains("mesh_worker_cpu_utilization_percent{worker_id=\"actual\"} 0")
        );
    }
    #[test]
    fn config_and_telemetry_clock_boundaries() {
        assert!(
            Config {
                max_events: 63,
                log_jobs: 1,
                retention_ms: 60000
            }
            .validate()
            .is_err()
        );
        assert!(
            Config {
                max_events: 64,
                log_jobs: 0,
                retention_ms: 60000
            }
            .validate()
            .is_err()
        );
        assert!(
            Config {
                max_events: 64,
                log_jobs: 1,
                retention_ms: 0
            }
            .validate()
            .is_err()
        );
        assert!(
            serde_json::from_str::<Config>(
                r#"{"max_events":64,"log_jobs":1,"retention_ms":60000,"unknown":true}"#
            )
            .is_err()
        );
        let legacy = worker_view(Worker::default(), 1000);
        assert!(legacy["telemetry"].is_null());
        assert_eq!(legacy["telemetry_stale"], true);
    }
}

#[cfg(test)]
mod workflow_tests {
    use super::*;
    #[test]
    fn inspection_matches_executed_workflow_and_rejects_a_different_definition() {
        let dir = tempfile::tempdir().unwrap();
        let definition = dir.path().join("workflow.yaml");
        let run = dir.path().join("run");
        std::fs::write(&definition,"version: '1'\nname: monitoring-test\ntasks:\n  first:\n    command: [/bin/sh, -c, 'exit 0']\n  second:\n    dependencies: [first]\n    command: [/bin/sh, -c, 'exit 0']\n").unwrap();
        let plan = mesh_workflow::validate_workflow(&definition).unwrap();
        let result = mesh_workflow::execute(
            plan,
            mesh_workflow::RunOptions {
                run_directory: run.clone(),
                cache_directory: None,
                max_parallel: 1,
            },
        )
        .unwrap();
        assert_eq!(
            result.status,
            mesh_workflow::WorkflowStatus::Succeeded,
            "{result:?}"
        );
        let view = workflow(run.to_str().unwrap(), definition.to_str().unwrap()).unwrap();
        assert_eq!(view["available"], true);
        assert_eq!(view["state"]["tasks"]["second"]["status"], "succeeded");
        assert_eq!(view["nodes"][1]["dependencies"], json!(["first"]));
        std::fs::write(
            &definition,
            "version: '1'\nname: other\ntasks:\n  first:\n    command: [/bin/sh, -c, 'exit 0']\n",
        )
        .unwrap();
        assert!(workflow(run.to_str().unwrap(), definition.to_str().unwrap()).is_err());
    }
}
