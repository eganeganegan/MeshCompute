//! Client-side DAG driving; worker placement remains exclusively controller-owned.
use crate::{Client, Input, Output, Platform, Resources, Task, client::terminal, random};
use anyhow::{Context, Result, ensure};
use mesh_workflow::{InputBinding, Workflow, WorkflowPlan};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowRequest {
    pub workflow: Workflow,
    pub source_path: PathBuf,
    pub checkpoint: PathBuf,
    #[serde(default = "concurrency")]
    pub concurrency: usize,
    #[serde(default = "deadline")]
    pub timeout_ms: u64,
}
fn concurrency() -> usize {
    16
}
fn deadline() -> u64 {
    3600000
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    version: u32,
    endpoint: String,
    hash: String,
    run_id: String,
    cancel_requested: bool,
    inputs: BTreeMap<String, String>,
    jobs: BTreeMap<String, Value>,
    results: BTreeMap<String, Value>,
}
struct FileLock(std::fs::File);
impl FileLock {
    fn acquire(path: &std::path::Path) -> Result<Self> {
        use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path.with_extension("lock"))?;
        // SAFETY: the File keeps this descriptor live until the driver drops it.
        ensure!(
            unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
            "workflow checkpoint already has an active driver"
        );
        Ok(Self(lock))
    }
}
impl Drop for FileLock {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd; // SAFETY: this owned descriptor is live.
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}
async fn save(path: PathBuf, state: State) -> Result<()> {
    tokio::task::spawn_blocking(move || -> Result<()> {
        use std::io::Write;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        let mut f = tempfile::NamedTempFile::new_in(parent)?;
        f.write_all(&serde_json::to_vec_pretty(&state)?)?;
        f.as_file().sync_all()?;
        f.persist(&path)?;
        std::fs::File::open(parent)?.sync_all()?;
        Ok(())
    })
    .await?
}
fn prepare(
    workflow: Workflow,
    source: PathBuf,
    checkpoint: PathBuf,
    endpoint: String,
) -> Result<(WorkflowPlan, State, FileLock)> {
    let plan = WorkflowPlan::build(workflow, &source)?;
    for task in plan.tasks.values() {
        let d = &task.definition;
        ensure!(
            d.environment.is_empty()
                && d.seed.is_none()
                && !d.cache.enabled
                && d.checkpoint.is_none(),
            "distributed workflow supports explicit argv/artifacts; environment, implicit seed, local cache and checkpoint policies require an explicit deployed runner"
        );
        ensure!(
            d.backend.allowed.is_empty() || d.backend.allowed.iter().all(|s| s == "native"),
            "workflow backend bundles are not part of mesh.v1; use native deployed commands and typed GPU resource requests"
        );
        ensure!(
            d.backend.os.len() <= 1 && d.backend.architecture.len() <= 1,
            "mesh.v1 requires one explicit platform per task"
        );
        ensure!(
            d.retry.initial_backoff_ms == 1000 && d.retry.max_backoff_ms == 30000,
            "custom workflow backoffs cannot be represented by this driver"
        );
    }
    let parent = checkpoint
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    std::fs::create_dir_all(parent)?;
    let lock = FileLock::acquire(&checkpoint)?;
    let state = if checkpoint.exists() {
        let state: State = serde_json::from_slice(&std::fs::read(&checkpoint)?)?;
        ensure!(
            state.version == 1 && state.hash == plan.workflow_hash && state.endpoint == endpoint,
            "workflow checkpoint belongs to another definition"
        );
        state
    } else {
        State {
            version: 1,
            endpoint,
            hash: plan.workflow_hash.clone(),
            run_id: hex::encode(random::<16>()?),
            cancel_requested: false,
            inputs: BTreeMap::new(),
            jobs: BTreeMap::new(),
            results: BTreeMap::new(),
        }
    };
    Ok((plan, state, lock))
}
impl Client {
    pub async fn workflow(
        &self,
        request: WorkflowRequest,
        cancel: Arc<AtomicBool>,
    ) -> Result<Value> {
        ensure!(
            (1..=64).contains(&request.concurrency) && (1..=86400000).contains(&request.timeout_ms),
            "invalid workflow concurrency/deadline"
        );
        let checkpoint = request.checkpoint.clone();
        let endpoint = self.endpoint.clone();
        let (plan, mut state, lock) = tokio::task::spawn_blocking(move || {
            prepare(request.workflow, request.source_path, checkpoint, endpoint)
        })
        .await??;
        let lock = crate::cleanup::BlockingDrop::new(lock);
        save(request.checkpoint.clone(), state.clone()).await?;
        let mut workflow_inputs = BTreeMap::new();
        for (name, input) in &plan.workflow.inputs {
            let value = self
                .put(
                    plan.source_directory.join(&input.path),
                    mesh_artifact::ArtifactKind::Input,
                )
                .await?;
            if let Some(expected) = &input.digest {
                ensure!(
                    value["digest"].as_str() == Some(expected),
                    "workflow input digest mismatch"
                );
            }
            workflow_inputs.insert(
                name.clone(),
                serde_json::from_value::<mesh_artifact::Descriptor>(value)?,
            );
        }
        let digests: BTreeMap<_, _> = workflow_inputs
            .iter()
            .map(|(name, value)| (name.clone(), value.digest.to_string()))
            .collect();
        ensure!(
            state.inputs.is_empty() || state.inputs == digests,
            "workflow input contents changed since checkpoint"
        );
        state.inputs = digests;
        save(request.checkpoint.clone(), state.clone()).await?;
        let start = Instant::now();
        loop {
            if cancel.load(Ordering::Acquire) || state.cancel_requested {
                state.cancel_requested = true;
                save(request.checkpoint.clone(), state.clone()).await?;
                for (key, submitted) in state.jobs.clone() {
                    if let Some(id) = submitted["job"]["id"].as_u64() {
                        self.cancel(id).await.with_context(||format!("workflow cancellation for job {id} was not confirmed; resume this checkpoint to retry"))?;
                        let remaining = Duration::from_millis(request.timeout_ms)
                            .saturating_sub(start.elapsed())
                            .as_millis()
                            .clamp(1, 60000) as u64;
                        let finished=self.wait(id,remaining).await.with_context(||format!("workflow cancellation for job {id} did not reach a terminal state; resume this checkpoint"))?;
                        state.results.insert(key, finished);
                        save(request.checkpoint.clone(), state.clone()).await?;
                    }
                }
                lock.close().await;
                return Ok(
                    json!({"status":"cancelled","tasks":state.results,"checkpoint":request.checkpoint}),
                );
            }
            ensure!(
                start.elapsed() < Duration::from_millis(request.timeout_ms),
                "workflow driver deadline exceeded; resume from its checkpoint"
            );
            for (id, submitted) in state.jobs.clone() {
                if state.results.contains_key(&id) {
                    continue;
                }
                let job = self
                    .job(
                        submitted["job"]["id"]
                            .as_u64()
                            .context("invalid checkpoint job id")?,
                    )
                    .await?;
                ensure!(
                    job["task"] == submitted["job"]["task"]
                        && job["submitted_at_ms"] == submitted["job"]["submitted_at_ms"],
                    "controller job identity differs from workflow checkpoint"
                );
                if terminal(&job) {
                    state.results.insert(id, job);
                    save(request.checkpoint.clone(), state.clone()).await?;
                }
            }
            let mut active = state.jobs.len()
                - state
                    .jobs
                    .keys()
                    .filter(|k| state.results.contains_key(*k))
                    .count();
            for id in &plan.topological_order {
                if cancel.load(Ordering::Acquire) {
                    break;
                }
                if state.results.contains_key(id) || state.jobs.contains_key(id) {
                    continue;
                }
                let node = &plan.tasks[id];
                if !node.enabled {
                    state.results.insert(id.clone(), json!({"state":"skipped"}));
                    continue;
                }
                if node.dependencies.iter().any(|d| {
                    state.results.get(d).is_some_and(|r| {
                        matches!(
                            r["state"].as_str(),
                            Some("failed" | "cancelled" | "lost" | "blocked")
                        )
                    })
                }) {
                    state.results.insert(id.clone(), json!({"state":"blocked"}));
                    continue;
                }
                if active >= request.concurrency
                    || !node
                        .dependencies
                        .iter()
                        .all(|d| state.results.contains_key(d))
                {
                    continue;
                }
                let mut inputs = vec![];
                for (path, binding) in &node.inputs {
                    let artifact = match binding {
                        InputBinding::Workflow { artifact } => workflow_inputs[artifact].clone(),
                        InputBinding::Task { task, output } => output_descriptor(
                            &state.results[task],
                            &plan.tasks[task].definition.outputs[output],
                        )?,
                    };
                    inputs.push(Input {
                        artifact,
                        path: path.clone(),
                        executable: false,
                    });
                }
                if let Some(gather) = &node.gather {
                    for source in &gather.tasks {
                        if !plan.tasks[source].enabled {
                            continue;
                        }
                        let path = &plan.tasks[source].definition.outputs[&gather.output];
                        let file = std::path::Path::new(path)
                            .file_name()
                            .context("gather output has no file name")?
                            .to_str()
                            .context("gather output path is not UTF-8")?;
                        let safe = mesh_workflow::safe_task_id(source);
                        inputs.push(Input {
                            artifact: output_descriptor(&state.results[source], path)?,
                            path: format!("{}/{safe}/{file}", gather.into),
                            executable: false,
                        });
                    }
                }
                let d = &node.definition;
                let key = hex::encode(&Sha256::digest(format!("{}:{id}", state.run_id))[..16]);
                let task = Task {
                    argv: d
                        .command
                        .iter()
                        .map(|s| {
                            mesh_workflow::expand_argument(
                                s,
                                &plan,
                                node,
                                std::path::Path::new("."),
                            )
                        })
                        .collect::<Result<_>>()?,
                    resources: Resources {
                        cpus: d.resources.cpus.max(1),
                        memory_bytes: d.resources.memory_bytes,
                        gpu_count: d.resources.gpus,
                        gpu_memory_bytes: d.resources.gpu_memory_bytes,
                        labels: d.backend.labels.iter().cloned().collect(),
                        ..Resources::default()
                    },
                    platform: Some(Platform {
                        os: d.backend.os.iter().next().cloned().unwrap_or_default(),
                        arch: d
                            .backend
                            .architecture
                            .iter()
                            .next()
                            .cloned()
                            .unwrap_or_default(),
                    }),
                    inputs,
                    outputs: d
                        .outputs
                        .values()
                        .map(|path| Output {
                            path: path.clone(),
                            kind: mesh_artifact::ArtifactKind::Output,
                        })
                        .collect(),
                    max_attempts: d.retry.max_attempts,
                    retry_exit_codes: d.retry.retry_exit_codes.iter().copied().collect(),
                    retry_worker_errors: d.retry.retry_worker_errors,
                    request_id: Some(key),
                };
                let job = self.submit(task).await?;
                state.jobs.insert(id.clone(), job);
                active += 1;
                save(request.checkpoint.clone(), state.clone()).await?;
            }
            if state.results.len() == plan.tasks.len() {
                let failed = state
                    .results
                    .values()
                    .any(|j| !matches!(j["state"].as_str(), Some("succeeded" | "skipped")));
                save(request.checkpoint.clone(), state.clone()).await?;
                lock.close().await;
                return Ok(
                    json!({"status":if failed{"failed"}else{"succeeded"},"tasks":state.results,"checkpoint":request.checkpoint}),
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
fn output_descriptor(job: &Value, path: &str) -> Result<mesh_artifact::Descriptor> {
    let artifact = job["outputs"]
        .as_array()
        .and_then(|a| a.iter().find(|o| o["path"] == path))
        .context("dependency did not publish the requested artifact")?;
    Ok(serde_json::from_value(artifact["artifact"].clone())?)
}
