use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    thread,
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use crate::{
    plan::{InputBinding, PlannedTask, WorkflowPlan},
    ready::ReadyQueue,
    state::{
        ArtifactRecord, AttemptRecord, CANCEL_FILE, STATE_FILE, TaskProvenance, TaskStatus,
        WorkflowRunState, WorkflowStatus, now_ms,
    },
};

#[derive(Clone, Debug)]
pub struct RunOptions {
    pub run_directory: PathBuf,
    pub cache_directory: Option<PathBuf>,
    pub max_parallel: usize,
}

impl RunOptions {
    pub fn new(run_directory: PathBuf) -> Self {
        Self {
            run_directory,
            cache_directory: None,
            max_parallel: 1,
        }
    }
}

#[derive(Debug)]
struct TaskResult {
    id: String,
    status: TaskStatus,
    attempts: Vec<AttemptRecord>,
    signature: String,
    outputs: BTreeMap<String, ArtifactRecord>,
    error: Option<String>,
    provenance: TaskProvenance,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CacheManifest {
    signature: String,
    outputs: BTreeMap<String, ArtifactRecord>,
    provenance: TaskProvenance,
}

pub fn execute(plan: WorkflowPlan, mut options: RunOptions) -> Result<WorkflowRunState> {
    ensure!(options.max_parallel > 0, "max_parallel must be positive");
    fs::create_dir_all(&options.run_directory)
        .with_context(|| format!("creating {}", options.run_directory.display()))?;
    options.run_directory = options.run_directory.canonicalize()?;
    fs::create_dir_all(options.run_directory.join("tasks"))?;
    fs::create_dir_all(options.run_directory.join("provenance"))?;
    let cancel_path = options.run_directory.join(CANCEL_FILE);
    if cancel_path.exists() {
        fs::remove_file(&cancel_path).context("removing stale cancellation request")?;
    }

    let input_artifacts = hash_workflow_inputs(&plan)?;
    let state_path = options.run_directory.join(STATE_FILE);
    let mut state = if state_path.exists() {
        let mut state = WorkflowRunState::load(&options.run_directory)?;
        ensure!(
            state.workflow_hash == plan.workflow_hash,
            "run directory belongs to workflow {}, not {}",
            state.workflow_hash,
            plan.workflow_hash
        );
        recover_state(&plan, &options.run_directory, &input_artifacts, &mut state)?;
        state
    } else {
        WorkflowRunState::new(&plan)
    };
    state.input_artifacts = input_artifacts;
    state.status = WorkflowStatus::Running;
    state.save(&options.run_directory)?;

    let plan = Arc::new(plan);
    let mut queue = ReadyQueue::new(&plan, |id| state.tasks[id].status.satisfies_dependency());
    let mut running = BTreeMap::<String, thread::JoinHandle<Result<TaskResult>>>::new();
    let mut cancelled = false;
    loop {
        let mut changed = false;
        if !cancelled && cancel_path.exists() {
            cancelled = true;
            changed = true;
            for task in state.tasks.values_mut() {
                if matches!(task.status, TaskStatus::Pending | TaskStatus::Ready) {
                    task.status = TaskStatus::Cancelled;
                    task.error = Some("workflow cancellation requested".to_owned());
                }
            }
        }

        while !cancelled && running.len() < options.max_parallel {
            let Some(id) = queue.pop().map(str::to_owned) else {
                break;
            };
            changed = true;
            state.tasks.get_mut(&id).expect("known task").status = TaskStatus::Running;
            let plan = Arc::clone(&plan);
            let run_directory = options.run_directory.clone();
            let cache_directory = options.cache_directory.clone();
            let input_artifacts = state.input_artifacts.clone();
            let task_id = id.clone();
            running.insert(
                id,
                thread::spawn(move || {
                    run_task(
                        &plan,
                        &task_id,
                        &run_directory,
                        cache_directory.as_deref(),
                        &input_artifacts,
                    )
                }),
            );
        }
        if changed {
            state.save(&options.run_directory)?;
        }

        let finished = running
            .iter()
            .filter(|(_, handle)| handle.is_finished())
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        let completed = !finished.is_empty();
        for id in finished {
            let handle = running.remove(&id).expect("running task");
            let task_state = state.tasks.get_mut(&id).expect("known task");
            match handle
                .join()
                .unwrap_or_else(|_| Err(anyhow!("task execution thread panicked")))
            {
                Ok(result) => {
                    task_state.status = result.status;
                    task_state.attempts.extend(result.attempts);
                    task_state.execution_signature = Some(result.signature);
                    task_state.outputs = result.outputs;
                    task_state.error = result.error;
                    write_json_atomic(
                        &options
                            .run_directory
                            .join("provenance")
                            .join(format!("{}.json", safe_id(&result.id))),
                        &result.provenance,
                    )?;
                }
                Err(error) => {
                    task_state.status = if cancel_path.exists() {
                        TaskStatus::Cancelled
                    } else {
                        TaskStatus::Failed
                    };
                    task_state.error = Some(format!("{error:#}"));
                }
            }
            if !cancelled {
                for (blocked, dependency) in queue.complete(&id, &task_state.status) {
                    let blocked = state.tasks.get_mut(blocked).expect("known task");
                    blocked.status = TaskStatus::Blocked;
                    blocked.error = Some(format!(
                        "dependency {dependency:?} did not complete successfully"
                    ));
                }
            }
        }
        if completed {
            state.save(&options.run_directory)?;
        }

        if running.is_empty() && (cancelled || !queue.has_ready()) {
            ensure!(
                state
                    .tasks
                    .values()
                    .all(|task| task.status.satisfies_dependency() || task.status.is_failure()),
                "workflow scheduler stalled"
            );
            state.status = if state
                .tasks
                .values()
                .any(|task| task.status == TaskStatus::Cancelled)
            {
                WorkflowStatus::Cancelled
            } else if state.tasks.values().any(|task| task.status.is_failure()) {
                WorkflowStatus::Failed
            } else {
                WorkflowStatus::Succeeded
            };
            state.save(&options.run_directory)?;
            return Ok(state);
        }
        if !completed {
            thread::sleep(Duration::from_millis(25));
        }
    }
}

pub fn request_cancellation(run_directory: &Path) -> Result<()> {
    ensure!(
        run_directory.join(STATE_FILE).exists(),
        "run directory has no workflow state"
    );
    fs::write(run_directory.join(CANCEL_FILE), b"cancel\n")
        .with_context(|| format!("requesting cancellation in {}", run_directory.display()))
}

fn recover_state(
    plan: &WorkflowPlan,
    run_directory: &Path,
    current_inputs: &BTreeMap<String, ArtifactRecord>,
    state: &mut WorkflowRunState,
) -> Result<()> {
    let changed_inputs = current_inputs
        .iter()
        .filter(|(name, artifact)| {
            state
                .input_artifacts
                .get(*name)
                .is_none_or(|previous| previous.digest != artifact.digest)
        })
        .map(|(name, _)| name)
        .collect::<BTreeSet<_>>();
    let mut invalid = BTreeSet::new();
    for (id, task) in &plan.tasks {
        let previous = state
            .tasks
            .get_mut(id)
            .with_context(|| format!("run state is missing task {id:?}"))?;
        let inputs_changed = task.inputs.values().any(|input| match input {
            InputBinding::Workflow { artifact } => changed_inputs.contains(artifact),
            InputBinding::Task { .. } => false,
        });
        let valid = !inputs_changed
            && matches!(previous.status, TaskStatus::Succeeded | TaskStatus::Cached)
            && outputs_valid(&previous.outputs, run_directory)?;
        if valid || previous.status == TaskStatus::Skipped {
            continue;
        }
        invalid.insert(id.clone());
        previous.status = if task.enabled {
            TaskStatus::Pending
        } else {
            TaskStatus::Skipped
        };
        previous.error = None;
        previous.outputs.clear();
        previous.execution_signature = None;
        previous.attempts.clear();
    }
    for id in &plan.topological_order {
        if plan.tasks[id]
            .dependencies
            .iter()
            .any(|dependency| invalid.contains(dependency))
        {
            invalid.insert(id.clone());
            let previous = state.tasks.get_mut(id).expect("known task");
            previous.status = if plan.tasks[id].enabled {
                TaskStatus::Pending
            } else {
                TaskStatus::Skipped
            };
            previous.error = None;
            previous.outputs.clear();
            previous.execution_signature = None;
            previous.attempts.clear();
        }
    }
    Ok(())
}

fn run_task(
    plan: &WorkflowPlan,
    id: &str,
    run_directory: &Path,
    cache_directory: Option<&Path>,
    workflow_inputs: &BTreeMap<String, ArtifactRecord>,
) -> Result<TaskResult> {
    let task = &plan.tasks[id];
    validate_native_compatibility(task)?;
    let task_directory = run_directory.join("tasks").join(safe_id(id));
    let work_directory = task_directory.join("work");
    fs::create_dir_all(&work_directory)?;
    let input_hashes = stage_inputs(plan, task, run_directory, &work_directory, workflow_inputs)?;
    let signature = execution_signature(plan, task, &input_hashes)?;

    if task.definition.cache.enabled {
        if let Some(cache) = cache_directory {
            if restore_cache(task, &work_directory, cache, &signature)? {
                let outputs = collect_outputs(task, run_directory, &work_directory)?;
                let provenance = provenance(plan, task, &input_hashes, &outputs, &signature);
                return Ok(TaskResult {
                    id: id.to_owned(),
                    status: TaskStatus::Cached,
                    attempts: Vec::new(),
                    signature,
                    outputs,
                    error: None,
                    provenance,
                });
            }
        }
    }

    let mut attempts = Vec::new();
    let mut final_error = None;
    for attempt in 1..=task.definition.retry.max_attempts {
        let started_at_ms = now_ms();
        let use_resume = task
            .definition
            .checkpoint
            .as_ref()
            .is_some_and(|checkpoint| {
                !checkpoint.resume_command.is_empty()
                    && work_directory.join(&checkpoint.path).exists()
            });
        let command = if use_resume {
            &task
                .definition
                .checkpoint
                .as_ref()
                .expect("checkpoint")
                .resume_command
        } else {
            &task.definition.command
        };
        let outcome = run_command(
            plan,
            task,
            command,
            &work_directory,
            &task_directory,
            run_directory,
            attempt,
        );
        let checkpoint = task.definition.checkpoint.as_ref().and_then(|policy| {
            artifact_record(&work_directory.join(&policy.path), &policy.path).ok()
        });
        let (exit_code, error, retryable) = match outcome {
            Ok(0) => {
                attempts.push(AttemptRecord {
                    attempt,
                    started_at_ms,
                    finished_at_ms: now_ms(),
                    exit_code: Some(0),
                    error: None,
                    checkpoint,
                });
                let outputs = collect_outputs(task, run_directory, &work_directory)?;
                let provenance = provenance(plan, task, &input_hashes, &outputs, &signature);
                if task.definition.cache.enabled {
                    if let Some(cache) = cache_directory {
                        publish_cache(
                            task,
                            &work_directory,
                            cache,
                            &signature,
                            &outputs,
                            &provenance,
                        )?;
                    }
                }
                return Ok(TaskResult {
                    id: id.to_owned(),
                    status: TaskStatus::Succeeded,
                    attempts,
                    signature,
                    outputs,
                    error: None,
                    provenance,
                });
            }
            Ok(code) => {
                let error = format!("command exited with status {code}");
                let retryable = task.definition.retry.retry_exit_codes.is_empty()
                    || task.definition.retry.retry_exit_codes.contains(&code);
                (Some(code), error, retryable)
            }
            Err(error) => (
                None,
                format!("{error:#}"),
                task.definition.retry.retry_worker_errors,
            ),
        };
        final_error = Some(error.clone());
        attempts.push(AttemptRecord {
            attempt,
            started_at_ms,
            finished_at_ms: now_ms(),
            exit_code,
            error: Some(error),
            checkpoint,
        });
        let cancel_path = run_directory.join(CANCEL_FILE);
        if !retryable || attempt == task.definition.retry.max_attempts || cancel_path.exists() {
            break;
        }
        let shift = attempt.saturating_sub(1).min(31);
        let delay = task
            .definition
            .retry
            .initial_backoff_ms
            .saturating_mul(1u64 << shift)
            .min(task.definition.retry.max_backoff_ms);
        let backoff = std::time::Instant::now();
        let delay = Duration::from_millis(delay);
        while backoff.elapsed() < delay && !cancel_path.exists() {
            thread::sleep(
                delay
                    .saturating_sub(backoff.elapsed())
                    .min(Duration::from_millis(50)),
            );
        }
        if cancel_path.exists() {
            break;
        }
    }
    let outputs = BTreeMap::new();
    let provenance = provenance(plan, task, &input_hashes, &outputs, &signature);
    let cancelled = run_directory.join(CANCEL_FILE).exists();
    Ok(TaskResult {
        id: id.to_owned(),
        status: if cancelled {
            TaskStatus::Cancelled
        } else {
            TaskStatus::Failed
        },
        attempts,
        signature,
        outputs,
        error: final_error,
        provenance,
    })
}

fn run_command(
    plan: &WorkflowPlan,
    task: &PlannedTask,
    command: &[String],
    work_directory: &Path,
    task_directory: &Path,
    run_directory: &Path,
    attempt: u32,
) -> Result<i32> {
    ensure!(!command.is_empty(), "task command is empty");
    let expanded = command
        .iter()
        .map(|argument| expand(argument, plan, task, work_directory))
        .collect::<Result<Vec<_>>>()?;
    let stdout = fs::File::create(task_directory.join(format!("attempt-{attempt}.stdout")))?;
    let stderr = fs::File::create(task_directory.join(format!("attempt-{attempt}.stderr")))?;
    let mut process = Command::new(&expanded[0]);
    process
        .args(&expanded[1..])
        .current_dir(work_directory)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("MESH_WORKFLOW_HASH", &plan.workflow_hash)
        .env("MESH_TASK_ID", &task.id)
        .env("MESH_ATTEMPT", attempt.to_string());
    for (key, value) in &task.definition.environment {
        process.env(key, expand(value, plan, task, work_directory)?);
    }
    if let Some(seed) = task.definition.seed {
        process.env("MESH_RANDOM_SEED", seed.to_string());
    }
    let mut child = process
        .spawn()
        .with_context(|| format!("starting {:?}", expanded[0]))?;
    loop {
        if run_directory.join(CANCEL_FILE).exists() {
            child.kill().context("stopping cancelled task")?;
            let _ = child.wait();
            bail!("workflow cancellation requested");
        }
        if let Some(status) = child.try_wait()? {
            return Ok(status.code().unwrap_or(128));
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn stage_inputs(
    plan: &WorkflowPlan,
    task: &PlannedTask,
    run_directory: &Path,
    work_directory: &Path,
    workflow_inputs: &BTreeMap<String, ArtifactRecord>,
) -> Result<BTreeMap<String, String>> {
    let mut hashes = BTreeMap::new();
    for (destination, binding) in &task.inputs {
        let source = match binding {
            InputBinding::Workflow { artifact } => {
                let declared = &plan.workflow.inputs[artifact];
                let path = plan.source_directory.join(&declared.path);
                hashes.insert(
                    destination.clone(),
                    workflow_inputs[artifact].digest.clone(),
                );
                path
            }
            InputBinding::Task {
                task: source_task,
                output,
            } => {
                let source = &plan.tasks[source_task];
                let output_path = &source.definition.outputs[output];
                let path = run_directory
                    .join("tasks")
                    .join(safe_id(source_task))
                    .join("work")
                    .join(output_path);
                let record = artifact_record(&path, output_path)?;
                hashes.insert(destination.clone(), record.digest);
                path
            }
        };
        copy_artifact(&source, &work_directory.join(destination))?;
    }
    if let Some(gather) = &task.gather {
        let destination = work_directory.join(&gather.into);
        fs::create_dir_all(&destination)?;
        for source_task in &gather.tasks {
            let source = &plan.tasks[source_task];
            if !source.enabled {
                continue;
            }
            let output_path = &source.definition.outputs[&gather.output];
            let path = run_directory
                .join("tasks")
                .join(safe_id(source_task))
                .join("work")
                .join(output_path);
            let file_name = Path::new(output_path)
                .file_name()
                .context("gather output has no file name")?;
            let target = destination.join(safe_id(source_task)).join(file_name);
            copy_artifact(&path, &target)?;
            hashes.insert(
                format!("{}:{source_task}", gather.into),
                artifact_record(&path, output_path)?.digest,
            );
        }
    }
    Ok(hashes)
}

fn collect_outputs(
    task: &PlannedTask,
    run_directory: &Path,
    work_directory: &Path,
) -> Result<BTreeMap<String, ArtifactRecord>> {
    let mut outputs = BTreeMap::new();
    for (name, relative) in &task.definition.outputs {
        let path = work_directory.join(relative);
        ensure!(
            path.exists(),
            "task {:?} did not create output {name:?} at {relative:?}",
            task.id
        );
        let mut record = artifact_record(&path, relative)?;
        record.path = path
            .strip_prefix(run_directory)
            .unwrap_or(&path)
            .to_string_lossy()
            .into_owned();
        outputs.insert(name.clone(), record);
    }
    Ok(outputs)
}

fn hash_workflow_inputs(plan: &WorkflowPlan) -> Result<BTreeMap<String, ArtifactRecord>> {
    plan.workflow
        .inputs
        .iter()
        .map(|(name, input)| {
            let path = plan.source_directory.join(&input.path);
            let record = artifact_record(&path, &input.path)
                .with_context(|| format!("hashing workflow input {name:?}"))?;
            if let Some(expected) = &input.digest {
                ensure!(
                    &record.digest == expected,
                    "workflow input {name:?} digest mismatch: expected {expected}, got {}",
                    record.digest
                );
            }
            Ok((name.clone(), record))
        })
        .collect()
}

fn execution_signature(
    plan: &WorkflowPlan,
    task: &PlannedTask,
    input_hashes: &BTreeMap<String, String>,
) -> Result<String> {
    let material = json!({
        "signature_version": 2,
        "workflow_definition_hash": plan.workflow_hash,
        "task_definition": task.definition,
        "task_instance": task.id,
        "task_parameters": task.parameters,
        "workflow_parameters": plan.workflow.parameters,
        "input_artifact_hashes": input_hashes,
        "executable_version": task.definition.executable_version,
        "runtime_version": env!("CARGO_PKG_VERSION"),
        "worker_architecture": std::env::consts::ARCH,
        "worker_os": std::env::consts::OS,
        "selected_backend": "native",
        "random_seed": task.definition.seed,
        "tracked_external_state": task.definition.cache.tracked_external_state,
    });
    Ok(format!(
        "sha256:{}",
        hex::encode(Sha256::digest(serde_json::to_vec(&material)?))
    ))
}

fn provenance(
    plan: &WorkflowPlan,
    task: &PlannedTask,
    input_hashes: &BTreeMap<String, String>,
    outputs: &BTreeMap<String, ArtifactRecord>,
    signature: &str,
) -> TaskProvenance {
    TaskProvenance {
        workflow_definition_hash: plan.workflow_hash.clone(),
        input_artifact_hashes: input_hashes.clone(),
        executable_version: task.definition.executable_version.clone(),
        runtime_version: env!("CARGO_PKG_VERSION").to_owned(),
        worker_architecture: std::env::consts::ARCH.to_owned(),
        selected_backend: "native".to_owned(),
        random_seed: task.definition.seed,
        parameters: task.parameters.clone(),
        output_artifact_hashes: outputs
            .iter()
            .map(|(name, artifact)| (name.clone(), artifact.digest.clone()))
            .collect(),
        execution_signature: signature.to_owned(),
    }
}

fn validate_native_compatibility(task: &PlannedTask) -> Result<()> {
    let backend = &task.definition.backend;
    ensure!(
        backend.allowed.is_empty() || backend.allowed.contains("native"),
        "task {:?} excludes native execution",
        task.id
    );
    ensure!(
        backend.os.is_empty() || backend.os.contains(std::env::consts::OS),
        "task {:?} requires OS {:?}, worker is {}",
        task.id,
        backend.os,
        std::env::consts::OS
    );
    ensure!(
        backend.architecture.is_empty() || backend.architecture.contains(std::env::consts::ARCH),
        "task {:?} requires architecture {:?}, worker is {}",
        task.id,
        backend.architecture,
        std::env::consts::ARCH
    );
    ensure!(
        backend.labels.is_empty(),
        "native local backend cannot prove required labels {:?}",
        backend.labels
    );
    ensure!(
        task.definition.resources.gpus == 0 && task.definition.resources.gpu_memory_bytes == 0,
        "native local backend does not advertise an accelerator"
    );
    let available_cpus = std::thread::available_parallelism().map_or(1, usize::from);
    ensure!(
        task.definition.resources.cpus == 0
            || task.definition.resources.cpus as usize <= available_cpus,
        "task {:?} requests {} CPUs, but the native backend reports {available_cpus}",
        task.id,
        task.definition.resources.cpus
    );
    Ok(())
}

fn restore_cache(
    task: &PlannedTask,
    work_directory: &Path,
    cache_directory: &Path,
    signature: &str,
) -> Result<bool> {
    let entry = cache_directory.join(signature.trim_start_matches("sha256:"));
    let manifest_path = entry.join("manifest.json");
    if !manifest_path.exists() {
        return Ok(false);
    }
    let Ok(manifest) = serde_json::from_slice::<CacheManifest>(&fs::read(&manifest_path)?) else {
        return Ok(false);
    };
    if manifest.signature != signature {
        return Ok(false);
    }
    for name in task.definition.outputs.keys() {
        let cached = entry.join("outputs").join(safe_id(name));
        if !cached.exists() {
            return Ok(false);
        }
        let Ok((digest, size)) = hash_path(&cached) else {
            return Ok(false);
        };
        if manifest
            .outputs
            .get(name)
            .is_none_or(|record| record.digest != digest || record.size != size)
        {
            return Ok(false);
        }
    }
    for (name, relative) in &task.definition.outputs {
        copy_artifact(
            &entry.join("outputs").join(safe_id(name)),
            &work_directory.join(relative),
        )?;
    }
    Ok(true)
}

fn publish_cache(
    task: &PlannedTask,
    work_directory: &Path,
    cache_directory: &Path,
    signature: &str,
    outputs: &BTreeMap<String, ArtifactRecord>,
    provenance: &TaskProvenance,
) -> Result<()> {
    fs::create_dir_all(cache_directory)?;
    let final_path = cache_directory.join(signature.trim_start_matches("sha256:"));
    if final_path.exists() {
        return Ok(());
    }
    let temporary = cache_directory.join(format!(
        ".{}.tmp-{}",
        signature.trim_start_matches("sha256:"),
        std::process::id()
    ));
    if temporary.exists() {
        fs::remove_dir_all(&temporary)?;
    }
    fs::create_dir_all(temporary.join("outputs"))?;
    for (name, relative) in &task.definition.outputs {
        copy_artifact(
            &work_directory.join(relative),
            &temporary.join("outputs").join(safe_id(name)),
        )?;
    }
    let manifest = CacheManifest {
        signature: signature.to_owned(),
        outputs: outputs.clone(),
        provenance: provenance.clone(),
    };
    write_json_atomic(&temporary.join("manifest.json"), &manifest)?;
    match fs::rename(&temporary, &final_path) {
        Ok(()) => Ok(()),
        Err(_error) if final_path.exists() => {
            fs::remove_dir_all(&temporary)?;
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

fn outputs_valid(outputs: &BTreeMap<String, ArtifactRecord>, run_directory: &Path) -> Result<bool> {
    if outputs.is_empty() {
        return Ok(true);
    }
    for record in outputs.values() {
        let path = run_directory.join(&record.path);
        if !path.exists() || artifact_record(&path, &record.path)?.digest != record.digest {
            return Ok(false);
        }
    }
    Ok(true)
}

fn artifact_record(path: &Path, display_path: &str) -> Result<ArtifactRecord> {
    let (digest, size) = hash_path(path)?;
    Ok(ArtifactRecord {
        path: display_path.to_owned(),
        digest,
        size,
    })
}

fn hash_path(path: &Path) -> Result<(String, u64)> {
    let metadata = fs::symlink_metadata(path)
        .with_context(|| format!("reading metadata for {}", path.display()))?;
    ensure!(
        !metadata.file_type().is_symlink(),
        "symbolic links are not valid artifacts: {}",
        path.display()
    );
    if metadata.is_file() {
        let mut file = fs::File::open(path)?;
        let mut hasher = Sha256::new();
        let mut size = 0u64;
        let mut buffer = [0u8; 128 * 1024];
        loop {
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            hasher.update(&buffer[..count]);
            size = size.saturating_add(count as u64);
        }
        return Ok((format!("sha256:{}", hex::encode(hasher.finalize())), size));
    }
    ensure!(
        metadata.is_dir(),
        "artifact is not a regular file or directory: {}",
        path.display()
    );
    let mut entries = Vec::new();
    collect_directory(path, path, &mut entries)?;
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    for (relative, child) in entries {
        let (digest, size) = hash_path(&child)?;
        hasher.update(relative.as_bytes());
        hasher.update([0]);
        hasher.update(digest.as_bytes());
        hasher.update(size.to_be_bytes());
        total = total.saturating_add(size);
    }
    Ok((format!("sha256:{}", hex::encode(hasher.finalize())), total))
}

fn collect_directory(
    root: &Path,
    directory: &Path,
    entries: &mut Vec<(String, PathBuf)>,
) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)?;
        ensure!(
            !metadata.file_type().is_symlink(),
            "symbolic links are not valid artifacts: {}",
            path.display()
        );
        if metadata.is_dir() {
            collect_directory(root, &path, entries)?;
        } else {
            ensure!(
                metadata.is_file(),
                "special files are not valid artifacts: {}",
                path.display()
            );
            entries.push((
                path.strip_prefix(root)?.to_string_lossy().into_owned(),
                path,
            ));
        }
    }
    Ok(())
}

fn copy_artifact(source: &Path, destination: &Path) -> Result<()> {
    let metadata =
        fs::symlink_metadata(source).with_context(|| format!("reading {}", source.display()))?;
    ensure!(
        !metadata.file_type().is_symlink(),
        "refusing symbolic-link artifact {}",
        source.display()
    );
    if destination.exists() {
        let existing = fs::symlink_metadata(destination)?;
        if existing.is_dir() {
            fs::remove_dir_all(destination)?;
        } else {
            fs::remove_file(destination)?;
        }
    }
    if metadata.is_file() {
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(source, destination)?;
        return Ok(());
    }
    ensure!(
        metadata.is_dir(),
        "artifact is not a file or directory: {}",
        source.display()
    );
    fs::create_dir_all(destination)?;
    let mut entries = fs::read_dir(source)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        copy_artifact(&entry.path(), &destination.join(entry.file_name()))?;
    }
    Ok(())
}

fn expand(
    value: &str,
    plan: &WorkflowPlan,
    task: &PlannedTask,
    work_directory: &Path,
) -> Result<String> {
    let mut expanded = value.to_owned();
    for (name, parameter) in task
        .parameters
        .iter()
        .chain(plan.workflow.parameters.iter())
    {
        let value = match parameter {
            Value::String(value) => value.clone(),
            other => other.to_string(),
        };
        expanded = expanded.replace(&format!("${{param.{name}}}"), &value);
    }
    for (name, relative) in &task.definition.outputs {
        expanded = expanded.replace(
            &format!("${{output.{name}}}"),
            &work_directory.join(relative).to_string_lossy(),
        );
    }
    for destination in task.inputs.keys() {
        expanded = expanded.replace(
            &format!("${{input.{destination}}}"),
            &work_directory.join(destination).to_string_lossy(),
        );
    }
    if let Some(checkpoint) = &task.definition.checkpoint {
        expanded = expanded.replace(
            "${checkpoint}",
            &work_directory.join(&checkpoint.path).to_string_lossy(),
        );
    }
    ensure!(!expanded.contains("${"), "unresolved template in {value:?}");
    Ok(expanded)
}

pub(crate) fn safe_id(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
                character
            } else {
                '_'
            }
        })
        .collect()
}

fn write_json_atomic(path: &Path, value: &impl Serialize) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension("tmp");
    let mut file = fs::File::create(&temporary)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(temporary, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        spec::{BackendConstraints, CachePolicy, ResourceRequest, RetryPolicy, Task, Workflow},
        state::WorkflowStatus,
    };

    fn helper_task(dependencies: &[&str], fail: bool) -> Task {
        Task {
            command: vec![
                std::env::current_exe()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
                "--exact".into(),
                "engine::tests::helper_process".into(),
                "--nocapture".into(),
            ],
            executable_version: Some("test-helper-v1".into()),
            seed: Some(7),
            dependencies: dependencies
                .iter()
                .map(|value| (*value).to_owned())
                .collect(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::from([("result".into(), "result.txt".into())]),
            environment: BTreeMap::from([
                ("MESH_TEST_OUTPUT".into(), "${output.result}".into()),
                (
                    "MESH_TEST_FAIL".into(),
                    if fail { "1".into() } else { "0".into() },
                ),
            ]),
            resources: ResourceRequest::default(),
            backend: BackendConstraints::default(),
            scatter: None,
            sweep: BTreeMap::new(),
            gather: None,
            when: None,
            retry: RetryPolicy::default(),
            checkpoint: None,
            cache: CachePolicy {
                enabled: true,
                deterministic: true,
                tracked_external_state: BTreeMap::new(),
            },
        }
    }

    fn plan(directory: &Path, tasks: BTreeMap<String, Task>) -> WorkflowPlan {
        WorkflowPlan::build(
            Workflow {
                version: "1".into(),
                name: "test".into(),
                parameters: BTreeMap::new(),
                inputs: BTreeMap::new(),
                tasks,
            },
            &directory.join("workflow.yaml"),
        )
        .unwrap()
    }

    #[test]
    fn hashes_directory_deterministically() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("b"), b"two").unwrap();
        fs::write(directory.path().join("a"), b"one").unwrap();
        assert_eq!(
            hash_path(directory.path()).unwrap(),
            hash_path(directory.path()).unwrap()
        );
    }

    #[test]
    fn helper_process() {
        let Ok(output) = std::env::var("MESH_TEST_OUTPUT") else {
            return;
        };
        if std::env::var("MESH_TEST_FAIL").as_deref() == Ok("1") {
            std::process::exit(9);
        }
        if let Ok(milliseconds) = std::env::var("MESH_TEST_SLEEP_MS") {
            thread::sleep(Duration::from_millis(milliseconds.parse().unwrap()));
        }
        fs::write(output, b"completed\n").unwrap();
    }

    #[test]
    fn resume_preserves_valid_completed_tasks() {
        let directory = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let workflow = plan(
            directory.path(),
            BTreeMap::from([
                ("first".into(), helper_task(&[], false)),
                ("second".into(), helper_task(&["first"], false)),
            ]),
        );
        let options = RunOptions {
            run_directory: directory.path().join("run"),
            cache_directory: Some(cache.path().to_owned()),
            max_parallel: 2,
        };
        let first = execute(workflow.clone(), options.clone()).unwrap();
        assert_eq!(first.status, WorkflowStatus::Succeeded);
        assert_eq!(first.tasks["first"].attempts.len(), 1);
        let resumed = execute(workflow, options).unwrap();
        assert_eq!(resumed.status, WorkflowStatus::Succeeded);
        assert_eq!(resumed.tasks["first"].attempts.len(), 1);
        assert_eq!(resumed.tasks["second"].attempts.len(), 1);
    }

    #[test]
    fn failure_blocks_dependants() {
        let directory = tempfile::tempdir().unwrap();
        let workflow = plan(
            directory.path(),
            BTreeMap::from([
                ("fails".into(), helper_task(&[], true)),
                ("blocked".into(), helper_task(&["fails"], false)),
            ]),
        );
        let state = execute(workflow, RunOptions::new(directory.path().join("run"))).unwrap();
        assert_eq!(state.status, WorkflowStatus::Failed);
        assert_eq!(state.tasks["fails"].status, TaskStatus::Failed);
        assert_eq!(state.tasks["blocked"].status, TaskStatus::Blocked);
    }

    #[test]
    fn explicit_cache_restores_outputs_without_execution() {
        let directory = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let workflow = plan(
            directory.path(),
            BTreeMap::from([("cached".into(), helper_task(&[], false))]),
        );
        let first = execute(
            workflow.clone(),
            RunOptions {
                run_directory: directory.path().join("first"),
                cache_directory: Some(cache.path().to_owned()),
                max_parallel: 1,
            },
        )
        .unwrap();
        assert_eq!(first.tasks["cached"].status, TaskStatus::Succeeded);
        let second = execute(
            workflow,
            RunOptions {
                run_directory: directory.path().join("second"),
                cache_directory: Some(cache.path().to_owned()),
                max_parallel: 1,
            },
        )
        .unwrap();
        assert_eq!(second.tasks["cached"].status, TaskStatus::Cached);
        assert!(second.tasks["cached"].attempts.is_empty());
        assert!(
            directory
                .path()
                .join("second/tasks/cached/work/result.txt")
                .exists()
        );
    }

    #[test]
    fn cancellation_stops_a_running_task_and_marks_dependants() {
        let directory = tempfile::tempdir().unwrap();
        let mut slow = helper_task(&[], false);
        slow.environment
            .insert("MESH_TEST_SLEEP_MS".into(), "5000".into());
        let workflow = plan(
            directory.path(),
            BTreeMap::from([
                ("slow".into(), slow),
                ("after".into(), helper_task(&["slow"], false)),
            ]),
        );
        let run_directory = directory.path().join("run");
        let execution_directory = run_directory.clone();
        let handle =
            thread::spawn(move || execute(workflow, RunOptions::new(execution_directory)).unwrap());
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "workflow did not start"
            );
            if let Ok(state) = WorkflowRunState::load(&run_directory) {
                if state.tasks["slow"].status == TaskStatus::Running {
                    break;
                }
            }
            thread::sleep(Duration::from_millis(10));
        }
        request_cancellation(&run_directory).unwrap();
        let state = handle.join().unwrap();
        assert_eq!(state.status, WorkflowStatus::Cancelled);
        assert_eq!(state.tasks["slow"].status, TaskStatus::Cancelled);
        assert!(matches!(
            state.tasks["after"].status,
            TaskStatus::Cancelled | TaskStatus::Blocked
        ));
    }
}
