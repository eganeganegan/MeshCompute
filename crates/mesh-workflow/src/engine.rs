use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Read,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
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
        WorkflowRunState, WorkflowStatus, now_ms, write_json_atomic,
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

struct RunLock(fs::File);

impl RunLock {
    fn acquire(directory: &Path) -> Result<Self> {
        let mut options = fs::OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let path = directory.join(".workflow.lock");
        let file = options
            .open(&path)
            .with_context(|| format!("opening workflow driver lock {}", path.display()))?;
        ensure!(
            file.metadata()?.is_file(),
            "workflow driver lock must be a regular file"
        );
        file.try_lock().with_context(|| {
            format!("acquiring workflow driver lock in {}", directory.display())
        })?;
        Ok(Self(file))
    }
}

impl Drop for RunLock {
    fn drop(&mut self) {
        // Release before close in case a concurrent fork still holds the descriptor.
        let _ = self.0.unlock();
    }
}

struct RunControl<'a> {
    directory: PathBuf,
    cancel_path: PathBuf,
    abort: AtomicBool,
    cancellation: &'a AtomicBool,
}

impl RunControl<'_> {
    fn stopping(&self) -> bool {
        self.abort.load(Ordering::Acquire)
            || self.cancellation.load(Ordering::Acquire)
            || self.cancel_path.exists()
    }
}

struct SavedCheckpoint {
    signature: String,
    artifact: ArtifactRecord,
}

pub fn execute(plan: WorkflowPlan, options: RunOptions) -> Result<WorkflowRunState> {
    execute_with_cancellation(plan, options, &AtomicBool::new(false))
}

/// Execute synchronously and observe both the run-directory marker and a caller's shutdown flag.
pub fn execute_with_cancellation(
    plan: WorkflowPlan,
    mut options: RunOptions,
    cancellation: &AtomicBool,
) -> Result<WorkflowRunState> {
    ensure!(options.max_parallel > 0, "max_parallel must be positive");
    fs::create_dir_all(&options.run_directory)
        .with_context(|| format!("creating {}", options.run_directory.display()))?;
    options.run_directory = options.run_directory.canonicalize()?;
    let _lock = RunLock::acquire(&options.run_directory)?;
    fs::create_dir_all(options.run_directory.join("tasks"))?;
    fs::create_dir_all(options.run_directory.join("provenance"))?;
    let cancel_path = options.run_directory.join(CANCEL_FILE);
    let input_artifacts = hash_workflow_inputs(&plan)?;
    let state_path = options.run_directory.join(STATE_FILE);
    let mut checkpoints = BTreeMap::new();
    let mut state = if state_path.exists() {
        let mut state = WorkflowRunState::load(&options.run_directory)?;
        ensure!(
            state.workflow_hash == plan.workflow_hash,
            "run directory belongs to workflow {}, not {}",
            state.workflow_hash,
            plan.workflow_hash
        );
        for (id, task) in &state.tasks {
            if matches!(task.status, TaskStatus::Failed | TaskStatus::Cancelled)
                && let Some(signature) = &task.execution_signature
                && let Some(artifact) = task
                    .attempts
                    .iter()
                    .rev()
                    .find_map(|a| a.checkpoint.as_ref())
                && Path::new(&artifact.path).starts_with(Path::new("tasks").join(safe_id(id)))
            {
                checkpoints.insert(
                    id.clone(),
                    SavedCheckpoint {
                        signature: signature.clone(),
                        artifact: artifact.clone(),
                    },
                );
            }
        }
        recover_state(&plan, &options.run_directory, &input_artifacts, &mut state)?;
        state
    } else {
        WorkflowRunState::new(&plan)
    };
    if cancel_path.exists() {
        fs::remove_file(&cancel_path).context("removing stale cancellation request")?;
    }
    state.input_artifacts = input_artifacts;
    state.status = WorkflowStatus::Running;
    state.save(&options.run_directory)?;

    let control = RunControl {
        directory: options.run_directory,
        cancel_path,
        abort: AtomicBool::new(false),
        cancellation,
    };
    thread::scope(|scope| {
        let result = execute_tasks(
            scope,
            &plan,
            &control,
            options.cache_directory.as_deref(),
            options.max_parallel,
            state,
            checkpoints,
        );
        // Scoped threads finish before the run lock is released, including on write errors.
        control.abort.store(true, Ordering::Release);
        result
    })
}

fn execute_tasks<'scope>(
    scope: &'scope thread::Scope<'scope, '_>,
    plan: &'scope WorkflowPlan,
    control: &'scope RunControl<'_>,
    cache_directory: Option<&'scope Path>,
    max_parallel: usize,
    mut state: WorkflowRunState,
    mut checkpoints: BTreeMap<String, SavedCheckpoint>,
) -> Result<WorkflowRunState> {
    let mut queue = ReadyQueue::new(plan, |id| state.tasks[id].status.satisfies_dependency());
    let mut running = BTreeMap::new();
    let mut cancelled = false;
    loop {
        let mut changed = false;
        if !cancelled && control.stopping() {
            cancelled = true;
            changed = true;
            for task in state.tasks.values_mut() {
                if matches!(task.status, TaskStatus::Pending | TaskStatus::Ready) {
                    task.status = TaskStatus::Cancelled;
                    task.error = Some("workflow cancellation requested".to_owned());
                }
            }
        }

        while !cancelled && running.len() < max_parallel {
            let Some(id) = queue.pop().map(str::to_owned) else {
                break;
            };
            changed = true;
            state.tasks.get_mut(&id).expect("known task").status = TaskStatus::Running;
            let inputs = task_inputs(plan, &plan.tasks[&id], &state, &control.directory);
            let checkpoint = checkpoints.remove(&id);
            let task_id = id.clone();
            running.insert(
                id,
                thread::Builder::new().spawn_scoped(scope, move || {
                    run_task(
                        plan,
                        &task_id,
                        control,
                        cache_directory,
                        &inputs?,
                        checkpoint,
                    )
                })?,
            );
        }
        if changed {
            state.save(&control.directory)?;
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
                        &control
                            .directory
                            .join("provenance")
                            .join(format!("{}.json", safe_id(&result.id))),
                        &result.provenance,
                    )?;
                }
                Err(error) => {
                    task_state.status = if control.stopping() {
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
            state.save(&control.directory)?;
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
            state.save(&control.directory)?;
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
            && previous.outputs.keys().eq(task.definition.outputs.keys())
            && previous
                .outputs
                .values()
                .all(|record| verified_path(record, run_directory).is_some());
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
    control: &RunControl<'_>,
    cache_directory: Option<&Path>,
    inputs: &[StagedInput],
    saved_checkpoint: Option<SavedCheckpoint>,
) -> Result<TaskResult> {
    let task = &plan.tasks[id];
    validate_native_compatibility(task)?;
    let task_directory = control.directory.join("tasks").join(safe_id(id));
    fs::create_dir_all(&task_directory)?;
    let signature_inputs = inputs
        .iter()
        .map(|input| (input.name.clone(), input.artifact.digest.clone()))
        .collect();
    let signature = execution_signature(plan, task, &signature_inputs)?;
    let mut checkpoint = saved_checkpoint
        .filter(|saved| saved.signature == signature)
        .map(|saved| saved.artifact);
    let mut attempts = Vec::new();

    for attempt in 1..=task.definition.retry.max_attempts {
        ensure!(!control.stopping(), "workflow cancellation requested");
        let attempt_directory =
            temporary_directory(&task_directory, &format!("attempt-{attempt}-"))?.keep();
        let work = attempt_directory.join("work");
        fs::create_dir(&work)?;
        if let Some(gather) = &task.gather {
            fs::create_dir_all(work.join(&gather.into))?;
        }
        stage_inputs(inputs, &work)?;
        if attempt == 1
            && task.definition.cache.enabled
            && let Some(cache) = cache_directory
            && restore_cache(task, &work, cache, &signature)?
        {
            let outputs = collect_outputs(task, &control.directory, &work)?;
            let provenance = provenance(plan, task, &signature_inputs, &outputs, &signature);
            return Ok(TaskResult {
                id: id.to_owned(),
                status: TaskStatus::Cached,
                attempts,
                signature,
                outputs,
                error: None,
                provenance,
            });
        }

        let command = if let Some(policy) = &task.definition.checkpoint
            && !policy.resume_command.is_empty()
            && let Some(saved) = &checkpoint
            && let Some(source) = verified_path(saved, &control.directory)
        {
            let staged = work.join(&policy.path);
            copy_artifact(&source, &staged)?;
            if hash_path(&staged)? == (saved.digest.clone(), saved.size) {
                &policy.resume_command
            } else {
                bail!("checkpoint changed before staging");
            }
        } else {
            &task.definition.command
        };
        let started_at_ms = now_ms();
        let outcome = run_command(
            plan,
            task,
            command,
            &work,
            &attempt_directory,
            control,
            attempt,
        );
        checkpoint = task
            .definition
            .checkpoint
            .as_ref()
            .and_then(|policy| output_record(&control.directory, &work, &policy.path).ok());
        let (exit_code, error, retryable) = match outcome {
            Ok(0) => match collect_outputs(task, &control.directory, &work) {
                Ok(outputs) => {
                    attempts.push(AttemptRecord {
                        attempt,
                        started_at_ms,
                        finished_at_ms: now_ms(),
                        exit_code: Some(0),
                        error: None,
                        checkpoint,
                    });
                    let provenance =
                        provenance(plan, task, &signature_inputs, &outputs, &signature);
                    if task.definition.cache.enabled
                        && let Some(cache) = cache_directory
                    {
                        publish_cache(task, &work, cache, &signature, &outputs, &provenance)?;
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
                Err(error) => (Some(0), format!("{error:#}"), false),
            },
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
        attempts.push(AttemptRecord {
            attempt,
            started_at_ms,
            finished_at_ms: now_ms(),
            exit_code,
            error: Some(error),
            checkpoint: checkpoint.clone(),
        });
        if !retryable || attempt == task.definition.retry.max_attempts || control.stopping() {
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
        while backoff.elapsed() < delay && !control.stopping() {
            thread::sleep(
                delay
                    .saturating_sub(backoff.elapsed())
                    .min(Duration::from_millis(50)),
            );
        }
        if control.stopping() {
            break;
        }
    }
    let error = attempts.last().and_then(|attempt| attempt.error.clone());
    let outputs = BTreeMap::new();
    let provenance = provenance(plan, task, &signature_inputs, &outputs, &signature);
    Ok(TaskResult {
        id: id.to_owned(),
        status: if control.stopping() {
            TaskStatus::Cancelled
        } else {
            TaskStatus::Failed
        },
        attempts,
        signature,
        outputs,
        error,
        provenance,
    })
}

fn run_command(
    plan: &WorkflowPlan,
    task: &PlannedTask,
    command: &[String],
    work_directory: &Path,
    task_directory: &Path,
    control: &RunControl<'_>,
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
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        process.process_group(0);
    }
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
    ensure!(!control.stopping(), "workflow cancellation requested");
    let mut child = process
        .spawn()
        .with_context(|| format!("starting {:?}", expanded[0]))?;
    loop {
        if control.stopping() {
            stop_child(&mut child)?;
            bail!("workflow cancellation requested");
        }
        match child.try_wait() {
            Ok(Some(status)) => return Ok(status.code().unwrap_or(128)),
            Ok(None) => {}
            Err(error) => {
                stop_child(&mut child)?;
                return Err(error).context("waiting for workflow task");
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn stop_child(child: &mut Child) -> Result<()> {
    #[cfg(unix)]
    {
        // SAFETY: the unreaped child started a new group with its own PID as ID.
        if unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) } != 0 {
            let _ = child.kill();
        }
    }
    #[cfg(not(unix))]
    let _ = child.kill();
    child.wait().context("reaping stopped workflow task")?;
    Ok(())
}

struct StagedInput {
    name: String,
    destination: PathBuf,
    source: PathBuf,
    artifact: ArtifactRecord,
}

fn task_inputs(
    plan: &WorkflowPlan,
    task: &PlannedTask,
    state: &WorkflowRunState,
    run_directory: &Path,
) -> Result<Vec<StagedInput>> {
    let mut inputs = Vec::new();
    let published = |task: &str, output: &str| -> Result<_> {
        let record = state.tasks[task]
            .outputs
            .get(output)
            .with_context(|| format!("dependency {task:?} did not publish output {output:?}"))?;
        Ok((artifact_below(run_directory, &record.path)?, record.clone()))
    };
    for (destination, binding) in &task.inputs {
        let (source, artifact) = match binding {
            InputBinding::Workflow { artifact } => (
                plan.source_directory
                    .join(&plan.workflow.inputs[artifact].path),
                state.input_artifacts[artifact].clone(),
            ),
            InputBinding::Task { task, output } => published(task, output)?,
        };
        inputs.push(StagedInput {
            name: destination.clone(),
            destination: PathBuf::from(destination),
            source,
            artifact,
        });
    }
    if let Some(gather) = &task.gather {
        for source_task in &gather.tasks {
            if !plan.tasks[source_task].enabled {
                continue;
            }
            let output_path = &plan.tasks[source_task].definition.outputs[&gather.output];
            let file_name = Path::new(output_path)
                .file_name()
                .context("gather output has no file name")?;
            let (source, artifact) = published(source_task, &gather.output)?;
            inputs.push(StagedInput {
                name: format!("{}:{source_task}", gather.into),
                destination: Path::new(&gather.into)
                    .join(safe_id(source_task))
                    .join(file_name),
                source,
                artifact,
            });
        }
    }
    Ok(inputs)
}

fn stage_inputs(inputs: &[StagedInput], work: &Path) -> Result<()> {
    for input in inputs {
        copy_artifact(&input.source, &work.join(&input.destination))?;
    }
    for input in inputs {
        let destination = work.join(&input.destination);
        let (digest, size) = hash_path(&destination)?;
        ensure!(
            digest == input.artifact.digest && size == input.artifact.size,
            "input {:?} changed before staging",
            input.name
        );
    }
    Ok(())
}

fn collect_outputs(
    task: &PlannedTask,
    run_directory: &Path,
    work: &Path,
) -> Result<BTreeMap<String, ArtifactRecord>> {
    task.definition
        .outputs
        .iter()
        .map(|(name, relative)| {
            let record = output_record(run_directory, work, relative).with_context(|| {
                format!(
                    "task {:?} did not publish output {name:?} at {relative:?}",
                    task.id
                )
            })?;
            Ok((name.clone(), record))
        })
        .collect()
}

fn output_record(run_directory: &Path, work: &Path, relative: &str) -> Result<ArtifactRecord> {
    let path = artifact_below(work, relative)?;
    let path_in_run = path
        .strip_prefix(run_directory)?
        .to_str()
        .context("artifact path is not UTF-8")?;
    artifact_record(&path, path_in_run)
}

fn artifact_below(root: &Path, relative: &str) -> Result<PathBuf> {
    let mut path = root.to_owned();
    for component in Path::new(relative).components() {
        let std::path::Component::Normal(segment) = component else {
            bail!("invalid artifact path {relative:?}");
        };
        path.push(segment);
        let metadata = path
            .symlink_metadata()
            .with_context(|| format!("reading metadata for {}", path.display()))?;
        ensure!(
            !metadata.is_symlink(),
            "symbolic links are not valid artifacts: {}",
            path.display()
        );
    }
    ensure!(path != root, "empty artifact path");
    Ok(path)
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
    let temporary = temporary_directory(cache_directory, ".cache-")?;
    fs::create_dir(temporary.path().join("outputs"))?;
    for (name, relative) in &task.definition.outputs {
        copy_artifact(
            &work_directory.join(relative),
            &temporary.path().join("outputs").join(safe_id(name)),
        )?;
    }
    let manifest = CacheManifest {
        signature: signature.to_owned(),
        outputs: outputs.clone(),
        provenance: provenance.clone(),
    };
    write_json_atomic(&temporary.path().join("manifest.json"), &manifest)?;
    match fs::rename(temporary.path(), &final_path) {
        Ok(()) => Ok(()),
        Err(_) if final_path.exists() => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn temporary_directory(parent: &Path, prefix: &str) -> Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o777));
    }
    Ok(builder.tempdir_in(parent)?)
}

fn verified_path(record: &ArtifactRecord, run_directory: &Path) -> Option<PathBuf> {
    let path = artifact_below(run_directory, &record.path).ok()?;
    let (digest, size) = hash_path(&path).ok()?;
    (digest == record.digest && size == record.size).then_some(path)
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

pub fn expand(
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

pub fn safe_id(value: &str) -> String {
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
    fn staging_rejects_bytes_that_differ_from_the_committed_input() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source");
        let work = directory.path().join("work");
        fs::create_dir(&work).unwrap();
        fs::write(&source, "original").unwrap();
        let artifact = artifact_record(&source, "source").unwrap();
        fs::write(&source, "modified").unwrap();
        let error = stage_inputs(
            &[StagedInput {
                name: "data".into(),
                destination: "data".into(),
                source,
                artifact,
            }],
            &work,
        )
        .unwrap_err();
        assert!(error.to_string().contains("changed before staging"));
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
                .join("second")
                .join(&second.tasks["cached"].outputs["result"].path)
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
            if let Ok(state) = WorkflowRunState::load(&run_directory)
                && state.tasks["slow"].status == TaskStatus::Running
            {
                break;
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
