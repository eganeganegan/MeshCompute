# Workflow engine

`mesh-workflow` is the general-purpose DAG entry point. It validates a versioned YAML definition, expands scatter and parameter sweeps, discovers ready tasks dynamically, executes native subprocesses with bounded parallelism, propagates immutable artifacts, persists state, and records provenance.

## Commands

```sh
cargo run --locked -p mesh-workflow -- validate examples/workflows/molecular-docking.yaml
cargo run --locked -p mesh-workflow -- visualize examples/workflows/molecular-docking.yaml --format mermaid
cargo run --locked -p mesh-workflow -- submit examples/workflows/molecular-docking.yaml \
  --run-dir /tmp/mesh-docking --cache-dir /tmp/mesh-workflow-cache --max-parallel 4
cargo run --locked -p mesh-workflow -- inspect /tmp/mesh-docking
cargo run --locked -p mesh-workflow -- cancel /tmp/mesh-docking
```

`submit` runs in the foreground. A second process can write the durable cancellation request with `cancel`. Repeating `submit` with the same definition and run directory is a recovery operation: the engine verifies successful output hashes and does not recompute valid completed tasks. It resets interrupted, failed, blocked, cancelled, or hash-invalid tasks and schedules them from the first unsatisfied dependency.

A run directory accepts one `submit` driver at a time. `inspect` and `cancel` remain available while the driver holds the lock. On macOS and Linux, cancellation stops running task process groups. If the driver is hard-killed, an existing subprocess can survive in its previous workspace. Resubmission isolates new attempts from that workspace. Native commands run under the user's account and may repeat external effects on retry.

Every attempt gets a fresh working directory. Declared inputs are restaged and verified against their recorded hashes. On successful exit the driver verifies declared outputs before committing them. Find published outputs through `tasks.<id>.outputs.<name>.path` in `mesh-workflow inspect`; paths are relative to the run directory and can change when a task reruns. Version 1 run state and previously published output paths remain readable. Workspaces and stdout/stderr files remain on disk for diagnosis.

## Format version 1

Artifact references use `workflow:NAME` or `task:TASK:OUTPUT`. Input keys and output values are relative paths inside an isolated task working directory. Commands and explicit environment values may use these templates:

- `${param.NAME}` for workflow, scatter, and sweep parameters;
- `${input.RELATIVE_PATH}` for a staged input;
- `${output.NAME}` for a declared output path;
- `${checkpoint}` for a configured checkpoint path.

Scatter defines one parameter dimension. `sweep` defines any number of dimensions and expands their Cartesian product. When a consumer and producer share expansion parameters, an artifact reference binds the matching producer instance. A gather collects the named output from each enabled producer instance into a separate subdirectory under `into`.

Conditions compare a workflow or expanded task parameter for equality. A false condition records the task as skipped. A gather omits skipped producers. A direct artifact binding to a skipped producer fails because the producer has no committed output. Retry policies bound attempts, exponential backoff, retryable exit codes, and worker-launch errors.

A checkpoint declares its path, format, portability, interval metadata, and optional resume command. The application is responsible for writing a consistent checkpoint. The local driver captures the checkpoint when a command returns and copies verified bytes into the retry before running the resume command. Resubmission can reuse a recorded checkpoint from a failed or cancelled task with the same input and execution signature. A checkpoint whose record or bytes are missing or invalid triggers a fresh command. Checkpoints left in an interrupted task's workspace and legacy work-directory-relative checkpoint records are bypassed. The interval and portability fields are metadata in the local driver.

The native backend clears the inherited environment except for `PATH`, declared variables, `MESH_WORKFLOW_HASH`, `MESH_TASK_ID`, `MESH_ATTEMPT`, and an optional `MESH_RANDOM_SEED`. It rejects symlinks and special files in artifacts. GPU requirements and worker labels fail closed because the local backend advertises neither.

## Provenance and caching

The run state records the workflow definition hash and input artifact hashes. A JSON provenance record per task adds executable and runtime versions, worker architecture, selected backend, seed, expanded parameters, execution signature, and output hashes.

Caching is never automatic. To enable it, a task must set an executable version and:

```yaml
cache:
  enabled: true
  deterministic: true
  tracked_external_state:
    reference_database_release: "2026-11"
```

Do not enable caching for a task that reads the clock, network, mutable database, undeclared filesystem path, device state, or another external source unless that state is represented by an immutable input artifact or `tracked_external_state`. Cache entries are content verified before reuse.

## Validation and performance

Run the workspace checks from `CONTRIBUTING.md` and validate the example definitions. The synthetic benchmark measures plan validation and expansion separately from the same ready queue used in execution. Each task completion updates only its immediate dependants. A failed task follows the same edges to block its descendants.

```sh
cargo run --locked --release -p mesh-workflow -- benchmark --tasks 10000 --width 100 \
  > /tmp/mesh-workflow-benchmark.json
cargo run --locked --release -p mesh-workflow -- benchmark --tasks 80 --width 8 --execute \
  > /tmp/mesh-workflow-execution-benchmark.json
```

The execution benchmark adds native process launch and polling, log and provenance creation, and durable state writes. It runs the binary's version command for each task in a fresh temporary directory. Record the source revision, command, JSON output, compiler, operating system, CPU, memory, filesystem, and power state.

See the [Linux Mint measurements](../benchmarks/workflow-dag.md) for the measured overhead and verification details.

Attempt setup copies inputs and hashes the staged bytes for each attempt. The execution benchmark has no input or output artifacts. For data-heavy tasks, account for repeated copies and disk space for prior workspaces.
