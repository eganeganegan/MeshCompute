# MeshCompute

*** please note that this was just a fun personal project and I don't expect to ever use this***

MeshCompute is a Rust project for bringing different, or heterogenous, machines for scientific and general-purpose batch computing. Its design uses explicit platform and backend compatibility to place work on macOS and Linux across CPU architectures and accelerator vendors.

MeshCompute runs native batch commands on registered macOS and Linux workers. The controller persists its worker registry, queue, jobs, and results in SQLite. The worker also provides a local hardware inspection command.

## Try a folder of jobs

From a trusted checkout on Apple Silicon or GNU/Linux x86-64 or arm64 with
Rust 1.89+, a C toolchain, Python 3.10+ and OpenSSL, run

```sh
python3 tools/install.py --source
export PATH="$HOME/.local/bin:$PWD/examples/personal:$PATH"
mesh init --allow "$(command -v mesh-demo)"
```

Leave that terminal open. In a second terminal at the repository root run

```sh
export PATH="$HOME/.local/bin:$PATH"
mesh nodes
mesh optimize --array examples/personal/inputs/*.dat -- mesh-demo '{input}'
mesh verify --reference mac --array examples/personal/inputs/*.dat -- mesh-demo '{input}'
mesh optimize --verified-only --array examples/personal/inputs/*.dat -- mesh-demo '{input}'
```

Expect six files containing 1, 4, 9, 16, 25 and 36 and a manifest with job IDs.
Verification is optional and repeats work. Use side-effect-free programs.
If a probe is missing, check PATH and --allow on the worker. If a worker drops
out, keep optimize open for a bounded retry. For a Mac/Linux pool **start with
the [two-machine setup](docs/personal.md)** so the controller has a LAN DNS
name and both program paths. The guide covers pairing, sample output, removal
and recovery.

## Demo

See two workers, their resource usage, and the state of each job in the [runtime dashboard](docs/design/runtime-monitoring.md#optional-interfaces).

![MeshCompute dashboard with two online workers and queued, running, and completed jobs](docs/images/runtime-dashboard.png)

The dashboard also shows a job execution timeline and a workflow graph. Five simulation tasks feed a summary task in the [Monte Carlo parameter sweep](examples/workflows/monte-carlo-sweep.yaml).

![Job execution timeline alongside the Monte Carlo workflow graph, with five seed runs linked to one summary task](docs/images/workflow-dashboard.png)

## Run a local cluster

Install Rust 1.89 or newer and a C toolchain for the bundled SQLite dependency. The Protobuf build uses a bundled compiler.

```sh
cargo build --locked --workspace
export MESH_OPERATOR_TOKEN=$(openssl rand -hex 32)
export MESH_WORKER_TOKEN=$(openssl rand -hex 32)

target/debug/mesh controller start --db mesh.db &
target/debug/mesh worker start --controller http://127.0.0.1:50051 --name first &
target/debug/mesh worker start --controller http://127.0.0.1:50051 --name second &

target/debug/mesh nodes
target/debug/mesh submit -- echo "hello"
target/debug/mesh jobs
```

Wait for both workers to appear online in `mesh nodes`. Use the ID printed by `mesh submit` with `mesh inspect JOB_ID`, `mesh logs JOB_ID`, or `mesh cancel JOB_ID`. Stop the background services when finished.

Commands run under the worker's OS account. Use dedicated workers within a trusted cluster. Remote controllers require mutual TLS, individual managed credentials and enrolled workers; HTTPS workers require a local execution policy. Read the [threat model](docs/design/security.md) and [operations procedures](docs/operations.md). See the [runtime guide](docs/design/native-runtime.md) for setup, job states, and restart behavior.

For local discovery, run `cargo run --locked --quiet -p mesh-worker -- inspect`. See the [field and exit status contract](docs/design/worker-inspection.md).

## Resource requests

```sh
mesh submit --cpus 4 --mem 8G -- /opt/mesh/bin/simulate
mesh submit --gpu 1 --backend metal -- /opt/mesh/bin/metal-solver
mesh submit --arch arm64 -- /opt/mesh/bin/simulate
mesh submit --requires gromacs -- gmx --version
```

Use the [hardware and resources guide](docs/design/hardware-resources.md) for inventory, worker concurrency, calibration, and Linux enforcement.

Opt in to [energy and thermal scheduling](docs/design/energy-thermal-scheduling.md) with `mesh controller start --scheduling-config examples/energy/interactive.json`. It supports five optimization modes, CPU reservations, battery/GPU rules, thermal admission pauses and sustained-performance adaptation. Inspect unprivileged runtime readings with `mesh-worker telemetry --interval-ms 1000 --samples 10`; unavailable energy stays unknown. See the [controlled research protocol](docs/benchmarks/energy-thermal.md) for policy comparisons and instrumentation limits.

## Artifacts and distributed caches

```sh
digest=$(target/debug/mesh artifact put ./large-input.dat | jq -r .digest)
target/debug/mesh submit --input "$digest=inputs/data" --output results.json \
  -- solver inputs/data results.json
target/debug/mesh artifact inventory
```

Uploads and downloads are chunked, resumable, integrity-checked, and atomically published. Workers maintain bounded LRU caches and stage inputs in isolated work directories. Directory inputs use manifests instead of archive extraction. See the [artifact guide](docs/design/artifacts.md).

## Fault tolerance and worker maintenance

```sh
mesh submit --attempts 3 --retry-exit-codes 75 -- /opt/mesh/bin/simulation
mesh worker drain WORKER_ID
mesh worker restore WORKER_ID
```

Retries can execute the same native command more than once. Mesh accepts one terminal outcome per job and fences stale attempts. Applications can publish verified restart files for later attempts. See the [fault tolerance guide](docs/design/fault-tolerance.md) for checkpoint setup, recovery behavior, and fault injection.

## Scheduling and job arrays

The policy library provides FIFO, round-robin, weighted round-robin, least-loaded, resource-aware bin packing, earliest predicted completion, priority, conservative backfilling, and aging. Compare them with a deterministic discrete-event workload:

```sh
mesh scheduler compare --seed 7 --workload-seed 1 --tasks 10000
mesh scheduler evaluate --dataset synthetic --workload-seed 7 --tasks 10000
mesh submit --array inputs/*.dat --array-concurrency 32 --attempts 3 -- program '{input}'
```

Array members are materialized lazily with bounded concurrency and reported individually. The online model combines calibration, history, EWMA, lightweight regressions, uncertainty, and controlled exploration. See the [scheduling design](docs/design/scheduling.md) and [performance-modeling guide](docs/design/performance-modeling.md) for policy assumptions, simulator and evaluator metrics, model limitations, and array lifecycle details.

## Execution backends

`mesh-backend` provides versioned native, digest-pinned Linux container, and bounded Wasmtime CPU execution. The optional `metal` feature adds the first custom accelerator backend and five numerically specified CPU/Metal reference workloads. CUDA, HIP/ROCm, and OpenCL are independent feature-gated extension points and are not advertised until their runtime adapters are implemented and validate a usable device.

```sh
cargo test --locked -p mesh-backend
cargo test --locked -p mesh-backend --features metal
cargo run --locked --release -p mesh-backend --bin mesh-backend-bench -- 4096
cargo run --locked --release -p mesh-backend --features metal \
  --bin mesh-backend-bench -- 4096 --metal
```

See the [execution backend guide](docs/design/execution-backends.md) for the backend ABI, portable host restrictions, memory ownership, synchronization, numerical contracts, and extension process.

## Collective communication

`mesh-collective` provides fixed worker groups, ranked communicators, asynchronous
tagged messages and eight CPU collectives over separate TCP/TLS control and peer
data planes. It includes tree, ring, recursive doubling and domain hierarchy
algorithms, portable tensors, bounded failure termination and optional Metal staging.

```sh
cargo test --locked -p mesh-collective
cargo build --locked --release -p mesh-collective
python3 docs/benchmarks/collectives/run.py --binary target/release/mesh-collective \
  --ranks 2 4 --elements 1 128 8192 131072 --iterations 20 --warmup 5 \
  --power-state ac-default --output /tmp/mesh-collectives.json
```

See the [communication contract](docs/design/collectives.md) for launching native
workers, membership and numerical behavior, and the
[benchmark guide](docs/benchmarks/collectives/README.md) for MPI comparisons and
mixed ARM64/x86-64 TLS LAN verification. The [measured results](docs/benchmarks/collectives/RESULTS.md) include raw samples and validation records.

## Molecular virtual screening

The standalone AutoDock Vina application runs reproducible, recoverable CPU screens on macOS ARM64 and Linux x86-64 workers. See the [screening guide](apps/molecular-screening/README.md).

## Ensemble molecular dynamics

The standalone GROMACS application runs independent trajectories, temperature and lambda ensembles, checkpoint recovery, and distributed conformational analysis. See the [MD ensemble guide](apps/md-ensemble/README.md).

## Development

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

The CI matrix is configured for Apple Silicon macOS, x86-64 Linux, and ARM64 Linux. See the [architecture](ARCHITECTURE.md), [contribution guide](CONTRIBUTING.md), and [security policy](SECURITY.md).

MeshCompute is licensed under the [MIT License](LICENSE).

## Distributed numerical computing

Build capacity-weighted dense arrays and numerical algorithms on fixed worker groups:

```sh
cargo build --locked --release -p mesh-numerics
python3 docs/benchmarks/numerics/run.py --binary target/release/mesh-numerics \
  --suite validation --ranks 1 2 4 --reference \
  --power-state recorded-local-condition --output /tmp/numerics.json
```

The reference check requires NumPy/SciPy. Library and executable builds do not.
Use [the numerical contract](docs/design/distributed-numerics.md) for ownership,
precision, SUMMA, iterative solvers and fail-stop behavior, and
[the measurement guide](docs/benchmarks/numerics/README.md) for MPI, scaling and
mixed-architecture runs. Metal private-buffer residency is optional and uses
copied CPU staging; accelerator compute kernels are not part of this milestone.

## Language interfaces

[Python, Julia, C and C++ installation and examples](bindings/README.md) provide authenticated cluster clients, asynchronous tasks, artifacts, explicit deployments, resumable distributed workflows and collective numerical arrays. See the [compatibility and ownership contract](docs/design/language-interfaces.md).

## Runtime monitoring

Use `mesh monitor --help` for JSON cluster status, worker/resource inspection, queues, history, live logs, performance statistics, scheduler explanations and administration. Build `mesh` with `--features web,tui` for the lightweight dashboard (`mesh monitor web`) and Ratatui interface (`mesh monitor tui`). See [runtime monitoring](docs/design/runtime-monitoring.md) for authenticated access, metrics, optional OpenTelemetry, retention bounds and validation.

## Distributed machine learning example

The [optical-digits application](apps/distributed-ml/README.md) runs independent models and inference over heterogeneous workers. It also compares sample-weighted synchronous CPU training with a single-machine PyTorch baseline. See the [benchmark procedure](docs/benchmarks/distributed-ml.md).
