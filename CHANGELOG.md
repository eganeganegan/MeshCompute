# Changelog

## Unreleased

### Security

- Require serde_json 1.0.157 across the workspace and fuzz targets and Wasmtime 36.0.25 for the optional WebAssembly backend to address 14 RustSec advisories.

### Added

- Run file arrays with `mesh optimize` and optionally restrict placement to sampled matches from `mesh verify`. Explicit worker probes expose native program paths, policy and content hashes.
- Install user-local binaries and pair trusted workers with `mesh init`, `mesh invite` and `mesh join`. Use `--interactive` to protect local battery and thermal headroom.

### Fixed

- Allow Python clients to pass raw collective descriptors without colliding with the internal request operation argument.

- Isolate local workflow attempts so retries and resumed runs cannot publish stale outputs. Stage verified inputs, resolve downstream artifacts from committed state, and carry only verified application checkpoints.
- Reject concurrent drivers for the same local workflow run directory. On macOS and Linux, `cancel`, Ctrl-C, and SIGTERM stop active task process groups. Buffer atomic state and provenance writes to reduce filesystem overhead.
- Explicitly release controller and maintenance ownership locks before closing their descriptors, so concurrent child creation cannot retain a stopped runtime's lock.
- Keep numerical test sockets reserved through collective admission instead of releasing and rebinding ephemeral ports, preventing intermittent address-in-use failures.

- Update vulnerable SQLite, Wasmtime, TLS, PyO3 and terminal dependency versions; minimum Rust is now 1.89. Fix native backend supervision when a child does not read stdin.

- Graceful collective close keeps rank zero alive until its coordinator sends every peer close reply, preventing disconnect failures in short-lived language clients.

### Added

- Standalone AutoDock Vina screening application with hashed inputs, adaptive batching, per-ligand recovery, ranked pose artifacts, and public c-Abl validation and benchmark drivers.
- Standalone GROMACS ensemble application with independent replicas, temperature sweeps, lambda windows, checkpoint recovery, distributed dihedral analysis, and exploratory adaptive allocation.
- README demo screenshots of the runtime dashboard and a completed Monte Carlo workflow.
- Standalone optical-digits application for distributed feature extraction, hyperparameter trials, prediction and ensembling, with optional Apple MLX and PyTorch MPS trials. Add synchronous PyTorch CPU reference experiments for sample-weighted gradient accumulation, all-reduce and overlap.

- Require mutual TLS and managed per-principal credentials for remote controllers, with enrolled worker identities, expiry, live revocation/rotation, role permissions and explicit controller/worker command grants. HTTPS workers require a persistent identity and private execution policy.
- Bound global connections, RPC rates, artifact transfers, authoritative storage and outstanding tasks. Give every distributed task a private working directory and a worker-local duration cap. Harden local Linux container flags and cleanup; retain explicit trusted-native and single-pool data boundaries.
- Offline lock-protected SQLite/artifact backup and verified restore, security threat model and deployment/upgrade procedures, dependency-audit and parser-fuzz CI, and deterministic release packaging with optional external SSH signatures.

- Shared authenticated Rust client, optional PyO3 Python 1.0 package, Julia 1.0 package, versioned asynchronous C ABI and C++17 RAII wrappers for tasks, artifacts, workflows, communication and distributed arrays.
- Explicit hash-verified Python/Julia deployments, ordered maps/job arrays, resumable client-driven DAGs, cross-language failure/ownership tests and binding overhead benchmarks.
- Authenticated runtime monitoring and administration commands with JSON, bounded durable task traces, scheduler decisions, live fenced log prefixes, configurable retention and Prometheus export.
- Optional Ratatui terminal and lightweight dark Axum/SSE dashboard with real worker telemetry, resource reservations, queue/history, timelines, local workflow DAGs, cache/network counters and explicit unavailable metrics.
- Bounded structured runtime diagnostics and opt-in sampled OpenTelemetry task spans; default builds remain independent of UI and accelerator SDK dependencies.

- Distributed vectors, matrices and tensors with capacity-weighted block/tiled ownership, explicit redistribution and precision, host or copied Metal residency, and bounded asynchronous failure semantics.
- CPU elementwise operations, reductions, norms, dot/matrix-vector products, rectangular SUMMA, transpose, CG/Jacobi solvers, deterministic Monte Carlo, direct N-body and histogram algorithms.
- Reproducible numerical validation and strong/weak scaling, MPI/BLAS, staging and optimization experiments with measured data-plane traffic and explicit convergence/error reports.

- Fixed worker groups, explicit rank/session admission, isolated communicators, asynchronous tagged point to point messages, finite deadlines, cancellation and group-wide failure termination.
- Separate mutually authenticated TLS control and direct peer bulk planes, portable dense integer/floating tensors with explicit endianness, all eight CPU collectives, tree/ring/recursive doubling/domain hierarchy algorithms, and optional copied Metal private-memory staging.
- Multi-process correctness/failure tests and reproducible latency, bandwidth, scaling, serialization, staging and Open MPI comparison harnesses, including mixed ARM64/x86-64 LAN verification.

- Unprivileged, versioned CPU/GPU utilization, frequency, thermal, battery, source, power-domain and memory-pressure telemetry with explicit measured/estimated/unavailable provenance and uncertainty.
- Opt-in live completion-time, energy, balanced, battery-preservation and thermal-avoidance scheduling with CPU reserves, battery/GPU protections, thermal cooldown, sustained execution adaptation, stable placement and adaptive assignment batch limits.
- Controlled energy/thermal collection and trace-replay benchmarks covering cold/sustained throughput, degradation, instrumented energy, responsiveness proxies and scheduling stability without fabricating missing energy measurements.

- Versioned computational performance observations covering task shape, artifacts, hardware, backend, allocations, queue/staging/execution/output timing, memory, thermal, power, and utilization telemetry.
- Lightweight online calibration, historical-average, EWMA, input-size, hardware-feature, and uncertainty-aware predictors with drift adaptation and bounded exploration of unfamiliar worker/backend combinations.
- Leakage-resistant predictive scheduling evaluation against FIFO, weighted round-robin, least-loaded, and oracle policies, including synthetic cold-start/drift workloads and a real Apple M4 loopback dataset fixture.

- Backend ABI v1 with capability discovery, compatibility, resource estimation, artifact preparation, execution, cancellation, result collection, and performance reports, kept separate from controller orchestration and scheduling policy.
- Strict macOS ARM64 and Linux ARM64/x86-64 native binary validation, digest-pinned Linux container execution with explicit mounts and no implicit Metal access, and a bounded no-import Wasmtime portable ABI.
- An opt-in executable Metal backend, independently gated CUDA/HIP/OpenCL extension points, exact-contract multi-implementation scheduling, and CPU/Metal reference implementations for vector addition, reduction, matrix multiplication, Monte Carlo integration, and N-body forces.

- A versioned general-purpose YAML DAG engine with scatter/gather, parameter sweeps, conditions, retries, checkpoints, durable recovery, provenance, explicit result caching, CLI inspection and visualization, five runnable workflow examples, and a scheduling scalability benchmark.
- Per-attempt execution leases and execution IDs, worker health and drain states, fenced report receipts, and crash recovery with persisted retry backoff.
- Periodic verified application checkpoints with native resume commands and explicit portability rules.
- Worker drain, restore, and removal commands, graceful signal handling, optional low-battery draining, and a process fault-injection harness.

- Content-addressed SHA-256 artifacts covering files, directory manifests, executables, workflow metadata, checkpoints, and task-result manifests, with chunked streaming, resumable partials, integrity verification, atomic publication, deduplication, and configurable raw or RLE transfer encoding.
- Bounded worker-local LRU caches with pinning, garbage collection, concurrent access, inventory and transfer metrics, safe isolated task staging, declared output collection, and persisted artifact results.
- Data-locality prediction incorporating cached bytes and artifact counts, measured bandwidth and latency, and existing transfer pressure, including placement where a slower cached worker wins.

- A controller-independent deterministic scheduling engine with FIFO, round-robin, weighted round-robin, least-loaded, bin-packing, predicted-completion, priority, conservative-backfill, and aging policies with placement explanations.
- Bounded lazy job-array submission with configurable concurrency, per-member retry, progress aggregation, and partial terminal results.
- A seeded discrete-event policy simulator covering heterogeneous performance, network delay, failures, contention, burst arrivals, dynamic workers, and scheduling overhead, with reproducible comparison metrics.

- Hardware inventory for Apple Silicon and Linux, including GPU backend and memory discovery, CPU topology, software, interfaces, power, and thermal telemetry.
- Persisted CPU, memory, GPU, and exclusive-resource reservations, with configurable worker concurrency, placement labels, and optional Linux cgroup v2 enforcement.
- Opt-in worker calibration for integer, floating-point, memory copy, storage write, and controller-path network throughput.

- A Tokio and Tonic controller with SQLite job, result, and worker persistence.
- A worker daemon with lease renewal, native subprocess execution, bounded logs, cancellation, and reconnect handling.
- The unified `mesh` CLI, a versioned Protobuf API, role credentials, and TLS configuration for remote clusters.
- Process-level integration tests for multiple workers, concurrent submission, cancellation, invalid requests, worker loss, and controller restart.

- A Rust workspace with separate hardware discovery and worker command crates.
- `mesh-worker inspect`, a versioned JSON report of executable platform, available CPU parallelism, and total system memory when visible.
- Unit tests for Linux memory decoding and CLI integration tests for inspection and command handling.
- A native CI matrix, architecture decisions, contribution guide, and security policy.
