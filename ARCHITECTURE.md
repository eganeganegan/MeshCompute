# Architecture

## Current workspace

| Component | Responsibility |
| --- | --- |
| `mesh` | Controller, SQLite state, worker daemon, subprocess execution, and operator CLI. |
| `mesh-client` | Shared authenticated operator RPCs, artifact transfers and resumable client-side distributed workflow driving; no worker placement policy. |
| `mesh-ffi` | Asynchronous C ABI v1 and shared handle engine for tasks, communication and numerical arrays; called by Julia/C/C++ and PyO3. |
| `mesh-python` | Optional abi3 PyO3 extension for the Python package; disabled in default SDK-free builds. |
| `mesh-artifact` | Streaming SHA-256 artifact stores, bounded caches, manifests, and safe task staging. |
| `mesh-collective` | Fixed worker groups, separate TCP/TLS control and bulk planes, portable tensors, CPU collectives, explicit device staging and fail-stop group semantics. |
| `mesh-numerics` | Capacity-weighted dense arrays, explicit ownership/precision/residency, async CPU numerical algorithms and SUMMA/iterative solver entry point atop fixed groups. |
| `mesh-backend` | Versioned native, container, portable Wasmtime, and feature-gated accelerator execution backends plus reference numerical workloads. |
| `mesh-protocol` | Versioned `mesh.v1` Protobuf definitions and generated Tonic services. |
| `mesh-scheduler` | Deterministic heterogeneous scheduling policies, online performance prediction, energy/thermal policy and sustained adaptation, controlled exploration, lazy job arrays, and simulation/evaluation. |
| `mesh-workflow` | Versioned DAG specifications, expansion, single-driver native execution, isolated attempt workspaces, committed artifact records, provenance, recovery, and opt-in caching. |
| `mesh-hardware` | Probe platform, CPU, memory, accelerators, executables, network, power, and thermal state. Collect versioned unprivileged runtime telemetry. Run local calibration. |
| `mesh-worker` | Expose local discovery as a versioned JSON record through `mesh-worker inspect`. |

```mermaid
flowchart TD
    Operator["Operator CLI"] -->|"Submit, inspect, cancel via gRPC"| Controller["Controller"]
    Worker["Worker daemon"] -->|"Register, heartbeat, acquire, report via gRPC"| Controller
    Operator -->|"Stream immutable artifacts"| ArtifactStore["Controller artifact store"]
    ArtifactStore -->|"Chunked verified transfers"| Cache["Worker-local cache"]
    Cache -->|"Stage inputs / collect outputs"| Native
    Controller -->|"Persist workers, jobs, and results"| SQLite["SQLite"]
    Worker -->|"Launch and supervise"| Native["Native subprocess group"]
```

### Control plane and execution

- Tokio and Tonic serve authenticated operator and worker APIs. Worker IDs derive from private per-worker keys. A session nonce identifies a running daemon and fences another daemon using the same identity.
- The worker connects outbound and acquires tasks up to its configured concurrency. The controller checks platform, CPU, memory, GPU, executable, label, and exclusivity requirements. For artifact inputs, it compares eligible workers by estimated compute and transfer time. It persists reservations with the attempt. Commands use the worker's installed ABI.
- SQLite in WAL mode holds job state and logs. A single blocking database slot serializes transactions outside the Tokio executor. Acquiring the same assignment and repeating an acknowledged result are safe to retry.
- Artifact bytes remain outside SQLite. A dedicated streaming service writes verified SHA-256 objects atomically, resumes partial uploads, and feeds bounded worker-local LRU caches. Tasks map immutable digests into isolated relative paths and publish declared outputs plus attempt metadata.
- Worker sessions and execution attempts have separate leases. SQLite persists the execution ID, report receipt, and retry eligibility. The worker stops its process group on local expiry. The controller fences result and checkpoint publication by the active session and attempt. Application restart files are verified and selected by platform and backend.
- The [runtime guide](docs/design/native-runtime.md) describes worker enrollment, TLS, and job transitions. The [fault tolerance guide](docs/design/fault-tolerance.md) describes retries, checkpointing, and worker maintenance. The [hardware and resources guide](docs/design/hardware-resources.md) describes discovery, calibration, admission, and optional Linux enforcement.
- The [execution backend guide](docs/design/execution-backends.md) defines backend ABI v1, portable and accelerator isolation, memory ownership, synchronization, numerical contracts, and the extension process. Multi-implementation selection is controller-independent; the existing `mesh.v1` distributed task remains a native command until a later additive wire revision carries workload bundles.

The [runtime monitoring guide](docs/design/runtime-monitoring.md) documents authenticated JSON inspection, bounded transition history and log retention, optional Ratatui and Axum/SSE interfaces, Prometheus export, and sampled OpenTelemetry task spans. The web gateway reads controller state; optional local workflow and benchmark sources are explicitly labeled.

## Planned subsystems

### Data, reproducibility, and security

- Identify immutable inputs and outputs by content digest. Verify them at transfer boundaries and publish output references with the accepted attempt. Use bounded local caches with benefit measured against transfer and recompute cost.
- The artifact, cache, portable Wasm backend, Metal reference backend, and local durable workflow portions are implemented; distributed backend-bundle transport and controller workflow orchestration remain planned.
- The local workflow engine records accepted output paths and hashes in run state. Retries and resubmission get fresh attempt directories, and consumers stage verified copies of the outputs referenced in state. See the [workflow guide](docs/design/workflows.md).
- Workflow definitions should capture dependency edges, input digests, backend constraints, seed and parameters where applicable, and environment provenance. Track the selected backend and toolchain for each attempt. Numerical agreement across backends requires explicit tolerances and validation.
- Remote controllers require mutual TLS, managed expiring/rotatable role credentials and enrolled worker identities. Controller and HTTPS worker execution grants bound native dispatch. The pool remains one trusted data domain; hostile-user ownership and distributed sandbox dispatch are not implemented. See the [security contract](docs/design/security.md) and [operations procedures](docs/operations.md).
- Python/PyO3 and Julia/C/C++ interfaces share the Rust client and request engine. The [language contract](docs/design/language-interfaces.md) defines explicit deployment, ABI ownership, async cancellation and client-driven workflow recovery. Controller-owned workflow orchestration remains planned.
- The optional Axum monitoring gateway uses embedded buildless JavaScript and CSS to avoid a frontend build/runtime dependency.

### Performance envelope

Start with independent batch tasks. Measure dispatch latency, throughput, controller contention, artifact transfer, and scheduling quality before adding complexity. The [collective subsystem](docs/design/collectives.md) provides explicit fixed-membership communication with topology domains and whole-epoch abort. Its direct peer data plane stays off controller RPC paths. Automatic controller gang reservation and distributed workload orchestration remain future integration work.

The [optical-digits application](apps/distributed-ml/README.md) uses native tasks for independent ML, with artifact boundaries around preprocessing, training and inference. Its synchronous reference uses the separate collective transport and sample-count-weighted SGD over a fixed group. See [ADR 0020](docs/adr/0020-standalone-ml-and-weighted-collectives.md).

See the [ADRs](docs/adr/README.md) and [benchmark plan](docs/benchmarks/README.md).
The [scheduling design](docs/design/scheduling.md) defines policy inputs, mathematical assumptions, array bounds, and simulator metrics.
The [performance-modeling design](docs/design/performance-modeling.md) defines versioned observations, online model fallbacks, uncertainty, exploration, and leakage-resistant evaluation.

The [energy and thermal scheduling design](docs/design/energy-thermal-scheduling.md) defines opt-in live placement, explicit power-domain estimates, admission hysteresis, adaptive assignment batches, and physical measurement limits.

The [distributed numerical contract](docs/design/distributed-numerics.md) defines weighted block/tiled ownership, explicit redistribution, precision, staged accelerator residency and fail-stop operations. Numerical payloads use the collective data plane; controller RPC compatibility is unchanged.
