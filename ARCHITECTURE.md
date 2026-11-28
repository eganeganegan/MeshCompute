# Architecture

## Current workspace

| Component | Responsibility |
| --- | --- |
| `mesh` | Controller, SQLite state, worker daemon, subprocess execution, and operator CLI. |
| `mesh-protocol` | Versioned `mesh.v1` Protobuf definitions and generated Tonic services. |
| `mesh-scheduler` | Deterministic heterogeneous scheduling policies, lazy job arrays, and a discrete-event simulator. |
| `mesh-hardware` | Probe platform, CPU, memory, accelerators, executables, network, power, and thermal state. Run local calibration. |
| `mesh-worker` | Expose local discovery as a versioned JSON record through `mesh-worker inspect`. |

```mermaid
flowchart TD
    Operator["Operator CLI"] -->|"Submit, inspect, cancel via gRPC"| Controller["Controller"]
    Worker["Worker daemon"] -->|"Register, heartbeat, acquire, report via gRPC"| Controller
    Controller -->|"Persist workers, jobs, and results"| SQLite["SQLite"]
    Worker -->|"Launch and supervise"| Native["Native subprocess group"]
```

### Control plane and execution

- Tokio and Tonic serve authenticated operator and worker APIs. Worker IDs derive from private per-worker keys. A session nonce identifies a running daemon and fences another daemon using the same identity.
- The worker connects outbound and acquires tasks up to its configured concurrency. The controller selects the oldest queued task that fits platform, CPU, memory, GPU, executable, label, and exclusivity requirements. It persists reservations with the attempt. Commands resolve on the worker's filesystem and use that system's installed ABI.
- SQLite in WAL mode holds job state and logs. A single blocking database slot serializes transactions outside the Tokio executor. Acquiring the same assignment and repeating an acknowledged result are safe to retry.
- A lease fences reports by worker and attempt. When a lease expires, the controller records a lost job or requeues it if the submitter authorized another attempt. A worker also stops its process group on its local lease deadline.
- The [runtime guide](docs/design/native-runtime.md) describes worker enrollment, TLS, and job transitions. The [hardware and resources guide](docs/design/hardware-resources.md) describes discovery, calibration, admission, and optional Linux enforcement.

## Planned subsystems

### Data, reproducibility, and security

- Identify immutable inputs and outputs by content digest. Verify them at transfer boundaries and publish output references with the accepted attempt. Use bounded local caches with benefit measured against transfer and recompute cost.
- Workflow definitions should capture dependency edges, input digests, backend constraints, seed and parameters where applicable, and environment provenance. Track the selected backend and toolchain for each attempt. Numerical agreement across backends requires explicit tolerances and validation.
- Expand current worker and operator authentication with managed enrollment and credential rotation. Keep future artifact access within explicit trust boundaries. Define execution isolation requirements for each new backend.
- Keep PyO3, C ABI, and Axum interfaces downstream of a stable client API. Build the TypeScript monitoring interface once identifiers, state transitions, and telemetry semantics are stable.

### Performance envelope

Start with independent batch tasks. Measure dispatch latency, throughput, controller contention, artifact transfer, and scheduling quality before adding complexity. Collective communication and distributed numerical workloads require topology and failure semantics distinct from independent task dispatch. Keep the collective data plane off controller RPC paths.

See the [ADRs](docs/adr/README.md) and [benchmark plan](docs/benchmarks/README.md).
The [scheduling design](docs/design/scheduling.md) defines policy inputs, mathematical assumptions, array bounds, and simulator metrics.
