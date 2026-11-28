# Architecture

## Current workspace

| Component | Responsibility |
| --- | --- |
| `mesh-hardware` | Discover CPU parallelism, executable platform, and system memory through native facilities. |
| `mesh-worker` | Expose local discovery as a versioned JSON record through `mesh-worker inspect`. |

The worker depends on discovery. Add controller, protocol, execution, or storage crates when their first callers and tests land.

## Planned cluster architecture

```mermaid
flowchart TD
    Client["CLI and language clients"] -->|"Submit and query"| Controller["Controller"]
    Controller -->|"Commit task and lease state"| SQLite["SQLite"]
    Worker["Worker daemon"] -->|"Register, renew and report via gRPC"| Controller
    Worker -->|"Read inputs and publish outputs"| Artifacts["Artifact store"]
    Worker -->|"Run compatible tasks"| Backend["Native, Wasm or GPU backend"]
    Telemetry["Telemetry and monitoring"] -->|"Read metrics and state"| Controller
```

### Control plane and execution

- The controller will own worker registration, liveness, task state, and lease fencing. Tokio and Tonic will serve a versioned Protobuf API. SQLite will hold the initial single-controller state. Keep database operations off Tokio networking threads.
- Workers will connect outbound for registration, work acquisition, and result reporting. Start with bounded in-flight work, backoff on saturated or disconnected controllers, and short database transactions. Keep artifact bytes off the lease and heartbeat paths.
- The scheduler will filter on backend, OS, architecture, ABI, device capability, and resource constraints before scoring eligible workers. Add locality and measured performance estimates after basic scheduling is observable.
- Native workloads will use Rust-managed subprocesses and explicit executable artifacts. Use argument vectors, bounded logs, cancellation, and explicit environment policy. Portable CPU workloads will use Wasmtime with explicit resource and host-access limits. Build and probe Metal, CUDA, and HIP backends independently.
- Persist attempt identities with leases. Lease expiry permits retry and can cause duplicate execution. Fence stale attempts at completion and document the implications for workloads with external side effects.

### Data, reproducibility, and security

- Identify immutable inputs and outputs by content digest. Verify them at transfer boundaries and publish output references with the accepted attempt. Use bounded local caches with benefit measured against transfer and recompute cost.
- Workflow definitions should capture dependency edges, input digests, backend constraints, seed and parameters where applicable, and environment provenance. Track the selected backend and toolchain for each attempt. Numerical agreement across backends requires explicit tolerances and validation.
- Authenticate workers and clients before allowing network submission or remote execution. Keep controller, worker enrollment, and artifact access within explicit trust boundaries. Document the execution isolation assumptions of each backend before enabling it.
- Keep PyO3, C ABI, and Axum interfaces downstream of a stable client API. Build the TypeScript monitoring interface once identifiers, state transitions, and telemetry semantics are stable.

### Performance envelope

Start with independent batch tasks. Measure dispatch latency, throughput, controller contention, artifact transfer, and scheduling quality before adding complexity. Collective communication and distributed numerical workloads require topology and failure semantics distinct from independent task dispatch. Keep the collective data plane off controller RPC paths.

See the [ADRs](docs/adr/README.md) and [benchmark plan](docs/benchmarks/README.md).
