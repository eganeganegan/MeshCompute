# Changelog

## Unreleased

### Added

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
