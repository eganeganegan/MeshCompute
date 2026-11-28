# Changelog

## Unreleased

### Added

- A Tokio and Tonic controller with SQLite job, result, and worker persistence.
- A worker daemon with lease renewal, native subprocess execution, bounded logs, cancellation, and reconnect handling.
- The unified `mesh` CLI, a versioned Protobuf API, role credentials, and TLS configuration for remote clusters.
- Process-level integration tests for multiple workers, concurrent submission, cancellation, invalid requests, worker loss, and controller restart.

- A Rust workspace with separate hardware discovery and worker command crates.
- `mesh-worker inspect`, a versioned JSON report of executable platform, available CPU parallelism, and total system memory when visible.
- Unit tests for Linux memory decoding and CLI integration tests for inspection and command handling.
- A native CI matrix, architecture decisions, contribution guide, and security policy.
