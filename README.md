# MeshCompute

MeshCompute is a Rust project for pooling heterogeneous machines for scientific and general-purpose batch computing. Its design uses explicit platform and backend compatibility to place work on macOS and Linux across CPU architectures and accelerator vendors.

The current workspace provides a local worker inspection command. It identifies the worker executable's OS and architecture, estimates available CPU parallelism, and reports total system memory when visible.

## Quick start

Install Rust 1.85 or newer with Cargo. The workspace currently needs no accelerator SDKs, server, or credentials.

```sh
cargo build --locked --workspace
cargo run --locked --quiet -p mesh-worker -- inspect
```

The command writes one JSON record to stdout. For scripts that consume the report, see the [field and exit status contract](docs/design/worker-inspection.md).

## Development

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

The CI matrix is configured for Apple Silicon macOS, x86-64 Linux, and ARM64 Linux. See the [architecture](ARCHITECTURE.md), [contribution guide](CONTRIBUTING.md), and [security policy](SECURITY.md).

MeshCompute is licensed under the [MIT License](LICENSE).
