# Contributing

Use Rust stable for development. The workspace declares Rust 1.89 as its minimum, with a dedicated CI check. Keep the root lockfile with workspace changes.

```sh
rustup component add rustfmt clippy
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
```

Run the relevant worker commands from the README when changing discovery or command behavior. Add platform-independent tests for parsers and policies, and integration tests through the normal entry point. Include platform and toolchain versions when reporting a failure. Use `--offline` with Cargo commands when all locked dependencies are available locally.

Keep default builds free of GPU SDKs. Isolate platform code behind target-specific configuration and keep unsafe code small with an explicit safety argument. Encode quantities with explicit units and distinguish unknown readings from real zero values.

For significant decisions, add a numbered [ADR](docs/adr/README.md) with context, the decision, alternatives, and consequences. Update the design and changelog when a change affects users. For performance claims, include the measurement conditions and commands from the [benchmark guide](docs/benchmarks/README.md).

Changes to language interfaces also require the [installed-package and cross-language process checks](bindings/README.md#validation). Keep the default workspace independent of Python headers and accelerator SDKs.

Security changes additionally require `cargo test --locked -p mesh --all-features`,
`cargo clippy --locked -p mesh --all-targets --all-features -- -D warnings`,
`cargo clippy --locked -p mesh-python --features python --all-targets -- -D warnings`,
`cargo audit --deny unsound`, and the parser fuzz procedure in
[security validation](docs/validation/security.md). OpenSSL is required for mTLS
integration tests. Dependency updates to the optional Python binding also require
the installed-package language checks above. Verify container behavior on Linux
with an available daemon or explicitly record the hardware/runtime gap.
