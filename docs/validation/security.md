# Security validation

## Scope and limitations

The [threat model](../design/security.md) covers all requested threats and distinguishes
native trusted-pool operation, library isolation, and remaining hostile-user gaps.
This is a source review with automated regression testing, not independent penetration
testing. No performance benchmark or zero-vulnerability guarantee is claimed.

The implementation is on `feat/runtime-security`; the verified implementation
revision and final platform results are recorded below after commit and Linux checks.
No changes are made in the authoritative Linux checkout until the macOS revision is
committed and pushed, then fetched and checked for exact equality.

## Reproduction

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
cargo clippy --locked -p mesh --all-targets --all-features -- -D warnings
cargo test --locked -p mesh --all-features
cargo clippy --locked -p mesh-python --features python --all-targets -- -D warnings
cargo +1.89.0 check --locked --workspace
cargo audit --deny unsound
cargo audit --file fuzz/Cargo.lock --deny unsound
```

Tests exercise real mTLS rejection (missing/untrusted client certificate, wrong
hostname and bearer token), enrollment identity binding, successful enrollment,
revocation/rotation on existing connections, role failures, command/resume grants,
malicious paths, oversized RPCs/uploads, strict policy parsing, global/principal
admission, queue/storage exhaustion, durable partial accounting, Wasm fuel/wall/memory
limits, native blocked-stdin timeout, task working directories/duration caps,
checkpoint corruption/staleness, and backup locks/tampering/restore. Existing lease,
retry, worker/controller death and platform fallback tests remain part of the suite.
OpenSSL must be installed; security tests do not silently skip it. The ignored dispatch
benchmark is not a missing correctness test.

The PyO3 dependency update also requires the installed Python wheel and full
C/C++/Python/Julia process harness from [bindings validation](../../bindings/README.md#validation).
Build the wheel from `bindings/python`, not the Rust crate alone, so it includes the
Python package. The C ABI is unchanged; tests verify installed package behavior.

## Fuzzing

```sh
cargo install cargo-fuzz --version 0.13.2 --locked
rustup toolchain install nightly-2026-12-01 --profile minimal
mkdir -p fuzz/corpus/runtime_inputs
cp fuzz/seeds/* fuzz/corpus/runtime_inputs/
cargo +nightly-2026-12-01 fuzz run runtime_inputs -- \
  -max_total_time=60 -rss_limit_mb=1024 -max_len=65536 -seed=7731
```

`runtime_inputs` covers Submit/Register/Report/Checkpoint/Artifact protobuf decoding,
the actual directory-manifest parser used for staging, digest and relative-path
parsers, RLE decompression, and ELF/Mach-O inspection. It is coverage-guided libFuzzer
with AddressSanitizer. Semantic authorization and quota invariants are regression
tests, not inferred from parser fuzzing. The 64 KiB input cap and short campaign do
not exhaust the 16 MiB manifest space or prove parser safety. Retain discovered
crashes as minimized regression fixtures; do not commit mutable corpus/build output.

The macOS smoke campaign completed **1,922,522 inputs in 61 seconds**, seed 7731,
without crashes; maximum reported RSS was approximately 608 MiB. This is a fuzz
execution count, not a runtime throughput benchmark. The parser sources were those
introduced by this security change; the committed final revision is tested below.

A longer follow-up campaign with valid structured seeds completed **7,105,780
inputs in 181 seconds**, seed 7731, without crashes (about 556 MiB maximum RSS).

## Dependency findings

`cargo-audit 0.23.0` initially reported 34 vulnerability advisories, including
Wasmtime sandbox escapes, TLS issues, bundled SQLite memory exposure, and optional
PyO3 unsoundness. Updates selected patched Wasmtime 36.0.23, rusqlite 0.41.1 /
libsqlite3-sys 0.39.1, rustls 0.23.46 / webpki 0.103.17, PyO3 0.29.0, ratatui 0.30.2 /
lru 0.18.5 and compatible transitive fixes. New MSRV-enabled Clippy suggestions were
applied without disabling lints; Rust 1.89 is required by the SQLite update.

The refreshed main audit reported **zero vulnerability or unsoundness advisories**.
It still reports unmaintained transitive dependencies: `paste` (RUSTSEC-2024-0436),
`rustls-pemfile` (RUSTSEC-2025-0134), and `unsafe-libyaml` (RUSTSEC-2024-0449). These
are maintenance risks, not silently ignored vulnerabilities; replace them with
upstream-compatible maintained alternatives in follow-up work. No advisory ignore
list is added. Advisory data changes; rerun before release. Initial advisory DB
revision: `8b46c1ad6c00f8bf237b4b12a64652364eb3b2e8`.

## Deployment gaps

- No per-user job/artifact ACL or hostile multi-tenant native isolation; separate pools/VMs required.
- Local Wasm/container backends are not distributed sandbox dispatch. Wasm compilation needs external CPU/RSS confinement for hostile modules.
- No per-certificate CRL/OCSP or hot TLS reload; rotate certificates/CA with restart and use live token revocation.
- Database/history, staging, inode/lock-file, native process/network and volumetric DoS limits require service/filesystem/firewall controls.
- Linux ARM64 and real Linux container containment are not verified in this session. Neither Docker nor Podman is installed on the authoritative Mint host. macOS native execution is not a substitute for container containment evidence.
- No production signing key or Apple notarization identity is provisioned. Release packaging/signature validation can be tested with an ephemeral key without publishing a release.

## Final platform record

Pending final committed-revision verification; results are updated in the verification commit.
