# Runtime monitoring validation — December 1, 2026

Verified executable source: `f1cc6342981c1188bc9ad8c5871310ecd3da7b7a` on branch `feat/runtime-monitoring`, following implementation commit `2b5d7e2725b3d8a7dae06d4f3e60d2d065fa4f20`. Both commits were created and pushed from macOS. Linux Mint fetched the task branch, pulled with `--ff-only`, and checked the full commit ID before validation. Both checkouts were clean after source verification. The subsequent report-only change adds this record and the existing measured benchmark output without changing executable source.

## macOS

Environment: Apple M4, 10 logical CPUs, 24 GiB memory; macOS 27.0.1 (26A434), arm64. `uname -a`:

```text
Darwin Mac.lan 27.0.0 Darwin Kernel Version 27.0.0: Tue Aug 11 21:02:57 PDT 2026; root:xnu-13432.1.9~1/RELEASE_ARM64_T8132 arm64
```

`rustc -Vv` / `cargo -V`:

```text
rustc 1.98.0 (88d9e12ae 2026-08-18)
binary: rustc
commit-hash: 88d9e12ae178fab0fb5cc050a94da85685d449ea
commit-date: 2026-08-18
host: aarch64-apple-darwin
release: 1.98.0
LLVM version: 22.1.8
cargo 1.98.0 (797e8a9bc 2026-08-05)
```

All commands passed:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
cargo clippy --locked -p mesh --all-targets --all-features -- -D warnings
cargo test --locked -p mesh --all-features
cargo build --locked -p mesh --all-features
cargo +1.85.0 check --locked -p mesh --all-features
node --check crates/mesh/src/monitor/dashboard.js
```

Workspace tests: 140 passed, zero failed, one existing release-artifact benchmark ignored. Optional-feature tests: 49 passed, zero failed, the same existing benchmark ignored. Node.js version: v24.14.1. Python: 3.11.9. Disk pressure interrupted an intermediate build; `cargo clean -p mesh` reclaimed generated package artifacts, and the full command list above subsequently passed.

A real controller/worker/gateway preview executed native CPU tasks. Browser inspection confirmed authenticated streaming, actual captured task output, telemetry provenance/unavailability and zero JavaScript console errors. At a 390-pixel viewport, document and scroll width were both 390 pixels; wide scientific tables scrolled inside their own containers. No demonstration telemetry was used. Temporary preview processes and browser tabs were closed.

## Linux Mint — authoritative verification

Environment: `ssh anthony@mint-lan`, checkout `/home/anthony/MeshCompute`; Linux Mint 22.3 (Zena), x86-64. `uname -a`:

```text
Linux bioluvr 7.0.0-43-generic #43~24.04.1-Ubuntu SMP PREEMPT_DYNAMIC Sat Oct 31 06:52:47 UTC 2 x86_64 x86_64 x86_64 GNU/Linux
```

`rustc -Vv` / `cargo -V`:

```text
rustc 1.100.1 (20ddd0171 2026-11-25)
binary: rustc
commit-hash: 20ddd01716a87c0fcf06ae4752d85a4abc15bcdf
commit-date: 2026-11-25
host: x86_64-unknown-linux-gnu
release: 1.100.1
LLVM version: 23.1.5
cargo 1.100.1 (3acc79c0c 2026-11-05)
```

The same seven Rust commands above (full locked workspace plus optional-feature Clippy/tests/build) passed at the verified source revision. Combined executions: 191 passed, zero failed, two ignored executions of the same existing release-artifact benchmark. Platform-specific Linux tests account for the difference from macOS. No Linux source edits were made.

The additional command `node --check crates/mesh/src/monitor/dashboard.js` could not run on Mint: `bash: node: command not found` (exit 127). Neither `nodejs` nor an NVM Node installation was present. JavaScript syntax and browser verification passed on macOS; no Linux JavaScript/browser verification is claimed.

## Behavior exercised

Tests use actual SQLite stores, controller/worker subprocesses, RPCs and HTTP requests. Coverage includes schema-4 upgrade and rejection of unknown future schemas; bounded event retention, age expiry, cursor gaps including entirely pruned history, persistent configuration and idempotent report replay; live output before completion; session/execution fencing and size/role/query/config validation; final log replacement and retention without losing task results; scheduling explanations, drain/restore and queued work; real local workflow execution and definition-hash mismatch rejection; unsupported/stale/offline telemetry; authenticated HTTP/SSE snapshots and administrative mutations; and small-terminal rendering.

The pseudo-terminal integration test runs the real terminal monitor against a registered worker on both platforms. It verifies visible worker data, successful exit after `q` and SIGTERM, and exact restoration of terminal attributes. Signals are registered before raw mode and the first frame, so immediate termination is covered.

## Performance and verification limits

The [measured comparison](../benchmarks/monitoring/README.md) and [raw trials](../benchmarks/monitoring/macos-m4-2b5d7e2.json) record the exact implementation revision and baseline, build profile, binary hashes, hardware, toolchain, workload and individual results. Median elapsed time showed no measurable increase in this small loopback fixture. It is not a universal performance guarantee or an accelerator/large-cluster benchmark.

OpenTelemetry integration compiled with all features, including under Rust 1.85; a running OTLP collector/export handshake was not exercised. Physical GPU utilization, wattmeter/temperature device coverage and Linux ARM64 hardware were not available for this verification. Current macOS and x86-64 Mint runtime data were exercised. Missing metrics remain unavailable. Controller-managed workflow orchestration and a central benchmark database are not introduced: attached workflow state is labeled local-engine data, and benchmark reports preserve operator-supplied provenance.

The final documentation-only record has a narrower applicable check: validate its JSON and local links, `cargo fmt --all -- --check`, and `git diff --check`. Executable source, dependencies and tests remain exactly at the fully verified revision above.
