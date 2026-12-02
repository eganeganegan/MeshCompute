# Security validation

## Scope and limitations

The [threat model](../design/security.md) covers all requested threats and distinguishes
native trusted-pool operation, library isolation, and remaining hostile-user gaps.
This is a source review with automated regression testing, not independent penetration
testing. No performance benchmark or zero-vulnerability guarantee is claimed.

The runtime implementation is commit `efc13f80640a68f14036d690c69e10e3e9336308`
on `feat/runtime-security`. It was committed and pushed from macOS, then fetched
and checked for exact revision equality on Mint before Linux checks. Subsequent
verification-only changes do not change that runtime implementation.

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
- Linux ARM64 is covered by the passing CI matrix linked below. Real Linux container containment remains unverified: neither Docker nor Podman is installed on the authoritative Mint host. macOS native execution is not a substitute for container containment evidence.
- No production signing key or Apple notarization identity is provisioned. Release packaging/signature validation can be tested with an ephemeral key without publishing a release.

## Initial platform record

Runtime revision: `efc13f80640a68f14036d690c69e10e3e9336308`.

macOS environment:

```text
Darwin Mac.lan 27.0.0 Darwin Kernel Version 27.0.0:
Tue Aug 11 21:02:57 PDT 2026; root:xnu-13432.1.9~1/RELEASE_ARM64_T8132 arm64
rustc 1.98.0 (88d9e12ae 2026-08-18), aarch64-apple-darwin, LLVM 22.1.8
cargo 1.98.0 (797e8a9bc 2026-08-05)
```

| macOS check | Result |
| --- | --- |
| Locked workspace fmt / Clippy / test / build | Passed; 161 tests, one ignored dispatch benchmark. |
| Mesh all-features Clippy / tests | Passed; 59 tests, one ignored benchmark. |
| PyO3 feature Clippy | Passed. |
| Rust 1.89 locked workspace check | Passed. |
| Main and fuzz lockfile audits with `--deny unsound` | Passed; no vulnerability or unsoundness advisories; maintenance warnings above remain. |
| Installed Python/C/C++/Julia harness | Passed, including all four mixed-language pairs. Python 3.11.9, Julia 1.13.1, maturin 1.16.0, NumPy 2.1.3. |
| Ruff check / format for bindings and tools | Passed. |
| Independent release builds / test signing / tamper rejection | Passed using Rust 1.98.0 and an ephemeral Ed25519 key; key removed afterward. |

Cargo checks used `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
CARGO_INCREMENTAL=0` to limit build output size; checks and assertions were unchanged.
The installed wheel used `MACOSX_DEPLOYMENT_TARGET=12.0`. Release archive:
`mesh-efc13f80640a-aarch64-apple-darwin.tar.gz`, SHA-256
`b581d160677b955b0721b102cfa70611cd764b516d8568b8a180a3b516ce156b`.
Both independent builds matched byte-for-byte; the archive contained only `mesh`,
`mesh-worker` and build metadata, and the extracted executable ran. A test SSH
signature verified and modified checksum data failed verification. This is not a
production-signed or notarized release.

Mint environment observed at the same revision:

```text
Linux Mint 22.3 (Zena), x86-64
Linux bioluvr 7.0.0-43-generic #43~24.04.1-Ubuntu SMP PREEMPT_DYNAMIC
Sat Oct 31 06:52:47 UTC 2 x86_64 x86_64 x86_64 GNU/Linux
rustc 1.100.1 (20ddd0171 2026-11-25), x86_64-unknown-linux-gnu, LLVM 23.1.5
cargo 1.100.1 (3acc79c0c 2026-11-05)
```

| Mint check | Observed result |
| --- | --- |
| Locked workspace fmt / Clippy | Passed. Cargo emitted a default-feature unused-dependency manifest warning for mesh-python; Clippy's required command exited successfully. |
| `cargo test --locked --workspace` | Failed (exit 101). Detailed failure remains in `/tmp/mesh-security-linux-tests.log` on Mint and still requires diagnosis. |
| Workspace build / optional-interface checks from the same validation sequence | Not completed: the sequence stopped on the test failure. |
| Separate installed Python/C/C++/Julia harness | Passed, including four mixed-language pairs; Python 3.12.3 and Julia 1.10.14. |
| Separate worker inspection / Ruff checks | Passed. |
| Physical runtime LAN mTLS check | Pending: Mint subsequently stopped responding to SSH. |

Initial Linux verification was incomplete. After the interrupted session, SSH to
`anthony@mint-lan` (192.168.1.38) timed out and then returned `Host is down`.
The CI race-fix record below supersedes that interrupted result. Passing language
checks were not treated as a replacement for the failed workspace check; the
failure was subsequently diagnosed and fixed on macOS before the new revision was
pushed and verified on Mint. No Linux source changes were made.

The repeatable physical runtime test is:

```sh
python3 tools/security_lan.py --remote anthony@mint-lan \
  --remote-repo /home/anthony/MeshCompute --hostname 192.168.1.38 \
  --output /tmp/mesh-security-lan.json
```

Build the same clean pushed revision on both hosts first. The driver issues
short-lived test certificates and private per-worker enrollment credentials,
starts a managed remote controller, enrolls one worker on each host, runs
platform-targeted commands, rejects missing certificates/invalid tokens and cleans
up its test processes and secrets. It has passed local static/help checks; its
physical run was initially blocked; the successful run is recorded below. Neither
real Linux container containment nor delegated cgroup enforcement was exercised.


## CI race fixes

On December 2, the failed macOS push jobs were traced to stale ownership locks:
[run 46772749432](https://github.com/eganeganegan/MeshCompute/actions/runs/46772749432)
failed reopening the controller database, and
[run 46801335481](https://github.com/eganeganegan/MeshCompute/actions/runs/46801335481)
failed acquiring backup ownership after stopping the store. Both reported
`Resource temporarily unavailable`. `flock` belongs to the shared open-file
description; fork/dup can retain it after the parent's descriptor closes. The
shared ownership guard now explicitly unlocks on drop. A deterministic regression
keeps a duplicated descriptor alive, verifies immediate reacquisition after owner
drop, and verifies closing the old duplicate does not release a successor's lock.

The Mint failure log also identified `Address already in use` during numerical
group admission: test fixtures closed probe sockets before the runtime rebound
them. `BoundListeners` and `join_with_listeners` retain socket ownership throughout
admission and validate addresses against the immutable manifest. Numerical test
fixtures use that entry point; token/TLS/session/deadline checks remain shared with
normal join. Tests still run concurrently, with their existing deadlines and assertions.

Runtime fix revision: `e031a74040cf5f092e34b7581e56ea6751e51e58`. The full locked
workspace fmt/Clippy/test/build commands and Mesh optional-interface Clippy/tests
passed on both macOS and authoritative Mint at that exact revision. macOS reported
163 workspace tests and 60 optional-interface tests; Mint reported 164 workspace
tests, including Linux-specific coverage. The macOS runtime unit suite also passed
30 repetitions, concurrently with ten complete distributed-numerical suite runs;
these are stress checks, not performance benchmarks. Rust 1.89 workspace check and
all eight Metal-enabled numerical integration tests passed on macOS. No CI matrix,
retry policy, test assertion, deadline, hook or warning check was weakened.

The host returned online, and these results supersede the earlier interrupted Mint
run. At `e031a74040cf5f092e34b7581e56ea6751e51e58`, both
[Rust CI](https://github.com/eganeganegan/MeshCompute/actions/runs/46973604350) and
[Runtime security](https://github.com/eganeganegan/MeshCompute/actions/runs/46973604357)
passed. This includes macOS, Linux x86-64/ARM64, minimum Rust, installed language
interfaces, dependency auditing and fuzz smoke checks.

At `14fac7769ee42b8aff17363939e351d5e106449c`, the full locked workspace fmt/Clippy/test/build sequence was again confirmed on
Mint (164 Linux workspace tests).
The physical LAN test also passed: a managed Mint controller enrolled one macOS and
one Linux worker, executed one platform-targeted task on each, and rejected invalid
tokens and missing client certificates. The sanitized [LAN evidence](security-lan.json)
records the exact revision, command, environments, checks and successful job states;
it contains no credentials. Test processes and private credentials were removed.
The LAN driver accepts a resolvable DNS name or IPv4 address, not an SSH-only alias;
it issues the matching DNS/IP certificate SAN and reports subprocess diagnostics.
