# Energy/thermal implementation validation — November 30, 2026

Implementation revision: `352f227fa9bd57bb2d0c4cceeab73e8335d486c2`, on `feat/energy-thermal-scheduling`. The macOS commit was pushed and the remote ref checked before the clean Linux verification checkout fetched the branch, checked it out, pulled fast-forward-only, and confirmed the same revision. No source fixes were made on Linux.

The short command harness on both machines recorded the same source fingerprint, `18d0d53c0fd022f3de34e9485c096df7c17279e70d7ed1fae27cd81868a33e44`, using the tracked/unignored `.rs`, `.m`, `.toml`, `.lock`, `.py` and `.proto` files enumerated by the harness. This record describes correctness and smoke validation, not sustained-performance or energy-savings measurements.

## Environments

macOS: Apple M4, 25,769,803,776 bytes system RAM, macOS 27.0.1 build 26A434, normal unprivileged account. `uname -a`:

```text
Darwin Mac.lan 27.0.0 Darwin Kernel Version 27.0.0: Tue Aug 11 21:02:57 PDT 2026; root:xnu-13432.1.9~1/RELEASE_ARM64_T8132 arm64
```

`rustc -Vv` and `cargo -V`:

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

Authoritative Linux verification: `ssh anthony@mint-lan`, `/home/anthony/MeshCompute`, AMD Ryzen 7 8845HS with Radeon 780M, 14,395,863,040 bytes visible system RAM, Linux Mint 22.3. `uname -a`:

```text
Linux bioluvr 7.0.0-43-generic #43~24.04.1-Ubuntu SMP PREEMPT_DYNAMIC Sat Oct 31 06:52:47 UTC 2 x86_64 x86_64 x86_64 GNU/Linux
```

`rustc -Vv` and `cargo -V`:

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

## Commands and results

The following all passed on both hosts, using default features and the locked workspace:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s docs/benchmarks -p test_energy_thermal.py
./target/debug/mesh-worker inspect
./target/debug/mesh-worker telemetry --interval-ms 1000 --samples 3
./target/debug/mesh scheduler energy-evaluate --tasks 60
PYTHONDONTWRITEBYTECODE=1 python3 docs/benchmarks/energy_thermal.py \
  --worker ./target/debug/mesh-worker --tasks 4 --interval-ms 100 \
  --cooldown-secs 0 --output /tmp/mesh-energy-smoke.json \
  -- python3 -c 'sum(i*i for i in range(1000000))'
```

macOS: 107 Rust tests passed; Linux: 108 passed, including the platform-specific delegated-cgroup test. Each host had one existing, intentionally ignored release artifact benchmark. Two Python power-integration tests passed on each host. The tests cover legacy worker compatibility, typed admission, live CPU reserves/telemetry, thermal pauses preserving running attempts, idempotent successful-result training, EWMA slowdown and batch adaptation, decision intervals, source conflicts, missing/stale telemetry, invalid RPC records, sensor units, energy-domain compatibility, and uncertainty/missing-coverage reporting.

Both 60-operation synthetic replays completed for all five objectives without claiming measured joules. Both four-task command smoke runs completed without failures and reported null total joules, joules/task and tasks/joule. No explicit instrument was selected; the Linux host's available power domains were not silently summed or used as whole-system energy. These short debug runs verify executable paths and unavailable-measurement handling. Their timings are not reported as research benchmark results.

At a one-second collection interval, the Mac produced measured CPU utilization, Foundation thermal state, battery capacity/state and power source. Memory occupancy was explicitly estimated. GPU utilization, live frequency, temperature sensors and watts remained unavailable through the enabled interfaces. Repeated CPU snapshots at 100 ms could have unchanged cached counters and correctly remained unavailable rather than reporting invented idle samples.

Linux produced measured CPU/GPU utilization, temperatures, battery capacity/state, readable separate power domains, and memory PSI. CPU frequency used the estimated `scaling_cur_freq` fallback. Portable thermal severity remained unavailable. The host exposed online AC plus a discharging battery during one earlier collection; that conflict motivated the conservative estimated-battery-source regression case. A later sample reported AC without the conflict. No power-source mode was changed by verification.

## Verification gaps

No calibrated external whole-system meter or matched whole-system energy dataset was used. Available Linux domain sensors have unquantified instrument error. macOS watts were unavailable. Energy savings and performance/watt therefore remain unmeasured.

The long-duration passive-versus-active cooling, controlled throttling, foreground-application interaction latency and randomized repeated live-cluster policy trials in the [research protocol](energy-thermal.md) were not performed. Cooling configuration and ambient conditions were not independently recorded for these smoke runs. Thread-wakeup probes are only responsiveness proxies. Linux ARM64, NVIDIA/Intel GPU telemetry and optional accelerator execution features were not exercised by this change. Default CPU-only builds and Linux/macOS telemetry fallbacks were verified on the hardware above.
