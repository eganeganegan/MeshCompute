# Workflow DAG verification and benchmark

Measured November 28, 2026, at revision `ffc768d12b6ef38efcb4eacd2096cb48a2eacd4d`. Linux Mint reported kernel `7.0.0-43-generic` on x86-64. The host had an AMD Ryzen 7 8845HS, 16 logical CPUs, 13 GiB of usable RAM, and ext4 storage. AC power was online. The host was shared and reported 2.2 GiB of available RAM and 7.5 GiB of swap in use during the session. Rust was `1.100.1 (20ddd0171 2026-11-25)` with LLVM `23.1.5`, and Cargo was `1.100.1 (3acc79c0c 2026-11-05)`.

## Verification

All four locked workspace checks passed on Linux Mint, including 53 tests. The separately invoked shared-artifact benchmark remained ignored by the regular suite. Cargo emitted the existing unused manifest dependency warning for `mesh-scheduler`'s `serde_json`.

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
```

The release CLI validated, visualized, ran, and inspected each of the five workflows with four concurrent native tasks and Python 3.12.3. The checks verified the top-ranked fixture ligand, Monte Carlo summary, four-image manifest, prepared CSV row count, and an integral within `1e-8` of `1/3`. After moving the reducer's output aside and resubmitting into the same directory, the reducer reproduced the output byte-for-byte and all eight segment records were identical.

## Measurements

Run each benchmark command three times after building once. The scheduler timer includes construction and traversal of the production ready queue. The execution timer includes eight-way native process launch and polling, logs, provenance, and durable state writes. Each subprocess runs the version command. No trial transfers artifacts over a network.

```sh
cargo build --locked --release -p mesh-workflow
./target/release/mesh-workflow benchmark --tasks 10000 --width 100
./target/release/mesh-workflow benchmark --tasks 100000 --width 1000
./target/release/mesh-workflow benchmark --tasks 80 --width 8 --execute
```

Times are three-sample medians with the observed minimum and maximum in parentheses.

| Tasks | Width | Edges | Validation and expansion (ms) | Dependency scheduling (ms) | Native execution (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 100 | 9,900 | 87.0 (82.3–87.6) | 16.2 (15.6–16.2) | — |
| 100,000 | 1,000 | 99,000 | 957.0 (945.3–976.7) | 216.5 (209.2–218.3) | — |
| 80 | 8 | 72 | 0.427 (0.360–0.488) | 0.044 (0.039–0.051) | 1,894 (1,723–1,970) |

## Local attempt recovery

### Verification commands

The locked workspace checks and the all-features workflow monitor test passed at `1290fff2675134cbc4374497f54c948c9714125a` on macOS arm64 and Linux Mint x86-64. Linux Mint passed 173 tests with one ignored artifact benchmark. The workflow crate also passed `cargo +1.89.0 test --locked -p mesh-workflow` on macOS.

The Linux host ran Mint 22.3 (Zena), kernel `7.0.0-43-generic`, with an AMD Ryzen 7 8845HS, 16 logical CPUs, 13 GiB usable RAM, and ext4. Rust was `1.100.1 (20ddd0171 2026-11-25)` with host `x86_64-unknown-linux-gnu` and LLVM 23.1.5. Cargo was `1.100.1 (3acc79c0c 2026-11-05)`. The Linux checks used a dedicated `CARGO_TARGET_DIR`, `CARGO_BUILD_JOBS=2`, `CARGO_INCREMENTAL=0`, `CARGO_PROFILE_DEV_DEBUG=0`, and `CARGO_PROFILE_TEST_DEBUG=0` for the available disk space.

```sh
uname -a
rustc -Vv
cargo -V
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
cargo test --locked -p mesh --all-features monitor::workflow_tests
cargo build --locked --release -p mesh-workflow
```

All five checked-in workflows passed validation, execution, inspection, and resubmission through the release CLI on both hosts. The checks used Python 3.11.9 on macOS and Python 3.12.3 on Linux Mint.

```sh
scratch=$(mktemp -d)
for spec in examples/workflows/*.yaml; do
  run=$scratch/$(basename "$spec" .yaml)
  target/release/mesh-workflow validate "$spec"
  target/release/mesh-workflow visualize "$spec" --format mermaid
  target/release/mesh-workflow submit "$spec" --run-dir "$run" --max-parallel 4
  target/release/mesh-workflow inspect "$run"
  target/release/mesh-workflow submit "$spec" --run-dir "$run" --max-parallel 4
done
```

Read committed output paths from `inspect`. The fixtures should rank `ligand-b` first, summarize five Monte Carlo runs, produce four image entries and six prepared CSV rows, and return an integral within `1e-8` of `1/3`. Remove the integral output and resubmit to check that it is reproduced byte for byte and that the eight segment task records match the original run.

### Measurements

Measured December 2, 2026, on an Apple M4 with 10 logical CPUs, 24 GiB RAM, and APFS. macOS was 27.0.1 (26A434) with Darwin 27.0.0, arm64. Rust was `1.98.0 (88d9e12ae 2026-08-18)` with LLVM 22.1.8 and host `aarch64-apple-darwin`. Cargo was `1.98.0 (797e8a9bc 2026-08-05)`. The system was discharging at 32% battery with Low Power Mode disabled.

Build each revision using `cargo build --locked --release -p mesh-workflow` and save the binaries separately. The baseline is `2febe18b28cf17ed954d77e69c0ced89dd090272` and the isolated implementation is `1290fff2675134cbc4374497f54c948c9714125a`. Warm both binaries once with the 80-task run. For each task count, run five trials per binary, alternating which binary runs first. Collect `execution_ns` from the JSON. It includes process launch, polling, workspace creation, and state and provenance writes at parallelism 8.

```sh
"$binary" benchmark --tasks 80 --width 8 --execute
"$binary" benchmark --tasks 400 --width 8 --execute
```

For input staging, generate one block with Python 3.11.9 using `random.Random(42).randbytes(1024 * 1024)`. Write that same block 128 times into `input.bin` beside this spec. Run `"$binary" submit workflow.json --run-dir "$fresh_directory"` and time the process with `time.perf_counter_ns()`. Use a fresh run directory for every trial, verify the returned workflow status is `succeeded`, and use one warm-up followed by five trials per binary, alternating the order. Both binaries hash the workflow input at startup and copy it into the workspace. The isolated engine also hashes the staged copy to verify the bytes passed to the task.

```json
{
  "version": "1",
  "name": "staging-benchmark",
  "inputs": {"payload": {"path": "input.bin"}},
  "tasks": {
    "stage": {
      "command": ["/usr/bin/true"],
      "inputs": {"payload.bin": "workflow:payload"}
    }
  }
}
```

| Workload | Baseline samples (ms) | Isolated samples (ms) | Median change |
| --- | --- | --- | --- |
| 80 native tasks | 1254.29, 1339.60, 1310.86, 1292.23, 1223.13 | 1109.30, 1112.82, 974.95, 1004.83, 1040.60 | 1292.23 → 1040.60 ms (−19%) |
| 400 native tasks | 10556.72, 10756.10, 11216.03, 10628.02, 11010.81 | 5084.58, 5159.92, 5456.07, 4878.30, 5069.92 | 10756.10 → 5084.58 ms (−53%) |
| 128 MiB staged input | 341.87, 338.35, 335.85, 332.03, 334.29 | 594.79, 594.83, 598.93, 598.38, 595.97 | 335.85 → 595.97 ms (+77%) |

The native scheduler benchmark has no artifact I/O. The staging fixture has no application work or outputs. These measurements describe the local CLI on one host.
