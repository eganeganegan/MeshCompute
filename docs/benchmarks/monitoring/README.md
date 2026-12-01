# Runtime monitoring comparison

Measured December 1, 2026 on an Apple M4 (10 logical CPUs, 24 GiB RAM), macOS 27.0.1 arm64 / Darwin 27.0.0, Rust/Cargo 1.98.0. Both binaries were built in release mode with the same toolchain. The baseline is `fd49becb80cb2c403411675e458d9e5210ee316c`; the monitored source is `2b5d7e2725b3d8a7dae06d4f3e60d2d065fa4f20`, built with `--features web`. The subsequent terminal-only fix does not participate in this build feature set.

The [raw report](macos-m4-2b5d7e2.json) retains every trial, per-task execution durations, source revision, binary hashes, environment and point RSS samples. Each condition ran three trials with fresh SQLite/cache directories, one local worker with four slots, eight Python CPU tasks per trial and 5,000,000 square-root iterations per task. Trials alternated condition order. The dashboard condition used the real gateway and one SSE subscriber draining updates every two seconds. There was no browser rendering in the timed comparison.

| Condition | Median batch elapsed seconds | Median controller RSS KiB | Median worker RSS KiB | Median gateway RSS KiB |
| --- | ---: | ---: | ---: | ---: |
| Prior revision | 6.586886 | 13,040 | 16,176 | — |
| Monitoring runtime, gateway absent | 6.579887 | 14,384 | 17,488 | — |
| Monitoring runtime and SSE gateway | 6.563437 | 14,752 | 17,440 | 11,424 |

The runtime difference was −0.106% against the prior revision. Adding the gateway changed the median by −0.250% relative to the monitored runtime alone. These small differences do not establish a speed improvement; this fixture showed no measurable increase in batch elapsed time. Median point RSS increased by roughly 1.3 MiB each for controller and worker; the separate gateway used about 11.2 MiB.

This batch includes CLI and polling costs, so it does not isolate kernel performance or controller dispatch throughput. Three trials, eight tasks, one worker and one subscriber cannot establish universal monitoring overhead. Power state and thermal history were not separately recorded during the trials. Sensor availability, larger clusters, slow disks, noisy task output, many subscribers and accelerator workloads require their own measurements. Correctness-test duration is not used as a benchmark.

## Reproduction

From the repository, build the baseline from a tracked source archive and use the same Rust toolchain/profile for both binaries. `AGENTS.md` and `ROADMAP.md` are local-only and absent from the archive.

```sh
monitor_baseline_source=$(mktemp -d)
git archive fd49becb80cb2c403411675e458d9e5210ee316c | tar -x -C "$monitor_baseline_source"
cargo build --locked --release -p mesh --manifest-path "$monitor_baseline_source/Cargo.toml"
cargo build --locked --release -p mesh --features web
python3 docs/benchmarks/monitoring.py --mesh target/release/mesh \
  --baseline-mesh "$monitor_baseline_source/target/release/mesh" \
  --baseline-revision fd49becb80cb2c403411675e458d9e5210ee316c \
  --tasks 8 --iterations 5000000 --samples 3
```

The original run used `/tmp/mesh-monitoring-baseline-bin`, retained from the baseline release build before cleaning temporary build artifacts. The raw report preserves that original command path. The monitored worktree was clean during measurement. Results can also be attached to the dashboard with `--benchmark-results docs/benchmarks/monitoring/macos-m4-2b5d7e2.json`.
