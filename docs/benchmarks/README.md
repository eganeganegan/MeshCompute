# Benchmarking

## Local worker startup and inspection

Use a release build and run the binary directly so Cargo is outside the measurement. The following optional check uses `hyperfine` to sample startup, hardware discovery, and JSON serialization together.

```sh
cargo build --locked --release -p mesh-worker
hyperfine --warmup 5 --runs 50 --export-json /tmp/mesh-inspect.json \
  './target/release/mesh-worker --version' \
  './target/release/mesh-worker inspect'
```

The version command provides a startup reference. Keep individual distributions and use the inspection command's end-to-end time as the primary measurement. Record source revision, dependency lockfile, compiler, OS, CPU, memory, power mode, benchmark command, and sample count.

Future networked milestones should report dispatch throughput and latency percentiles with worker count, concurrency, transport, database configuration, and payload sizes. Measure cache hit rates, bytes transferred, and placement effects on the same recorded workload mixes. Use backend-specific numerical correctness tests independently of performance measurements.

## Repeated shared-artifact workload

The ignored integration benchmark starts a loopback controller and worker, uploads one 64 MiB repeated-value dataset, and runs a staged checksum workload five times with a fresh cache. It emits a JSON record with encoded payload bytes in both directions, input cache hit rate, staging latency, end-to-end completion time, and sampled controller and worker RSS.

```sh
cargo test --locked --release -p mesh --test cluster \
  benchmark_repeated_shared_dataset_workload -- --ignored --nocapture --test-threads=1 \
  > /tmp/mesh-artifact-benchmark.log
MESH_BENCH_COMPRESSION=rle cargo test --locked --release -p mesh --test cluster \
  benchmark_repeated_shared_dataset_workload -- --ignored --nocapture --test-threads=1 \
  > /tmp/mesh-artifact-benchmark-rle.log
```

The record includes the base Git revision, a SHA-256 fingerprint of the local workspace source files, and the compiler. Retain OS, CPU, memory, filesystem, power source, transport, cache capacity, and command. Payload byte counts exclude Protobuf, HTTP/2, and TLS framing and begin after the initial operator upload. RSS values are the highest samples of each daemon during task polling.

### Apple Silicon loopback measurement

Apple M4 with 24 GB RAM, Darwin 27.0.0 arm64, local storage, AC power, a single controller and worker, and the default 20 GiB cache. Release build with Rust 1.98.0 (`88d9e12ae`), base revision `980748935653ead97524f1ab677080102ae99aff`, and workspace source fingerprint `474869951f3340f819f7b8021031fe7c4c043211e49f1739e688ec5c3fff251d`.

| Worker encoding | Controller to worker bytes, cold then warm | Worker to controller bytes per run | Input cache hits | Staging ms per run | Completion ms per run | Sampled RSS KiB, controller / worker |
| --- | --- | --- | --- | --- | --- | --- |
| None | 67,108,864, then 0 on four runs | 522, 484, 484, 484, 484 | 4/5 | 1,258, 150, 149, 149, 150 | 2,928, 1,489, 1,490, 1,488, 1,506 | 17,792 / 21,152 |
| RLE | 3,840, then 0 on four runs | 1,512, 1,401, 1,398, 1,389, 1,401 | 4/5 | 1,248, 149, 151, 149, 150 | 2,902, 1,524, 1,461, 1,542, 1,460 | 17,472 / 16,448 |

The cold RLE transfer reflects the repeated-byte fixture. Both modes spent about 1.25 seconds staging the cold input on this host. The measurements cover one machine and one run of each encoding.

### TLS LAN benchmark

Build `mesh` in release mode on both hosts. Start an isolated controller and one worker on separate hosts with fresh artifact and cache directories. Follow the [TLS setup](../design/native-runtime.md#network-setup) and use `--artifact-compression none` for the first worker. On the operator host, set `MESH_CONTROLLER`, `MESH_CA`, and `MESH_OPERATOR_TOKEN` for that cluster. Run the benchmark client with Python 3.9 or later.

```sh
python3 docs/benchmarks/shared_artifacts.py --mesh ./target/release/mesh \
  --fixture repeated --worker-compression none
```

Repeat with `--fixture random` to use seeded pseudorandom bytes. For the RLE case, start the worker with `--artifact-compression rle` and pass `--worker-compression rle` to label the report. Start each trial with a fresh worker cache. The client submits five checksum jobs and verifies that the result digest is identical across runs. It excludes the initial operator upload and metadata retrieval from the per-task byte counts and timing. Sample daemon RSS during the trials with `ps`, or read `VmHWM` from `/proc/PID/status` for a Linux daemon.

#### Linux Mint controller and Apple Silicon worker

Measured November 28, 2026 on a Ryzen 7 8845HS Linux Mint 22.3 x86-64 controller (kernel 7.0.0-43-generic, ext4, 13.4 GiB usable RAM, Rust 1.100.1) and an Apple M4 macOS 27.0.1 arm64 worker (24 GB RAM, Rust 1.98.0). The controller used Wi-Fi and TLS. The operator ran on the worker host. Each trial used one worker and a fresh 20 GiB cache. Both binaries used the workspace source fingerprint from the loopback measurement above.

On Linux, workspace formatting, Clippy, the debug and release builds, and 44 tests passed. Cargo 1.100.1 emitted an unused manifest dependency warning for the existing scheduler `serde_json` dependency.

| 64 MiB fixture | Worker encoding | Cold download bytes | Cold / warm median staging (ms) | Cold / warm median completion (ms) | Controller / worker RSS (KiB) |
| --- | --- | ---: | ---: | ---: | ---: |
| Repeated byte | None | 67,108,864 | 9,953 / 160.5 | 11,569 / 2,434 | 13,336 / 19,872 |
| Repeated byte | RLE | 3,840 | 1,369 / 163 | 3,907 / 2,430 | 11,620 / 17,712 |
| Seeded random | None | 67,108,864 | 9,925 / 166.5 | 12,464 / 2,425 | 13,600 / 19,424 |
| Seeded random | RLE | 200,540,181 | 34,665 / 167 | 36,808 / 2,438.5 | 25,108 / 22,768 |

All four trials had four input cache hits in five jobs and zero download payload bytes on each warm job. Per-job upload payloads for outputs and metadata were 482–505 bytes with compression off and 1,392–1,473 bytes with RLE. Controller RSS is the kernel high-water mark. Worker RSS is the highest sample at 100 ms intervals. Each row represents one cold job followed by four warm jobs on the same LAN. RLE reduced the cold payload on the repeated-byte fixture and expanded it to 2.99× on the random fixture.

In a separate placement check, the Mac worker cached the 64 MiB random fixture before a second worker joined on Mint with an empty cache. Both workers were eligible for the same checksum job. The controller selected the Mac worker and sent zero input bytes. The worker startup probes estimated 2.39 MB/s for the Mac worker's controller path and 11.71 MB/s for the Mint worker's local path.

## Native command dispatch

Use the local cluster setup in the README and submit the same native command with one worker and then two. Hold the command, job count, database location, and machine power state constant. Time from the first submission to the last accepted result and record per-job execution duration separately. Also record whether the controller and workers share a host. The process integration test is a correctness check. Its test duration is unsuitable as a throughput measurement.


## Worker calibration

Run `cargo run --locked --release -p mesh-worker -- inspect --benchmark` for local samples. Run a release worker with `--benchmark` to include the actual worker-to-controller path. Each report gives a timestamp, elementary integer and floating-point operation rates, copy payload bytes per second, synced storage write bytes per second, and gRPC echo payload bytes per second where available. Repeat under matching compiler, filesystem, and power conditions and retain all samples. See the [calibration guide](../design/hardware-resources.md#calibration).

## Scheduling simulation

Build once in release mode and compare every policy against the same seeded workload:

```sh
cargo build --locked --release -p mesh
./target/release/mesh scheduler compare --seed 7 --workload-seed 1 --tasks 10000 \
  > /tmp/mesh-policy-comparison.json
```

Retain the JSON, source revision, Rust version, seeds, task count, and scheduling model version. The report includes makespan, CPU utilization, Jain fairness, throughput, starvation, mean wait, failures, and simulated scheduling overhead. These deterministic model results are regression data, not measurements of controller or worker throughput.

### Online prediction evaluation

Compare predictive scheduling with FIFO, weighted round-robin, least-loaded, and oracle scheduling over disjoint chronological training and evaluation operations:

```sh
cargo build --locked --release -p mesh
./target/release/mesh scheduler evaluate \
  --dataset synthetic --workload-seed 7 --tasks 10000 \
  > /tmp/mesh-prediction-synthetic.json
./target/release/mesh scheduler evaluate \
  --dataset docs/benchmarks/data/real-performance-v1.json \
  > /tmp/mesh-prediction-real.json
```

Retain the dataset schema version, source revision, compiler, OS, CPU, power mode, command, and output. The synthetic data includes a cold-start worker and a sustained performance change. The real schema-v1 fixture transcribes the five Apple M4 loopback shared-artifact observations above for raw and RLE transfer. Those modes were measured in separate trials, and the two-operation evaluation partition is useful for schema and regression coverage only; it is too small for a general scheduling-performance claim.

The evaluator reports absolute and percentage prediction error, makespan, aggregate and per-worker utilization, cold-start error, post-change adaptation error, exploration count, and measured scheduling overhead. It trains only on the declared leading operation partition. During evaluation it exposes only the chosen alternative and only after completion; oracle outcomes are never fed to the predictive policy.

Run the [fault injection harness](../design/fault-tolerance.md#validation-and-measurement) to measure recovery latency, lost application steps, and completion rates for controlled failures.

## Workflow DAG overhead

Build the workflow binary once in release mode, then measure validation, graph expansion, and dynamic dependency scheduling separately from subprocess execution:

```sh
cargo build --locked --release -p mesh-workflow
./target/release/mesh-workflow benchmark --tasks 10000 --width 100 \
  > /tmp/mesh-workflow-dag-10000.json
./target/release/mesh-workflow benchmark --tasks 100000 --width 1000 \
  > /tmp/mesh-workflow-dag-100000.json
```

Retain the JSON, source revision, compiler, OS, CPU, memory, power mode, task and edge counts, graph width, and exact command. The benchmark uses layered synthetic DAGs, reports validation/expansion time and dependency-ready discovery time, and performs no process or artifact I/O. It therefore measures engine overhead rather than end-to-end workload throughput.

See [energy, thermal and responsiveness evaluation](energy-thermal.md) for controlled hardware trials, instrument coverage and uncertainty, energy-domain integration, and deterministic comparisons against performance-only scheduling.

## Collective communication

See the [collective benchmark and validation guide](collectives/README.md) for CPU algorithms, Open MPI comparisons, Metal staging, failure checks and mixed ARM64/x86-64 TLS LAN runs.

## Language bindings

See the [binding overhead guide](languages/README.md) for reproducible local
Rust/C++/PyO3/Julia measurements, payload size sensitivity, ownership copies and
cooperative polling costs. These measure API boundaries rather than network speedup.

## Runtime monitoring

Use the [monitoring comparison guide and measured report](monitoring/README.md) to compare native CPU batches before/after monitoring and with a real dashboard SSE subscriber. The harness records individual trials, source revisions, environment and process RSS without substituting synthetic telemetry.

## Distributed machine learning

The [optical-digits benchmark](distributed-ml.md) measures independent job placement and sample-weighted data-parallel SGD on a mixed macOS/Linux Wi-Fi network. It records CPU baselines, convergence, gradient exchange and straggler effects.
