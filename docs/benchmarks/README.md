# Benchmarking

## Local worker startup and inspection

Use a release build and run the binary directly so Cargo is outside the measurement. The following optional check uses `hyperfine` to sample startup, hardware discovery, and JSON serialization together.

```sh
cargo build --locked --release -p mesh-worker
hyperfine --warmup 5 --runs 50 --export-json /tmp/mesh-inspect.json \
  './target/release/mesh-worker --version' \
  './target/release/mesh-worker inspect'
```

The version command provides a startup reference. Keep individual distributions and use the inspection command's end-to-end time as the primary measurement. Record source revision, dependency lockfile, compiler, OS, CPU, memory, power mode, benchmark command, and sample count. This repository currently contains no measured results.

Future networked milestones should report dispatch throughput and latency percentiles with worker count, concurrency, transport, database configuration, and payload sizes. Measure cache hit rates, bytes transferred, and placement effects on the same recorded workload mixes. Use backend-specific numerical correctness tests independently of performance measurements.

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
