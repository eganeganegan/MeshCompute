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
