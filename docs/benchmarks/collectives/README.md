# Collective communication validation and measurement

The [communication contract](../../design/collectives.md) defines membership,
launching, failures, supported patterns and numerical behavior. These harnesses
require Python 3.9+, release binaries and reachable ports. MPI is optional and is
never required by a default workspace build.

## Reproducible checks

Run the full locked workspace checks from CONTRIBUTING.md on macOS and Mint:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
cargo +1.85.0 test --locked -p mesh-collective
```

Collective tests cover 1–5 ranks, every root, arbitrary-size trees, unequal/empty
ring chunks, interleaved locality domains, all ten scalar types, shape/endianness,
concurrent tagged/context-isolated receives, large duplex traffic, integer
wrapping, float special values, stale sessions, wrong capabilities, mismatched
manifests/operations/layouts, malformed frames, TLS ciphertext backpressure (using temporary OpenSSL certificates), unsupported algorithms, queue
overflow, absent members, timeout, cancellation, dropped futures and subprocess
death. The CLI test kills a participating process and requires its peer to fail
within a bound.

On a Mac with Metal hardware, also run:

```sh
cargo clippy --locked -p mesh-collective --features metal --all-targets -- -D warnings
cargo test --locked -p mesh-collective --features metal
cargo build --locked --release -p mesh-collective --features metal
```

The TLS regression reports an unverified check if the OpenSSL executable is unavailable.
The Metal test reports unavailable hardware explicitly; a skipped adapter must
not be reported as verified. CUDA/HIP/OpenCL, device-direct networking and physical
big-endian machines are unverified and unsupported. Explicit endianness conversion
is tested synthetically.

## CPU latency, bandwidth, size sensitivity and scaling

```sh
cargo build --locked --release -p mesh-collective
python3 docs/benchmarks/collectives/run.py --binary target/release/mesh-collective \
  --ranks 1 2 3 4 8 --elements 0 1 128 8192 131072 --iterations 20 --warmup 5 \
  --power-state ac-default --output /tmp/mesh-collective-cpu.json
```

The script launches separate rank processes, runs every supported operation and
algorithm, validates each result, and retains individual rank samples plus their
per-iteration maximum. Each trial gets fresh ports, epoch and capability. Process
deadlines and failure cleanup are enforced. The usual reserve-to-bind port race
can fail a trial explicitly. Record actual power/thermal governor settings in
`--power-state`, quiesce unrelated workloads and retain the full JSON. The report
includes source revision, source fingerprint, dirty status, exact command,
compiler, OS, CPU, memory and transport. Loopback rank scaling is process scaling
on one host, not independent-machine scaling.

For an established MPI comparison on Linux Mint:

```sh
mpicc -O3 -Wall -Wextra -Werror docs/benchmarks/collectives/compare_mpi.c \
  -o /tmp/mesh-collective-mpi
python3 docs/benchmarks/collectives/run.py --binary target/release/mesh-collective \
  --ranks 2 4 8 --elements 0 1 128 8192 131072 --iterations 20 --warmup 5 \
  --mpi-binary /tmp/mesh-collective-mpi --power-state ac-default \
  --output /tmp/mesh-collective-mpi-comparison.json
```

The baseline validates all eight operations with MPI_DOUBLE, MPI_SUM and root
zero, recording MPI_Wtime maximum elapsed duration across ranks. Open MPI selects
its default algorithms/transports; the launcher disables binding and permits
oversubscription explicitly. Record version, MCA overrides and affinity. MPI may
use shared memory while Mesh always uses TCP and two Tokio threads per rank.
This compares application APIs, not identical transport algorithms.

## Measurement definitions

Collective timing excludes launch, TLS handshakes, group admission, caller input
allocation/cloning, verification and the preceding synchronization barrier. Mesh
includes descriptor agreement, serialization, copies, TCP, computation and final
completion agreement. MPI includes its chosen collective and does not add Mesh's
fail-stop protocol. Report p50/p95 of the per-iteration maximum rank durations.
The raw samples represent one trial per configuration; they are not independent
repeated deployments or confidence intervals.

`effective_input_bytes_per_second` is one rank's one-block input bytes divided
by its p50 duration. It is an application rate, not wire or aggregate bandwidth.
For scatter/all-to-all the numerator is one destination block; for gather it is
one source block. Barrier has zero payload. For conservative comparisons use
`8*elements / p50(rank_max_samples_ns) * 1e9` for either implementation. Framing,
TLS, control and algorithm byte amplification are excluded from the numerator.
All-gather/all-to-all have P output blocks, so their rates are not equal useful
work to all-reduce.

Each case separately measures tensor encode+decode time, including allocations
and copies, with up to 100 samples outside the collective timer. This diagnostic
cannot be subtracted precisely from collective latency. The default sizes span
zero-byte/one-element latency through 1 MiB per block; increase sizes/repetitions
within memory limits for sustained measurements.

## Real accelerator staging

```sh
python3 docs/benchmarks/collectives/run.py --binary target/release/mesh-collective \
  --ranks 2 4 --elements 1 128 8192 131072 --iterations 20 --warmup 5 --metal \
  --power-state ac-default --output /tmp/mesh-collective-metal.json
```

Build with `--features metal` first. Each rank owns a real private Metal buffer.
Timed all-reduce includes synchronized private-to-shared blit, host copy,
blocking-pool scheduling, CPU communication and host-to-private upload. Initial
allocation/upload and final readback verification are excluded. Separate
`device_download_upload_samples_ns` include staging-buffer allocations and
command completion. These measure copied staging wall time, not isolated PCIe or
memory-bus throughput on unified-memory Apple Silicon. GPU kernels are not timed.

## Mixed ARM64 / x86-64 TLS LAN

Commit/push from macOS first; inspect the remote checkout, fetch, check out the
pushed task branch, pull with `--ff-only`, and confirm identical HEAD. Preserve
any remote work. Build release binaries on both hosts, enabling Metal on the Mac
for device tests. Substitute reachable addresses and allow the selected ports.

```sh
python3 docs/benchmarks/collectives/lan.py --binary target/release/mesh-collective \
  --local-ip 192.168.1.178 --remote-ip 192.168.1.38 --ranks-per-host 1 \
  --elements 0 1 128 8192 131072 --iterations 20 --warmup 5 \
  --power-state ac-default-both-hosts --output /tmp/mesh-collective-lan-2.json
# Repeat with --ranks-per-host 2 for four-rank cross-domain hierarchy.
# Add --metal-local for Metal private buffers on the Mac and host tensors on Mint.
```

The launcher requires clean identical source revisions. It generates an ephemeral
one-day CA and separate client/server certificates for each host, transfers only
runtime credentials/fixtures to a dedicated temporary directory, launches ranks,
validates every result and retains timing samples. Capabilities travel through
environment/stdin rather than remote command arguments. Temporary credentials are
removed afterward. It uses OpenSSL/SSH without changing firewalls or transferring
source changes. This launcher is scoped to the Mac/Mint verification pair;
architecture labels reflect that pair.

LAN tests verify portable bytes, not cross-OS native executables or distributed
GPU kernels. TLS, network, OS and architecture change together, so the measurements
cannot isolate an architecture penalty. MPI comparisons run CPU-only on Mint;
mixed-OS MPI is not installed/configured here.

## Recorded validation

See the [November 30, 2026 validation and measurement report](RESULTS.md) for
actual macOS/Mint checks, algorithm/size/scaling results, Open MPI comparisons,
real Metal staging and mixed ARM64/x86-64 TLS measurements. Compressed raw JSON
and validation logs accompany that report.
