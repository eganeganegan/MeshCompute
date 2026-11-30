# Collective validation and measured baselines — November 30, 2026

All retained measurements use source commit `96d037ca514ed450fe7a1c425d29f6bd17905783`
and source SHA-256 `3ae449e6aa0e448df3bc690c5514582aa1ece37db4ae32ffdeafe6cd172ecf6f`.
The macOS and Mint source fingerprints match. Checkouts were clean during the
measurements. Subsequent commits only package this report and its raw evidence.
Each configuration has five warmups and twenty timed iterations. Durations below
are p50/p95 of per-iteration maximum rank durations; MB/s uses decimal megabytes
and one-block input bytes, as defined in the [measurement guide](README.md).

## Environments and checks

- Apple M4, 24 GiB RAM, macOS 27.0.1 / Darwin 27.0.0 ARM64, Rust/Cargo 1.98.0. Battery power, low-power mode off; local CPU/Metal trials started at 49% charge. Metal tests use real private memory and completed blits on this device.
- Ryzen 7 8845HS, 8 cores / 16 threads, approximately 13.4 GiB usable RAM, Linux Mint 22.3, kernel 7.0.0-43-generic x86-64, Rust/Cargo 1.100.1. AC power, CPU governor `performance`.
- LAN uses the Mac's en0 and Mint's wlp2s0 Wi-Fi path, MTU 1500, direct peer mutual TLS. Two ranks means one process per host; four means two per host and two locality domains.
- Normal desktop sessions, no affinity or thermal stabilization. Loopback is process scaling on a shared host. MPI can use its own shared-memory path; Mesh uses TCP and two Tokio executor threads per rank. These runs do not isolate architecture, network, or power effects.

Full `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets -- -D warnings`,
`cargo test --locked --workspace`, and `cargo build --locked --workspace` passed on
both hosts at the measured source. macOS workspace tests passed 121 tests; Mint
passed 122. Each skipped only the pre-existing opt-in artifact benchmark. The
collective package passed fourteen tests on Rust 1.85 and fifteen with real Metal
enabled on macOS, including the OpenSSL-backed TLS regression. Feature-enabled
Clippy and release collective builds also passed. Local Cargo checks used
`--offline`; Mint used the full commands above. Exact uname/toolchain details are
retained in raw reports and the [Mint validation log](results/linux-validation.log.gz).
The [macOS tests](results/macos-tests.log.gz), [MSRV tests](results/msrv-tests.log.gz),
and [Metal tests](results/metal-tests.log.gz) preserve their individual results.

The LAN investigation reproduced a TLS ciphertext-tail stall under backpressure.
Removing the explicit frame flush made the new bounded-duplex regression time
out; restoring it passed. The final measured revision flushes both control and
data frames. The original failed LAN trial is not included as a performance
sample. Collective admission also bounds aggregate contribution bytes to avoid
mailbox starvation, and the full join uses one total operation deadline.

## Open MPI comparison

The baseline uses Open MPI 4.1.6 and was compiled with
`mpicc -O3 -Wall -Wextra -Werror`, default collective
selection/transports, `--oversubscribe --bind-to none`, no custom MCA tuning.
Root zero, f64/SUM, same input element counts and sample counts. Timed MPI does
not add Mesh's operation/failure agreement protocol. All eight operations
validated their outputs. Four ranks, 1 MiB per source/destination block (barrier
has zero bytes):

| Operation | Mesh algorithm | Mesh p50 ms | Mesh p95 ms | MPI p50 ms | MPI p95 ms |
| --- | --- | --- | --- | --- | --- |
| broadcast | tree | 2.883 | 4.224 | 0.334 | 0.426 |
| scatter | direct/control | 5.103 | 6.282 | 0.549 | 0.711 |
| gather | direct/control | 3.571 | 5.349 | 0.667 | 0.904 |
| all-gather | ring | 8.366 | 10.036 | 1.235 | 2.557 |
| reduce | tree | 2.094 | 3.254 | 0.500 | 0.841 |
| all-reduce | tree | 3.174 | 5.595 | 0.376 | 0.484 |
| barrier | direct/control | 0.292 | 0.407 | 0.004 | 0.019 |
| all-to-all | direct/control | 7.809 | 9.703 | 1.351 | 2.958 |

MPI was faster in these loopback comparisons. Different transports, execution
threads, serialization and failure agreement prevent attribution to algorithm
choice alone. These are single trials, not confidence intervals or a general MPI
performance claim.

## Algorithm comparison and collective scaling

One MiB all-reduce on Mint; each rank contributes one f64 vector. The hierarchy
row on loopback uses one domain, so its inter-domain phase has one leader. The
cross-host hierarchy is measured separately below.

| Algorithm | 2 ranks p50 ms | 4 ranks p50 ms | 8 ranks p50 ms |
| --- | --- | --- | --- |
| linear | 3.390 | 4.600 | 10.622 |
| tree | 1.196 | 3.174 | 6.920 |
| ring | 3.454 | 4.409 | 7.562 |
| recursive-doubling | 1.038 | 4.467 | 10.812 |
| hierarchical | 1.371 | 3.145 | 6.927 |
| Open MPI default | 0.281 | 0.376 | 0.823 |

Four-rank tree and hierarchical implementations compared with their linear references, 1 MiB:

| Host | Operation | Linear p50 ms | Tree p50 ms | Hierarchy p50 ms |
| --- | --- | --- | --- | --- |
| M4 | broadcast | 0.855 | 0.660 | 0.648 |
| M4 | reduce | 0.741 | 0.840 | 0.812 |
| Mint | broadcast | 3.145 | 2.883 | 2.960 |
| Mint | reduce | 3.012 | 2.094 | 1.997 |

The measurements do not establish a universal winning algorithm. Ring is
implemented as reduce-scatter plus all-gather with uneven/empty chunks; recursive
doubling applies only to power-of-two groups. Correctness also covers three/five
ranks and every root; the M4 process benchmark includes one, two, three, four and
eight ranks.

## Message sizes, effective bandwidth and serialization

Four-rank tree all-reduce on Mint. Encode+decode is the median pooled standalone
rank diagnostic, not a subtractable part of the maximum-rank latency.

| Block bytes | p50 µs | p95 µs | Effective MB/s | Encode+decode µs |
| --- | --- | --- | --- | --- |
| 0 | 446.43 | 914.24 | 0.00 | 1.19 |
| 8 | 468.99 | 555.66 | 0.02 | 1.19 |
| 1024 | 477.30 | 558.04 | 2.15 | 2.37 |
| 65536 | 708.83 | 876.24 | 92.46 | 4.75 |
| 1048576 | 3173.70 | 5594.65 | 330.40 | 85.49 |

The rate excludes framing/TLS/control bytes and is not aggregate or bus bandwidth.
Fixtures contain repeated rank-dependent f64 values; no compression is used.
All-gather/all-to-all produce multiple blocks and should not be treated as equal
useful work to all-reduce.

## Real accelerator staging

One MiB ring all-reduce on the M4. Each rank's private Metal buffer is downloaded,
reduced on CPUs, then uploaded. The standalone staging column pools each rank's
explicit download+upload diagnostic samples. Allocation and command completion
are included there. Kernel execution and GPU-direct networking are not measured.

| Ranks | Host p50 ms | Metal-staged p50 ms | Download+upload p50 µs |
| --- | --- | --- | --- |
| 2 | 0.704 | 1.440 | 655.08 |
| 4 | 1.437 | 2.626 | 857.29 |

## Mixed ARM64 / x86-64 TLS LAN

Every supported CPU operation/algorithm and all five sizes (0, 8 B, 1 KiB, 64 KiB,
1 MiB per block) passed on both two-rank and four-rank groups. These are genuine
cross-host data paths, with separate mutually authenticated control and bulk
connections. LAN workloads use f64/SUM and root zero; the broader dtype and
root coverage comes from the portable codec and group integration tests.
One MiB all-reduce:

| Ranks | Algorithm | p50 ms | p95 ms | Effective MB/s |
| --- | --- | --- | --- | --- |
| 2 | linear | 253.694 | 1501.379 | 4.13 |
| 2 | tree | 271.889 | 1025.450 | 3.86 |
| 2 | ring | 371.118 | 463.312 | 2.83 |
| 2 | recursive-doubling | 226.830 | 272.240 | 4.62 |
| 2 | hierarchical | 257.541 | 944.596 | 4.07 |
| 4 | linear | 514.155 | 623.638 | 2.04 |
| 4 | tree | 748.866 | 2047.602 | 1.40 |
| 4 | ring | 298.308 | 1966.957 | 3.52 |
| 4 | recursive-doubling | 301.701 | 413.999 | 3.48 |
| 4 | hierarchical | 657.824 | 2209.685 | 1.59 |

A separate mixed-buffer run passed all five all-reduce algorithms at all four
nonempty sizes: real Metal private memory on ARM64 and host memory on x86-64.
For the 1 MiB ring case, host-only p50 was 371.118 ms and Metal-staged p50 was
360.506 ms; the Mac's separate download+upload median was 2157.88 µs.
These separate trials do not isolate staging cost from Wi-Fi variability.

Across the retained reports, 1,018 configurations validated their results with twenty timed samples each.

## Raw evidence and remaining coverage

Reports are gzip-compressed JSON with commands, source identity, environment and
all individual samples. Decompress with `gzip -dc FILE.json.gz`.

- [M4 CPU/process scaling](results/macos-cpu.json.gz)
- [M4 real Metal staging](results/macos-metal.json.gz)
- [Mint CPU and Open MPI](results/linux-mpi.json.gz)
- [Two-rank mixed-architecture TLS](results/lan-2.json.gz)
- [Four-rank mixed-architecture TLS and hierarchy](results/lan-4.json.gz)
- [Mixed Metal/host TLS](results/lan-metal-2.json.gz)

Linux ARM64 hardware was unavailable for this run; its CI matrix entry is not a
local verification result. Physical big-endian execution is unverified; explicit
byte swapping and all portable scalar types are tested. CUDA/HIP/OpenCL staging,
GPU-direct/zero-copy networking, shared-memory fast paths, dynamic membership,
subgroup splitting, wildcard/self messages, variable-count collectives and
controller gang reservation are unsupported. Group provisioning is manual or
launcher-managed, and any failed epoch must be restarted consistently. See the
[complete contract](../../design/collectives.md) for numerical ordering, memory
limits and recovery semantics.
