# Numerical validation and performance

The native `mesh-numerics` binary runs real processes over the collective transport.
`serial` mode runs the same reference CPU kernels without Tokio or communication.
`run.py` launches loopback groups or an equal number of ranks on each LAN host;
local ownership uses independently measured workload-specific CPU capacities.
`validate.py` checks outputs against NumPy/SciPy, measures error and validates true
solver residuals. `analyze.py` computes speedups, efficiency, traffic and wait time.
See the [measured results](RESULTS.md) and [verification evidence](VALIDATION.md).
See [the numerical contract](../../design/distributed-numerics.md) for limitations.

## Reproduce

Use a committed clean checkout and record source revision, `uname -a`, `rustc -Vv`,
`cargo -V`, CPU/memory, power source/governor, network and build command. Run one
experiment at a time without other benchmark load. Preserve raw samples, capacity
provenance and rank hardware records. Do not present loopback as physical-network
bandwidth. Python 3, OpenSSL and SSH/SCP support the launchers; reference validation
requires NumPy 2.x and SciPy with the CG rtol API. MPI and CBLAS are optional independent benchmarks.

```sh
cargo build --locked --release -p mesh-numerics
python3 docs/benchmarks/numerics/run.py --binary target/release/mesh-numerics \
  --suite validation --ranks 1 2 3 4 --precisions f64 f32 mixed \
  --iterations 3 --warmup 1 --reference --power-state AC-default \
  --output /tmp/numerics-validation.json
python3 docs/benchmarks/numerics/run.py --binary target/release/mesh-numerics \
  --suite strong --ranks 1 2 4 --iterations 5 --warmup 2 \
  --reference --power-state AC-default --output /tmp/numerics-strong.json
python3 docs/benchmarks/numerics/run.py --binary target/release/mesh-numerics \
  --suite weak --ranks 1 2 4 --matrix-sizes 128 --solver-sizes 64 \
  --vector-sizes 65536 --sample-sizes 1000000 --particle-sizes 512 \
  --reference --power-state AC-default --output /tmp/numerics-weak.json
python3 docs/benchmarks/numerics/run.py --binary target/release/mesh-numerics \
  --suite optimizations --ranks 2 4 --precisions f64 f32 mixed \
  --reference --power-state AC-default --output /tmp/numerics-options.json
python3 docs/benchmarks/numerics/analyze.py /tmp/numerics-strong.json \
  --output /tmp/numerics-strong.md --json /tmp/numerics-summary.json
```

Solver fixtures use explicit rtol=1e-9 for f64 and rtol=1e-5 for f32/mixed.
Cross-precision solver timings compare different stopping targets; use the stored
residuals and errors to assess the tradeoff.

`--workloads` restricts operations. Size families are selectable through
`--matrix-sizes`, `--solver-sizes`, `--vector-sizes`, `--sample-sizes` and
`--particle-sizes`. `--iterations` is 1..20; it measures repeated operations after
warmup. This is one process launch per rank count, not independent statistical
replication. Repeat whole invocations to establish confidence intervals. p50/p95
use sorted index floor((count-1)*percentile/100); five samples are not a reliable
tail-latency estimate. Full output values are removed only after validation.

Build the independent f64 MPI/BLAS baseline on Linux:

```sh
mpicc -O3 -Wall -Wextra -Werror docs/benchmarks/numerics/mpi.c \
  -lblas -lm -o /tmp/mesh-numerics-mpi
python3 docs/benchmarks/numerics/run.py --binary target/release/mesh-numerics \
  --suite strong --ranks 1 2 4 --mpi-binary /tmp/mesh-numerics-mpi \
  --iterations 5 --warmup 2 --power-state AC-default \
  --output /tmp/numerics-mpi-raw.json
```

On macOS with Homebrew Open MPI/OpenBLAS, compile with
`-I/opt/homebrew/opt/openblas/include -L/opt/homebrew/opt/openblas/lib -lopenblas`
in place of `-lblas`. The runner records compiler, MPI version and dynamic linkage.
MPI runs use `--oversubscribe --bind-to none`. BLAS/OpenMP thread limits are one.
Supported alternatives: GEMM, matvec, dot, sum, L2, AXPBY, CG, Jacobi, Monte Carlo,
N-body and histograms. The one-rank MPI binary bypasses communication inside each
kernel and provides a same-host single-node BLAS baseline. Multi-rank GEMM uses
row strips and a full B broadcast, unlike Mesh SUMMA; MPI uses equal rows, unlike
Mesh's measured weights. CG checks fresh residuals each iteration in both. Publish
these differences and all unfavorable cases, rather than interpreting timings as
an isolated transport comparison. MPI N-body includes small count-array allocation;
other work buffers are preallocated, while the Rust APIs allocate their outputs.

A reference host can validate a report collected elsewhere:

```sh
python3 docs/benchmarks/numerics/validate.py /tmp/numerics-mpi-raw.json \
  --output /tmp/numerics-mpi-validated.json
```

Timings from a different reference host are explicitly marked incomparable and
are excluded from speedup calculations. Validation covers every emitted value,
absolute/relative error, reference backend/build metadata and captured runtime warnings, exact histogram and Monte Carlo counts, and f64 true
solver residuals. SciPy CG / NumPy solve supply trusted solutions and recorded
reference convergence histories. Block-Jacobi reference timing uses conventional
single-node sweeps; its path can differ from frozen-remote distributed sweeps.

For Metal residency, build with `--features metal` and pass `--metal-local`.
Compare the same case/ranks with host storage. `staging_ns` includes downloads,
uploads, associated encoding/allocation and synchronization. CPU kernels still do
all arithmetic; this measures a residency penalty, not GPU compute performance.

## Mixed ARM64/x86-64 LAN

Push and fast-forward an identical clean source revision on both hosts, then build
release binaries there. Provision SSH, network access and OpenSSL. The launcher
creates ephemeral job credentials and mutual TLS certificates; it removes them
after process cleanup. No credentials belong in retained reports.

```sh
python3 docs/benchmarks/numerics/run.py --binary target/release/mesh-numerics \
  --remote anthony@mint-lan --remote-repo /home/anthony/MeshCompute \
  --local-ip 192.168.1.178 --remote-ip 192.168.1.38 \
  --suite validation --ranks 2 4 --precisions f64 f32 mixed \
  --iterations 3 --warmup 1 --reference --power-state both-hosts-recorded \
  --output /tmp/numerics-lan.json
```

Use `--suite strong` or `weak` with chosen size families for LAN performance.
Open default ports 34600..34664 or set `--port`. The Mac serial/reference timing
is the launching-host baseline; do not substitute combined CPU counts as a
single-node baseline or infer a homogeneous efficiency from this mixed group.

## Interpretation

- Timed operation latency is the per-sample maximum rank elapsed time. Preparation,
  group startup/TLS, calibration, inter-sample barrier and final materialization
  are outside it; operation descriptor agreement, completion barrier, output
  allocation, staging, redistribution and kernel work are inside. Small tasks
  in a cold application will cost more than these steady-state timings.
- Strong speedup is `T_serial(N)/T_distributed(P,N)` and efficiency is speedup/P.
  Keep single-node Rust and same-host NumPy/SciPy or one-rank MPI/BLAS comparisons
  separate. Numerical equivalence does not mean equal algorithm or optimization.
- Weak cases hold work/rank approximately fixed: n scales with P^(1/3) for GEMM,
  P^(1/2) for dense solvers/matvec/N-body, and P for linear operations. Integer
  rounding is recorded as actual work/rank ratio. Solvers can change iteration
  counts; report those as well. Weak efficiency is `T_serial(base)/T_distributed`.
- `communication_ns` measures time awaiting collective/peer operations, including
  synchronization and control agreement; it is an overhead proxy, not a physical
  network-only counterfactual. Compute, communication and staging measurements
  can overlap. `sent_frame_bytes` sums data-plane frame lengths across ranks,
  including headers/acknowledgements; it excludes TLS and the dedicated control
  socket. Bytes/elapsed is effective framed throughput, not link utilization.
- Optimization cases vary SUMMA panel size, chunk size and async overlap; fused
  versus unfused AXPBY; precision; block-Jacobi communication avoidance; and real
  adaptive redistribution driven by a declared synthetic throughput perturbation.
  Adaptive predicted improvements are model outputs, not observed speedups.
- Identify the first measured size beating each applicable single-node baseline,
  and state when no tested size does. Keep slower cases. Results apply only to
  recorded machines, configurations, source and sampled workload sizes.
