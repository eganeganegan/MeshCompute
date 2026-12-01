# Numerical subsystem verification

Verified numerical source: `a9453aecbc8c91af00ed4ada5c3349535994bdea`.
Later report-only commits do not change the numerical implementation. The
[measurement table](RESULTS.md) records each benchmark's actual source revision.

## macOS ARM64

Apple M4, macOS 27.0.1 (26A434), Darwin 27.0.0, Rust/Cargo 1.98.0.
The following completed successfully, in order, after all performance collection:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --offline -- -D warnings
cargo test --locked --workspace --offline
cargo build --locked --workspace --offline
cargo test --locked -p mesh-numerics --features metal --offline
cargo clippy --locked --workspace --all-targets --features mesh-numerics/metal --offline -- -D warnings
cargo +1.85.0 test --locked -p mesh-numerics --offline
```

The Metal test used a probed physical GPU and private-memory blit round trips.
Three process/CLI tests and eight numerical integration tests passed with Metal,
including loops over ranks 1..4, rectangular matrices, uneven capacities, empty
partitions, zero-weight workers, weighted admission, tensor permutations,
redistribution, SUMMA overlap, solvers, sampling, histogram edges and N-body.
Failure coverage includes descriptor mismatch, nonfinite output, allocation
admission, dropped computation futures, cancellation and an absent participant's
operation deadline. Linux default builds exercise seven integration tests because
the hardware Metal test is platform-gated.

[Full macOS log](results/2026-11-30/macos-validation.log.gz). The upstream `block`
0.1.6 dependency emits a future-incompatibility advisory when Metal is enabled;
Clippy with warnings denied passed. No check was disabled.

## Authoritative Linux Mint x86-64

Checkout `/home/anthony/MeshCompute` on `anthony@mint-lan`, Ryzen 7 8845HS,
Linux Mint 22.3, kernel 7.0.0-43-generic, Rust/Cargo 1.100.1, LLVM 23.1.5.
The checkout was inspected clean, fetched, fast-forwarded from the branch pushed
from macOS and checked against the pushed commit before verification. Source
fixes were made and committed on macOS only.

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
cargo build --locked --release -p mesh-numerics
cargo test --locked -p mesh-numerics --features metal
mpicc -O3 -Wall -Wextra -Werror docs/benchmarks/numerics/mpi.c -lblas -lm -o /tmp/mesh-numerics-mpi
```

All passed. Enabling the Metal feature on Linux still builds/tests without an
accelerator SDK and exposes no Metal allocator there. The C benchmark also
compiled on macOS with Homebrew OpenBLAS include/library flags from the guide.
Full environment records and outputs: [workspace log](results/2026-11-30/linux-validation.log.gz),
[feature fallback log](results/2026-11-30/linux-feature-fallback.log.gz).

## CI and external references

[CI run 46527423230](https://github.com/eganeganegan/MeshCompute/actions/runs/46527423230)
passed all four jobs at `a9453ae`: macOS stable, Linux x86-64 stable, Linux ARM64
stable and Rust 1.85 workspace tests. Final branch/PR check status is also
verified after publishing the report commit; that newer status is visible on the
PR without embedding its own revision in the report.

The retained datasets include 192 Mac CPU validation cases, 144 Mint CPU cases,
48 real Metal-resident cases, 96 mixed ARM64/x86-64 mutual-TLS cases and 78
optimization cases, plus strong/weak scaling and host/device comparisons. Every
emitted distributed and applicable serial/MPI output passed NumPy/SciPy
validation. Reports retain errors, solver true residuals, convergence histories,
capacity provenance, commands, rank hardware and raw timing samples. Mint's
NumPy/SciPy validation ran on Mac; its reference timings are excluded from Mint
speedup calculations. Independent MPI/BLAS timings were collected on each host.

CUDA/HIP/OpenCL numerical adapters, GPU arithmetic kernels, GPU-direct transports,
large clusters, non-Wi-Fi cluster networks and automatic gang reservation were
not implemented or verified. Strong/weak and precision findings apply to the
sampled fixtures; other matrix conditioning and larger sizes need validation.
