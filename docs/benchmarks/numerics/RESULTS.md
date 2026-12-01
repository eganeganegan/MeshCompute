# Distributed numerical measurements — 2026-11-30

These are correctness-first CPU kernels. Distribution helped the larger independent Monte Carlo and direct N-body workloads on the measured machines. Small arrays, dense iterative solvers and SUMMA often lost to single-node execution. No universal crossover or accelerator compute speedup is claimed. All per-case samples, error checks, capacities, hardware records and commands are retained below.

## Environment and source

- Mac: Apple M4, 24 GiB unified memory, macOS 27.0.1 / Darwin 27.0.0 ARM64, Rust/Cargo 1.98.0; battery/default settings. Exact launch battery snapshots are in `environment.power`; approximate operator labels are not battery measurements. Release build used `cargo build --locked --release -p mesh-numerics --features metal` and host allocation unless labeled Metal.
- Mint: Ryzen 7 8845HS, x86-64, Linux Mint 22.3, kernel 7.0.0-43-generic, Rust/Cargo 1.100.1; AC, performance governor. Release build used `cargo build --locked --release -p mesh-numerics`. Full uname/toolchain/memory/CPU records are in each report.
- Open MPI 5.0.11 + Homebrew OpenBLAS on Mac; Open MPI 4.1.6 + system `libblas.so.3.12.0` (libblas3 3.12.0-3build1.1) on Mint. Exact compiler and dynamic linkage are retained. Linux system BLAS must not be described as a tuned OpenBLAS implementation.
- NumPy 2.1.3 (Apple Accelerate) / SciPy 1.17.1 supplied independent validation on Mac. Linux reports were copied to Mac for validation; their NumPy timings are explicitly incomparable and excluded from speedups. One-rank MPI/BLAS provides Linux's same-host external baseline. BLAS/OpenMP thread-limit environment variables request one thread; Accelerate's actual internal thread count was not independently instrumented.
- Mixed groups used one or two processes per machine, direct TCP with mutual TLS, over Wi-Fi (Mac en0 to Mint wlp2s0, MTU 1500). No wired-link or dedicated-network claim is made. Launches were sequential on each machine; background OS activity and Wi-Fi variability were not controlled.
- Five measured repetitions after two warmups for scaling/options/storage; three after one warmup for validation. One process launch per rank count, without confidence intervals or independent trial replication. Timings exclude group startup, calibration, input creation and final materialization. See the [protocol](README.md) for exact timing and algorithm differences.

| Dataset | Measured revision | Distributed cases | Ranks |
|---|---|---:|---|
| [mac-validation](results/2026-11-30/mac-validation.json.gz) | `e7320d130eb4` | 192 | 1, 2, 3, 4 |
| [linux-validation](results/2026-11-30/linux-validation.json.gz) | `2ff35c5b2a21` | 144 | 1, 2, 4 |
| [mac-strong](results/2026-11-30/mac-strong.json.gz) | `65f78f7ed5d3` | 93 | 1, 2, 4 |
| [linux-strong](results/2026-11-30/linux-strong.json.gz) | `65f78f7ed5d3` | 93 | 1, 2, 4 |
| [mac-weak](results/2026-11-30/mac-weak.json.gz) | `2ff35c5b2a21` | 21 | 1, 2, 4 |
| [linux-weak](results/2026-11-30/linux-weak.json.gz) | `2ff35c5b2a21` | 21 | 1, 2, 4 |
| [mac-options](results/2026-11-30/mac-options.json.gz) | `2ff35c5b2a21` | 78 | 2, 4 |
| [mac-metal-validation](results/2026-11-30/mac-metal-validation.json.gz) | `2ff35c5b2a21` | 48 | 2 |
| [mac-host](results/2026-11-30/mac-host.json.gz) | `2ff35c5b2a21` | 3 | 2 |
| [mac-metal](results/2026-11-30/mac-metal.json.gz) | `2ff35c5b2a21` | 3 | 2 |
| [lan-validation](results/2026-11-30/lan-validation.json.gz) | `a9453aecbc8c` | 96 | 2, 4 |
| [lan-strong](results/2026-11-30/lan-strong.json.gz) | `a9453aecbc8c` | 28 | 2, 4 |
| [lan-weak](results/2026-11-30/lan-weak.json.gz) | `a9453aecbc8c` | 14 | 2, 4 |

Revisions: `e7320d1` introduced the library; `65f78f7` changed two loops for current Clippy; `2ff35c5` corrected serial solver residual validation and recorded reference provenance; `a9453ae` changed process-test output spooling. The distributed numerical kernels are unchanged after `65f78f7`. Benchmarks identify their actual revision, rather than attributing old measurements to the final documentation commit.

## Numerical validation

| Dataset | Precision | Cases | Largest absolute error | Largest relative L2 error |
|---|---|---:|---:|---:|
| mac-validation | f64 | 64 | 1.82e-10 | 1.1e-09 |
| mac-validation | f32 | 64 | 3.81e-06 | 8e-06 |
| mac-validation | mixed | 64 | 1.46e-06 | 7.95e-06 |
| linux-validation | f64 | 48 | 1.82e-10 | 1.1e-09 |
| linux-validation | f32 | 48 | 3.81e-06 | 8e-06 |
| linux-validation | mixed | 48 | 1.46e-06 | 7.95e-06 |
| mac-metal-validation | f64 | 16 | 1.82e-10 | 1.1e-09 |
| mac-metal-validation | f32 | 16 | 3.81e-06 | 8e-06 |
| mac-metal-validation | mixed | 16 | 1.46e-06 | 7.95e-06 |
| lan-validation | f64 | 32 | 1.82e-10 | 1.1e-09 |
| lan-validation | f32 | 32 | 3.81e-06 | 8e-06 |
| lan-validation | mixed | 32 | 1.46e-06 | 7.95e-06 |

All emitted distributed, serial Rust and applicable MPI results passed validation. Histogram/permutation/redistribution checks and Monte Carlo hit counts were exact. Solver residuals were independently recomputed in f64 against stored inputs. Reference convergence histories, reported residual histories, iteration counts and Monte Carlo standard errors are retained in the JSON. The regression suite also exercises tight low-precision tolerances, failed admission, missing ranks, dropped futures, explicit cancellation and deadlines.

The local NumPy/Accelerate backend emitted floating-point RuntimeWarnings on finite matrix products. This is consistent with the upstream [M4 matmul warning issue](https://github.com/numpy/numpy/issues/28687); it is not a diagnosis of this installation. Later reports retain captured warnings and NumPy build provenance. The first Mac validation/strong runs predate warning capture. Outputs still passed finite numerical comparisons, including independent MPI/BLAS checks. No warning was treated as proof of correctness.

## Strong scaling and crossover

| Host | Workload | Size | P | Distributed ms | Serial Rust ms | Rust speedup | Rank efficiency | MPI one-rank ms | MPI P ms | Comm wait % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| mac | matmul | 512 | 1 | 48.123 | 16.604 | 0.345 | 0.345 | 4.843 | 4.843 | 0.6 |
| mac | matmul | 512 | 2 | 40.817 | 17.009 | 0.417 | 0.208 | 4.859 | 2.511 | 36.6 |
| mac | matmul | 512 | 4 | 33.950 | 16.722 | 0.493 | 0.123 | 4.829 | 1.841 | 61.8 |
| mac | dot | 262144 | 1 | 0.739 | 0.187 | 0.253 | 0.253 | 0.046 | 0.046 | 43.3 |
| mac | dot | 262144 | 2 | 0.698 | 0.187 | 0.268 | 0.134 | 0.052 | 0.019 | 63.0 |
| mac | dot | 262144 | 4 | 0.751 | 0.187 | 0.249 | 0.062 | 0.051 | 0.011 | 79.9 |
| mac | cg | 64 | 1 | 3.472 | 0.097 | 0.028 | 0.028 | 0.023 | 0.023 | 79.0 |
| mac | cg | 64 | 2 | 7.620 | 0.097 | 0.013 | 0.006 | 0.020 | 0.026 | 90.3 |
| mac | cg | 64 | 4 | 19.870 | 0.097 | 0.005 | 0.001 | 0.021 | 0.041 | 96.4 |
| mac | jacobi | 64 | 1 | 2.495 | 0.201 | 0.080 | 0.080 | 0.085 | 0.085 | 65.1 |
| mac | jacobi | 64 | 2 | 5.338 | 0.202 | 0.038 | 0.019 | 0.076 | 0.056 | 84.7 |
| mac | jacobi | 64 | 4 | 15.363 | 0.213 | 0.014 | 0.003 | 0.076 | 0.070 | 94.3 |
| mac | monte-carlo | 8000000 | 1 | 6.860 | 6.396 | 0.932 | 0.932 | 8.555 | 8.555 | 2.3 |
| mac | monte-carlo | 8000000 | 2 | 3.696 | 6.519 | 1.764 | 0.882 | 8.598 | 4.331 | 6.9 |
| mac | monte-carlo | 8000000 | 4 | 2.325 | 6.469 | 2.782 | 0.695 | 8.562 | 2.196 | 22.1 |
| mac | nbody | 4096 | 1 | 51.161 | 49.166 | 0.961 | 0.961 | 51.393 | 51.393 | 0.6 |
| mac | nbody | 4096 | 2 | 28.198 | 51.449 | 1.825 | 0.912 | 51.659 | 26.888 | 1.5 |
| mac | nbody | 4096 | 4 | 15.169 | 51.742 | 3.411 | 0.853 | 52.451 | 13.916 | 27.9 |
| linux | matmul | 512 | 1 | 80.686 | 27.428 | 0.340 | 0.340 | 76.529 | 76.529 | 0.6 |
| linux | matmul | 512 | 2 | 75.869 | 25.579 | 0.337 | 0.169 | 74.521 | 40.277 | 55.3 |
| linux | matmul | 512 | 4 | 58.795 | 25.757 | 0.438 | 0.110 | 77.734 | 28.015 | 65.7 |
| linux | dot | 262144 | 1 | 2.121 | 0.304 | 0.143 | 0.143 | 0.183 | 0.183 | 27.1 |
| linux | dot | 262144 | 2 | 1.469 | 0.292 | 0.199 | 0.099 | 0.188 | 0.100 | 58.4 |
| linux | dot | 262144 | 4 | 1.574 | 0.308 | 0.195 | 0.049 | 0.243 | 0.090 | 69.9 |
| linux | cg | 64 | 1 | 10.683 | 0.214 | 0.020 | 0.020 | 0.059 | 0.059 | 77.9 |
| linux | cg | 64 | 2 | 21.344 | 0.165 | 0.008 | 0.004 | 0.058 | 0.057 | 89.8 |
| linux | cg | 64 | 4 | 53.564 | 0.158 | 0.003 | 0.001 | 0.065 | 0.118 | 94.0 |
| linux | jacobi | 64 | 1 | 7.343 | 0.350 | 0.048 | 0.048 | 0.139 | 0.139 | 68.9 |
| linux | jacobi | 64 | 2 | 15.287 | 0.300 | 0.020 | 0.010 | 0.135 | 0.129 | 84.9 |
| linux | jacobi | 64 | 4 | 39.714 | 0.290 | 0.007 | 0.002 | 0.221 | 0.221 | 92.3 |
| linux | monte-carlo | 8000000 | 1 | 36.452 | 25.014 | 0.686 | 0.686 | 20.207 | 20.207 | 1.7 |
| linux | monte-carlo | 8000000 | 2 | 19.946 | 25.195 | 1.263 | 0.632 | 20.736 | 11.367 | 8.7 |
| linux | monte-carlo | 8000000 | 4 | 14.389 | 26.843 | 1.866 | 0.466 | 19.512 | 6.568 | 46.5 |
| linux | nbody | 4096 | 1 | 72.842 | 69.355 | 0.952 | 0.952 | 65.845 | 65.845 | 0.6 |
| linux | nbody | 4096 | 2 | 41.348 | 65.905 | 1.594 | 0.797 | 68.682 | 38.116 | 22.7 |
| linux | nbody | 4096 | 4 | 26.028 | 71.241 | 2.737 | 0.684 | 57.457 | 15.359 | 26.7 |

Fresh residuals on the dense solver fixtures:

| Host | Solver | P | n | Iterations | Initial residual | Final true residual | Target |
|---|---|---:|---:|---:|---:|---:|---:|
| mac | cg | 4 | 64 | 16 | 2.35 | 1.12e-09 | 2.35e-09 |
| mac | jacobi | 4 | 64 | 27 | 2.35 | 1.6e-09 | 2.35e-09 |
| linux | cg | 4 | 64 | 16 | 2.35 | 1.12e-09 | 2.35e-09 |
| linux | jacobi | 4 | 64 | 27 | 2.35 | 1.6e-09 | 2.35e-09 |

First observed size faster than each baseline, considering multi-rank cases only (this is a sampled crossover, not a continuous threshold):

| Host | Workload | First vs serial Rust | First vs same-host NumPy/SciPy | First vs one-rank MPI/BLAS |
|---|---|---|---|---|
| mac | matmul | none tested | none tested | none tested |
| mac | matvec | none tested | none tested | none tested |
| mac | dot | none tested | none tested | none tested |
| mac | reduce | none tested | none tested | none tested |
| mac | norm | none tested | none tested | none tested |
| mac | axpby | none tested | none tested | none tested |
| mac | cg | none tested | none tested | none tested |
| mac | jacobi | none tested | none tested | none tested |
| mac | monte-carlo | 1000000 | 1000000 | 1000000 |
| mac | nbody | 1024 | 1024 | 1024 |
| mac | histogram | none tested | 65536 | none tested |
| linux | matmul | none tested | not measured on Mint | 512 |
| linux | matvec | none tested | not measured on Mint | none tested |
| linux | dot | none tested | not measured on Mint | none tested |
| linux | reduce | none tested | not measured on Mint | none tested |
| linux | norm | none tested | not measured on Mint | none tested |
| linux | axpby | none tested | not measured on Mint | none tested |
| linux | cg | none tested | not measured on Mint | none tested |
| linux | jacobi | none tested | not measured on Mint | none tested |
| linux | monte-carlo | 1000000 | not measured on Mint | 1000000 |
| linux | nbody | 1024 | not measured on Mint | 1024 |
| linux | histogram | none tested | not measured on Mint | none tested |

A gain against Linux system BLAS does not establish a gain against an optimized BLAS. In particular, SUMMA can beat that baseline while remaining slower than serial Rust. The MPI GEMM alternative uses row blocks and a replicated B with CBLAS, while Mesh uses weighted SUMMA and reference loops. Solvers and small vector operations are dominated by repeated agreement/exchange/synchronization. Detailed tables retain every slower case: [Mac](results/2026-11-30/mac-strong.md), [Mint](results/2026-11-30/linux-strong.md).

## Weak scaling

| Host | Workload | P | Size | Work/rank relative to base | Weak efficiency vs serial base |
|---|---|---:|---:|---:|---:|
| mac | matmul | 2 | 323 | 1.004 | 0.127 |
| mac | dot | 2 | 131072 | 1.000 | 0.069 |
| mac | cg | 2 | 91 | 1.011 | 0.011 |
| mac | jacobi | 2 | 91 | 1.011 | 0.034 |
| mac | monte-carlo | 2 | 2000000 | 1.000 | 0.714 |
| mac | nbody | 2 | 1448 | 1.000 | 0.830 |
| mac | histogram | 2 | 131072 | 1.000 | 0.186 |
| mac | matmul | 4 | 406 | 0.997 | 0.112 |
| mac | dot | 4 | 262144 | 1.000 | 0.061 |
| mac | cg | 4 | 128 | 1.000 | 0.004 |
| mac | jacobi | 4 | 128 | 1.000 | 0.012 |
| mac | monte-carlo | 4 | 4000000 | 1.000 | 0.590 |
| mac | nbody | 4 | 2048 | 1.000 | 0.656 |
| mac | histogram | 4 | 262144 | 1.000 | 0.139 |
| linux | matmul | 2 | 323 | 1.004 | 0.116 |
| linux | dot | 2 | 131072 | 1.000 | 0.051 |
| linux | cg | 2 | 91 | 1.011 | 0.008 |
| linux | jacobi | 2 | 91 | 1.011 | 0.022 |
| linux | monte-carlo | 2 | 2000000 | 1.000 | 0.586 |
| linux | nbody | 2 | 1448 | 1.000 | 0.770 |
| linux | histogram | 2 | 131072 | 1.000 | 0.207 |
| linux | matmul | 4 | 406 | 0.997 | 0.105 |
| linux | dot | 4 | 262144 | 1.000 | 0.071 |
| linux | cg | 4 | 128 | 1.000 | 0.004 |
| linux | jacobi | 4 | 128 | 1.000 | 0.009 |
| linux | monte-carlo | 4 | 4000000 | 1.000 | 0.496 |
| linux | nbody | 4 | 2048 | 1.000 | 0.649 |
| linux | histogram | 4 | 262144 | 1.000 | 0.183 |

Weak efficiency is `T_serial(base)/T_distributed(P,scaled_size)`; values below one expose overhead. Dense solvers use the N² work model and can change convergence counts as N grows. Integer rounding is shown. [Mac details](results/2026-11-30/mac-weak.md), [Mint details](results/2026-11-30/linux-weak.md).

## Optimizations and residency

| P | Precision | Best SUMMA ms | Best overlap / panel / chunk | Worst SUMMA ms | Fused AXPBY ms | Unfused ms | Jacobi outer iterations: 1 / 4 sweeps |
|---:|---|---:|---|---:|---:|---:|---|
| 2 | f64 | 8.857 | True / 64 / 8192 | 20.206 | 0.844 | 2.487 | 27 / 14 |
| 2 | f32 | 9.341 | True / 64 / 8192 | 19.110 | 0.762 | 2.265 | 14 / 7 |
| 2 | mixed | 8.863 | True / 64 / 8192 | 19.421 | 0.713 | 2.260 | 14 / 7 |
| 4 | f64 | 7.431 | True / 64 / 8192 | 18.500 | 0.597 | 1.850 | 27 / 15 |
| 4 | f32 | 6.654 | False / 64 / 8192 | 18.382 | 0.586 | 1.765 | 14 / 8 |
| 4 | mixed | 7.345 | False / 64 / 8192 | 22.925 | 0.651 | 1.596 | 14 / 8 |

These configurations are an exploratory sample, not statistically established winners. Every option/precision case passed reference validation. Solver fixtures request rtol=1e-9 for f64 and rtol=1e-5 for f32/mixed; cross-precision solver timings therefore use different stopping targets. Mixed precision trades f32 storage for f64 accumulation; no automatic precision selection is enabled. Adaptive cases perform real migration using declared synthetic throughput changes; predicted improvement is not a measured speedup. Local Jacobi sweeps reduce exchanges but change the convergence path. [All option timings and errors](results/2026-11-30/mac-options.md).

| Workload | P | Host ms | Metal resident / CPU compute ms | Median max-rank staging ms |
|---|---:|---:|---:|---:|
| matmul | 2 | 3.265 | 13.333 | 10.193 |
| axpby | 2 | 0.850 | 2.621 | 2.045 |
| nbody | 2 | 2.382 | 6.189 | 3.918 |

Metal partitions were real private buffers; downloads/uploads and completion waits are measured. Arithmetic remains on the CPU. Staging includes buffer encoding/allocation and can have outliers; component times are not an additive decomposition. This is a penalty measurement, with no GPU-kernel or GPU-direct networking claim.

## Mixed-machine network costs

| Workload | Size | P | TLS LAN ms | Mac serial ms | Speedup vs Mac serial | Comm wait % | Sent KiB per operation |
|---|---:|---:|---:|---:|---:|---:|---:|
| matmul | 32 | 2 | 91.233 | 0.008 | 0.000 | 98.7 | 16.1 |
| matmul | 512 | 2 | 1152.624 | 16.580 | 0.014 | 95.6 | 4080.8 |
| dot | 1024 | 2 | 89.723 | 0.001 | 0.000 | 99.8 | 0.3 |
| dot | 262144 | 2 | 88.818 | 0.174 | 0.002 | 99.3 | 0.3 |
| cg | 16 | 2 | 2279.259 | 0.008 | 0.000 | 99.8 | 17.6 |
| cg | 64 | 2 | 2494.186 | 0.103 | 0.000 | 99.8 | 31.1 |
| jacobi | 16 | 2 | 1540.168 | 0.013 | 0.000 | 99.9 | 14.1 |
| jacobi | 64 | 2 | 1563.483 | 0.199 | 0.000 | 99.6 | 24.6 |
| monte-carlo | 10000 | 2 | 116.016 | 0.007 | 0.000 | 99.9 | 0.3 |
| monte-carlo | 8000000 | 2 | 100.342 | 6.463 | 0.064 | 90.1 | 0.3 |
| nbody | 32 | 2 | 63.102 | 0.003 | 0.000 | 98.9 | 1.4 |
| nbody | 4096 | 2 | 124.069 | 47.518 | 0.383 | 72.3 | 128.5 |
| histogram | 1024 | 2 | 89.915 | 0.001 | 0.000 | 99.8 | 0.4 |
| histogram | 262144 | 2 | 88.147 | 0.309 | 0.004 | 98.6 | 0.4 |
| matmul | 32 | 4 | 121.075 | 0.007 | 0.000 | 99.6 | 27.8 |
| matmul | 512 | 4 | 910.187 | 16.497 | 0.018 | 97.9 | 6616.6 |
| dot | 1024 | 4 | 183.640 | 0.001 | 0.000 | 99.9 | 1.5 |
| dot | 262144 | 4 | 109.636 | 0.174 | 0.002 | 99.3 | 1.5 |
| cg | 16 | 4 | 5370.451 | 0.007 | 0.000 | 99.9 | 75.0 |
| cg | 64 | 4 | 5038.098 | 0.089 | 0.000 | 99.9 | 117.3 |
| jacobi | 16 | 4 | 3626.184 | 0.013 | 0.000 | 99.9 | 62.5 |
| jacobi | 64 | 4 | 3624.067 | 0.182 | 0.000 | 99.9 | 94.3 |
| monte-carlo | 10000 | 4 | 108.594 | 0.007 | 0.000 | 99.9 | 1.5 |
| monte-carlo | 8000000 | 4 | 114.468 | 6.369 | 0.056 | 95.5 | 1.5 |
| nbody | 32 | 4 | 150.043 | 0.003 | 0.000 | 99.6 | 5.5 |
| nbody | 4096 | 4 | 223.293 | 46.936 | 0.210 | 92.3 | 386.5 |
| histogram | 1024 | 4 | 109.953 | 0.001 | 0.000 | 99.9 | 1.7 |
| histogram | 262144 | 4 | 110.687 | 0.311 | 0.003 | 99.4 | 1.7 |

None of the 28 sampled LAN strong cases beat the launching Mac serial baseline under these Wi-Fi conditions. All mixed ARM64/x86-64 validation cases passed in f64, f32 and mixed policies. Per-rank measured capacities and resulting unequal ownership are retained. LAN timing includes CPU imbalance, Wi-Fi and TLS; it cannot isolate network-only latency by subtracting loopback results on a different population of CPUs. Communication wait includes synchronization and descriptor agreement. Frame bytes exclude TLS records and the separate control socket. [Mixed strong](results/2026-11-30/lan-strong.md) and [mixed weak](results/2026-11-30/lan-weak.md) retain all cases. The mixed weak report starts at P=2 and therefore does not infer a P=1 weak-efficiency baseline; homogeneous weak-efficiency measurements are above.

## Verification and remaining limits

The full locked fmt, Clippy with warnings denied, workspace tests and build passed on macOS and authoritative Mint. Numerical tests passed on Rust 1.85 and with actual Metal staging; native-process tests and explicit failure/deadline/cancellation paths passed. CI additionally covers Linux ARM64. See [validation evidence](VALIDATION.md) for revision, commands and logs.

No CUDA/HIP/OpenCL numerical adapter, accelerator arithmetic kernel, dynamic group recovery, controller gang reservation, sparse solver, tuned distributed BLAS or dedicated cluster-network measurement is claimed. Results are limited to the recorded machines, small rank counts, sampled sizes and fixtures. Performance on larger clusters and numerical behavior on other problem conditioning remain unverified.
