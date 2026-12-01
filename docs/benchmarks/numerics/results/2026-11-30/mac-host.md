Source `2ff35c5b2a217a4138f751ecdd0c1b6240b7a069`; strong; TCP loopback.

Speedup and efficiency use the separately timed serial Rust implementation on the launching host. CPU time includes allocations and communication; startup, calibration, input preparation and final result assembly are excluded. Network time is measured wait time, including synchronization. Overlapped measurements can sum above elapsed time. Fractions are not an isolated physical network penalty.

| Operation | Size | Precision | P | Distributed ms | Serial ms | Speedup | Efficiency | Comm % | Staging ms | Sent KiB | Trusted ms | MPI P ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| matmul | 128 | f64 | 2 | 3.2653 | 0.2412 | 0.074 | 0.037 | 52.6 | 0.0000 | 257.62 | 0.0178 | 0.0000 |
| axpby | 262144 | f64 | 2 | 0.8497 | 0.1524 | 0.179 | 0.090 | 47.0 | 0.0000 | 0.18 | 0.1475 | 0.0000 |
| nbody | 1024 | f64 | 2 | 2.3815 | 3.2298 | 1.356 | 0.678 | 18.9 | 0.0000 | 32.42 | 25.1036 | 0.0000 |

Trusted ms uses same-host NumPy/SciPy when present, otherwise the same-host MPI/BLAS one-rank result; 0 denotes unavailable. A speedup below one means distribution was slower.
