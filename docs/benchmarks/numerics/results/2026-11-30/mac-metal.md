Source `2ff35c5b2a217a4138f751ecdd0c1b6240b7a069`; strong; TCP loopback.

Speedup and efficiency use the separately timed serial Rust implementation on the launching host. CPU time includes allocations and communication; startup, calibration, input preparation and final result assembly are excluded. Network time is measured wait time, including synchronization. Overlapped measurements can sum above elapsed time. Fractions are not an isolated physical network penalty.

| Operation | Size | Precision | P | Distributed ms | Serial ms | Speedup | Efficiency | Comm % | Staging ms | Sent KiB | Trusted ms | MPI P ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| matmul | 128 | f64 | 2 | 13.3330 | 0.2400 | 0.018 | 0.009 | 12.9 | 10.1926 | 257.62 | 0.0177 | 0.0000 |
| axpby | 262144 | f64 | 2 | 2.6213 | 0.1635 | 0.062 | 0.031 | 13.1 | 2.0452 | 0.18 | 0.1401 | 0.0000 |
| nbody | 1024 | f64 | 2 | 6.1887 | 3.1499 | 0.509 | 0.254 | 12.1 | 3.9181 | 32.42 | 25.0205 | 0.0000 |

Trusted ms uses same-host NumPy/SciPy when present, otherwise the same-host MPI/BLAS one-rank result; 0 denotes unavailable. A speedup below one means distribution was slower.
