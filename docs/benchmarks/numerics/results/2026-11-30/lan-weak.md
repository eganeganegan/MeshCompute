Source `a9453aecbc8c91af00ed4ada5c3349535994bdea`; weak; TCP/mutual TLS LAN.

Speedup and efficiency use the separately timed serial Rust implementation on the launching host. CPU time includes allocations and communication; startup, calibration, input preparation and final result assembly are excluded. Network time is measured wait time, including synchronization. Overlapped measurements can sum above elapsed time. Fractions are not an isolated physical network penalty.

| Operation | Size | Precision | P | Distributed ms | Serial ms | Speedup | Efficiency | Comm % | Staging ms | Sent KiB | Trusted ms | MPI P ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| matmul | 161 | f64 | 2 | 254.1865 | 1.4658 | 0.006 | 0.003 | 97.6 | 0.0000 | 405.24 | 0.0305 | 0.0000 |
| dot | 131072 | f64 | 2 | 84.5784 | 0.1837 | 0.002 | 0.001 | 99.0 | 0.0000 | 0.31 | 0.0049 | 0.0000 |
| cg | 45 | f64 | 2 | 2422.4675 | 0.0955 | 0.000 | 0.000 | 99.8 | 0.0000 | 26.22 | 0.2140 | 0.0000 |
| jacobi | 45 | f64 | 2 | 1509.7564 | 0.1863 | 0.000 | 0.000 | 99.6 | 0.0000 | 20.49 | 0.3130 | 0.0000 |
| monte-carlo | 2000000 | f64 | 2 | 85.0841 | 2.3970 | 0.028 | 0.014 | 96.4 | 0.0000 | 0.31 | 14.2517 | 0.0000 |
| nbody | 1448 | f64 | 2 | 68.8424 | 6.8373 | 0.099 | 0.050 | 91.9 | 0.0000 | 45.67 | 49.2442 | 0.0000 |
| histogram | 131072 | f64 | 2 | 117.8263 | 0.1546 | 0.001 | 0.001 | 99.4 | 0.0000 | 0.39 | 1.1821 | 0.0000 |
| matmul | 203 | f64 | 4 | 296.0099 | 2.5425 | 0.009 | 0.002 | 98.4 | 0.0000 | 1019.83 | 0.0589 | 0.0000 |
| dot | 262144 | f64 | 4 | 100.5338 | 0.2936 | 0.003 | 0.001 | 98.7 | 0.0000 | 1.48 | 0.0075 | 0.0000 |
| cg | 64 | f64 | 4 | 4884.1533 | 0.1498 | 0.000 | 0.000 | 99.9 | 0.0000 | 117.29 | 0.2003 | 0.0000 |
| jacobi | 64 | f64 | 4 | 3558.0504 | 0.3125 | 0.000 | 0.000 | 99.9 | 0.0000 | 94.34 | 0.3244 | 0.0000 |
| monte-carlo | 4000000 | f64 | 4 | 110.3034 | 3.8140 | 0.035 | 0.009 | 96.9 | 0.0000 | 1.48 | 29.8899 | 0.0000 |
| nbody | 2048 | f64 | 4 | 167.8440 | 11.9880 | 0.071 | 0.018 | 96.8 | 0.0000 | 194.52 | 99.5003 | 0.0000 |
| histogram | 262144 | f64 | 4 | 105.1048 | 0.3091 | 0.003 | 0.001 | 99.4 | 0.0000 | 1.71 | 2.3953 | 0.0000 |

Trusted ms uses same-host NumPy/SciPy when present, otherwise the same-host MPI/BLAS one-rank result; 0 denotes unavailable. A speedup below one means distribution was slower.

| Operation | Precision | P | Size | Actual work/rank vs base | Weak efficiency vs serial base |
|---|---|---:|---:|---:|---:|
