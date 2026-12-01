Source `2ff35c5b2a217a4138f751ecdd0c1b6240b7a069`; weak; TCP loopback.

Speedup and efficiency use the separately timed serial Rust implementation on the launching host. CPU time includes allocations and communication; startup, calibration, input preparation and final result assembly are excluded. Network time is measured wait time, including synchronization. Overlapped measurements can sum above elapsed time. Fractions are not an isolated physical network penalty.

| Operation | Size | Precision | P | Distributed ms | Serial ms | Speedup | Efficiency | Comm % | Staging ms | Sent KiB | Trusted ms | MPI P ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| matmul | 256 | f64 | 1 | 10.1491 | 2.1008 | 0.207 | 0.207 | 2.4 | 0.0000 | 0.00 | 0.0858 | 0.0000 |
| dot | 65536 | f64 | 1 | 0.4166 | 0.0472 | 0.113 | 0.113 | 70.9 | 0.0000 | 0.00 | 0.0034 | 0.0000 |
| cg | 64 | f64 | 1 | 5.9790 | 0.0885 | 0.015 | 0.015 | 87.2 | 0.0000 | 0.00 | 0.2117 | 0.0000 |
| jacobi | 64 | f64 | 1 | 3.8334 | 0.1936 | 0.051 | 0.051 | 73.8 | 0.0000 | 0.00 | 0.3349 | 0.0000 |
| monte-carlo | 1000000 | f64 | 1 | 1.0804 | 0.7958 | 0.737 | 0.737 | 24.6 | 0.0000 | 0.00 | 6.5564 | 0.0000 |
| nbody | 1024 | f64 | 1 | 3.5807 | 3.2189 | 0.899 | 0.899 | 5.3 | 0.0000 | 0.00 | 25.4343 | 0.0000 |
| histogram | 65536 | f64 | 1 | 0.4524 | 0.0845 | 0.187 | 0.187 | 65.2 | 0.0000 | 0.00 | 0.6326 | 0.0000 |
| matmul | 323 | f64 | 2 | 16.5107 | 5.1838 | 0.314 | 0.157 | 44.1 | 0.0000 | 1635.59 | 0.1653 | 0.0000 |
| dot | 131072 | f64 | 2 | 0.6840 | 0.0947 | 0.138 | 0.069 | 77.7 | 0.0000 | 0.31 | 0.0045 | 0.0000 |
| cg | 91 | f64 | 2 | 8.1979 | 0.1940 | 0.024 | 0.012 | 88.8 | 0.0000 | 38.08 | 0.1942 | 0.0000 |
| jacobi | 91 | f64 | 2 | 5.7268 | 0.4092 | 0.071 | 0.036 | 80.8 | 0.0000 | 30.55 | 0.3186 | 0.0000 |
| monte-carlo | 2000000 | f64 | 2 | 1.1140 | 1.5923 | 1.429 | 0.715 | 21.9 | 0.0000 | 0.31 | 15.2417 | 0.0000 |
| nbody | 1448 | f64 | 2 | 3.8782 | 6.6485 | 1.714 | 0.857 | 6.1 | 0.0000 | 45.67 | 51.3829 | 0.0000 |
| histogram | 131072 | f64 | 2 | 0.4553 | 0.1564 | 0.344 | 0.172 | 55.9 | 0.0000 | 0.39 | 1.2665 | 0.0000 |
| matmul | 406 | f64 | 4 | 18.7486 | 8.5185 | 0.454 | 0.114 | 57.7 | 0.0000 | 4175.36 | 0.3161 | 0.0000 |
| dot | 262144 | f64 | 4 | 0.7731 | 0.1980 | 0.256 | 0.064 | 78.7 | 0.0000 | 1.48 | 0.0073 | 0.0000 |
| cg | 128 | f64 | 4 | 19.7382 | 0.3891 | 0.020 | 0.005 | 94.6 | 0.0000 | 166.79 | 0.2091 | 0.0000 |
| jacobi | 128 | f64 | 4 | 15.7055 | 0.7994 | 0.051 | 0.013 | 92.0 | 0.0000 | 136.34 | 0.3343 | 0.0000 |
| monte-carlo | 4000000 | f64 | 4 | 1.3498 | 3.2927 | 2.439 | 0.610 | 36.5 | 0.0000 | 1.48 | 31.5471 | 0.0000 |
| nbody | 2048 | f64 | 4 | 4.9097 | 13.1382 | 2.676 | 0.669 | 47.5 | 0.0000 | 194.52 | 102.6396 | 0.0000 |
| histogram | 262144 | f64 | 4 | 0.6090 | 0.3355 | 0.551 | 0.138 | 70.8 | 0.0000 | 1.71 | 2.5563 | 0.0000 |

Trusted ms uses same-host NumPy/SciPy when present, otherwise the same-host MPI/BLAS one-rank result; 0 denotes unavailable. A speedup below one means distribution was slower.

| Operation | Precision | P | Size | Actual work/rank vs base | Weak efficiency vs serial base |
|---|---|---:|---:|---:|---:|
| matmul | f64 | 1 | 256 | 1.0000 | 0.2070 |
| dot | f64 | 1 | 65536 | 1.0000 | 0.1133 |
| cg | f64 | 1 | 64 | 1.0000 | 0.0148 |
| jacobi | f64 | 1 | 64 | 1.0000 | 0.0505 |
| monte-carlo | f64 | 1 | 1000000 | 1.0000 | 0.7366 |
| nbody | f64 | 1 | 1024 | 1.0000 | 0.8989 |
| histogram | f64 | 1 | 65536 | 1.0000 | 0.1869 |
| matmul | f64 | 2 | 323 | 1.0043 | 0.1272 |
| dot | f64 | 2 | 131072 | 1.0000 | 0.0690 |
| cg | f64 | 2 | 91 | 1.0109 | 0.0108 |
| jacobi | f64 | 2 | 91 | 1.0109 | 0.0338 |
| monte-carlo | f64 | 2 | 2000000 | 1.0000 | 0.7143 |
| nbody | f64 | 2 | 1448 | 0.9998 | 0.8300 |
| histogram | f64 | 2 | 131072 | 1.0000 | 0.1857 |
| matmul | f64 | 4 | 406 | 0.9972 | 0.1121 |
| dot | f64 | 4 | 262144 | 1.0000 | 0.0611 |
| cg | f64 | 4 | 128 | 1.0000 | 0.0045 |
| jacobi | f64 | 4 | 128 | 1.0000 | 0.0123 |
| monte-carlo | f64 | 4 | 4000000 | 1.0000 | 0.5896 |
| nbody | f64 | 4 | 2048 | 1.0000 | 0.6556 |
| histogram | f64 | 4 | 262144 | 1.0000 | 0.1388 |
