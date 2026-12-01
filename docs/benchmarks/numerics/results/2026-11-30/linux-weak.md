Source `2ff35c5b2a217a4138f751ecdd0c1b6240b7a069`; weak; TCP loopback.

Speedup and efficiency use the separately timed serial Rust implementation on the launching host. CPU time includes allocations and communication; startup, calibration, input preparation and final result assembly are excluded. Network time is measured wait time, including synchronization. Overlapped measurements can sum above elapsed time. Fractions are not an isolated physical network penalty.

| Operation | Size | Precision | P | Distributed ms | Serial ms | Speedup | Efficiency | Comm % | Staging ms | Sent KiB | Trusted ms | MPI P ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| matmul | 256 | f64 | 1 | 17.3976 | 2.4803 | 0.143 | 0.143 | 2.5 | 0.0000 | 0.00 | 7.8137 | 7.8137 |
| dot | 65536 | f64 | 1 | 0.7290 | 0.0772 | 0.106 | 0.106 | 56.2 | 0.0000 | 0.00 | 0.0463 | 0.0463 |
| cg | 64 | f64 | 1 | 10.1824 | 0.1508 | 0.015 | 0.015 | 77.1 | 0.0000 | 0.00 | 0.0843 | 0.0843 |
| jacobi | 64 | f64 | 1 | 6.5753 | 0.2850 | 0.043 | 0.043 | 68.7 | 0.0000 | 0.00 | 0.1294 | 0.1294 |
| monte-carlo | 1000000 | f64 | 1 | 5.1802 | 2.9754 | 0.574 | 0.574 | 9.9 | 0.0000 | 0.00 | 2.1490 | 2.1490 |
| nbody | 1024 | f64 | 1 | 5.4818 | 3.8029 | 0.694 | 0.694 | 6.9 | 0.0000 | 0.00 | 3.3280 | 3.3280 |
| histogram | 65536 | f64 | 1 | 0.9926 | 0.2386 | 0.240 | 0.240 | 40.6 | 0.0000 | 0.00 | 0.1294 | 0.1294 |
| matmul | 323 | f64 | 2 | 21.4630 | 5.3096 | 0.247 | 0.124 | 42.6 | 0.0000 | 1635.59 | 14.7784 | 7.7104 |
| dot | 131072 | f64 | 2 | 1.5209 | 0.1472 | 0.097 | 0.048 | 80.2 | 0.0000 | 0.31 | 0.0902 | 0.0463 |
| cg | 91 | f64 | 2 | 18.5469 | 0.2933 | 0.016 | 0.008 | 88.7 | 0.0000 | 38.08 | 0.1175 | 0.0784 |
| jacobi | 91 | f64 | 2 | 13.1411 | 0.5153 | 0.039 | 0.020 | 82.7 | 0.0000 | 30.55 | 0.2505 | 0.1995 |
| monte-carlo | 2000000 | f64 | 2 | 5.0746 | 5.5376 | 1.091 | 0.546 | 22.8 | 0.0000 | 0.31 | 4.2541 | 2.1645 |
| nbody | 1448 | f64 | 2 | 4.9392 | 7.0407 | 1.425 | 0.713 | 15.0 | 0.0000 | 45.67 | 6.8662 | 3.3482 |
| histogram | 131072 | f64 | 2 | 1.1553 | 0.3336 | 0.289 | 0.144 | 56.9 | 0.0000 | 0.39 | 0.2481 | 0.1437 |
| matmul | 406 | f64 | 4 | 23.5716 | 9.2539 | 0.393 | 0.098 | 57.9 | 0.0000 | 4232.45 | 29.7753 | 8.2055 |
| dot | 262144 | f64 | 4 | 1.0876 | 0.2826 | 0.260 | 0.065 | 77.1 | 0.0000 | 1.48 | 0.1805 | 0.0534 |
| cg | 128 | f64 | 4 | 42.0747 | 0.5711 | 0.014 | 0.003 | 93.2 | 0.0000 | 166.79 | 0.2434 | 0.1092 |
| jacobi | 128 | f64 | 4 | 32.2900 | 0.9795 | 0.030 | 0.008 | 90.7 | 0.0000 | 136.34 | 0.4951 | 0.2826 |
| monte-carlo | 4000000 | f64 | 4 | 6.0007 | 10.7582 | 1.793 | 0.448 | 35.4 | 0.0000 | 1.48 | 8.5747 | 2.1597 |
| nbody | 2048 | f64 | 4 | 5.8570 | 13.9153 | 2.376 | 0.594 | 31.7 | 0.0000 | 194.52 | 13.4012 | 3.3898 |
| histogram | 262144 | f64 | 4 | 1.3025 | 0.6661 | 0.511 | 0.128 | 63.1 | 0.0000 | 1.71 | 0.4999 | 0.1555 |

Trusted ms uses same-host NumPy/SciPy when present, otherwise the same-host MPI/BLAS one-rank result; 0 denotes unavailable. A speedup below one means distribution was slower.

| Operation | Precision | P | Size | Actual work/rank vs base | Weak efficiency vs serial base |
|---|---|---:|---:|---:|---:|
| matmul | f64 | 1 | 256 | 1.0000 | 0.1426 |
| dot | f64 | 1 | 65536 | 1.0000 | 0.1059 |
| cg | f64 | 1 | 64 | 1.0000 | 0.0148 |
| jacobi | f64 | 1 | 64 | 1.0000 | 0.0433 |
| monte-carlo | f64 | 1 | 1000000 | 1.0000 | 0.5744 |
| nbody | f64 | 1 | 1024 | 1.0000 | 0.6937 |
| histogram | f64 | 1 | 65536 | 1.0000 | 0.2404 |
| matmul | f64 | 2 | 323 | 1.0043 | 0.1156 |
| dot | f64 | 2 | 131072 | 1.0000 | 0.0507 |
| cg | f64 | 2 | 91 | 1.0109 | 0.0081 |
| jacobi | f64 | 2 | 91 | 1.0109 | 0.0217 |
| monte-carlo | f64 | 2 | 2000000 | 1.0000 | 0.5863 |
| nbody | f64 | 2 | 1448 | 0.9998 | 0.7700 |
| histogram | f64 | 2 | 131072 | 1.0000 | 0.2066 |
| matmul | f64 | 4 | 406 | 0.9972 | 0.1052 |
| dot | f64 | 4 | 262144 | 1.0000 | 0.0710 |
| cg | f64 | 4 | 128 | 1.0000 | 0.0036 |
| jacobi | f64 | 4 | 128 | 1.0000 | 0.0088 |
| monte-carlo | f64 | 4 | 4000000 | 1.0000 | 0.4958 |
| nbody | f64 | 4 | 2048 | 1.0000 | 0.6493 |
| histogram | f64 | 4 | 262144 | 1.0000 | 0.1832 |
