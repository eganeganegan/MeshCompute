# Distributed optical-digits benchmark

The [application guide](../../apps/distributed-ml/README.md) describes the optical-digits data, worker deployment and loopback command.

Run the same selected revision on both hosts, build the native runtime with `cargo build --locked -p mesh`, and install the bindings and numerical dependencies in each host's application environment. Use fresh report output directories.

```sh
PY=/tmp/mesh-ml/bin/python
"$PY" apps/distributed-ml/validate.py \
  --output /tmp/ml-lan-report --mesh "$PWD/target/debug/mesh" \
  --remote USER@WORKER --remote-repo /path/to/MeshCompute \
  --remote-mesh /path/to/MeshCompute/target/debug/mesh \
  --remote-python /tmp/mesh-ml/bin/python \
  --local-ip LOCAL_IPV4 --remote-ip WORKER_IPV4 \
  --conditions "Describe link, power and competing load" --metal mlx
```

Retain `report.json`, individual rank summaries and pipeline output directories. The harness checks distributed SGD against the fastest measured one-host autograd configuration over one, two and four PyTorch intra-op threads. The reference uses the complete batch, the same seeds and learning rate, and the CPU library's dense matrix operations. Distributed comparisons include equal shares, 3:1 shares with gradient accumulation, 3:1 shares with two-bucket overlap, and an 8 ms delay on rank 1 before each update. Only the straggler case adds artificial delay. The independent local baseline runs a persistent local process pool. Distributed static and default Mesh scheduling use the same CPU grid; the default run follows the static run on the same controller with reusable artifacts and worker caches. The optional Metal trial is a separate run and adds an extra trial to the CPU grid.

Rank training time starts after contract exchange and a barrier. It includes held-out validation after every epoch. Throughput divides global examples by the slower rank's training time. Logical reduction volume is the number of application bytes per rank before framing, TLS, and control traffic. All-reduce call duration includes conversion, peer waiting and transport. Exposed collective wait excludes the lower-layer computation window. Reported overlap is the measured intersection of the first reduction call and lower-layer computation. Controller artifact inventory gives payload transfer counters for the HPO phase only.

Retain these distinctions when comparing to a different network, model size, or job duration. Compute-heavy independent work can amortize startup and transfer costs when it reuses inputs. Small shards and small synchronized models are sensitive to job dispatch and collective latency. Workloads with larger independent tasks or longer resident inference batches require separate throughput measurements.

## Measured configuration

The December 3, 2026 run used source revision `35c58771695ad15fab0cb441e049ba0ce6b662c6` on both hosts. The controller and local rank ran on macOS 27.0.1 (Darwin 27.0.0), Apple M4, 24 GiB, Rust and Cargo 1.98.0, Python 3.11.9, PyTorch 2.13.0, and MLX 0.32.5. The second worker and rank ran on Linux Mint 22.3 (kernel 7.0.0-43-generic), Ryzen 7 8845HS, about 13.4 GiB visible RAM, Rust and Cargo 1.100.1, Python 3.12.3 and PyTorch 2.13.0+cpu. Both used NumPy 2.1.3, Mesh binding 1.0.0, debug native builds and mutual TLS. The Mac started on battery at 85 percent. Both hosts used Wi-Fi. An eight-ping pre-run probe showed 10.3–135.5 ms RTT, mean 70.2 ms, with zero packet loss. Each configuration was measured once.

The prepared UCI dataset SHA-256 was `0e1dfd87c866d05d1b820d04edadd8bc4ab4413e11683f550000dc55d1d80fac`. The split comprised 3,060 training, 763 validation and 1,797 original held-out test examples. Independent workers allowed two concurrent jobs each, with one reserved CPU per job and four outstanding submissions. Each CPU grid trial ran 20 epochs. Synchronous training used width 128, learning rate 0.35, seed 91, a global batch of 128, 12 epochs, and one intra-op thread per rank. Every run processed 36,720 training examples in 288 optimizer updates. The 3:1 cases used 32-example microbatches.

PyTorch MPS was also exercised as a one-host independent fit. At width 128, learning rate 0.08, seed 91 and 20 epochs, PyTorch CPU, PyTorch MPS and MLX all reached 97.64% validation accuracy. Cross-entropy agreed within \(8 \times 10^{-9}\) in this check.

### Synchronous training

| Configuration | Training time (s) | Examples/s | Time to 90% validation accuracy (s) | Exposed collective wait (s) |
| --- | ---: | ---: | ---: | ---: |
| Mac PyTorch autograd, 1 thread | 0.0358 | 1,025,929 | 0.0108 | 0 |
| Mac PyTorch autograd, 2 threads | 0.0432 | 850,927 | 0.0116 | 0 |
| Mac PyTorch autograd, 4 threads | 0.0470 | 780,818 | 0.0118 | 0 |
| Equal shares | 31.41 | 1,169 | 3.11 | 31.16 |
| Unequal shares with accumulation | 26.30 | 1,396 | 2.13 | 25.96 |
| Unequal shares with overlap | 27.19 | 1,350 | 1.82 | 26.78 |
| Unequal shares with 8 ms injected straggler | 31.35 | 1,171 | 2.24 | 31.01 |

All configurations crossed 90% validation accuracy in epoch 1 and reached 95.27% test accuracy. Across the LAN cases, maximum absolute weight error against the reference was \(4.18 \times 10^{-7}\), and maximum error between ranks was zero. Each rank passed 29,947,392 logical bytes into all-reduce across the run. The overlap case observed up to 104 ms of first-bucket call time concurrent with lower-layer computation. Its total elapsed time was slightly higher than the unequal run without overlap. Straggler injection added 2.304 seconds of requested sleep on Linux over 288 updates and the observed wall time increased by 5.05 seconds. Sequential runs on a variable Wi-Fi link combine the injected delay with changing transport conditions.

### Independent jobs and scheduling

| Configuration | Trials on macOS / Linux | Preprocess (s) | HPO (s) | Trials/s | Inference (s) | Controller HPO payload sent / received |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mac local process pool | 8 / 0 | 0.076 | 0.593 | 13.49 | 0.006 | Local |
| Static labels | 4 / 4 | 7.256 | 11.694 | 0.684 | 3.046 | 6,525,979 / 3,587,288 bytes |
| Default Mesh placement | 5 / 3 | 5.977 | 10.074 | 0.794 | 1.876 | 635,899 / 115,104 bytes |

The default placement run finished the HPO stage 1.62 seconds sooner and sent less artifact data. Its timing includes warm cache reuse from the preceding static run. Both policies used the same CPU work and finished in substantially more time than the local process pool. The harness removed one downloaded weight file and resumed the static run. The controller returned the original artifact, the job ledger was identical, and the ensemble scores matched.

The best validation-selected model reached 95.66% accuracy and 0.1324 cross-entropy on the official test split across all three CPU configurations. The three-member ensemble reached 95.49% and 0.1389. The ensemble comparison applies to this fixed grid and split.

Independent sweeps, model training and feature extraction can use mixed machines when each task has enough computation to outweigh staging and dispatch. Keep small preprocessing and inference workloads local or batch them into larger requests. This synchronous model spent over 98% of the unequal run waiting for collectives. Faster links, larger local work per update and fewer gradient buckets are appropriate factors for a separate experiment.

A separate run added one scheduled MLX 0.32.5 trial. Mesh placed it on the ARM64 Mac, where it used the reserved Metal device, produced its weight artifact and matched the CPU validation accuracy at 97.64%. The worker reported 0.315 seconds for that fit including backend startup. This run used an extra trial and a further warmed cache, so it serves as accelerator integration evidence.

### Verification commands

Run from the source checkout on each platform.

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
cargo clippy --locked -p mesh-python --features python --all-targets -- -D warnings
ruff check bindings apps/distributed-ml
ruff format --check bindings apps/distributed-ml
"$PY" -m unittest discover -s apps/distributed-ml -v
"$PY" bindings/tests/run.py --skip-build --python "$PY" --julia /path/to/julia
```

Use Ruff 0.14.3 from the binding test requirements. The installed-language harness covers the raw Python barrier and float32 SUM reduction in addition to tagged messages and cross-language distributed transpose. The LAN application harness verifies the full pipeline, native artifact resume and all four scheduled-update variants against PyTorch autograd.
