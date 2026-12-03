# Distributed optical-digits benchmark

The [application guide](../../apps/distributed-ml/README.md) describes the optical-digits data, worker deployment and loopback command.

Run the same selected revision on both hosts, build the native runtime with `cargo build --locked -p mesh`, and install the bindings and numerical dependencies in each host's application environment. Use fresh report output directories.

```sh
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
