# Binding boundary overhead

This benchmark measures gross local API boundary cost, including task dispatch
onto the shared native runtime, JSON metadata, owned buffer copies and result
polling. It does not time a controller, network, scientific kernel, interpreter
startup, package import, JIT compilation or deployment provisioning. It must not
be used to claim distributed speedup or isolated serialization cost. The existing
[collective](../collectives/README.md) and numerical benchmark suites measure
network and algorithm behavior separately.

Build release artifacts and install a **release** Python wheel first:

```sh
CARGO_INCREMENTAL=0 cargo build --locked --release -p mesh-ffi
CARGO_INCREMENTAL=0 cargo build --locked --release -p mesh-ffi --example overhead
(cd bindings/python && maturin build --locked --release --interpreter /tmp/mesh-bindings/bin/python --out /tmp/mesh-release-wheels)
/tmp/mesh-bindings/bin/pip install --force-reinstall /tmp/mesh-release-wheels/*.whl
/tmp/mesh-bindings/bin/python bindings/bench/run.py \
  --python /tmp/mesh-bindings/bin/python --julia /absolute/path/to/julia \
  --power-state 'AC, default governor, no intentional competing workload' \
  --output /tmp/mesh-binding-results.json
```

On macOS set `MACOSX_DEPLOYMENT_TARGET=12.0` for wheel builds. Run only on a clean
committed source tree, outside build/test load, and retain the raw JSON, exact
commands, dependency lockfile, source revision, OS, CPU/memory, compiler,
interpreter, power state and library digest. The driver records machine/toolchain
metadata and all samples. `--allow-dirty` exists for harness debugging; its
results are not publishable benchmark evidence.

There are 32 warmups and seven timed batches per case. Report the median of the
seven **batch mean** latencies, not a per-request latency percentile. Each echo
batch has 128 requests (64 at 1 MiB); the allocation-free version getter has
100000 calls. Payloads are 0, 1024, 65536 and 1048576 bytes. Calls are sequential;
this is not a concurrency or maximum-throughput measurement. Echo data is copied
at each language/native ownership boundary. Rust calls the shared engine directly;
C++ uses the C ABI plus RAII; Python uses PyO3; Julia uses ccall and its JSON adapter.

Python synchronous waits release the GIL. Python async and Julia fetch yield by
polling every 5 ms; even a fast native operation can therefore take about one
polling interval. Report this overhead rather than subtracting it. Raw version
getters exclude JSON and native scheduling, and the Rust version reference is a
black-boxed constant rather than a dynamic-library call. These reference rows
cannot predict task submission throughput.

Physical macOS ARM64 and Mint x86-64 validation/results are recorded in
[validation.md](validation.md) after running the committed harness. SDK-free
fallback tests and optional Metal staging are correctness checks, not GPU
networking benchmarks. No zero-copy claim is made.
