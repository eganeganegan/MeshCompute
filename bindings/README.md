# MeshCompute language packages

The [interface contract](../docs/design/language-interfaces.md) covers deployment,
compatibility, cancellation, numerical precision and unsupported patterns. These
packages use the existing runtime and controller scheduler.

## Build and install

From the repository root, with Rust stable, C/C++ compilers and Python 3.10+:

```sh
cargo build --locked --release -p mesh -p mesh-ffi
python3 -m venv /tmp/mesh-bindings
/tmp/mesh-bindings/bin/pip install -r bindings/requirements-test.txt
(cd bindings/python && /tmp/mesh-bindings/bin/maturin build --locked --release \
  --interpreter /tmp/mesh-bindings/bin/python --out /tmp/mesh-wheels)
/tmp/mesh-bindings/bin/pip install /tmp/mesh-wheels/meshcompute-*.whl
```

On macOS set `MACOSX_DEPLOYMENT_TARGET=12.0` for the wheel build (the hardware probe
uses macOS 12 APIs). Wheels use CPython abi3 from 3.10, and are platform-specific.
There is no published registry release as part of this repository change. Build
and distribute wheels separately for each worker OS/architecture. Optional
`--features metal` enables actual Metal probing/staging on compatible macOS
hardware; the default requires no GPU SDK. Never advertise Metal solely because
a package can be imported.

For a reproducible **worker** environment, build/download all required wheels
into an operator-controlled wheelhouse, generate a complete dependency lockfile
with exact versions and SHA-256 hashes, then install into a dedicated venv with:

```sh
/opt/science/bin/python -m pip install --no-index --find-links /opt/wheelhouse \
  --require-hashes -r /opt/science/requirements.lock
```

The checked-in requirements files pin development tools, not your scientific
application's full dependency lock. Install your application as a wheel; build a
manifest with `write_manifest` on the worker image, and distribute that immutable
image/filesystem through your normal deployment mechanism. Entry-point modules
and lockfiles must exist at their recorded paths on eligible workers.

For Julia, install the native library above, then:

```sh
export MESH_LIBRARY="$PWD/target/release/libmeshffi.so" # .dylib on macOS
julia --startup-file=no --project=bindings/julia -e 'using Pkg; Pkg.instantiate(); using MeshCompute'
```

Julia 1.10 uses `Manifest.toml`; Julia 1.13 uses `Manifest-v1.13.toml`. To add the
package to another project, explicitly use `Pkg.develop(path="/absolute/path/to/bindings/julia")`,
instantiate, and retain that project's Project/Manifest in your deployment.
The application must provide its own pinned scientific dependencies. Julia's
`write_deployment` hashes the selected environment, approved entry-point script
and native library; provisioning is never automatic.

C11/C++17 applications include `meshcompute/mesh.h` or `meshcompute/mesh.hpp` and
link `-lmeshffi`. To install the library and CMake target into an explicit prefix:

```sh
cmake -S bindings/c -B /tmp/mesh-cmake \
  -DMESH_LIBRARY="$PWD/target/release/libmeshffi.so" \
  -DCMAKE_INSTALL_PREFIX=/opt/meshcompute
cmake --install /tmp/mesh-cmake
```

Use `find_package(MeshCompute CONFIG REQUIRED)` and link
`MeshCompute::meshffi`. Keep the native library loaded for process lifetime.

## Python tasks and approved parallel map

Configure `MESH_OPERATOR_TOKEN` and pass `ca="/path/to/ca.pem"` to `connect` for remote TLS. Follow the existing
[runtime setup](../docs/design/native-runtime.md) to run a controller and workers.
The port is the controller's configured port; the default is 50051.

```python
import meshcompute as mesh

with mesh.connect("localhost:7070") as cluster:
    print(cluster.workers())
    job = cluster.submit(["/bin/echo", "hello"], resources={"cpus": 1})
    print(job.result(timeout=30))
    print(job.logs()["stdout"])
```

After provisioning an installed module and writing the deployment manifest:

```python
# Operator action on the worker image, not an automatic remote install:
deployment = mesh.write_manifest(
    "/opt/science/deployment.json",
    {"square": "science_ops:square"},
    distributions=["meshcompute", "science-ops"],
    lockfile="/opt/science/requirements.lock",
)
# Persist interpreter, manifest, digest and platform in your deployment catalog.
operation = deployment.operation("square")
with mesh.connect("localhost:7070") as cluster:
    values = cluster.map(operation, [2, 3, 4], resources={"cpus": 4}).gather()
    assert values == [4, 9, 16]
```

Use `Deployment(interpreter, manifest, digest, platform)` from that catalog on
another operator host. A function/lambda passed directly to `map` is rejected.
`await cluster.submit_async(...)`, `await job`, `await cluster.map_async(...)`
and `await job_array` support event-loop execution. Maps are finite ordered job
arrays; failures raise `BatchError` with partial results. `cluster.workflow`
accepts a declarative JSON definition/path and requires an explicit checkpoint.
See the tests for artifact edges, cancellation and checkpoint recovery.

## Julia and scientific packages

```julia
using MeshCompute
cluster = connect("localhost:7070")
job = submit(cluster, ["/bin/echo", "hello"])
result = fetch(@async fetch(job))
artifact = artifacts_putbytes(cluster, UInt8[1, 2, 3])
@assert artifacts_getbytes(cluster, artifact["digest"]) == UInt8[1, 2, 3]
close(cluster)
```

[scientific_operations.jl](examples/scientific_operations.jl) integrates
`LinearAlgebra`, `Statistics` and `SparseArrays` in approved operations. Install
those stdlib dependencies in the application's project, then generate a
`write_deployment(path, script; project="/opt/project")` and submit with
`parallelmap(cluster, Operation(deployment, "spectrum"), [2,3])`. Julia does not
serialize closures. `workflow(cluster, definition; checkpoint=...)` drives the
same Rust DAG engine as the other clients.

## Numerical groups and native clients

Launch all group ranks concurrently with the same trusted manifest, epoch and
matching operation order. [arrays.py](examples/arrays.py) and
[arrays.jl](examples/arrays.jl) show explicit local partitions, transpose,
norm and gather. Group configuration files must be private (contain token/TLS
paths); remote peers require mutual TLS. These are manually launched ranks,
not automatic controller gang submission.

[C task example](examples/task.c) demonstrates explicit buffer/handle cleanup.
[C++ example](examples/task.cpp) demonstrates RAII task futures and errors.
The [request reference](PROTOCOL.md) also exposes artifacts, communication and
numerical operations from either language without a JSON library dependency.

## Validation

Build/install the Python wheel first, build `mesh` and `mesh-ffi`, and instantiate
Julia with the same native library. Then run:

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
cargo clippy --locked -p mesh-python --features python --all-targets -- -D warnings
/tmp/mesh-bindings/bin/ruff check bindings
/tmp/mesh-bindings/bin/ruff format --check bindings
/tmp/mesh-bindings/bin/python bindings/tests/run.py --skip-build \
  --python /tmp/mesh-bindings/bin/python --julia /absolute/path/to/julia
```

The harness starts a real authenticated controller and two workers, compiles
strict C11/C++17 clients, and tests the installed Python package and Julia
package. Mixed C/Python, C++/C, C++/Julia and Python/Julia rank pairs exchange
tagged tensors and transpose distributed matrices. Unit tests cover ABI slots,
retained/released ownership, malformed requests and fail-stop peer cancellation.
`--skip-julia` explicitly omits Julia coverage and is not a full validation run.
`install_julia.py --help` can install official, SHA-256-verified Julia into a
task-specific directory where Julia is unavailable.

Benchmark commands and raw-result requirements are in the
[binding benchmark guide](../docs/benchmarks/languages/README.md).

For a physical ARM64 macOS Python / x86-64 Linux C++ TLS interoperability check,
push and fast-forward the same clean revision on both hosts, build the libraries,
install the local wheel, then run (use your own LAN addresses):

```sh
/tmp/mesh-bindings/bin/python bindings/tests/lan.py \
  --remote anthony@mint-lan --remote-repo /home/anthony/MeshCompute-language-interfaces \
  --local-ip 192.168.1.178 --remote-ip 192.168.1.38 --output /tmp/mesh-binding-lan.json
```

The harness reuses the collective certificate setup, creates private temporary
credentials and removes them after the run. It tests messages and distributed
transpose over mutual TLS; it is not a LAN throughput benchmark.
