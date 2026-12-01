# Language interfaces

Python and Julia packages are version 1.0.0. C ABI major 1, minor 0 exposes the
same Rust request engine, collective transport and numerical kernels. The
controller alone selects workers. `mesh-client` also serves the existing CLI;
clients do not duplicate scheduler policies.

## Installation and explicit deployment

See [installation and examples](../../bindings/README.md). Default Cargo builds
need no Python or accelerator SDK. Python's optional extension uses PyO3 0.24.2
and CPython abi3, minimum Python 3.10. The Julia package requires Julia 1.10 or
later and JSON3. Native libraries target 64-bit macOS/Linux ARM64 or x86-64;
Windows and 32-bit ABIs are unsupported.

Native commands must already exist on eligible workers. A Python `Operation`
references an installed module and approved qualified function in a hash-verified
manifest. The manifest records interpreter major/minor, distribution versions,
entry-point module files, a lockfile digest and the build platform. Workers start
Python with `-I`; user site packages and `PYTHONPATH` do not deploy code. Provision
a separate wheelhouse and exact, hash-locked virtual environment for each target
platform. Hashes detect changes to the recorded files; they are not a sandbox or
a signature over every transitive dependency. Operator-controlled, immutable
worker environments are the trust boundary. `write_manifest` is an explicit
operator action and module discovery can load an installed parent package.

Julia deployment records the exact Julia version, Project/selected Manifest,
trusted entry-point script and native library digest. A fixed launcher passes
the library path as an argument because workers sanitize environment variables.
The approved script returns a dictionary of operation names to functions. Worker
startup never runs `Pkg.add` or downloads code. Preinstall and instantiate the
project for each worker platform, including native dependencies and the library.
Python BLAS/OpenMP settings and Julia BLAS use the reserved CPU slot count before
approved operations run; arbitrary application thread pools remain the author's
responsibility.

Map inputs/outputs are plain JSON: null, booleans, strings, arrays, objects,
signed 64-bit integers and finite floating numbers, at most 16 MiB and depth 64.
The shared Rust codec rejects out-of-range integers before Julia JSON conversion
can round them. Use typed tensors for unsigned 64-bit values. There is no pickle,
dill, cloudpickle, closure capture, automatic source shipping or remote eval.
Native task submission is still an authorized arbitrary command, subject to the
runtime's existing execution isolation, rather than a code sandbox.

## Tasks, asynchronous work and failure

`connect` eagerly authenticates and checks resource protocol support. Bare
`localhost:7070` becomes loopback HTTP; external endpoints require HTTPS and an
explicit CA (`ca` connection option). Credentials come from a parameter or
`MESH_OPERATOR_TOKEN`; never embed them in endpoint URLs. RPC timeout is
1–120,000 ms (default 5,000). Artifact transfers use the existing streaming
limits: 900 ms status RPCs, 30 s idle and 120 s upload deadlines.

Submission returns a task future. Identical 16-byte request IDs are idempotent;
reusing an ID for a different task is an error. An ambiguous submission error
includes its request ID so the same request can be retried. Jobs use platform,
CPU/memory, native backend and typed GPU resource constraints understood by the
controller. Unsupported remote backend bundles are rejected. Discovery reports
probed worker capabilities, never inferred accelerator support.

Python futures implement `await`; Julia uses `fetch`, `isready` and `@async`.
Synchronous PyO3 polling releases the GIL. Event-loop/Julia waits use cooperative
5 ms polling, which adds latency to small operations. C and C++ expose start,
poll, cancellation and bounded waits. A local wait timeout leaves its request
active. Cancelling or releasing an ordinary request stops local work; it does
not cancel an already accepted remote job. Use the task future's cancellation
method or `cancel_job`, then wait for terminal state. Native failure states are
`succeeded`, `failed`, `cancelled` and `lost`; Python/Julia task futures raise an
error with job metadata and available logs for non-success. Ordered map/job-array
errors retain successful partial results. Arrays are bounded at 10,000 tasks;
they are not an unbounded streaming map.

## Scientific workflows

All languages use one Rust driver and existing workflow schema/expansion:
dependencies, artifact edges, scatter, gather, parameter sweeps, conditions and
native retries. A checkpoint is required. It contains an endpoint/definition
fence, input content digests, run ID and submitted job identities. Submission keys
are deterministic within the run, including recovery after an ambiguous submit.
Only one driver can lock a checkpoint. Resuming changed inputs or definitions is
an error. Keep checkpoints private and tied to the intended controller database.

This is client-driven execution, not a controller workflow RPC. Keep the client
alive or resume its checkpoint after interruption. Releasing the driver or its
deadline does not cancel remote jobs. Explicit workflow cancellation persists a
flag, stops new launches, requests cancellation of known jobs and waits for
terminal states. Failure to confirm cancellation returns an error; resume the
checkpoint to retry. Completed jobs can have succeeded before cancellation.

The distributed driver rejects implicit environment variables/seeds, local result
cache policies, application checkpoint policies, non-native backend bundles,
multiple alternative OS/architectures and custom retry backoffs. Express these
through an approved native runner where needed. It never silently ignores them.
The existing local workflow CLI retains its broader local execution behavior.

## Arrays, messages and backend selection

Create fixed groups using explicit manifests, rank, token, capacity and optional
mutual TLS configuration. Launch every rank concurrently and use the same
collective order. The controller does not reserve a gang or launch group members.
Python/Julia/C/C++ ranks can communicate with each other over the existing group
protocol. Submitting group ranks as independent jobs without sufficient available
slots can time out; admission must be coordinated by the application.

The v1 binding group exposes one user communicator over all members; dynamic
subgroups, wildcard receives and membership changes require a new API/epoch.

Messages have explicit source/destination and tag. Bulk bytes are separate from
JSON metadata. Tensor layouts carry dtype and shape; bytes are canonical little
endian. All signed/unsigned 8/16/32/64-bit integers and f32/f64 tensors are
supported by messages and applicable collectives. Numerical arrays support
`f32`, `f64`, and `mixed` (f32 storage and the numerical subsystem's f64
accumulation paths). Row-major canonical storage is converted explicitly from
Julia column-major arrays and NumPy non-contiguous or non-native-endian inputs.
The Julia adapter currently rejects big-endian hosts; supported ARM64/x86-64
platforms are little-endian.

Distributed vectors/matrices/tensors expose block/tiled/explicit ownership plans,
weighted capacities, local snapshots, repartitioning and explicit gather. Python
rejects implicit NumPy conversion and Julia rejects global scalar indexing:
gather is a collective and must be deliberate. Matrix products, real transpose,
dot, norms, reductions, CG/Jacobi and fixed elementwise kernels delegate to
`mesh-numerics`. No arbitrary Python/Julia numerical callback runs inside Rust.
See the [numerical contract](distributed-numerics.md) for algorithms, supported
shapes, error bounds, determinism and reductions. Floating reductions are not
bitwise invariant across group sizes, algorithm choices or hardware.

`memory="host"` is the default. Feature-gated `metal` builds probe the real device
before creating private Metal buffers and stage through host memory for CPU
kernels and network transfer. This does not provide GPU numerical kernels or
zero-copy GPU networking. CUDA/HIP bindings and device-array views are not
implemented. Boundaries currently copy payloads, including local snapshots.
Group cancellation, malformed operations, disconnects and numerical failures
abort the whole epoch; peers terminate under finite deadlines. Rejoin with a new
epoch to recover. Destructors never enter collective barriers; call `finish`
explicitly on every rank.

## Versioned C boundary and ownership

See [mesh.h](../../include/meshcompute/mesh.h) and
[request reference](../../bindings/PROTOCOL.md). Exported symbols end in `_v1`.
`mesh_abi_version_v1()` returns `(major << 16) | minor`. Check the major before
using structs. Major versions change layouts, ownership or required semantics;
minor versions add operations/capabilities without changing v1 structs or existing
behavior. JSON requires `api_version: 1`; unknown request fields/operations fail
explicitly. The v1 engine and runtime `mesh.v1` are separate version boundaries.
New wire requirements must be negotiated through features. Public Python/Julia
packages follow semantic versioning; compatibility is tested across their common
native engine, not by relying on Rust's unstable ABI.

Inputs are copied before start returns. Output spans belong to the library and
must be freed with `mesh_buffer_free_v1`, including error buffers. Supply fresh
zeroed, aligned, writable, non-overlapping output slots. Keep input spans valid
for the duration of the call; arbitrary invalid pointers remain a C caller bug.
Never free library storage with `free`/`delete`. Each successful poll returns new
owned byte buffers. Created handle ownership transfers only on the first poll;
repeated polls do not retain it. `mesh_handle_retain_v1` acquires an independently
releasable alias. Releasing unpolled requests cleans undelivered handles. C++
wrappers are move-only RAII, and task futures retain a client lease.

Opaque handles are process/library-instance local, thread-safe registry IDs,
never pointers or transferable tokens. Do not pass PyO3 handles to a separately
loaded C library, or across processes. Runtime state has process lifetime: do
not `dlclose` the library while the process lives. Fork-inherited handles are
rejected; use spawned processes. There are no foreign callbacks on Rust threads.
Use explicit close for prompt cleanup; finalizers are a fallback. Numeric status
codes are stable; message strings are diagnostics and must not be parsed as API.

## Validation and performance

[Binding tests and commands](../../bindings/README.md#validation) cover real
controllers/workers, approved deployments, authentication, replays, artifacts,
workflow recovery/cancellation, invalid schemas, handle ownership, group failure
and mixed-language messages/arrays. CI keeps default Rust SDK independence and
runs installed Python wheels, Julia LTS, C11 and C++17 on macOS and Linux.
The [binding benchmark guide](../benchmarks/languages/README.md) describes gross
boundary overhead, copies and polling costs without claiming network speedups.
