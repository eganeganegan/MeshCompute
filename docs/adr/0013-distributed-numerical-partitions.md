# 0013. Explicit distributed numerical partitions and precision

**Status** Accepted

## Context

The fixed collective transport supplies portable tensors and failure termination,
but applications still need consistent ownership, numerical order, local memory
residency and a runnable numerical client. Independent runtime assignments cannot
implicitly become a gang of cooperating processes.

## Decision

Add `mesh-numerics`, a library with a native process entry point, on top of
`mesh-collective`. Versioned plans describe dense row-major global shapes, exact
nonoverlapping rectangular shards and their worker/session owners within one
group epoch. Provide capped capacity-weighted blocks, weighted tiles, explicit
boxes and intersection-based redistribution. Measure workload-specific CPU
throughput before choosing CLI partitions. Preserve explicit caller weights.

Agree operation, plan, precision and tuning descriptors before work. Serialize
operations per numerical context. Use bounded chunks and acknowledged point to
point transfers for shard intersections and SUMMA row/column panels. Keep the
existing controller protocol unchanged. Provision groups explicitly; atomic gang
reservation remains future runtime work.

Expose f32, f64 and mixed f32-storage/f64-accumulation policies. Begin with CPU
kernels, deterministic loop order and explicit finite-input checks. Check solver
convergence using freshly computed f64 residuals of the stored inputs and solution.
Support host buffers and optional probed Metal private buffers through copied
CPU staging. Kernel execution and device synchronization use blocking pools.

An error, cancellation, deadline or dropped operation future aborts the group
as specified by ADR 0012. Never publish a partial successful collective result or
silently change membership. A caller restarts consistent application state in a
new group epoch. Add aggregate data-plane counters without changing wire format.

## Alternatives

Replicating every matrix would prevent useful SUMMA partitioning. Implicit global
mutable arrays would obscure ownership and recovery. MPI-only numerical kernels
would require installed MPI and delegate our failure and precision contracts.
Transparent mixed precision or automatic tolerance relaxation would hide errors.
Accelerator-resident storage does not establish accelerator kernel execution or
GPU-direct networking.

## Consequences

Default builds require no accelerator SDK, BLAS or MPI. MPI/BLAS and NumPy/SciPy
are independent benchmark references. Dense reference kernels prioritize numerical
behavior over optimized BLAS speed; report unfavorable results. Memory admission
is a per-array/scratch bound, not whole-process resource enforcement. Shapes,
tiles and counts are bounded; sparse arrays, distributed factorizations, dynamic
membership, CUDA/HIP numerical adapters and GPU compute kernels remain unsupported.
See the [numerical contract](../design/distributed-numerics.md) and
[measurement guide](../benchmarks/numerics/README.md).
