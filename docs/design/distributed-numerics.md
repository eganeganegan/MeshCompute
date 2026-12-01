# Distributed numerical computing

`mesh-numerics` supplies dense distributed arrays and reference numerical algorithms
on the fixed groups described in the [collective contract](collectives.md).
It is a library and native executable. CPU builds need no MPI, BLAS or accelerator
SDK. This is milestone 7 numerical work; controller gang reservation and automatic
DAG-to-group orchestration remain future work.

## Arrays and ownership

`DistributedArray` / `DistributedTensor` stores a global `PartitionPlan`, explicit
`Precision` and immutable local buffers. Checked `DistributedVector` and
`DistributedMatrix` wrappers enforce one or two dimensions. A plan v1 contains
the group digest, ordered worker/session owners, shape, capacity provenance,
layout and rectangular shards. Each shard has an owner, origin and extent.
Local shard values are dense row-major. Buffer shape is flattened; the plan holds
the multidimensional geometry. All ranks agree on identical metadata before work.

`NumericalContext::plan` creates contiguous blocks along a selected axis using
finite nonnegative throughput weights, largest fractional remainders and per-owner
memory caps. Zero-weight workers participate in communication with empty ownership.
`tiled_plan` assigns fixed-size edge-truncated tiles using projected load divided
by capacity. `PartitionPlan::explicit` admits caller-provided exact nonoverlapping
boxes. Plans check complete coverage, bounds, ownership, memory and identity.
Empty dimensions and scalar tensors are supported. Limits are 16 dimensions,
8,388,608 global elements and 4,096 shards; the underlying group supports 64 ranks.

```rust,ignore
use mesh_numerics::{NumericalContext, Precision, Norm};
// All members call in the same order; ctx was constructed from a WorkerGroup.
let p = ctx.plan(vec![100_000], 0, Precision::F64)?;
let x = ctx.from_function(p.clone(), Precision::F64, |i| i as f64).await?;
let y = ctx.from_function(p, Precision::F64, |_| 1.0).await?;
let z = ctx.axpby(2.0, &x, 3.0, &y).await?;
let length = ctx.norm(&z, Norm::L2).await?;
```

`from_local` admits flattened values for locally owned shards; `from_function`
receives the global row-major flat index and executes on a blocking pool.
`repartition` computes intersections and transfers only the owning pairs in a
bounded deterministic schedule. Same-owner intersections remain local. Target
plans can change shape geometry only when global shape is preserved.
Permutation and transpose create locally reordered partitions with preserved
owners; request repartition separately for a desired output distribution.
`materialize` explicitly replicates the result on every rank and checks replica
memory; it is intended for inspection and validation.

Local memory is an owned portable collective Tensor or an explicit device staging
adapter. Host snapshots cannot mutate an array behind its plan. Precision, dtype
and byte counts are validated. Canonical little-endian f32/f64 encoding uses the
collective tensor format and performs explicit conversions on the host. Other
collective integer dtypes remain supported by the communication library; this
numerical array API currently exposes floating-point arithmetic only.

## Operations and algorithms

| API | Implementation and communication |
|---|---|
| `map`, `elementwise`, `axpby` | Local unary chain, binary operations and fused linear combination; align different partitions by explicit redistribution. |
| `reduce`, `dot`, `norm` | Local accumulation and configurable collective reduction. L1, scaled L2 and infinity norms; empty sum=0, product=1, min/max=None. |
| `matvec` | Weighted row blocks, replicated input vector and local dense products. |
| `matmul` | Rectangular SUMMA on a near-square factor grid; weighted row/column cuts and capacity-aware A/B panel owners. Row/column subsets use tagged peer transfers. Zero-weight groups use a 1×P grid. |
| `conjugate_gradient` | Unpreconditioned dense SPD iteration; fresh true residual each iteration, optional periodic residual replacement/restart. |
| `jacobi` | Dense Jacobi; optional block-local sweeps freeze remote values between outer exchanges. Check true residual after each outer iteration. |
| `monte_carlo` | Counter-based SplitMix64 uniform samples, exact u64 hit aggregation, pi estimate and binomial standard error. Global sample identity is independent of ownership. |
| `nbody` | Direct O(N²) softened gravitational accelerations; bounded packed source broadcasts, weighted target ownership, no self-interaction. |
| `histogram` | Explicit finite increasing edges, exact u64 bins/underflow/overflow. Left-inclusive, right-exclusive bins; final right edge included. |
| `rebalance` | Caller-supplied throughput observations, bounded EMA update, migration cap and minimum predicted improvement; real block redistribution when accepted. |

SUMMA follows the panel formulation of
[van de Geijn and Watts](https://www.cs.utexas.edu/~rvdg/sw/summa.desc.html).
CG and Jacobi follow standard methods in the
[Netlib Templates](https://netlib.org/templates/templates.html); validation uses
[NumPy and SciPy CG](https://docs.scipy.org/doc/scipy/reference/generated/scipy.sparse.linalg.cg.html).
CG requires a symmetric positive definite matrix; the library checks finite
positive curvature but does not certify SPD. Jacobi requires a nonzero diagonal
and can diverge on unsuitable matrices. Results expose `converged`,
`iteration-limit`, `non-positive-curvature` or `stagnated`, iteration count,
tolerance and full residual history. The stopping rule is
`||b-Ax||₂ <= max(atol, rtol*||b||₂)` using fresh f64 products on stored inputs and
solution. An unattainable low-precision tolerance is never automatically relaxed.

## Precision and reproducibility

| Policy | Stored / transferred | Products and accumulation |
|---|---|---|
| `f64` | f64 | f64; fixed-order compensated local sums where applicable |
| `f32` | f32 | Explicitly rounded f32 scalar arithmetic and accumulation |
| `mixed` | f32 | f64 products/accumulation, f32 array outputs; scalar reductions remain f64 |

Shape, ownership, precision and tuning are part of the agreed operation descriptor.
Finite inputs and outputs are required; overflow, division by zero producing
nonfinite results and invalid square roots fail the operation. Mixed precision
can lose small updates when an output is stored in f32. Local GEMM iterates k in
increasing order; overlap does not reorder its additions. Rank/partition changes
and collective algorithms change summation order. No bitwise reproducibility is
promised across those changes or architectures. Tests use explicit error bounds;
Monte Carlo uses f64 geometric tests and exact u64 counts independently of the
array precision policy; its integer counts are rank-count independent. N-body
accumulation and histograms use deterministic global source/bin order. There is no stochastic
rounding, arbitrary precision, implicit dtype promotion or NaN ordering policy.

## Residency and asynchronous execution

`HostAllocator` is always available. With `--features metal` on macOS,
`MetalAllocator` probes a real device and stores local arrays in private Metal
buffers. CPU kernels download partitions, synchronize copied blits, compute on a
blocking pool and upload results. `MESH_NUMERICS_MEMORY=metal` selects it in the
native entry point; unavailable devices fail explicitly. Metal tests execute real
round trips. This release has **no accelerator numerical kernels and no zero-copy
GPU networking**. CUDA/HIP/OpenCL numerical storage adapters are unsupported.
An adapter implementing `BufferAllocator` can wrap the collective `DeviceStaging`
contract, including device synchronization and layout checks.

Numerical methods are async. CPU kernels, buffer allocation and device waits run
on blocking pools. Each context serializes operations; all ranks must call in
consistent order. `Tuning::overlap` pipelines the next SUMMA panel transfer with
the current local GEMM using separate blocking computation. It preserves the
panel accumulation order. Chunk sizes bound frames, with an acknowledgement per
chunk to avoid unbounded unmatched messages. Unary chains and `axpby` fuse local
passes. Transpose preserves data locality until redistribution is requested.
Block-Jacobi local sweeps investigate communication avoidance while changing the
outer convergence path. Mixed precision and capacity-weighted migration are
explicit experiments, not promised performance improvements. The CLI adaptive
fixture uses declared synthetic throughput perturbations; reported model benefit
must not be read as a measured speedup. Capacity updates affect future admission
only; existing arrays require explicit repartitioning.

## Failure and resource contract

Metadata agreement precedes work, and a final barrier precedes successful return.
A deadline covers lock admission, descriptor agreement, transfers, kernels and
completion. Cancellation, disconnection, invalid parameters, failed allocations,
nonfinite results and dropping an in-flight future abort the entire group epoch.
Peers terminate explicitly through the existing control-plane abort path. CPU
kernels inspect a stop flag between rows/chunks; an already submitted Metal command
cannot be forcibly preempted. An aborted epoch cannot resume or shrink membership.
Discard partial results and restart consistent application state in a new group.
Use a dedicated group for numerical traffic to attribute per-operation counters.
Separate numerical contexts do not permit ranks to reorder underlying full-group
collectives. Sharing a communicator ID with unrelated peer messages is unsupported.

Memory caps admit individual arrays, replicas and algorithm scratch estimates;
they do not bound all live arrays, allocator overhead or process RSS. Use runtime
reservations and OS enforcement for whole-process limits. The entry point honors
smaller `MESH_MEMORY_BYTES` / `MESH_GPU_MEMORY_BYTES` reservations and records its
conservative discovered admission budget. Descriptor mismatch is a collective
error; do not attempt local validation-and-skip while peers proceed.

The executable calibrates each workload and precision before joining, exchanges
throughput weights and records the basis. It supports caller weights in the JSON
case. File reads and process-based hardware discovery precede the Tokio runtime.
Launch all ranks concurrently with the collective group/token/TLS contract. The
controller can run preinstalled native commands, but the launcher must provision
compatible binaries, endpoints, credentials and concurrent resources manually.
No Python bindings, sparse storage, distributed FFT/LU, preconditioners, dynamic
membership or transparent checkpoint/recovery are supplied by this milestone.
