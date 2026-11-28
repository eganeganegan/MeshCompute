# 0009. Versioned execution backends and numerical implementation selection

**Status** Accepted

## Context

Native processes, portable Wasm, containers, and accelerator kernels have different artifact formats, isolation properties, memory models, and cancellation behavior. A computational operation can have several implementations, but selecting an implementation that changes precision or semantics would make a successful placement numerically incorrect.

## Decision

Define backend ABI v1 in the SDK-independent `mesh-backend` crate. The interface covers capability discovery, compatibility, resource estimation, artifact preparation, execution, cancellation, result collection, and performance reporting. Backends own execution mechanics; the controller owns durable orchestration and `mesh-scheduler` owns deterministic selection policy.

Preparation validates the artifact and target before dispatch. Native artifacts are restricted to 64-bit ARM Mach-O on macOS and little-endian ARM64 or x86-64 ELF on Linux. Container images must declare Linux, match the requested architecture, be pinned by a SHA-256 image digest, and already exist in Docker or Podman. Containers never advertise Apple Metal.

Portable modules use core Wasm with the `mesh-wasm-v1` buffer ABI and no imports. Wasmtime applies memory, fuel, wall-time, and output limits. No filesystem, clocks, sockets, environment, process, or random host calls are exposed. The caller supplies input bytes and receives output bytes.

Accelerators are independently feature-gated. Metal is the first executable custom backend. It runtime-compiles prepared MSL, uses explicitly indexed shared buffers, waits for command-buffer completion before reading results, and reports that committed GPU work is not preemptible. CUDA, HIP, and OpenCL features expose unavailable extension points until a runtime adapter can probe a device, validate artifacts, and execute them; a feature flag alone never advertises capability.

Every workload implementation names a numerical contract. Scheduling may choose among implementations only when that contract exactly matches the requested one, required hardware features exist, resources fit, and platform compatibility holds. Predicted duration ranks compatible choices. Unknown performance ranks after measured predictions. No fallback changes the contract.

## Alternatives

A single universal device abstraction was rejected before real kernels established common requirements. Inferring target compatibility from filenames was rejected. WASI was rejected for ABI v1 because its ambient host surface is larger than required for pure computation. Transparent numerical fallback was rejected because it can silently change precision, reduction order, and results.

## Consequences

Backend objects can be tested without a controller and used by a future worker protocol revision. The current distributed `mesh.v1` command task remains backward compatible; it does not yet serialize multi-implementation workload bundles. Metal cancellation takes effect before dispatch or at result publication, but cannot stop a committed command buffer. Native subprocess filesystem isolation remains an operator responsibility. Portable workloads needing filesystem access require a later ABI version with capability-scoped host calls.
