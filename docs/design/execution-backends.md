# Execution backends

`mesh-backend` defines backend ABI v1 independently of controller persistence and scheduling policy. Its `ExecutionBackend` interface has eight operations: capability discovery, compatibility checks, resource estimation, artifact preparation, execution, cancellation, result collection, and performance reporting. `BackendRegistry` is the composition point. A backend is registered explicitly and duplicate kinds are rejected.

## Build and capability rules

The default build includes native, container, and Wasmtime CPU support and does not link an accelerator SDK:

```sh
cargo build --locked -p mesh-backend
cargo test --locked -p mesh-backend
```

Accelerators are independent features:

```sh
cargo build --locked -p mesh-backend --features metal       # macOS only
cargo check --locked -p mesh-backend --no-default-features --features cuda
cargo check --locked -p mesh-backend --no-default-features --features hip
cargo check --locked -p mesh-backend --no-default-features --features opencl
```

`metal` is the first executable custom accelerator backend. A Metal device must open before the backend advertises availability. CUDA, HIP, and OpenCL currently compile as separate, unavailable extension points: enabling their feature does not claim a device or accept work. Implement each runtime adapter and its hardware validation independently before changing that behavior.

`NativeBackend::prepare` reads the executable header and requires an exact host match:

| Host workload | Accepted artifact |
| --- | --- |
| macOS ARM64 | Thin 64-bit ARM Mach-O or a universal Mach-O containing a validated ARM64 executable slice |
| Linux ARM64 | little-endian ELF64, `EM_AARCH64` |
| Linux x86-64 | little-endian ELF64, `EM_X86_64` |

No emulation is inferred. A container descriptor uses `oci-image-v1` JSON with `image`, `digest`, `os`, `architecture`, and `command`. The image must be Linux, digest-pinned, architecture-compatible, and present locally; preparation never pulls mutable content. Docker or Podman runs it read-only with networking disabled and only explicit bind mounts. Linux containers cannot request Metal. Accelerator access in other container configurations must be implemented and advertised by a distinct validated capability.

## Portable ABI v1

A `wasm-mesh-v1` core module exports linear `memory` and an entry point with this canonical signature:

```text
(input_offset: i32, input_length: i32, output_offset: i32, output_capacity: i32) -> i32
```

The nonnegative return value is the output length. A negative return value is a guest ABI error. The host owns linear-memory allocation. Input starts at offset zero; output starts at the next 16-byte boundary. A guest must not retain pointers after the call. The host copies result bytes before destroying the store. No imported functions are permitted, so there is no filesystem, clock, environment, network, subprocess, random, or device authority. An execution request containing filesystem grants is rejected rather than ignored.

Wasmtime limits linear memory with `StoreLimits`, computation with fuel when configured, wall time and cancellation with epoch interruption, and returned bytes with an output limit. NaN canonicalization is configurable and enabled by default. A fixed module, input, engine version, target, fuel, and seed remove host nondeterminism from ABI v1, but floating-point hardware and compiler behavior can still matter; workloads must declare tolerances.

## Metal memory and synchronization

The reference Metal input and output are JSON `MetalInvocation` and `MetalOutput` values. The prepared artifact is MSL source with one of the reference entry points: `vector_add`, `reduction_partial`, `matrix_multiply`, `monte_carlo`, or `nbody_force`.

Metal buffers use shared storage on Apple Silicon. Rust input remains owned by the execution thread while `newBufferWithBytes` copies it. Output buffers are owned by the Metal backend. The backend ends encoding, commits, and waits for completion before copying buffer contents into owned Rust values. No buffer pointer escapes result collection. Matrix and N-body accumulation use f32. Monte Carlo uses identical SplitMix64 counter samples on CPU and GPU, reduces integer hit flags exactly on the host, and performs the final division in f64.

Metal has no safe general command-buffer preemption. Cancellation before commit avoids dispatch; cancellation after commit suppresses a successful result after the GPU completes. A wall-time overrun is reported after completion. Schedulers must use the `supports_cancellation` capability and must not treat Metal cancellation like process termination.

## Numerical contracts and scheduling

An implementation descriptor includes its backend, artifact format, entry point, target, required hardware features, resources, and `NumericalContract`. The contract contains scalar precision, absolute and relative tolerances, reduction-order requirements, and a stable semantic ID. `mesh-scheduler::select_implementation` first filters by an exact semantic contract, platform, features, and available resources. It then chooses the lowest measured prediction with stable implementation and worker IDs as tie breakers. A faster implementation with a different contract is ineligible.

The reference suite contains CPU functions and Metal kernels for vector addition, parallel reduction, matrix multiplication, Monte Carlo integration, and N-body force calculation. Run the CPU measurement entry point with:

```sh
cargo run --locked --release -p mesh-backend --bin mesh-backend-bench -- 4096
cargo run --locked --release -p mesh-backend --features metal --bin mesh-backend-bench -- 4096 --metal
```

The command emits JSON with workload, implementation, duration, and problem size. The Metal mode runs CPU and GPU equivalents and refuses to emit a Metal measurement when correctness violates the declared contract. Record the source revision, OS, CPU/GPU, power state, compiler, features, and command when publishing comparisons. The repository does not include unverified performance claims.

## Extension process

1. Add a feature that does not affect the default dependency graph.
2. Implement all eight `ExecutionBackend` operations. Capability discovery must probe the runtime and at least one usable device.
3. Define a versioned artifact and input/output ABI, including ownership and synchronization.
4. Reject incompatible OS, architecture, runtime, device features, precision, and resource limits during compatibility or preparation.
5. Keep blocking compilation, process, filesystem, and device waits on the backend execution thread rather than an asynchronous RPC executor.
6. Add success, malformed-artifact, unavailable-device, resource-limit, cancellation, and numerical-correctness tests. Verify on matching hardware and name all verification gaps.
7. Add performance calibration keyed by implementation and device only from reproducible measurements.
8. Update this guide, the changelog, and an ADR when the compatibility or ownership contract changes.

## Security review

See the [execution isolation contracts](security.md#execution-isolation-contracts) for trusted native operation, hardened Linux container defaults, patched no-import Wasm, and the remaining distributed dispatch and multi-tenant limitations.
