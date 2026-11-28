# 0002. Explicit execution compatibility

**Status** Accepted

## Context

A macOS native binary, Linux native binary, Wasm module, and GPU kernel have different execution requirements. The controller will need a way to admit tasks safely and compare eligible placements.

## Decision

Keep task requirements and worker capabilities explicit. Match native artifacts on their supported OS, architecture, and ABI. Probe the available accelerator runtime and device before advertising Metal, CUDA, or HIP. Treat Wasm as a separate CPU backend with declared imports and execution limits. Build accelerator dependencies behind opt-in Cargo features and target guards.

Use conservative resource reporting. Separate current platform and system memory facts from future scheduler admission limits. Preserve unknown values as unknown.

## Alternatives

Transparent cross-architecture emulation increases overhead and makes support difficult to reason about. A common accelerator abstraction can complement the architecture once real kernels establish which capabilities it needs.

## Consequences

Native tasks may need multiple artifacts, and backend-specific work needs compatible hardware for validation. Placement can report why a worker is ineligible. A CPU-only build remains viable without accelerator vendors' toolchains.
