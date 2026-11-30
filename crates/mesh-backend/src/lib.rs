//! Versioned, controller-independent execution backends.
//!
//! Backends own compatibility and execution mechanics. Controllers and
//! schedulers consume their typed reports and do not depend on vendor SDKs.

mod abi;
mod native;
mod registry;
mod runner;
pub mod workloads;

#[cfg(all(feature = "metal", target_os = "macos"))]
mod metal_backend;
#[cfg(feature = "wasmtime")]
mod portable;
mod vendor;

pub use abi::*;
#[cfg(all(feature = "metal", target_os = "macos"))]
pub use metal_backend::MetalBackend;
pub use native::{ContainerBackend, NativeBackend, NativeTarget, inspect_native_binary};
#[cfg(feature = "wasmtime")]
pub use portable::WasmtimeBackend;
pub use registry::BackendRegistry;
pub use vendor::{CudaBackend, HipBackend, OpenClBackend};

/// Major version of the in-process backend contract.
pub const BACKEND_ABI_VERSION: u32 = 1;
