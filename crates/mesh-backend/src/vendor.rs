use std::collections::BTreeSet;

use crate::{
    BACKEND_ABI_VERSION, BackendCapabilities, BackendError, BackendKind, BackendResult,
    Compatibility, ExecutionBackend, ExecutionId, ExecutionRequest, ExecutionResult,
    PerformanceReport, PrepareRequest, PreparedArtifact, ResourceEstimate, WorkloadImplementation,
};

macro_rules! pending_backend {
    ($name:ident, $kind:ident, $feature:literal) => {
        /// Feature-gated extension point. This backend deliberately remains
        /// unavailable until its runtime adapter can validate and execute a
        /// kernel on a probed device; enabling a feature never fabricates a
        /// capability.
        #[derive(Default)]
        pub struct $name;

        impl ExecutionBackend for $name {
            fn capabilities(&self) -> BackendCapabilities {
                BackendCapabilities {
                    abi_version: BACKEND_ABI_VERSION,
                    backend: BackendKind::$kind,
                    backend_version: env!("CARGO_PKG_VERSION").into(),
                    available: false,
                    reason_unavailable: Some(if cfg!(feature = $feature) {
                        concat!($feature, " execution adapter is not implemented").into()
                    } else {
                        concat!("crate feature `", $feature, "` is disabled").into()
                    }),
                    os: std::env::consts::OS.into(),
                    architecture: std::env::consts::ARCH.into(),
                    devices: Vec::new(),
                    supported_artifact_formats: BTreeSet::new(),
                    supports_cancellation: false,
                    supports_determinism: false,
                    supports_filesystem_permissions: false,
                    host_capabilities: BTreeSet::new(),
                }
            }

            fn compatible(&self, _: &WorkloadImplementation) -> Compatibility {
                Compatibility::incompatible(
                    self.capabilities()
                        .reason_unavailable
                        .expect("unavailable reason"),
                )
            }

            fn estimate(
                &self,
                _: &WorkloadImplementation,
                _: u64,
            ) -> BackendResult<ResourceEstimate> {
                Err(unavailable(self))
            }
            fn prepare(&self, _: PrepareRequest) -> BackendResult<PreparedArtifact> {
                Err(unavailable(self))
            }
            fn execute(&self, _: ExecutionRequest) -> BackendResult<ExecutionId> {
                Err(unavailable(self))
            }
            fn cancel(&self, _: ExecutionId) -> BackendResult<()> {
                Err(unavailable(self))
            }
            fn collect(&self, _: ExecutionId) -> BackendResult<ExecutionResult> {
                Err(unavailable(self))
            }
            fn performance(&self, _: ExecutionId) -> BackendResult<PerformanceReport> {
                Err(unavailable(self))
            }
        }
    };
}

fn unavailable(backend: &impl ExecutionBackend) -> BackendError {
    BackendError::Unavailable(
        backend
            .capabilities()
            .reason_unavailable
            .unwrap_or_else(|| "backend is unavailable".into()),
    )
}

pending_backend!(CudaBackend, Cuda, "cuda");
pending_backend!(HipBackend, Hip, "hip");
pending_backend!(OpenClBackend, OpenCl, "opencl");
