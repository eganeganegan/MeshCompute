use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BackendKind {
    Native,
    Container,
    Wasmtime,
    Metal,
    Cuda,
    Hip,
    OpenCl,
    Custom(String),
}

impl BackendKind {
    pub fn name(&self) -> &str {
        match self {
            Self::Native => "native",
            Self::Container => "container",
            Self::Wasmtime => "wasmtime",
            Self::Metal => "metal",
            Self::Cuda => "cuda",
            Self::Hip => "hip",
            Self::OpenCl => "opencl",
            Self::Custom(name) => name,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BackendCapabilities {
    pub abi_version: u32,
    pub backend: BackendKind,
    pub backend_version: String,
    pub available: bool,
    pub reason_unavailable: Option<String>,
    pub os: String,
    pub architecture: String,
    pub devices: Vec<DeviceCapability>,
    pub supported_artifact_formats: BTreeSet<String>,
    pub supports_cancellation: bool,
    pub supports_determinism: bool,
    pub supports_filesystem_permissions: bool,
    pub host_capabilities: BTreeSet<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeviceCapability {
    pub id: String,
    pub name: String,
    pub memory_bytes: Option<u64>,
    pub features: BTreeSet<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResourceRequest {
    pub cpu_slots: u32,
    pub memory_bytes: u64,
    pub device_count: u32,
    pub device_memory_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResourceEstimate {
    pub resources: ResourceRequest,
    pub predicted_duration: Option<Duration>,
    pub confidence_ppm: u32,
    pub basis: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NumericalContract {
    pub scalar_type: ScalarType,
    pub absolute_tolerance_bits: u64,
    pub relative_tolerance_bits: u64,
    pub deterministic_reduction_order: bool,
    pub semantic_id: String,
}

impl NumericalContract {
    pub fn absolute_tolerance(&self) -> f64 {
        f64::from_bits(self.absolute_tolerance_bits)
    }

    pub fn relative_tolerance(&self) -> f64 {
        f64::from_bits(self.relative_tolerance_bits)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ScalarType {
    F32,
    F64,
    I32,
    I64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkloadImplementation {
    pub operation: String,
    pub implementation_id: String,
    pub backend: BackendKind,
    pub artifact_format: String,
    pub entry_point: String,
    pub target_os: Option<String>,
    pub target_architecture: Option<String>,
    pub required_features: BTreeSet<String>,
    pub resources: ResourceRequest,
    pub numerical_contract: NumericalContract,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Artifact {
    pub format: String,
    pub bytes: Arc<[u8]>,
    pub digest: String,
}

impl Artifact {
    pub fn new(format: impl Into<String>, bytes: impl Into<Arc<[u8]>>) -> Self {
        use sha2::{Digest, Sha256};
        let bytes = bytes.into();
        let digest = format!("sha256:{:x}", Sha256::digest(&bytes));
        Self {
            format: format.into(),
            bytes,
            digest,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FilesystemPermission {
    pub host_path: PathBuf,
    pub guest_path: PathBuf,
    pub read: bool,
    pub write: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionLimits {
    pub memory_bytes: u64,
    pub wall_time: Duration,
    pub fuel: Option<u64>,
    pub max_output_bytes: u64,
}

impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            memory_bytes: 256 * 1024 * 1024,
            wall_time: Duration::from_secs(60),
            fuel: Some(10_000_000_000),
            max_output_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeterminismOptions {
    pub require_deterministic: bool,
    pub random_seed: u64,
    pub canonical_nan: bool,
}

impl Default for DeterminismOptions {
    fn default() -> Self {
        Self {
            require_deterministic: false,
            random_seed: 0,
            canonical_nan: true,
        }
    }
}

#[derive(Clone, Debug)]
pub struct PrepareRequest {
    pub implementation: WorkloadImplementation,
    pub artifact: Artifact,
}

#[derive(Clone, Debug)]
pub struct PreparedArtifact {
    pub(crate) implementation: WorkloadImplementation,
    pub(crate) artifact: Artifact,
    pub(crate) backend_data: BTreeMap<String, String>,
}

impl PreparedArtifact {
    pub fn implementation(&self) -> &WorkloadImplementation {
        &self.implementation
    }

    pub fn artifact_digest(&self) -> &str {
        &self.artifact.digest
    }
}

#[derive(Clone, Debug)]
pub struct ExecutionRequest {
    pub prepared: PreparedArtifact,
    pub input: Arc<[u8]>,
    pub arguments: Vec<String>,
    pub environment: BTreeMap<String, String>,
    pub working_directory: Option<PathBuf>,
    pub filesystem: Vec<FilesystemPermission>,
    pub limits: ExecutionLimits,
    pub determinism: DeterminismOptions,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct ExecutionId(pub u64);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ExecutionState {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExecutionResult {
    pub state: ExecutionState,
    pub output: Vec<u8>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    pub duration: Duration,
    pub peak_memory_bytes: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PerformanceReport {
    pub backend: BackendKind,
    pub implementation_id: String,
    pub duration: Duration,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub operations: Option<u64>,
    pub device_id: Option<String>,
    pub counters: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Compatibility {
    pub compatible: bool,
    pub reasons: Vec<String>,
}

impl Compatibility {
    pub fn compatible() -> Self {
        Self {
            compatible: true,
            reasons: Vec::new(),
        }
    }

    pub fn incompatible(reason: impl Into<String>) -> Self {
        Self {
            compatible: false,
            reasons: vec![reason.into()],
        }
    }
}

#[derive(Debug, Error)]
pub enum BackendError {
    #[error("backend is unavailable: {0}")]
    Unavailable(String),
    #[error("workload is incompatible: {0}")]
    Incompatible(String),
    #[error("artifact is invalid: {0}")]
    InvalidArtifact(String),
    #[error("execution limit exceeded: {0}")]
    Limit(String),
    #[error("execution {0:?} was not found")]
    UnknownExecution(ExecutionId),
    #[error("execution has not completed")]
    StillRunning,
    #[error("backend operation failed: {0}")]
    Execution(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub type BackendResult<T> = Result<T, BackendError>;

/// Versioned backend interface. Implementations must not advertise unavailable
/// devices or accept artifacts that they cannot validate before dispatch.
pub trait ExecutionBackend: Send + Sync {
    fn capabilities(&self) -> BackendCapabilities;
    fn compatible(&self, implementation: &WorkloadImplementation) -> Compatibility;
    fn estimate(
        &self,
        implementation: &WorkloadImplementation,
        input_bytes: u64,
    ) -> BackendResult<ResourceEstimate>;
    fn prepare(&self, request: PrepareRequest) -> BackendResult<PreparedArtifact>;
    fn execute(&self, request: ExecutionRequest) -> BackendResult<ExecutionId>;
    fn cancel(&self, execution: ExecutionId) -> BackendResult<()>;
    fn collect(&self, execution: ExecutionId) -> BackendResult<ExecutionResult>;
    fn performance(&self, execution: ExecutionId) -> BackendResult<PerformanceReport>;
}
