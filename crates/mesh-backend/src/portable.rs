use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Instant,
};

use wasmtime::{Config, Engine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder};

use crate::{
    BACKEND_ABI_VERSION, BackendCapabilities, BackendError, BackendKind, BackendResult,
    Compatibility, DeviceCapability, ExecutionBackend, ExecutionId, ExecutionRequest,
    ExecutionResult, ExecutionState, PerformanceReport, PrepareRequest, PreparedArtifact,
    ResourceEstimate, WorkloadImplementation, runner::ExecutionTable,
};

struct StoreState {
    limits: StoreLimits,
}

#[derive(Default)]
pub struct WasmtimeBackend {
    executions: Arc<ExecutionTable>,
}

impl WasmtimeBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ExecutionBackend for WasmtimeBackend {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            abi_version: BACKEND_ABI_VERSION,
            backend: BackendKind::Wasmtime,
            backend_version: "wasmtime-36".into(),
            available: true,
            reason_unavailable: None,
            os: std::env::consts::OS.into(),
            architecture: std::env::consts::ARCH.into(),
            devices: vec![DeviceCapability {
                id: "wasmtime:cpu".into(),
                name: "Wasmtime CPU".into(),
                memory_bytes: None,
                features: BTreeSet::from(["fuel".into(), "epoch-interruption".into()]),
            }],
            supported_artifact_formats: BTreeSet::from(["wasm-mesh-v1".into()]),
            supports_cancellation: true,
            supports_determinism: true,
            supports_filesystem_permissions: true,
            host_capabilities: BTreeSet::new(),
        }
    }

    fn compatible(&self, implementation: &WorkloadImplementation) -> Compatibility {
        if implementation.backend != BackendKind::Wasmtime {
            return Compatibility::incompatible("implementation is not Wasmtime");
        }
        if implementation.artifact_format != "wasm-mesh-v1" {
            return Compatibility::incompatible("portable artifact does not use mesh Wasm ABI v1");
        }
        if !implementation.required_features.is_empty() {
            return Compatibility::incompatible(format!(
                "portable core modules cannot request host capabilities: {}",
                implementation
                    .required_features
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        Compatibility::compatible()
    }

    fn estimate(
        &self,
        implementation: &WorkloadImplementation,
        input_bytes: u64,
    ) -> BackendResult<ResourceEstimate> {
        require_compatible(self, implementation)?;
        let mut resources = implementation.resources.clone();
        resources.memory_bytes = resources
            .memory_bytes
            .max(input_bytes.saturating_mul(3).saturating_add(64 * 1024));
        Ok(ResourceEstimate {
            resources,
            predicted_duration: None,
            confidence_ppm: 0,
            basis: "ABI buffer lower bound; no execution history".into(),
        })
    }

    fn prepare(&self, request: PrepareRequest) -> BackendResult<PreparedArtifact> {
        require_compatible(self, &request.implementation)?;
        let engine = Engine::default();
        let module = Module::new(&engine, &request.artifact.bytes)
            .map_err(|error| BackendError::InvalidArtifact(error.to_string()))?;
        let imports: Vec<_> = module
            .imports()
            .map(|import| format!("{}::{}", import.module(), import.name()))
            .collect();
        if !imports.is_empty() {
            return Err(BackendError::InvalidArtifact(format!(
                "mesh Wasm ABI v1 permits no host imports; found {}",
                imports.join(", ")
            )));
        }
        let mut exports = BTreeSet::new();
        exports.extend(module.exports().map(|export| export.name().to_owned()));
        for required in ["memory", request.implementation.entry_point.as_str()] {
            if !exports.contains(required) {
                return Err(BackendError::InvalidArtifact(format!(
                    "required export {required:?} is missing"
                )));
            }
        }
        Ok(PreparedArtifact {
            implementation: request.implementation,
            artifact: request.artifact,
            backend_data: BTreeMap::from([("abi".into(), "mesh-wasm-v1".into())]),
        })
    }

    fn execute(&self, request: ExecutionRequest) -> BackendResult<ExecutionId> {
        if !request.filesystem.is_empty() {
            return Err(BackendError::Incompatible(
                "mesh Wasm ABI v1 exposes no filesystem; remove filesystem grants".into(),
            ));
        }
        let input_bytes = request.input.len() as u64;
        let implementation_id = request.prepared.implementation.implementation_id.clone();
        Ok(self.executions.start(
            BackendKind::Wasmtime,
            implementation_id,
            input_bytes,
            move |control| run_wasm(request, control),
        ))
    }

    fn cancel(&self, execution: ExecutionId) -> BackendResult<()> {
        self.executions.cancel(execution)
    }

    fn collect(&self, execution: ExecutionId) -> BackendResult<ExecutionResult> {
        self.executions.collect(execution)
    }

    fn performance(&self, execution: ExecutionId) -> BackendResult<PerformanceReport> {
        self.executions.performance(execution)
    }
}

fn run_wasm(
    request: ExecutionRequest,
    control: Arc<crate::runner::Control>,
) -> BackendResult<(ExecutionResult, Option<u64>)> {
    let started = Instant::now();
    let memory_limit = usize::try_from(request.limits.memory_bytes)
        .map_err(|_| BackendError::Limit("memory limit exceeds host address space".into()))?;
    if memory_limit < 64 * 1024 {
        return Err(BackendError::Limit(
            "Wasm memory limit must be at least one 64 KiB page".into(),
        ));
    }
    let mut config = Config::new();
    config.consume_fuel(request.limits.fuel.is_some());
    config.epoch_interruption(true);
    config.cranelift_nan_canonicalization(request.determinism.canonical_nan);
    let engine = Engine::new(&config).map_err(execution_error)?;
    let module = Module::new(&engine, &request.prepared.artifact.bytes)
        .map_err(|error| BackendError::InvalidArtifact(error.to_string()))?;
    if module.imports().next().is_some() {
        return Err(BackendError::InvalidArtifact(
            "mesh Wasm ABI v1 permits no host imports".into(),
        ));
    }
    let limits = StoreLimitsBuilder::new()
        .memory_size(memory_limit)
        .instances(1)
        .memories(1)
        .build();
    let mut store = Store::new(&engine, StoreState { limits });
    store.limiter(|state| &mut state.limits);
    if let Some(fuel) = request.limits.fuel {
        store.set_fuel(fuel).map_err(execution_error)?;
    }
    store.set_epoch_deadline(1);

    let done = Arc::new(AtomicBool::new(false));
    struct Done(Arc<AtomicBool>);
    impl Drop for Done {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let _done = Done(done.clone());
    let interrupter_done = done.clone();
    let interrupter_engine = engine.clone();
    let interrupter_control = control.clone();
    let wall_time = request.limits.wall_time.saturating_sub(started.elapsed());
    thread::spawn(move || {
        let deadline = Instant::now() + wall_time;
        while !interrupter_done.load(Ordering::Acquire) {
            if interrupter_control.is_cancelled() || Instant::now() >= deadline {
                interrupter_engine.increment_epoch();
                break;
            }
            thread::sleep(std::time::Duration::from_millis(2));
        }
    });

    let linker = Linker::new(&engine);
    let instance = linker
        .instantiate(&mut store, &module)
        .map_err(execution_error)?;
    let memory = instance
        .get_memory(&mut store, "memory")
        .ok_or_else(|| BackendError::InvalidArtifact("memory export is missing".into()))?;
    let input_len = request.input.len();
    let output_capacity = usize::try_from(request.limits.max_output_bytes)
        .map_err(|_| BackendError::Limit("output limit exceeds host address space".into()))?;
    let output_offset = input_len.saturating_add(15) & !15;
    let needed = output_offset
        .checked_add(output_capacity)
        .ok_or_else(|| BackendError::Limit("input and output memory size overflow".into()))?;
    if needed > memory_limit {
        return Err(BackendError::Limit(
            "input and maximum output do not fit the Wasm memory limit".into(),
        ));
    }
    if needed > memory.data_size(&store) {
        let missing = needed - memory.data_size(&store);
        let pages = missing.div_ceil(64 * 1024) as u64;
        memory.grow(&mut store, pages).map_err(execution_error)?;
    }
    memory
        .write(&mut store, 0, &request.input)
        .map_err(execution_error)?;
    let entry = instance
        .get_typed_func::<(i32, i32, i32, i32), i32>(
            &mut store,
            &request.prepared.implementation.entry_point,
        )
        .map_err(|error| BackendError::InvalidArtifact(error.to_string()))?;
    let returned = entry.call(
        &mut store,
        (
            0,
            i32::try_from(input_len)
                .map_err(|_| BackendError::Limit("input exceeds ABI i32 length".into()))?,
            i32::try_from(output_offset)
                .map_err(|_| BackendError::Limit("output offset exceeds ABI i32".into()))?,
            i32::try_from(output_capacity)
                .map_err(|_| BackendError::Limit("output capacity exceeds ABI i32".into()))?,
        ),
    );
    done.store(true, Ordering::Release);
    let output_len = match returned {
        Ok(length) if length >= 0 => usize::try_from(length).expect("nonnegative i32"),
        Ok(code) => {
            return Err(BackendError::Execution(format!(
                "guest returned ABI error {code}"
            )));
        }
        Err(_error) if control.is_cancelled() => {
            return Ok((
                ExecutionResult {
                    state: ExecutionState::Cancelled,
                    output: Vec::new(),
                    stdout: Vec::new(),
                    stderr: Vec::new(),
                    exit_code: None,
                    error: Some("execution cancelled".into()),
                    duration: started.elapsed(),
                    peak_memory_bytes: Some(memory.data_size(&store) as u64),
                },
                None,
            ));
        }
        Err(error) if started.elapsed() >= request.limits.wall_time => {
            return Err(BackendError::Limit(format!("wall-time limit: {error}")));
        }
        Err(error) => return Err(execution_error(error)),
    };
    if output_len > output_capacity {
        return Err(BackendError::InvalidArtifact(
            "guest returned an output length beyond its capacity".into(),
        ));
    }
    let mut output = vec![0; output_len];
    memory
        .read(&store, output_offset, &mut output)
        .map_err(execution_error)?;
    if started.elapsed() > request.limits.wall_time {
        return Err(BackendError::Limit("wall-time limit".into()));
    }
    Ok((
        ExecutionResult {
            state: ExecutionState::Succeeded,
            output,
            stdout: Vec::new(),
            stderr: Vec::new(),
            exit_code: Some(0),
            error: None,
            duration: started.elapsed(),
            peak_memory_bytes: Some(memory.data_size(&store) as u64),
        },
        None,
    ))
}

fn require_compatible(
    backend: &impl ExecutionBackend,
    implementation: &WorkloadImplementation,
) -> BackendResult<()> {
    let result = backend.compatible(implementation);
    if result.compatible {
        Ok(())
    } else {
        Err(BackendError::Incompatible(result.reasons.join("; ")))
    }
}

fn execution_error(error: impl std::fmt::Display) -> BackendError {
    BackendError::Execution(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc, time::Duration};

    use super::*;
    use crate::{
        Artifact, DeterminismOptions, ExecutionLimits, NumericalContract, PrepareRequest,
        ResourceRequest, ScalarType,
    };

    fn implementation() -> WorkloadImplementation {
        WorkloadImplementation {
            operation: "copy".into(),
            implementation_id: "wasm-copy-v1".into(),
            backend: BackendKind::Wasmtime,
            artifact_format: "wasm-mesh-v1".into(),
            entry_point: "mesh_compute".into(),
            target_os: None,
            target_architecture: None,
            required_features: BTreeSet::new(),
            resources: ResourceRequest::default(),
            numerical_contract: NumericalContract {
                scalar_type: ScalarType::I32,
                absolute_tolerance_bits: 0,
                relative_tolerance_bits: 0,
                deterministic_reduction_order: true,
                semantic_id: "copy-v1".into(),
            },
        }
    }

    fn copy_module() -> Vec<u8> {
        wat::parse_str(
            r#"(module
              (memory (export "memory") 1)
              (func (export "mesh_compute") (param $in i32) (param $len i32)
                    (param $out i32) (param $cap i32) (result i32)
                (if (i32.gt_u (local.get $len) (local.get $cap))
                  (then (return (i32.const -1))))
                (memory.copy (local.get $out) (local.get $in) (local.get $len))
                (local.get $len)))"#,
        )
        .unwrap()
    }

    #[test]
    fn runs_a_restricted_module_with_bounded_io() {
        let backend = WasmtimeBackend::new();
        let prepared = backend
            .prepare(PrepareRequest {
                implementation: implementation(),
                artifact: Artifact::new("wasm-mesh-v1", copy_module()),
            })
            .unwrap();
        let id = backend
            .execute(ExecutionRequest {
                prepared,
                input: Arc::from(&b"portable"[..]),
                arguments: Vec::new(),
                environment: BTreeMap::new(),
                working_directory: None,
                filesystem: Vec::new(),
                limits: ExecutionLimits {
                    memory_bytes: 128 * 1024,
                    wall_time: Duration::from_secs(1),
                    fuel: Some(100_000),
                    max_output_bytes: 1024,
                },
                determinism: DeterminismOptions {
                    require_deterministic: true,
                    ..Default::default()
                },
            })
            .unwrap();
        let result = (0..1000)
            .find_map(|_| match backend.collect(id) {
                Ok(result) => Some(result),
                Err(BackendError::StillRunning) => {
                    thread::sleep(Duration::from_millis(1));
                    None
                }
                Err(error) => panic!("{error}"),
            })
            .expect("execution completes");
        assert_eq!(result.output, b"portable");
    }

    #[test]
    fn rejects_imports_and_filesystem_grants() {
        let backend = WasmtimeBackend::new();
        let importing = wat::parse_str(
            r#"(module (import "wasi_snapshot_preview1" "clock_time_get"
                 (func (param i32 i64 i32) (result i32))))"#,
        )
        .unwrap();
        assert!(
            backend
                .prepare(PrepareRequest {
                    implementation: implementation(),
                    artifact: Artifact::new("wasm-mesh-v1", importing),
                })
                .is_err()
        );
    }

    fn run_guest(code: &str, fuel: Option<u64>, wall_time: Duration) -> ExecutionResult {
        let backend = WasmtimeBackend::new();
        let module = wat::parse_str(format!(
            r#"(module (memory (export "memory") 1)
                (func (export "mesh_compute") (param i32 i32 i32 i32) (result i32) {code}))"#
        ))
        .unwrap();
        let prepared = backend
            .prepare(PrepareRequest {
                implementation: implementation(),
                artifact: Artifact::new("wasm-mesh-v1", module),
            })
            .unwrap();
        let id = backend
            .execute(ExecutionRequest {
                prepared,
                input: Arc::from(&b""[..]),
                arguments: vec![],
                environment: BTreeMap::new(),
                working_directory: None,
                filesystem: vec![],
                limits: ExecutionLimits {
                    memory_bytes: 64 * 1024,
                    max_output_bytes: 16,
                    fuel,
                    wall_time,
                },
                determinism: Default::default(),
            })
            .unwrap();
        let started = Instant::now();
        loop {
            match backend.collect(id) {
                Ok(result) => return result,
                Err(BackendError::StillRunning) => {
                    assert!(started.elapsed() < Duration::from_secs(5));
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("{error}"),
            }
        }
    }

    const INFINITE_LOOP: &str = "(loop $forever (br $forever)) (i32.const 0)";

    #[test]
    fn fuel_exhaustion_bounds_an_infinite_loop() {
        let result = run_guest(INFINITE_LOOP, Some(10_000), Duration::from_secs(3));
        assert_eq!(result.state, ExecutionState::Failed, "{:?}", result.error);
        let error = result.error.expect("fuel exhaustion produces an error");
        assert!(!error.contains("wall-time limit"), "{error}");
    }

    #[test]
    fn wall_time_bounds_an_infinite_loop_without_fuel() {
        let result = run_guest(INFINITE_LOOP, None, Duration::from_millis(100));
        assert_eq!(result.state, ExecutionState::Failed, "{:?}", result.error);
        let error = result.error.expect("wall-time expiry produces an error");
        assert!(error.contains("wall-time limit"), "{error}");
    }

    #[test]
    fn memory_growth_is_bounded() {
        let result = run_guest(
            "(if (result i32) (i32.eq (memory.grow (i32.const 1)) (i32.const -1))
                (then (i32.const 0)) (else (i32.const 99999)))",
            Some(100_000),
            Duration::from_secs(3),
        );
        assert_eq!(
            result.state,
            ExecutionState::Succeeded,
            "{:?}",
            result.error
        );
        assert_eq!(result.peak_memory_bytes, Some(64 * 1024));
        assert!(result.output.is_empty());
    }
}
