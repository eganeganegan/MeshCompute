use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::c_void,
    mem::size_of,
    sync::Arc,
    time::Instant,
};

use metal::{
    CompileOptions, Device, MTLCommandBufferStatus, MTLResourceOptions, MTLSize, NSUInteger,
};

use crate::{
    BACKEND_ABI_VERSION, BackendCapabilities, BackendError, BackendKind, BackendResult,
    Compatibility, DeviceCapability, ExecutionBackend, ExecutionId, ExecutionRequest,
    ExecutionResult, ExecutionState, PerformanceReport, PrepareRequest, PreparedArtifact,
    ResourceEstimate, WorkloadImplementation,
    runner::ExecutionTable,
    workloads::{Body, MetalInvocation, MetalOutput},
};

#[derive(Default)]
pub struct MetalBackend {
    executions: Arc<ExecutionTable>,
}

impl MetalBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ExecutionBackend for MetalBackend {
    fn capabilities(&self) -> BackendCapabilities {
        let device = Device::system_default();
        BackendCapabilities {
            abi_version: BACKEND_ABI_VERSION,
            backend: BackendKind::Metal,
            backend_version: env!("CARGO_PKG_VERSION").into(),
            available: device.is_some(),
            reason_unavailable: device
                .is_none()
                .then(|| "Metal device is unavailable".into()),
            os: "macos".into(),
            architecture: std::env::consts::ARCH.into(),
            devices: device
                .map(|device| DeviceCapability {
                    id: format!("metal:{}", device.registry_id()),
                    name: device.name().into(),
                    memory_bytes: Some(device.recommended_max_working_set_size()),
                    features: BTreeSet::from(["msl-runtime-compilation".into()]),
                })
                .into_iter()
                .collect(),
            supported_artifact_formats: BTreeSet::from(["metal-msl-reference-v1".into()]),
            // Metal command buffers cannot be safely preempted after commit.
            supports_cancellation: false,
            supports_determinism: false,
            supports_filesystem_permissions: false,
            host_capabilities: BTreeSet::from(["metal".into()]),
        }
    }

    fn compatible(&self, implementation: &WorkloadImplementation) -> Compatibility {
        if Device::system_default().is_none() {
            return Compatibility::incompatible("Metal device is unavailable");
        }
        if implementation.backend != BackendKind::Metal
            || implementation.artifact_format != "metal-msl-reference-v1"
        {
            return Compatibility::incompatible("implementation is not a Metal reference kernel");
        }
        if implementation
            .target_os
            .as_deref()
            .is_some_and(|os| os != "macos")
        {
            return Compatibility::incompatible("Metal requires macOS");
        }
        if implementation
            .target_architecture
            .as_deref()
            .is_some_and(|arch| arch != std::env::consts::ARCH)
        {
            return Compatibility::incompatible("Metal implementation architecture differs");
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
        resources.device_count = resources.device_count.max(1);
        resources.device_memory_bytes = resources
            .device_memory_bytes
            .max(input_bytes.saturating_mul(3));
        Ok(ResourceEstimate {
            resources,
            predicted_duration: None,
            confidence_ppm: 0,
            basis: "reference-kernel buffer lower bound; no execution history".into(),
        })
    }

    fn prepare(&self, request: PrepareRequest) -> BackendResult<PreparedArtifact> {
        require_compatible(self, &request.implementation)?;
        let source = std::str::from_utf8(&request.artifact.bytes)
            .map_err(|error| BackendError::InvalidArtifact(error.to_string()))?;
        let device = Device::system_default()
            .ok_or_else(|| BackendError::Unavailable("Metal device is unavailable".into()))?;
        let library = device
            .new_library_with_source(source, &CompileOptions::new())
            .map_err(BackendError::InvalidArtifact)?;
        library
            .get_function(&request.implementation.entry_point, None)
            .map_err(BackendError::InvalidArtifact)?;
        Ok(PreparedArtifact {
            implementation: request.implementation,
            artifact: request.artifact,
            backend_data: BTreeMap::from([
                (
                    "device-id".into(),
                    format!("metal:{}", device.registry_id()),
                ),
                ("device-name".into(), device.name().into()),
            ]),
        })
    }

    fn execute(&self, request: ExecutionRequest) -> BackendResult<ExecutionId> {
        if !request.filesystem.is_empty() {
            return Err(BackendError::Incompatible(
                "Metal kernels cannot receive filesystem permissions".into(),
            ));
        }
        if request.determinism.require_deterministic {
            return Err(BackendError::Incompatible(
                "Metal floating-point scheduling cannot guarantee deterministic results".into(),
            ));
        }
        let input_bytes = request.input.len() as u64;
        let implementation = request.prepared.implementation.implementation_id.clone();
        Ok(self.executions.start(
            BackendKind::Metal,
            implementation,
            input_bytes,
            move |control| run_metal(request, control),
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

fn run_metal(
    request: ExecutionRequest,
    control: Arc<crate::runner::Control>,
) -> BackendResult<(ExecutionResult, Option<u64>)> {
    let started = Instant::now();
    if control.is_cancelled() {
        return Ok((cancelled(started), None));
    }
    let invocation: MetalInvocation = serde_json::from_slice(&request.input)
        .map_err(|error| BackendError::InvalidArtifact(format!("Metal input ABI: {error}")))?;
    let required_memory = invocation_memory_bytes(&invocation)?;
    if required_memory > request.limits.memory_bytes {
        return Err(BackendError::Limit(format!(
            "Metal buffers require {required_memory} bytes, limit is {}",
            request.limits.memory_bytes
        )));
    }
    let source = std::str::from_utf8(&request.prepared.artifact.bytes)
        .map_err(|error| BackendError::InvalidArtifact(error.to_string()))?;
    let device = Device::system_default()
        .ok_or_else(|| BackendError::Unavailable("Metal device is unavailable".into()))?;
    let library = device
        .new_library_with_source(source, &CompileOptions::new())
        .map_err(BackendError::Execution)?;
    let entry = &request.prepared.implementation.entry_point;
    let function = library
        .get_function(entry, None)
        .map_err(BackendError::Execution)?;
    let pipeline = device
        .new_compute_pipeline_state_with_function(&function)
        .map_err(BackendError::Execution)?;
    let queue = device.new_command_queue();
    let command_buffer = queue.new_command_buffer();
    let encoder = command_buffer.new_compute_command_encoder();
    encoder.set_compute_pipeline_state(&pipeline);

    let (output, operations, allocated) = match invocation {
        MetalInvocation::VectorAdd { a, b } => {
            if a.len() != b.len() {
                return Err(BackendError::InvalidArtifact(
                    "vector lengths differ".into(),
                ));
            }
            let a_buffer = buffer(&device, &a);
            let b_buffer = buffer(&device, &b);
            let output = device.new_buffer(
                bytes_for::<f32>(a.len())?,
                MTLResourceOptions::StorageModeShared,
            );
            encoder.set_buffer(0, Some(&a_buffer), 0);
            encoder.set_buffer(1, Some(&b_buffer), 0);
            encoder.set_buffer(2, Some(&output), 0);
            set_value(encoder, 3, &(a.len() as u32));
            dispatch(encoder, &pipeline, a.len(), 1);
            encoder.end_encoding();
            command_buffer.commit();
            command_buffer.wait_until_completed();
            (
                MetalOutput::VectorAdd(read_buffer(&output, a.len())),
                a.len() as u64,
                bytes_for::<f32>(a.len().saturating_mul(3))?,
            )
        }
        MetalInvocation::ParallelReduction { values } => {
            let partial_count = values.len().clamp(1, 1024);
            let input = buffer(&device, &values);
            let partials = device.new_buffer(
                bytes_for::<f32>(partial_count)?,
                MTLResourceOptions::StorageModeShared,
            );
            let shape = [values.len() as u32, partial_count as u32];
            encoder.set_buffer(0, Some(&input), 0);
            encoder.set_buffer(1, Some(&partials), 0);
            set_value(encoder, 2, &shape);
            dispatch(encoder, &pipeline, partial_count, 1);
            encoder.end_encoding();
            command_buffer.commit();
            command_buffer.wait_until_completed();
            let sum = read_buffer::<f32>(&partials, partial_count)
                .into_iter()
                .sum();
            (
                MetalOutput::ParallelReduction(sum),
                values.len() as u64,
                bytes_for::<f32>(values.len().saturating_add(partial_count))?,
            )
        }
        MetalInvocation::MatrixMultiplication { a, b, m, k, n } => {
            let m_usize = m as usize;
            let k_usize = k as usize;
            let n_usize = n as usize;
            if a.len() != m_usize.saturating_mul(k_usize)
                || b.len() != k_usize.saturating_mul(n_usize)
            {
                return Err(BackendError::InvalidArtifact(
                    "matrix dimensions differ".into(),
                ));
            }
            let a_buffer = buffer(&device, &a);
            let b_buffer = buffer(&device, &b);
            let count = m_usize.saturating_mul(n_usize);
            let output = device.new_buffer(
                bytes_for::<f32>(count)?,
                MTLResourceOptions::StorageModeShared,
            );
            encoder.set_buffer(0, Some(&a_buffer), 0);
            encoder.set_buffer(1, Some(&b_buffer), 0);
            encoder.set_buffer(2, Some(&output), 0);
            set_value(encoder, 3, &[m, k, n]);
            dispatch(encoder, &pipeline, n_usize, m_usize);
            encoder.end_encoding();
            command_buffer.commit();
            command_buffer.wait_until_completed();
            (
                MetalOutput::MatrixMultiplication(read_buffer(&output, count)),
                2u64.saturating_mul(m as u64)
                    .saturating_mul(k as u64)
                    .saturating_mul(n as u64),
                bytes_for::<f32>(a.len().saturating_add(b.len()).saturating_add(count))?,
            )
        }
        MetalInvocation::MonteCarloIntegration { seed, samples } => {
            if samples == 0 {
                return Err(BackendError::InvalidArtifact("sample count is zero".into()));
            }
            let hits = device.new_buffer(
                bytes_for::<u32>(samples as usize)?,
                MTLResourceOptions::StorageModeShared,
            );
            encoder.set_buffer(0, Some(&hits), 0);
            set_value(encoder, 1, &seed);
            set_value(encoder, 2, &samples);
            dispatch(encoder, &pipeline, samples as usize, 1);
            encoder.end_encoding();
            command_buffer.commit();
            command_buffer.wait_until_completed();
            let inside: u64 = read_buffer::<u32>(&hits, samples as usize)
                .into_iter()
                .map(u64::from)
                .sum();
            (
                MetalOutput::MonteCarloIntegration(4.0 * inside as f64 / f64::from(samples)),
                samples as u64,
                bytes_for::<u32>(samples as usize)?,
            )
        }
        MetalInvocation::NBodyForce { bodies, softening } => {
            if bodies.is_empty() {
                encoder.end_encoding();
                return finish(
                    request,
                    started,
                    command_buffer,
                    MetalOutput::NBodyForce(Vec::new()),
                    0,
                    0,
                    &control,
                );
            }
            let packed: Vec<_> = bodies.iter().map(PackedBody::from).collect();
            let input = buffer(&device, &packed);
            let output = device.new_buffer(
                bytes_for::<[f32; 3]>(bodies.len())?,
                MTLResourceOptions::StorageModeShared,
            );
            encoder.set_buffer(0, Some(&input), 0);
            encoder.set_buffer(1, Some(&output), 0);
            set_value(encoder, 2, &(bodies.len() as u32));
            set_value(encoder, 3, &softening);
            dispatch(encoder, &pipeline, bodies.len(), 1);
            encoder.end_encoding();
            command_buffer.commit();
            command_buffer.wait_until_completed();
            (
                MetalOutput::NBodyForce(read_buffer(&output, bodies.len())),
                bodies.len().saturating_mul(bodies.len()) as u64,
                bytes_for::<PackedBody>(bodies.len())?
                    .saturating_add(bytes_for::<[f32; 3]>(bodies.len())?),
            )
        }
    };
    finish(
        request,
        started,
        command_buffer,
        output,
        operations,
        allocated,
        &control,
    )
}

fn invocation_memory_bytes(invocation: &MetalInvocation) -> BackendResult<u64> {
    match invocation {
        MetalInvocation::VectorAdd { a, b } => {
            bytes_for::<f32>(a.len().saturating_add(b.len()).saturating_add(a.len()))
        }
        MetalInvocation::ParallelReduction { values } => {
            bytes_for::<f32>(values.len().saturating_add(values.len().clamp(1, 1024)))
        }
        MetalInvocation::MatrixMultiplication { a, b, m, n, .. } => bytes_for::<f32>(
            a.len()
                .saturating_add(b.len())
                .saturating_add((*m as usize).saturating_mul(*n as usize)),
        ),
        MetalInvocation::MonteCarloIntegration { samples, .. } => {
            bytes_for::<u32>(*samples as usize)
        }
        MetalInvocation::NBodyForce { bodies, .. } => bytes_for::<PackedBody>(bodies.len())?
            .checked_add(bytes_for::<[f32; 3]>(bodies.len())?)
            .ok_or_else(|| BackendError::Limit("buffer size overflow".into())),
    }
}

fn finish(
    request: ExecutionRequest,
    started: Instant,
    command_buffer: &metal::CommandBufferRef,
    output: MetalOutput,
    operations: u64,
    allocated: u64,
    control: &crate::runner::Control,
) -> BackendResult<(ExecutionResult, Option<u64>)> {
    if allocated > request.limits.memory_bytes {
        return Err(BackendError::Limit(format!(
            "Metal buffers require {allocated} bytes, limit is {}",
            request.limits.memory_bytes
        )));
    }
    if command_buffer.status() == MTLCommandBufferStatus::Error {
        return Err(BackendError::Execution(
            "Metal command buffer failed".into(),
        ));
    }
    if control.is_cancelled() {
        return Ok((cancelled(started), Some(operations)));
    }
    if started.elapsed() > request.limits.wall_time {
        return Err(BackendError::Limit(
            "Metal command exceeded wall time (Metal cannot preempt a committed buffer)".into(),
        ));
    }
    let output =
        serde_json::to_vec(&output).map_err(|error| BackendError::Execution(error.to_string()))?;
    if output.len() as u64 > request.limits.max_output_bytes {
        return Err(BackendError::Limit("Metal output exceeds limit".into()));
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
            peak_memory_bytes: Some(allocated),
        },
        Some(operations),
    ))
}

#[repr(C)]
#[derive(Clone, Copy)]
struct PackedBody {
    position: [f32; 3],
    mass: f32,
}

impl From<&Body> for PackedBody {
    fn from(body: &Body) -> Self {
        Self {
            position: body.position,
            mass: body.mass,
        }
    }
}

fn buffer<T>(device: &Device, values: &[T]) -> metal::Buffer {
    device.new_buffer_with_data(
        values.as_ptr().cast::<c_void>(),
        std::mem::size_of_val(values) as NSUInteger,
        MTLResourceOptions::StorageModeShared,
    )
}

fn set_value<T>(encoder: &metal::ComputeCommandEncoderRef, index: u64, value: &T) {
    encoder.set_bytes(
        index,
        size_of::<T>() as NSUInteger,
        std::ptr::from_ref(value).cast::<c_void>(),
    );
}

fn dispatch(
    encoder: &metal::ComputeCommandEncoderRef,
    pipeline: &metal::ComputePipelineStateRef,
    width: usize,
    height: usize,
) {
    let grid = MTLSize {
        width: width as NSUInteger,
        height: height as NSUInteger,
        depth: 1,
    };
    let execution_width = pipeline.thread_execution_width().max(1);
    let max_threads = pipeline.max_total_threads_per_threadgroup().max(1);
    let group_width = execution_width
        .min(max_threads)
        .min(width.max(1) as NSUInteger);
    let group_height = (max_threads / group_width)
        .max(1)
        .min(height.max(1) as NSUInteger);
    encoder.dispatch_threads(
        grid,
        MTLSize {
            width: group_width,
            height: group_height,
            depth: 1,
        },
    );
}

fn read_buffer<T: Copy>(buffer: &metal::BufferRef, count: usize) -> Vec<T> {
    if count == 0 {
        return Vec::new();
    }
    // SAFETY: The shared Metal buffer was allocated for at least `count`
    // values of T, the command buffer has completed, and values are copied
    // before the buffer is released.
    unsafe { std::slice::from_raw_parts(buffer.contents().cast::<T>(), count).to_vec() }
}

fn bytes_for<T>(count: usize) -> BackendResult<u64> {
    count
        .checked_mul(size_of::<T>())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| BackendError::Limit("buffer size overflow".into()))
}

fn cancelled(started: Instant) -> ExecutionResult {
    ExecutionResult {
        state: ExecutionState::Cancelled,
        output: Vec::new(),
        stdout: Vec::new(),
        stderr: Vec::new(),
        exit_code: None,
        error: Some("execution cancelled; submitted Metal work may have completed".into()),
        duration: started.elapsed(),
        peak_memory_bytes: None,
    }
}

fn require_compatible(
    backend: &impl ExecutionBackend,
    implementation: &WorkloadImplementation,
) -> BackendResult<()> {
    let compatibility = backend.compatible(implementation);
    if compatibility.compatible {
        Ok(())
    } else {
        Err(BackendError::Incompatible(compatibility.reasons.join("; ")))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
        thread,
        time::Duration,
    };

    use super::*;
    use crate::{
        Artifact, DeterminismOptions, ExecutionLimits, NumericalContract, ResourceRequest,
        ScalarType,
        workloads::{METAL_REFERENCE_MSL, MetalInvocation, MetalOutput, vector_add},
    };

    fn implementation(entry: &str) -> WorkloadImplementation {
        WorkloadImplementation {
            operation: entry.into(),
            implementation_id: format!("metal-{entry}-v1"),
            backend: BackendKind::Metal,
            artifact_format: "metal-msl-reference-v1".into(),
            entry_point: entry.into(),
            target_os: Some("macos".into()),
            target_architecture: Some(std::env::consts::ARCH.into()),
            required_features: BTreeSet::new(),
            resources: ResourceRequest {
                cpu_slots: 1,
                memory_bytes: 1024 * 1024,
                device_count: 1,
                device_memory_bytes: 1024 * 1024,
            },
            numerical_contract: NumericalContract {
                scalar_type: ScalarType::F32,
                absolute_tolerance_bits: (1e-5f64).to_bits(),
                relative_tolerance_bits: (1e-5f64).to_bits(),
                deterministic_reduction_order: false,
                semantic_id: format!("{entry}-v1"),
            },
        }
    }

    fn run(entry: &str, invocation: MetalInvocation) -> MetalOutput {
        let backend = MetalBackend::new();
        if !backend.capabilities().available {
            eprintln!("Metal unavailable; skipping runtime assertion");
            return MetalOutput::VectorAdd(Vec::new());
        }
        let prepared = backend
            .prepare(PrepareRequest {
                implementation: implementation(entry),
                artifact: Artifact::new("metal-msl-reference-v1", METAL_REFERENCE_MSL.as_bytes()),
            })
            .unwrap();
        let id = backend
            .execute(ExecutionRequest {
                prepared,
                input: Arc::from(serde_json::to_vec(&invocation).unwrap()),
                arguments: Vec::new(),
                environment: BTreeMap::new(),
                working_directory: None,
                filesystem: Vec::new(),
                limits: ExecutionLimits {
                    memory_bytes: 64 * 1024 * 1024,
                    wall_time: Duration::from_secs(5),
                    fuel: None,
                    max_output_bytes: 64 * 1024 * 1024,
                },
                determinism: DeterminismOptions::default(),
            })
            .unwrap();
        let result = (0..5_000)
            .find_map(|_| match backend.collect(id) {
                Ok(result) => Some(result),
                Err(BackendError::StillRunning) => {
                    thread::sleep(Duration::from_millis(1));
                    None
                }
                Err(error) => panic!("{error}"),
            })
            .expect("Metal execution completes");
        assert_eq!(
            result.state,
            ExecutionState::Succeeded,
            "{:?}",
            result.error
        );
        serde_json::from_slice(&result.output).unwrap()
    }

    #[test]
    fn reference_kernels_match_cpu_contracts() {
        let backend = MetalBackend::new();
        if !backend.capabilities().available {
            return;
        }

        let a = vec![1.0, 2.0, -3.0, 4.5];
        let b = vec![4.0, -2.0, 1.0, 0.5];
        let MetalOutput::VectorAdd(actual) = run(
            "vector_add",
            MetalInvocation::VectorAdd {
                a: a.clone(),
                b: b.clone(),
            },
        ) else {
            panic!("wrong output variant")
        };
        assert_eq!(actual, vector_add(&a, &b).unwrap());

        let MetalOutput::ParallelReduction(sum) = run(
            "reduction_partial",
            MetalInvocation::ParallelReduction {
                values: vec![1.0, 2.0, 3.0, 4.0],
            },
        ) else {
            panic!("wrong output variant")
        };
        assert!((sum - 10.0).abs() <= 1e-5);

        let MetalOutput::MatrixMultiplication(matrix) = run(
            "matrix_multiply",
            MetalInvocation::MatrixMultiplication {
                a: vec![1.0, 2.0, 3.0, 4.0],
                b: vec![5.0, 6.0, 7.0, 8.0],
                m: 2,
                k: 2,
                n: 2,
            },
        ) else {
            panic!("wrong output variant")
        };
        assert_eq!(matrix, [19.0, 22.0, 43.0, 50.0]);

        let MetalOutput::MonteCarloIntegration(pi) = run(
            "monte_carlo",
            MetalInvocation::MonteCarloIntegration {
                seed: 42,
                samples: 10_000,
            },
        ) else {
            panic!("wrong output variant")
        };
        assert_eq!(pi, crate::workloads::monte_carlo_pi(42, 10_000).unwrap());

        let bodies = vec![
            Body {
                position: [0.0, 0.0, 0.0],
                mass: 1.0,
            },
            Body {
                position: [1.0, 0.0, 0.0],
                mass: 1.0,
            },
        ];
        let MetalOutput::NBodyForce(forces) = run(
            "nbody_force",
            MetalInvocation::NBodyForce {
                bodies,
                softening: 0.0,
            },
        ) else {
            panic!("wrong output variant")
        };
        assert!((forces[0][0] - 1.0).abs() <= 1e-5);
        assert!((forces[1][0] + 1.0).abs() <= 1e-5);
    }
}
