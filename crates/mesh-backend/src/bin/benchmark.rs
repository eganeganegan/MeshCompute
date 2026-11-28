use std::{hint::black_box, num::NonZeroUsize, time::Instant};

use mesh_backend::workloads::{
    Body, matrix_multiply, monte_carlo_pi, nbody_forces, parallel_reduction_f32, vector_add,
};
use serde::Serialize;

#[derive(Serialize)]
struct Measurement {
    workload: &'static str,
    implementation: &'static str,
    duration_ns: u128,
    elements: usize,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    let size = arguments
        .iter()
        .find(|argument| !argument.starts_with('-'))
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(4096usize);
    let use_metal = arguments.iter().any(|argument| argument == "--metal");
    let mut results = Vec::new();

    let a: Vec<_> = (0..size).map(|index| index as f32 * 0.25).collect();
    let b: Vec<_> = (0..size).map(|index| index as f32 * -0.5).collect();
    measure(&mut results, "vector-add", size, || {
        black_box(vector_add(black_box(&a), black_box(&b)).unwrap());
    });

    let values = a.clone();
    let workers = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
    measure(&mut results, "parallel-reduction", size, || {
        black_box(parallel_reduction_f32(black_box(&values), workers));
    });

    let dimension = (size as f64).sqrt().floor().max(1.0) as usize;
    let matrix = vec![0.25; dimension * dimension];
    measure(
        &mut results,
        "matrix-multiplication",
        dimension * dimension,
        || {
            black_box(
                matrix_multiply(
                    black_box(&matrix),
                    black_box(&matrix),
                    dimension,
                    dimension,
                    dimension,
                )
                .unwrap(),
            );
        },
    );

    measure(&mut results, "monte-carlo-integration", size, || {
        black_box(monte_carlo_pi(42, size as u64).unwrap());
    });

    let body_count = dimension.min(1024);
    let bodies: Vec<_> = (0..body_count)
        .map(|index| Body {
            position: [index as f32, (index % 7) as f32, 0.0],
            mass: 1.0,
        })
        .collect();
    measure(&mut results, "n-body-force", body_count, || {
        black_box(nbody_forces(black_box(&bodies), 0.01).unwrap());
    });

    if use_metal {
        #[cfg(all(feature = "metal", target_os = "macos"))]
        benchmark_metal(&mut results, &a, &b, &values, &matrix, dimension, &bodies)?;
        #[cfg(not(all(feature = "metal", target_os = "macos")))]
        return Err("--metal requires macOS and the mesh-backend `metal` feature".into());
    }

    println!("{}", serde_json::to_string_pretty(&results)?);
    Ok(())
}

#[cfg(all(feature = "metal", target_os = "macos"))]
fn benchmark_metal(
    results: &mut Vec<Measurement>,
    a: &[f32],
    b: &[f32],
    values: &[f32],
    matrix: &[f32],
    dimension: usize,
    bodies: &[Body],
) -> Result<(), Box<dyn std::error::Error>> {
    use mesh_backend::workloads::{
        MetalInvocation, MetalOutput, f32_contract, matrix_multiply, monte_carlo_pi, nbody_forces,
        parallel_reduction_f32, vector_add,
    };

    let workers = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
    let cases = [
        (
            "vector-add",
            "vector_add",
            MetalInvocation::VectorAdd {
                a: a.to_vec(),
                b: b.to_vec(),
            },
            a.len(),
        ),
        (
            "parallel-reduction",
            "reduction_partial",
            MetalInvocation::ParallelReduction {
                values: values.to_vec(),
            },
            values.len(),
        ),
        (
            "matrix-multiplication",
            "matrix_multiply",
            MetalInvocation::MatrixMultiplication {
                a: matrix.to_vec(),
                b: matrix.to_vec(),
                m: dimension as u32,
                k: dimension as u32,
                n: dimension as u32,
            },
            matrix.len(),
        ),
        (
            "monte-carlo-integration",
            "monte_carlo",
            MetalInvocation::MonteCarloIntegration {
                seed: 42,
                samples: values.len() as u32,
            },
            values.len(),
        ),
        (
            "n-body-force",
            "nbody_force",
            MetalInvocation::NBodyForce {
                bodies: bodies.to_vec(),
                softening: 0.01,
            },
            bodies.len(),
        ),
    ];
    for (workload, entry, invocation, elements) in cases {
        let (output, duration_ns) = run_metal(entry, invocation)?;
        let contract = f32_contract(workload);
        let valid = match output {
            MetalOutput::VectorAdd(actual) => {
                vector_add(a, b)?
                    .iter()
                    .zip(actual)
                    .all(|(expected, actual)| {
                        mesh_backend::workloads::within_contract(
                            f64::from(*expected),
                            f64::from(actual),
                            &contract,
                        )
                    })
            }
            MetalOutput::ParallelReduction(actual) => mesh_backend::workloads::within_contract(
                f64::from(parallel_reduction_f32(values, workers)),
                f64::from(actual),
                &contract,
            ),
            MetalOutput::MatrixMultiplication(actual) => {
                matrix_multiply(matrix, matrix, dimension, dimension, dimension)?
                    .iter()
                    .zip(actual)
                    .all(|(expected, actual)| {
                        mesh_backend::workloads::within_contract(
                            f64::from(*expected),
                            f64::from(actual),
                            &contract,
                        )
                    })
            }
            MetalOutput::MonteCarloIntegration(actual) => {
                actual == monte_carlo_pi(42, values.len() as u64)?
            }
            MetalOutput::NBodyForce(actual) => nbody_forces(bodies, 0.01)?
                .iter()
                .flatten()
                .zip(actual.iter().flatten())
                .all(|(expected, actual)| {
                    mesh_backend::workloads::within_contract(
                        f64::from(*expected),
                        f64::from(*actual),
                        &contract,
                    )
                }),
        };
        if !valid {
            return Err(format!("Metal {workload} violated its numerical contract").into());
        }
        results.push(Measurement {
            workload,
            implementation: "metal-reference-v1",
            duration_ns,
            elements,
        });
    }
    Ok(())
}

#[cfg(all(feature = "metal", target_os = "macos"))]
fn run_metal(
    entry: &str,
    invocation: mesh_backend::workloads::MetalInvocation,
) -> Result<(mesh_backend::workloads::MetalOutput, u128), Box<dyn std::error::Error>> {
    use std::{collections::BTreeSet, sync::Arc, thread, time::Duration};

    use mesh_backend::{
        Artifact, BackendError, BackendKind, DeterminismOptions, ExecutionBackend, ExecutionLimits,
        ExecutionRequest, MetalBackend, PrepareRequest, ResourceRequest, WorkloadImplementation,
        workloads::{METAL_REFERENCE_MSL, f32_contract},
    };

    let backend = MetalBackend::new();
    if !backend.capabilities().available {
        return Err("Metal device is unavailable".into());
    }
    let prepared = backend.prepare(PrepareRequest {
        implementation: WorkloadImplementation {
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
                memory_bytes: 256 * 1024 * 1024,
                device_count: 1,
                device_memory_bytes: 256 * 1024 * 1024,
            },
            numerical_contract: f32_contract(entry),
        },
        artifact: Artifact::new("metal-msl-reference-v1", METAL_REFERENCE_MSL.as_bytes()),
    })?;
    let id = backend.execute(ExecutionRequest {
        prepared,
        input: Arc::from(serde_json::to_vec(&invocation)?),
        arguments: Vec::new(),
        environment: Default::default(),
        working_directory: None,
        filesystem: Vec::new(),
        limits: ExecutionLimits {
            memory_bytes: 256 * 1024 * 1024,
            wall_time: Duration::from_secs(30),
            fuel: None,
            max_output_bytes: 256 * 1024 * 1024,
        },
        determinism: DeterminismOptions::default(),
    })?;
    let result = loop {
        match backend.collect(id) {
            Ok(result) => break result,
            Err(BackendError::StillRunning) => thread::sleep(Duration::from_millis(1)),
            Err(error) => return Err(error.into()),
        }
    };
    if result.state != mesh_backend::ExecutionState::Succeeded {
        return Err(result
            .error
            .unwrap_or_else(|| "Metal execution failed".into())
            .into());
    }
    let performance = backend.performance(id)?;
    Ok((
        serde_json::from_slice(&result.output)?,
        performance.duration.as_nanos(),
    ))
}

fn measure(
    results: &mut Vec<Measurement>,
    workload: &'static str,
    elements: usize,
    operation: impl FnOnce(),
) {
    let started = Instant::now();
    operation();
    results.push(Measurement {
        workload,
        implementation: "cpu-reference-v1",
        duration_ns: started.elapsed().as_nanos(),
        elements,
    });
}
