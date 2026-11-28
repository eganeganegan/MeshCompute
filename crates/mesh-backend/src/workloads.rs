//! Reference numerical workloads and their cross-backend contracts.

use std::{num::NonZeroUsize, thread};

use serde::{Deserialize, Serialize};

use crate::{NumericalContract, ScalarType};

pub fn f32_contract(operation: &str) -> NumericalContract {
    NumericalContract {
        scalar_type: ScalarType::F32,
        absolute_tolerance_bits: (1.0e-5f64).to_bits(),
        relative_tolerance_bits: (2.0e-5f64).to_bits(),
        deterministic_reduction_order: false,
        semantic_id: format!("mesh.reference.{operation}.f32.v1"),
    }
}

pub fn f64_contract(operation: &str) -> NumericalContract {
    NumericalContract {
        scalar_type: ScalarType::F64,
        absolute_tolerance_bits: (1.0e-10f64).to_bits(),
        relative_tolerance_bits: (1.0e-10f64).to_bits(),
        deterministic_reduction_order: true,
        semantic_id: format!("mesh.reference.{operation}.f64.v1"),
    }
}

pub fn vector_add(a: &[f32], b: &[f32]) -> Result<Vec<f32>, WorkloadError> {
    if a.len() != b.len() {
        return Err(WorkloadError::Shape("vector lengths differ".into()));
    }
    Ok(a.iter().zip(b).map(|(a, b)| a + b).collect())
}

/// Fixed-chunk parallel reduction. Partial sums are combined in chunk order,
/// making repeated CPU runs deterministic for a fixed worker count.
pub fn parallel_reduction(values: &[f64], workers: NonZeroUsize) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let count = workers.get().min(values.len());
    let chunk = values.len().div_ceil(count);
    thread::scope(|scope| {
        let handles: Vec<_> = values
            .chunks(chunk)
            .map(|values| scope.spawn(move || values.iter().copied().sum::<f64>()))
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("reference reduction worker"))
            .sum()
    })
}

/// Float32 companion to the GPU reference reduction. It uses the same scalar
/// precision and is compared using the f32 reduction contract.
pub fn parallel_reduction_f32(values: &[f32], workers: NonZeroUsize) -> f32 {
    if values.is_empty() {
        return 0.0;
    }
    let count = workers.get().min(values.len());
    let chunk = values.len().div_ceil(count);
    thread::scope(|scope| {
        let handles: Vec<_> = values
            .chunks(chunk)
            .map(|values| scope.spawn(move || values.iter().copied().sum::<f32>()))
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("reference reduction worker"))
            .sum()
    })
}

/// Row-major `m x k` by `k x n` matrix multiplication using f32 multiply/add.
pub fn matrix_multiply(
    a: &[f32],
    b: &[f32],
    m: usize,
    k: usize,
    n: usize,
) -> Result<Vec<f32>, WorkloadError> {
    if a.len() != m.saturating_mul(k) || b.len() != k.saturating_mul(n) {
        return Err(WorkloadError::Shape(
            "matrix buffer length does not match dimensions".into(),
        ));
    }
    let mut output = vec![0.0; m.saturating_mul(n)];
    for row in 0..m {
        for column in 0..n {
            let mut sum = 0.0f32;
            for inner in 0..k {
                sum += a[row * k + inner] * b[inner * n + column];
            }
            output[row * n + column] = sum;
        }
    }
    Ok(output)
}

/// Estimate pi using counter-based samples. Every backend must use the same
/// SplitMix64 counters and integer comparison, avoiding RNG-library drift.
pub fn monte_carlo_pi(seed: u64, samples: u64) -> Result<f64, WorkloadError> {
    if samples == 0 {
        return Err(WorkloadError::Shape("sample count must be positive".into()));
    }
    let inside = (0..samples)
        .filter(|index| monte_carlo_sample_inside(seed, *index))
        .count() as u64;
    Ok(4.0 * inside as f64 / samples as f64)
}

pub fn monte_carlo_sample_inside(seed: u64, index: u64) -> bool {
    let x = splitmix64(seed.wrapping_add(index.wrapping_mul(2))) >> 32;
    let y = splitmix64(seed.wrapping_add(index.wrapping_mul(2).wrapping_add(1))) >> 32;
    let x = x as u128;
    let y = y as u128;
    let radius = u32::MAX as u128;
    x * x + y * y <= radius * radius
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Body {
    pub position: [f32; 3],
    pub mass: f32,
}

/// JSON input ABI used by the optional Metal reference backend.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "workload", rename_all = "kebab-case")]
pub enum MetalInvocation {
    VectorAdd {
        a: Vec<f32>,
        b: Vec<f32>,
    },
    ParallelReduction {
        values: Vec<f32>,
    },
    MatrixMultiplication {
        a: Vec<f32>,
        b: Vec<f32>,
        m: u32,
        k: u32,
        n: u32,
    },
    MonteCarloIntegration {
        seed: u64,
        samples: u32,
    },
    NBodyForce {
        bodies: Vec<Body>,
        softening: f32,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "workload", content = "result", rename_all = "kebab-case")]
pub enum MetalOutput {
    VectorAdd(Vec<f32>),
    ParallelReduction(f32),
    MatrixMultiplication(Vec<f32>),
    MonteCarloIntegration(f64),
    NBodyForce(Vec<[f32; 3]>),
}

/// Compute accelerations with softened Newtonian gravity and G=1. Self force
/// is excluded. The contract permits backend-specific association order.
pub fn nbody_forces(bodies: &[Body], softening: f32) -> Result<Vec<[f32; 3]>, WorkloadError> {
    if !softening.is_finite() || softening < 0.0 {
        return Err(WorkloadError::Shape(
            "softening must be finite and nonnegative".into(),
        ));
    }
    if bodies
        .iter()
        .any(|body| body.mass < 0.0 || !body.mass.is_finite())
    {
        return Err(WorkloadError::Shape(
            "body masses must be finite and nonnegative".into(),
        ));
    }
    let epsilon_squared = softening * softening;
    Ok(bodies
        .iter()
        .enumerate()
        .map(|(i, body)| {
            let mut force = [0.0f32; 3];
            for (j, other) in bodies.iter().enumerate() {
                if i == j {
                    continue;
                }
                let delta = [
                    other.position[0] - body.position[0],
                    other.position[1] - body.position[1],
                    other.position[2] - body.position[2],
                ];
                let distance_squared =
                    delta.iter().map(|value| value * value).sum::<f32>() + epsilon_squared;
                let inverse_distance = distance_squared.sqrt().recip();
                let scale = other.mass * inverse_distance * inverse_distance * inverse_distance;
                for axis in 0..3 {
                    force[axis] += delta[axis] * scale;
                }
            }
            force
        })
        .collect())
}

pub fn within_contract(expected: f64, actual: f64, contract: &NumericalContract) -> bool {
    if expected.is_nan() || actual.is_nan() {
        return expected.is_nan() && actual.is_nan();
    }
    let difference = (expected - actual).abs();
    difference
        <= contract
            .absolute_tolerance()
            .max(contract.relative_tolerance() * expected.abs().max(actual.abs()))
}

#[derive(Debug, thiserror::Error)]
pub enum WorkloadError {
    #[error("invalid workload shape: {0}")]
    Shape(String),
}

/// MSL kernels use float32 for vector addition, reduction, matrix
/// multiplication, and N-body. Monte Carlo emits one integer hit per sample;
/// the host performs the exact integer reduction and final f64 division.
pub const METAL_REFERENCE_MSL: &str = r#"
#include <metal_stdlib>
using namespace metal;

kernel void vector_add(device const float *a [[buffer(0)]],
                       device const float *b [[buffer(1)]],
                       device float *out [[buffer(2)]],
                       constant uint &count [[buffer(3)]],
                       uint id [[thread_position_in_grid]]) {
    if (id < count) out[id] = a[id] + b[id];
}

kernel void reduction_partial(device const float *values [[buffer(0)]],
                              device float *partials [[buffer(1)]],
                              constant uint2 &shape [[buffer(2)]],
                              uint id [[thread_position_in_grid]]) {
    uint count = shape.x, partial_count = shape.y;
    if (id >= partial_count) return;
    uint begin = (count * id) / partial_count;
    uint end = (count * (id + 1)) / partial_count;
    float sum = 0.0f;
    for (uint index = begin; index < end; ++index) sum += values[index];
    partials[id] = sum;
}

kernel void matrix_multiply(device const float *a [[buffer(0)]],
                            device const float *b [[buffer(1)]],
                            device float *out [[buffer(2)]],
                            constant packed_uint3 &shape [[buffer(3)]],
                            uint2 id [[thread_position_in_grid]]) {
    uint m = shape.x, k = shape.y, n = shape.z;
    if (id.y >= m || id.x >= n) return;
    float sum = 0.0f;
    for (uint inner = 0; inner < k; ++inner)
        sum += a[id.y * k + inner] * b[inner * n + id.x];
    out[id.y * n + id.x] = sum;
}

inline ulong splitmix64(ulong value) {
    value += 0x9e3779b97f4a7c15ul;
    value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ul;
    value = (value ^ (value >> 27)) * 0x94d049bb133111ebul;
    return value ^ (value >> 31);
}

kernel void monte_carlo(device uint *hits [[buffer(0)]],
                        constant ulong &seed [[buffer(1)]],
                        constant uint &count [[buffer(2)]],
                        uint id [[thread_position_in_grid]]) {
    if (id >= count) return;
    ulong x = splitmix64(seed + ulong(id) * 2ul) >> 32;
    ulong y = splitmix64(seed + ulong(id) * 2ul + 1ul) >> 32;
    ulong radius = 0xfffffffful;
    ulong x2 = x*x, y2 = y*y, sum = x2 + y2;
    bool overflow = sum < x2;
    hits[id] = (!overflow && sum <= radius*radius) ? 1u : 0u;
}

struct Body { packed_float3 position; float mass; };
kernel void nbody_force(device const Body *bodies [[buffer(0)]],
                        device packed_float3 *forces [[buffer(1)]],
                        constant uint &count [[buffer(2)]],
                        constant float &softening [[buffer(3)]],
                        uint id [[thread_position_in_grid]]) {
    if (id >= count) return;
    float3 force = float3(0.0f);
    for (uint j = 0; j < count; ++j) {
        if (id == j) continue;
        float3 delta = float3(bodies[j].position) - float3(bodies[id].position);
        float distance2 = dot(delta, delta) + softening * softening;
        float inv = rsqrt(distance2);
        force += delta * (bodies[j].mass * inv * inv * inv);
    }
    forces[id] = packed_float3(force);
}
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_workloads_define_edge_behavior() {
        assert_eq!(vector_add(&[1.0, 2.0], &[3.0, -2.0]).unwrap(), [4.0, 0.0]);
        assert!(vector_add(&[1.0], &[]).is_err());
        assert_eq!(parallel_reduction(&[], NonZeroUsize::MIN), 0.0);
        assert_eq!(parallel_reduction_f32(&[], NonZeroUsize::MIN), 0.0);
        assert_eq!(matrix_multiply(&[2.0], &[3.0], 1, 1, 1).unwrap(), [6.0]);
        assert!(monte_carlo_pi(1, 0).is_err());
        assert!(nbody_forces(&[], -1.0).is_err());
    }

    #[test]
    fn monte_carlo_is_reproducible() {
        assert_eq!(
            monte_carlo_pi(42, 10_000).unwrap(),
            monte_carlo_pi(42, 10_000).unwrap()
        );
    }

    #[test]
    fn nbody_pair_is_symmetric_for_equal_masses() {
        let bodies = [
            Body {
                position: [0.0, 0.0, 0.0],
                mass: 1.0,
            },
            Body {
                position: [1.0, 0.0, 0.0],
                mass: 1.0,
            },
        ];
        let force = nbody_forces(&bodies, 0.0).unwrap();
        assert_eq!(force[0], [1.0, 0.0, 0.0]);
        assert_eq!(force[1], [-1.0, 0.0, 0.0]);
    }
}
