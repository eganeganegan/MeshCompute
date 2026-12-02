//! Single-process reference kernels; no communicator or loopback RPC is involved.
use crate::{Precision, kernels};
use anyhow::{Result, ensure};
use std::sync::atomic::AtomicBool;
pub fn dot(a: &[f64], b: &[f64], p: Precision) -> Result<f64> {
    ensure!(a.len() == b.len(), "dot shape mismatch");
    Ok(kernels::dot(a, b, p))
}
pub fn matmul(a: &[f64], b: &[f64], shape: [usize; 3], p: Precision) -> Result<Vec<f64>> {
    let [m, k, n] = shape;
    crate::elements(&[m, k])?;
    crate::elements(&[k, n])?;
    crate::elements(&[m, n])?;
    let data = kernels::gemm(a, b, vec![0.0; m * n], shape, p, &AtomicBool::new(false))?;
    Ok(data.into_iter().map(|x| p.store(x)).collect())
}
pub fn matvec(a: &[f64], x: &[f64], rows: usize, p: Precision) -> Result<Vec<f64>> {
    crate::elements(&[rows, x.len()])?;
    kernels::matvec(a, x, rows, p, &AtomicBool::new(false))
}
pub fn monte_carlo(samples: usize, seed: u64) -> Result<u64> {
    kernels::monte_carlo(seed, 0, samples, &AtomicBool::new(false))
}
pub fn nbody(
    positions: &[f64],
    masses: &[f64],
    g: f64,
    epsilon: f64,
    p: Precision,
) -> Result<Vec<f64>> {
    ensure!(positions.len() == masses.len() * 3, "N-body shape mismatch");
    let sources: Vec<_> = positions
        .as_chunks::<3>()
        .0
        .iter()
        .zip(masses)
        .flat_map(|(x, m)| [x[0], x[1], x[2], *m])
        .collect();
    kernels::nbody(
        positions,
        &sources,
        vec![0.0; positions.len()],
        kernels::NBodyParameters {
            target_start: 0,
            source_start: 0,
            g,
            epsilon,
        },
        p,
        &AtomicBool::new(false),
    )
}
pub fn counter_unit(seed: u64, index: u64) -> f64 {
    kernels::unit(seed, index)
}
