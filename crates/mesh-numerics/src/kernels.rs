use crate::{Precision, context::check_stop, precision::sum};
use anyhow::{Result, ensure};
use std::sync::atomic::AtomicBool;
pub fn dot(a: &[f64], b: &[f64], p: Precision) -> f64 {
    sum(a.iter().zip(b).map(|(&x, &y)| p.mul(x, y)), p)
}
pub fn matvec(
    a: &[f64],
    x: &[f64],
    rows: usize,
    p: Precision,
    stop: &AtomicBool,
) -> Result<Vec<f64>> {
    ensure!(a.len() == rows * x.len(), "matvec local shape mismatch");
    let mut out = Vec::with_capacity(rows);
    for i in 0..rows {
        check_stop(stop)?;
        out.push(p.store(dot(&a[i * x.len()..(i + 1) * x.len()], x, p)));
    }
    Ok(out)
}
pub fn gemm(
    a: &[f64],
    b: &[f64],
    mut c: Vec<f64>,
    shape: [usize; 3],
    p: Precision,
    stop: &AtomicBool,
) -> Result<Vec<f64>> {
    let [m, k, n] = shape;
    ensure!(
        a.len() == m * k && b.len() == k * n && c.len() == m * n,
        "local GEMM shape mismatch"
    );
    for i in 0..m {
        check_stop(stop)?;
        for q in 0..k {
            let x = a[i * k + q];
            for j in 0..n {
                c[i * n + j] = p.add(c[i * n + j], p.mul(x, b[q * n + j]));
            }
        }
    }
    Ok(c)
}
pub fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}
pub fn unit(seed: u64, index: u64) -> f64 {
    (splitmix(seed ^ index) >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
}
pub fn monte_carlo(seed: u64, start: usize, count: usize, stop: &AtomicBool) -> Result<u64> {
    let mut hits = 0;
    for index in start..start + count {
        if index % 4096 == 0 {
            check_stop(stop)?;
        }
        let x = unit(seed, (index as u64) * 2);
        let y = unit(seed, (index as u64) * 2 + 1);
        if x * x + y * y <= 1.0 {
            hits += 1;
        }
    }
    Ok(hits)
}
pub struct NBodyParameters {
    pub target_start: usize,
    pub source_start: usize,
    pub g: f64,
    pub epsilon: f64,
}
pub fn nbody(
    targets: &[f64],
    sources: &[f64],
    mut acceleration: Vec<f64>,
    parameters: NBodyParameters,
    p: Precision,
    stop: &AtomicBool,
) -> Result<Vec<f64>> {
    ensure!(
        targets.len().is_multiple_of(3)
            && sources.len().is_multiple_of(4)
            && acceleration.len() == targets.len(),
        "N-body buffer shape mismatch"
    );
    let NBodyParameters {
        target_start,
        source_start,
        g,
        epsilon,
    } = parameters;
    for (i, target) in targets.as_chunks::<3>().0.iter().enumerate() {
        check_stop(stop)?;
        for (j, source) in sources.as_chunks::<4>().0.iter().enumerate() {
            if target_start + i == source_start + j {
                continue;
            }
            let d = [
                p.add(source[0], -target[0]),
                p.add(source[1], -target[1]),
                p.add(source[2], -target[2]),
            ];
            let r2 = p.add(
                p.add(p.mul(d[0], d[0]), p.mul(d[1], d[1])),
                p.add(p.mul(d[2], d[2]), p.mul(epsilon, epsilon)),
            );
            let inverse = p.div(1.0, r2.sqrt());
            let scale = p.mul(p.mul(g, source[3]), p.mul(inverse, p.mul(inverse, inverse)));
            for axis in 0..3 {
                acceleration[i * 3 + axis] =
                    p.add(acceleration[i * 3 + axis], p.mul(scale, d[axis]));
            }
        }
    }
    Ok(acceleration)
}
