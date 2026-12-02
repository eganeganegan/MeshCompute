use anyhow::{Result, ensure};
use mesh_collective::{DType, Endian, Tensor};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Precision {
    F32,
    F64,
    Mixed,
}
impl Precision {
    pub fn dtype(self) -> DType {
        if self == Self::F64 {
            DType::F64
        } else {
            DType::F32
        }
    }
    pub fn width(self) -> usize {
        self.dtype().width()
    }
    pub fn store(self, x: f64) -> f64 {
        if self == Self::F64 {
            x
        } else {
            (x as f32) as f64
        }
    }
    pub fn add(self, a: f64, b: f64) -> f64 {
        if self == Self::F32 {
            ((a as f32) + (b as f32)) as f64
        } else {
            a + b
        }
    }
    pub fn mul(self, a: f64, b: f64) -> f64 {
        if self == Self::F32 {
            ((a as f32) * (b as f32)) as f64
        } else {
            a * b
        }
    }
    pub fn div(self, a: f64, b: f64) -> f64 {
        if self == Self::F32 {
            ((a as f32) / (b as f32)) as f64
        } else {
            a / b
        }
    }
    pub fn encode(self, values: &[f64]) -> Result<Tensor> {
        let bytes = if self == Self::F64 {
            values.iter().flat_map(|x| x.to_le_bytes()).collect()
        } else {
            values
                .iter()
                .flat_map(|x| (*x as f32).to_le_bytes())
                .collect()
        };
        ensure!(
            values
                .iter()
                .all(|x| x.is_finite() && self.store(*x).is_finite()),
            "nonfinite or overflowing numerical buffer"
        );
        Tensor::new(
            self.dtype(),
            vec![values.len() as u64],
            bytes,
            Endian::Little,
        )
    }
    pub fn decode(self, tensor: &Tensor) -> Result<Vec<f64>> {
        ensure!(
            tensor.layout().dtype == self.dtype(),
            "numerical buffer precision mismatch"
        );
        let values: Vec<_> = if self == Self::F64 {
            tensor.as_f64()?
        } else {
            tensor
                .bytes()
                .as_chunks::<4>()
                .0
                .iter()
                .map(|b| f32::from_le_bytes(*b) as f64)
                .collect()
        };
        ensure!(
            values.iter().all(|x| x.is_finite()),
            "nonfinite numerical buffer"
        );
        Ok(values)
    }
    pub fn accumulator(self) -> Self {
        if self == Self::Mixed { Self::F64 } else { self }
    }
}
/// Fixed-order Neumaier summation for f64/mixed, native rounded addition for f32.
pub fn sum(values: impl IntoIterator<Item = f64>, precision: Precision) -> f64 {
    let mut s = 0.0;
    let mut correction = 0.0;
    for x in values {
        if precision == Precision::F32 {
            s = precision.add(s, x);
        } else {
            let t = s + x;
            correction += if s.abs() >= x.abs() {
                (s - t) + x
            } else {
                (x - t) + s
            };
            s = t;
        }
    }
    s + correction
}
