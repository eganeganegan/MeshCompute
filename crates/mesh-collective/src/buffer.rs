//! Portable dense tensors. Wire bytes are always little endian, with no padding.
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};

pub const MAX_TENSOR_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_DIMENSIONS: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DType {
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    U64,
    F32,
    F64,
}
impl DType {
    pub fn width(self) -> usize {
        match self {
            Self::I8 | Self::U8 => 1,
            Self::I16 | Self::U16 => 2,
            Self::I32 | Self::U32 | Self::F32 => 4,
            _ => 8,
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Endian {
    Little,
    Big,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Layout {
    pub dtype: DType,
    pub shape: Vec<u64>,
}
impl Layout {
    pub fn byte_len(&self) -> Result<usize> {
        ensure!(
            self.shape.len() <= MAX_DIMENSIONS,
            "too many tensor dimensions"
        );
        let mut count = 1u64;
        for &dim in &self.shape {
            count = count
                .checked_mul(dim)
                .ok_or_else(|| anyhow::anyhow!("tensor shape overflow"))?;
        }
        let bytes = count
            .checked_mul(self.dtype.width() as u64)
            .ok_or_else(|| anyhow::anyhow!("tensor byte size overflow"))?;
        ensure!(
            bytes <= MAX_TENSOR_BYTES as u64,
            "tensor exceeds 64 MiB limit"
        );
        Ok(bytes as usize)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Tensor {
    layout: Layout,
    bytes: Vec<u8>,
}
impl Tensor {
    pub fn new(dtype: DType, shape: Vec<u64>, mut bytes: Vec<u8>, endian: Endian) -> Result<Self> {
        let layout = Layout { dtype, shape };
        ensure!(
            layout.byte_len()? == bytes.len(),
            "tensor length does not match shape"
        );
        if endian == Endian::Big {
            for word in bytes.chunks_exact_mut(dtype.width()) {
                word.reverse();
            }
        }
        Ok(Self { layout, bytes })
    }
    pub fn layout(&self) -> &Layout {
        &self.layout
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn export(&self, endian: Endian) -> Vec<u8> {
        let mut bytes = self.bytes.clone();
        if endian == Endian::Big {
            for word in bytes.chunks_exact_mut(self.layout.dtype.width()) {
                word.reverse();
            }
        }
        bytes
    }
    pub fn from_f64(values: &[f64]) -> Result<Self> {
        Self::new(
            DType::F64,
            vec![values.len() as u64],
            values.iter().flat_map(|x| x.to_le_bytes()).collect(),
            Endian::Little,
        )
    }
    pub fn as_f64(&self) -> Result<Vec<f64>> {
        ensure!(self.layout.dtype == DType::F64, "expected f64");
        Ok(self
            .bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|x| f64::from_le_bytes(*x))
            .collect())
    }
    pub(crate) fn flat_slice(&self, start: usize, end: usize) -> Result<Self> {
        let w = self.layout.dtype.width();
        Self::new(
            self.layout.dtype,
            vec![(end - start) as u64],
            self.bytes[start * w..end * w].to_vec(),
            Endian::Little,
        )
    }
    pub(crate) fn concatenate(parts: &[Self], layout: &Layout) -> Result<Self> {
        Self::new(
            layout.dtype,
            layout.shape.clone(),
            parts.iter().flat_map(|p| p.bytes.iter().copied()).collect(),
            Endian::Little,
        )
    }
    /// Canonical wire representation: bounded JSON layout length (big endian u32), layout, raw LE bytes.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let header = serde_json::to_vec(&self.layout)?;
        let mut bytes = Vec::with_capacity(4 + header.len() + self.bytes.len());
        bytes.extend_from_slice(&(header.len() as u32).to_be_bytes());
        bytes.extend(header);
        bytes.extend_from_slice(&self.bytes);
        Ok(bytes)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() >= 4, "truncated tensor header");
        let n = u32::from_be_bytes(bytes[..4].try_into()?) as usize;
        ensure!(
            n <= 1024 && n <= bytes.len() - 4,
            "invalid tensor header length"
        );
        let layout: Layout = serde_json::from_slice(&bytes[4..4 + n])?;
        Self::new(
            layout.dtype,
            layout.shape,
            bytes[4 + n..].to_vec(),
            Endian::Little,
        )
    }
    pub fn combine(&mut self, rhs: &Self, op: Reduction) -> Result<()> {
        ensure!(self.layout == rhs.layout, "reduction tensor layouts differ");
        macro_rules! integer {
            ($t:ty) => {{
                for (a, b) in self
                    .bytes
                    .chunks_exact_mut(size_of::<$t>())
                    .zip(rhs.bytes.chunks_exact(size_of::<$t>()))
                {
                    let x = <$t>::from_le_bytes(a.as_ref().try_into()?);
                    let y = <$t>::from_le_bytes(b.try_into()?);
                    let z = match op {
                        Reduction::Sum => x.wrapping_add(y),
                        Reduction::Product => x.wrapping_mul(y),
                        Reduction::Min => x.min(y),
                        Reduction::Max => x.max(y),
                    };
                    a.copy_from_slice(&z.to_le_bytes());
                }
            }};
        }
        macro_rules! float {
            ($t:ty) => {{
                for (a, b) in self
                    .bytes
                    .chunks_exact_mut(size_of::<$t>())
                    .zip(rhs.bytes.chunks_exact(size_of::<$t>()))
                {
                    let x = <$t>::from_le_bytes(a.as_ref().try_into()?);
                    let y = <$t>::from_le_bytes(b.try_into()?);
                    // Explicit NaN propagation; Rust min/max otherwise ignore a single NaN.
                    let z = if x.is_nan() || y.is_nan() {
                        <$t>::NAN
                    } else {
                        match op {
                            Reduction::Sum => x + y,
                            Reduction::Product => x * y,
                            Reduction::Min => {
                                if x == 0.0 && y == 0.0 {
                                    if x.is_sign_negative() || y.is_sign_negative() {
                                        -0.0
                                    } else {
                                        0.0
                                    }
                                } else {
                                    x.min(y)
                                }
                            }
                            Reduction::Max => {
                                if x == 0.0 && y == 0.0 {
                                    if x.is_sign_positive() || y.is_sign_positive() {
                                        0.0
                                    } else {
                                        -0.0
                                    }
                                } else {
                                    x.max(y)
                                }
                            }
                        }
                    };
                    a.copy_from_slice(&z.to_le_bytes());
                }
            }};
        }
        match self.layout.dtype {
            DType::I8 => integer!(i8),
            DType::U8 => integer!(u8),
            DType::I16 => integer!(i16),
            DType::U16 => integer!(u16),
            DType::I32 => integer!(i32),
            DType::U32 => integer!(u32),
            DType::I64 => integer!(i64),
            DType::U64 => integer!(u64),
            DType::F32 => float!(f32),
            DType::F64 => float!(f64),
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Reduction {
    Sum,
    Product,
    Min,
    Max,
}

/// A backend must synchronize device work before exposing host bytes, and finish
/// the upload before returning. Device handles never enter the wire format.
pub trait DeviceStaging {
    fn backend(&self) -> &str;
    fn download(&mut self) -> Result<Tensor>;
    fn upload(&mut self, tensor: &Tensor) -> Result<()>;
}
/// Default builds explicitly reject unimplemented accelerator adapters.
pub fn require_staging_backend(name: &str) -> Result<()> {
    #[cfg(all(feature = "metal", target_os = "macos"))]
    if name == "metal" && ::metal::Device::system_default().is_some() {
        return Ok(());
    }
    bail!(
        "{name} device staging is unavailable in this build; use host tensors or an implemented DeviceStaging adapter"
    )
}
