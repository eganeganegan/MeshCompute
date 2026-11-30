use crate::{PartitionPlan, Precision};
use anyhow::{Result, ensure};
use mesh_collective::{DeviceStaging, Tensor};
use std::sync::{Arc, Mutex};

pub trait BufferAllocator: Send + Sync {
    fn name(&self) -> &str;
    fn probe(&self) -> Result<()> {
        Ok(())
    }
    fn allocate(&self, tensor: Tensor) -> Result<LocalBuffer>;
}
pub struct HostAllocator;
impl BufferAllocator for HostAllocator {
    fn name(&self) -> &str {
        "host"
    }
    fn allocate(&self, tensor: Tensor) -> Result<LocalBuffer> {
        Ok(LocalBuffer::Host(Arc::new(tensor)))
    }
}
#[cfg(all(feature = "metal", target_os = "macos"))]
pub struct MetalAllocator;
#[cfg(all(feature = "metal", target_os = "macos"))]
impl BufferAllocator for MetalAllocator {
    fn name(&self) -> &str {
        "metal-private-staged-cpu"
    }
    fn probe(&self) -> Result<()> {
        mesh_collective::require_staging_backend("metal")
    }
    fn allocate(&self, tensor: Tensor) -> Result<LocalBuffer> {
        let layout = tensor.layout().clone();
        Ok(LocalBuffer::Device {
            layout,
            adapter: Arc::new(Mutex::new(Box::new(
                mesh_collective::metal::MetalStaging::new(&tensor)?,
            ))),
        })
    }
}
pub enum LocalBuffer {
    Host(Arc<Tensor>),
    Device {
        layout: mesh_collective::Layout,
        adapter: Arc<Mutex<Box<dyn DeviceStaging + Send>>>,
    },
}
impl LocalBuffer {
    pub fn backend(&self) -> String {
        match self {
            Self::Host(_) => "host".into(),
            Self::Device { adapter, .. } => adapter
                .lock()
                .map(|d| d.backend().into())
                .unwrap_or_else(|_| "poisoned-device".into()),
        }
    }
    pub fn layout(&self) -> &mesh_collective::Layout {
        match self {
            Self::Host(t) => t.layout(),
            Self::Device { layout, .. } => layout,
        }
    }
    pub(crate) fn host_clone(&self) -> Option<Tensor> {
        match self {
            Self::Host(t) => Some(t.as_ref().clone()),
            _ => None,
        }
    }
    pub(crate) fn device_clone(&self) -> Option<Arc<Mutex<Box<dyn DeviceStaging + Send>>>> {
        match self {
            Self::Device { adapter, .. } => Some(adapter.clone()),
            _ => None,
        }
    }
}
pub struct LocalPartition {
    pub shard: usize,
    pub buffer: LocalBuffer,
}
pub struct DistributedArray {
    pub(crate) plan: PartitionPlan,
    pub(crate) precision: Precision,
    pub(crate) local: Vec<LocalPartition>,
}
impl DistributedArray {
    pub fn plan(&self) -> &PartitionPlan {
        &self.plan
    }
    pub fn precision(&self) -> Precision {
        self.precision
    }
    pub fn local_partitions(&self) -> &[LocalPartition] {
        &self.local
    }
    pub fn vector(self) -> Result<DistributedVector> {
        ensure!(self.plan.shape.len() == 1, "expected a vector");
        Ok(DistributedVector(self))
    }
    pub fn matrix(self) -> Result<DistributedMatrix> {
        ensure!(self.plan.shape.len() == 2, "expected a matrix");
        Ok(DistributedMatrix(self))
    }
}
pub type DistributedTensor = DistributedArray;
pub struct DistributedVector(pub(crate) DistributedArray);
pub struct DistributedMatrix(pub(crate) DistributedArray);
macro_rules! array_view {
    ($name:ident) => {
        impl std::ops::Deref for $name {
            type Target = DistributedArray;
            fn deref(&self) -> &DistributedArray {
                &self.0
            }
        }
        impl std::ops::DerefMut for $name {
            fn deref_mut(&mut self) -> &mut DistributedArray {
                &mut self.0
            }
        }
        impl $name {
            pub fn into_array(self) -> DistributedArray {
                self.0
            }
        }
    };
}
array_view!(DistributedVector);
array_view!(DistributedMatrix);
