//! Distributed dense numerical arrays with explicit ownership, precision and staging.
mod algorithms;
mod arrays;
mod buffer;
mod context;
mod kernels;
mod plan;
mod precision;
pub mod serial;
pub use algorithms::{
    Histogram, MonteCarlo, RebalancePolicy, RebalanceReport, SolverConfig, SolverResult,
    SolverStatus,
};
pub use arrays::{Binary, Norm, Unary};
#[cfg(all(feature = "metal", target_os = "macos"))]
pub use buffer::MetalAllocator;
pub use buffer::{
    BufferAllocator, DistributedArray, DistributedMatrix, DistributedTensor, DistributedVector,
    HostAllocator, LocalBuffer, LocalPartition,
};
pub use context::{Metrics, NumericalContext, Tuning};
pub use plan::{
    Capacity, Layout, Owner, PartitionPlan, Shard, coordinates, elements, weighted_counts,
};
pub use precision::Precision;

pub mod workload;
