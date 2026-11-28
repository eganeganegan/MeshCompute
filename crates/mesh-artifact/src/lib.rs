//! Streaming content-addressed storage, bounded worker caches, and safe task staging.

mod staging;
mod store;

pub use staging::{
    CheckpointFile, CheckpointGeneration, DirectoryEntry, DirectoryManifest, InputSpec, OutputSpec,
    StagingArea, validate_relative,
};
pub use store::{
    ArtifactKind, Compression, Descriptor, Digest, Inventory, Metrics, Pin, ReadChunks,
    ResumableWriter, Store,
};
