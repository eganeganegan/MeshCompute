//! Shared runtime client. Language bindings never implement worker scheduling.
pub mod artifact;
pub mod transport;
pub mod view;
pub use transport::{Token, authenticated, random, rpc};
pub mod client;
pub use client::{API_MAJOR, Client, Connection, Input, Output, Platform, Resources, Task};
pub mod workflow;
pub mod artifact_kind {
    pub use mesh_artifact::ArtifactKind as Kind;
}
pub mod cleanup;
