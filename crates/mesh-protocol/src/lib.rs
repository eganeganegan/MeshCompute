//! Versioned Protobuf API for the MeshCompute control plane.

// The generated RPC signatures use tonic::Status directly.
#[allow(clippy::result_large_err)]
pub mod v1 {
    tonic::include_proto!("mesh.v1");
}
