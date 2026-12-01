#![no_main]
use libfuzzer_sys::fuzz_target;
use mesh_artifact::{Compression, DirectoryManifest, Digest, validate_relative};
use mesh_protocol::v1::*;
use prost::Message;
fuzz_target!(|bytes: &[u8]| {
    let _ = SubmitRequest::decode(bytes);
    let _ = RegisterRequest::decode(bytes);
    let _ = ReportRequest::decode(bytes);
    let _ = ArtifactChunk::decode(bytes);
    let _ = PublishCheckpointRequest::decode(bytes);
    let _ = DirectoryManifest::parse(bytes);
    let _ = mesh_backend::inspect_native_binary(bytes);
    let _ = Compression::Rle.decode(bytes, 4096);
    if let Ok(text) = std::str::from_utf8(bytes) {
        let _ = text.parse::<Digest>();
        let _ = validate_relative(std::path::Path::new(text));
    }
});
