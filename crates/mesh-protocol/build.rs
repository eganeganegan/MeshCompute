fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: This build script has not started any other threads.
    unsafe { std::env::set_var("PROTOC", protoc) };
    tonic_build::compile_protos("proto/mesh/v1/mesh.proto")?;
    Ok(())
}
