//! Compiles the Protobuf journal envelope with a vendored `protoc`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc);
    config.compile_protos(&["../../proto/truso/v1/envelope.proto"], &["../../proto"])?;
    println!("cargo:rerun-if-changed=../../proto/truso/v1/envelope.proto");
    Ok(())
}
