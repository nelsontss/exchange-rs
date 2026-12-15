fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/exchange/v1/engine.proto");
    println!("cargo:rerun-if-changed=proto/exchange/v1/market.proto");
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    let out_dir = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    let descriptor_set = out_dir.join("exchange_descriptor.bin");
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc);

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .file_descriptor_set_path(descriptor_set)
        .compile_with_config(
            config,
            &[
                "proto/exchange/v1/engine.proto",
                "proto/exchange/v1/market.proto",
            ],
            &["proto"],
        )?;

    Ok(())
}
