fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/exchange/v1/engine.proto");
    println!("cargo:rerun-if-changed=proto/exchange/v1/market.proto");
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc);

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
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
