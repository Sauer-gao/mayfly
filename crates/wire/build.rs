fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=../../proto");
    let files = protox::compile(
        ["mayfly/v1/function.proto", "virtax/init/guest.proto"],
        ["../../proto"],
    )?;
    tonic_prost_build::configure()
        .build_client(true)
        .build_transport(false)
        .compile_fds(files)?;
    Ok(())
}
