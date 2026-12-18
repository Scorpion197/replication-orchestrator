fn main() {
    let proto = "../../proto/worker/v1/worker.proto";
    println!("cargo:rerun-if-changed={proto}");
    let descriptors = protox::compile([proto], ["../../proto"]).expect("invalid worker.proto");
    tonic_prost_build::configure()
        .compile_fds(descriptors)
        .expect("cannot generate worker protocol code");
}
