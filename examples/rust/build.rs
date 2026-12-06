// Compiles ../../proto into the gRPC client with protox (pure Rust, no protoc binary).
fn main() {
    const PROTO: &str = "../../proto/tickerall/node/v1/node.proto";
    println!("cargo:rerun-if-changed={PROTO}");
    let fds = protox::compile([PROTO], ["../../proto"]).expect("compile the proto");
    tonic_build::configure()
        .build_server(false)
        .compile_fds(fds)
        .expect("generate the gRPC client");
}
