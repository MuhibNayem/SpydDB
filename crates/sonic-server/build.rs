//! Generate the gRPC service and message types from `proto/sonicdb/v1`.
//!
//! The generated Rust is included with `tonic::include_proto!` by
//! `src/grpc.rs`, so the protocol definition and its documentation live in
//! one place. `protoc` is required to build this crate; it is only consulted
//! when the schema or this script changes.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/sonicdb/v1/sonicdb.proto");
    println!("cargo:rerun-if-changed=build.rs");
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["proto/sonicdb/v1/sonicdb.proto"], &["proto"])?;
    Ok(())
}
