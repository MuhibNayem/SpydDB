//! Generate the gRPC service and message types from `proto/spyddb/v1`.
//!
//! The generated Rust is included with `tonic::include_proto!` by
//! `src/grpc.rs`, so the protocol definition and its documentation live in
//! one place. `protoc` is required to build this crate; it is only consulted
//! when the schema or this script changes.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/spyddb/v1/spyddb.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/common/v1/common.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/resource/v1/resource.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/trace/v1/trace.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/metrics/v1/metrics.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/logs/v1/logs.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/collector/trace/v1/trace_service.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/collector/metrics/v1/metrics_service.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/collector/logs/v1/logs_service.proto");
    println!("cargo:rerun-if-changed=build.rs");
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &[
                "proto/spyddb/v1/spyddb.proto",
                "proto/opentelemetry/proto/collector/trace/v1/trace_service.proto",
                "proto/opentelemetry/proto/collector/metrics/v1/metrics_service.proto",
                "proto/opentelemetry/proto/collector/logs/v1/logs_service.proto",
            ],
            &["proto"],
        )?;
    Ok(())
}
