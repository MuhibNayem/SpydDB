//! Build-time code generation for `spyd-server`.
//!
//! 1. The gRPC service and message types from `proto/spyddb/v1`. The generated
//!    Rust is included with `tonic::include_proto!` by `src/grpc.rs`, so the
//!    protocol definition and its documentation live in one place. `protoc` is
//!    required to build this crate.
//! 2. The embedded Web Studio. The Svelte app in `studio/` is built with pnpm
//!    into `OUT_DIR`, and a table of its files is generated for `src/studio.rs`
//!    to embed with `include_bytes!`. Nothing built is committed to git.
//!    Set `SPYD_STUDIO_DIST` to a directory holding an already built studio to
//!    skip the Node build (for example in a Docker stage that built it once).

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/spyddb/v1/spyddb.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/common/v1/common.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/resource/v1/resource.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/trace/v1/trace.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/metrics/v1/metrics.proto");
    println!("cargo:rerun-if-changed=proto/opentelemetry/proto/logs/v1/logs.proto");
    println!(
        "cargo:rerun-if-changed=proto/opentelemetry/proto/collector/trace/v1/trace_service.proto"
    );
    println!(
        "cargo:rerun-if-changed=proto/opentelemetry/proto/collector/metrics/v1/metrics_service.proto"
    );
    println!(
        "cargo:rerun-if-changed=proto/opentelemetry/proto/collector/logs/v1/logs_service.proto"
    );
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

    build_studio()?;
    Ok(())
}

/// Inputs whose change must rebuild the studio.
const STUDIO_INPUTS: &[&str] = &[
    "studio/src",
    "studio/public",
    "studio/index.html",
    "studio/package.json",
    "studio/pnpm-lock.yaml",
    "studio/vite.config.ts",
    "studio/svelte.config.js",
    "studio/tsconfig.json",
];

fn build_studio() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-env-changed=SPYD_STUDIO_DIST");
    let out_dir = PathBuf::from(std::env::var("OUT_DIR")?);

    let dist = match std::env::var_os("SPYD_STUDIO_DIST") {
        Some(prebuilt) => PathBuf::from(prebuilt),
        None => {
            for input in STUDIO_INPUTS {
                println!("cargo:rerun-if-changed={input}");
            }
            let studio = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("studio");
            let dist = out_dir.join("studio");
            run_pnpm(
                &studio,
                &["install", "--frozen-lockfile", "--prefer-offline"],
                &dist,
            )?;
            run_pnpm(&studio, &["run", "build"], &dist)?;
            dist
        }
    };

    if !dist.join("index.html").is_file() {
        return Err(format!(
            "the built studio at {} has no index.html; rebuild it or unset SPYD_STUDIO_DIST",
            dist.display()
        )
        .into());
    }

    let mut files = Vec::new();
    collect(&dist, &dist, &mut files)?;
    files.sort();

    let mut table = String::from(
        "/// Every file of the built studio: (URL path, content type, bytes).\n\
         pub(crate) static STUDIO_FILES: &[(&str, &str, &[u8])] = &[\n",
    );
    for (relative, absolute) in &files {
        writeln!(
            table,
            "    ({:?}, {:?}, include_bytes!({:?})),",
            format!("/studio/{relative}"),
            content_type(relative),
            absolute.display().to_string(),
        )?;
    }
    table.push_str("];\n");
    std::fs::write(out_dir.join("studio_files.rs"), table)?;
    Ok(())
}

fn run_pnpm(
    studio: &Path,
    arguments: &[&str],
    dist: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    // On Windows pnpm is a `.cmd` shim, which `Command` does not resolve by bare name.
    let program = if cfg!(windows) { "pnpm.cmd" } else { "pnpm" };
    let status = Command::new(program)
        .args(arguments)
        .current_dir(studio)
        .env("SPYD_STUDIO_OUT", dist)
        .env("CI", "true")
        .status()
        .map_err(|error| {
            format!(
                "spyd-server embeds the Web Studio and needs Node.js 22+ and pnpm to build it \
                 ({error}). Install them, or set SPYD_STUDIO_DIST to an already built studio."
            )
        })?;
    if !status.success() {
        return Err(format!(
            "`pnpm {}` failed in {} ({status})",
            arguments.join(" "),
            studio.display()
        )
        .into());
    }
    Ok(())
}

fn collect(
    root: &Path,
    directory: &Path,
    files: &mut Vec<(String, PathBuf)>,
) -> Result<(), Box<dyn std::error::Error>> {
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.is_dir() {
            collect(root, &path, files)?;
        } else {
            let relative = path
                .strip_prefix(root)?
                .components()
                .map(|part| part.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            files.push((relative, path.canonicalize()?));
        }
    }
    Ok(())
}

fn content_type(path: &str) -> &'static str {
    match path.rsplit('.').next().unwrap_or_default() {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "json" => "application/json",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
