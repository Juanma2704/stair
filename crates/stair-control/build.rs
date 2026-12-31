// SPDX-License-Identifier: Apache-2.0
//! Codegen for the `stair-control` wire: one codegen crate, seven packages
//! (PHASE1_P1.1_WIRE_STAIR_CONTROL.md §3, §9.1). `spec_blob` / `config_blob`
//! are mapped to `bytes::Bytes` per the LOCKED wire decisions; the session
//! layer never looks inside them.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: build scripts run single-threaded before any other code in
    // this process reads the environment.
    unsafe {
        std::env::set_var("PROTOC", protoc);
    }

    tonic_prost_build::configure()
        .bytes(".stair.worker.TaskSpecGroup.spec_blob")
        .bytes(".stair.worker.TaskInstance.config_blob")
        .type_attribute(
            ".stair.control.GetStairTableResponse.answer",
            "#[allow(clippy::large_enum_variant)]",
        )
        // Its `url` holds a password; `pb.rs` writes its `Debug`.
        .skip_debug([".stair.org.DatabaseLoginResponse"])
        .compile_protos(
            &[
                "proto/common.proto",
                "proto/catalog.proto",
                "proto/worker.proto",
                "proto/control.proto",
                "proto/org.proto",
            ],
            &["proto"],
        )?;

    Ok(())
}
