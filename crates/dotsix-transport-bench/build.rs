//! Compiles the GameNetworkingSockets shim when the `gns` feature is on.
//!
//! The library is found under `DOTSIX_GNS_DIR` (with `include/` and `lib/`),
//! defaulting to the vcpkg install in `target/vcpkg/x64-windows` on Windows
//! and `/usr/local` elsewhere (tools/gns/README.md).

use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-changed=shim/gns_shim.cpp");
    println!("cargo:rerun-if-env-changed=DOTSIX_GNS_DIR");
    if std::env::var_os("CARGO_FEATURE_GNS").is_none() {
        return;
    }
    let windows = std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows");
    let prefix = std::env::var_os("DOTSIX_GNS_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            if windows {
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/vcpkg/x64-windows")
            } else {
                PathBuf::from("/usr/local")
            }
        });
    let mut build = cc::Build::new();
    build
        .cpp(true)
        .file("shim/gns_shim.cpp")
        .include(prefix.join("include/GameNetworkingSockets"))
        .define("STEAMNETWORKINGSOCKETS_OPENSOURCE", None)
        .flag_if_supported("-std=c++17")
        .flag_if_supported("/std:c++17");
    if !windows {
        build.define("LINUX", None).define("POSIX", None);
    }
    build.compile("dotsix_gns_shim");
    println!(
        "cargo:rustc-link-search=native={}",
        prefix.join("lib").display()
    );
    println!("cargo:rustc-link-lib=dylib=GameNetworkingSockets");
}
