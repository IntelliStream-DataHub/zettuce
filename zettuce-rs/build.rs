//! Build script compiling and statically linking the C11 `zettuce-c` engine (PK-1 / D5).
//!
//! By default this compiles the C engine sources into a static archive (`libvalkey_rdma_ffm.a`)
//! with hidden symbol visibility (`-fvisibility=hidden`) so dependent binaries have zero runtime
//! dependency on `libvalkey_rdma_ffm.so` and never collide with another copy in the same process.
//!
//! Opt-in override: set `ZETTUCE_LIB_DIR` (or legacy `VALKEY_RDMA_LIB_DIR`) to link a prebuilt
//! `libvalkey_rdma_ffm.a` or `libvalkey_rdma_ffm.so` from a custom directory (no rpath is baked in).

use std::env;
use std::path::{Path, PathBuf};

const C_SOURCES: &[&str] = &[
    "src/valkey_rdma_ffm.c",
    "src/valkey_rdma_resp.c",
    "src/valkey_rdma_cluster.c",
    "src/valkey_rdma_pubsub.c",
];

const C_HEADERS: &[&str] = &[
    "src/valkey_rdma_internal.h",
    "include/zettuce.h",
    "include/valkey_rdma_ffm.h",
    "include/valkey_rdma_resp.h",
    "include/valkey_rdma_cluster.h",
    "include/valkey_rdma_pubsub.h",
    "include/rdma_cma_compat.h",
];

fn locate_c_root(manifest_dir: &Path) -> PathBuf {
    // Prefer canonical sibling `../zettuce-c` when building inside the monorepo so
    // edits to `zettuce-c/` take effect immediately without re-syncing.
    let sibling = manifest_dir.join("../zettuce-c");
    if sibling.join("src/valkey_rdma_ffm.c").is_file() {
        return sibling;
    }
    // Packaged crates.io tarball bundles vendored sources under `vendor/zettuce-c/`.
    let vendored = manifest_dir.join("vendor/zettuce-c");
    if vendored.join("src/valkey_rdma_ffm.c").is_file() {
        return vendored;
    }
    panic!(
        "zettuce-c sources not found in {} or {}. \
         Run `python3 scripts/sync_c_sources.py --sync` before packaging zettuce-rs.",
        sibling.display(),
        vendored.display()
    );
}

fn main() {
    println!("cargo:rerun-if-env-changed=ZETTUCE_LIB_DIR");
    println!("cargo:rerun-if-env-changed=VALKEY_RDMA_LIB_DIR");

    // Opt-in path: link user-built library from ZETTUCE_LIB_DIR without embedding an rpath.
    if let Ok(dir) = env::var("ZETTUCE_LIB_DIR").or_else(|_| env::var("VALKEY_RDMA_LIB_DIR")) {
        let lib_dir = PathBuf::from(&dir);
        let canon = lib_dir.canonicalize().unwrap_or(lib_dir);
        println!("cargo:rerun-if-changed={}", canon.display());
        println!("cargo:rustc-link-search=native={}", canon.display());
        let static_lib = canon.join("libvalkey_rdma_ffm.a");
        if static_lib.is_file() {
            println!("cargo:rerun-if-changed={}", static_lib.display());
            println!("cargo:rustc-link-lib=static=valkey_rdma_ffm");
            println!("cargo:rustc-link-lib=dl");
            println!("cargo:rustc-link-lib=pthread");
        } else {
            let dylib = canon.join("libvalkey_rdma_ffm.so");
            if dylib.is_file() {
                println!("cargo:rerun-if-changed={}", dylib.display());
            }
            println!("cargo:rustc-link-lib=dylib=valkey_rdma_ffm");
        }
        return;
    }

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let c_root = locate_c_root(&manifest_dir);

    for rel in C_SOURCES.iter().chain(C_HEADERS.iter()) {
        println!("cargo:rerun-if-changed={}", c_root.join(rel).display());
    }

    let mut build = cc::Build::new();
    build
        .std("c11")
        .opt_level(3)
        .flag("-fvisibility=hidden")
        .flag_if_supported("-Wall")
        .flag_if_supported("-Wextra")
        .include(c_root.join("include"))
        .include(c_root.join("src"));

    for rel in C_SOURCES {
        build.file(c_root.join(rel));
    }

    build.compile("valkey_rdma_ffm");

    // Runtime dlopen() of libibverbs/librdmacm and POSIX threads in zettuce-c.
    println!("cargo:rustc-link-lib=dl");
    println!("cargo:rustc-link-lib=pthread");
}
