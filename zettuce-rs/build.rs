//! Build script locating and linking `zettuce-c` (`libvalkey_rdma_ffm.so`).

use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let native_dir = manifest_dir.join("../zettuce-c");

    let lib_dir = match env::var("ZETTUCE_LIB_DIR").or_else(|_| env::var("VALKEY_RDMA_LIB_DIR")) {
        Ok(dir) => PathBuf::from(dir),
        Err(_) => native_dir.join("build"),
    };

    let lib_so = lib_dir.join("libvalkey_rdma_ffm.so");
    if !lib_so.exists() && native_dir.join("Makefile").exists() {
        let status = Command::new("make")
            .arg("-C")
            .arg(&native_dir)
            .status()
            .expect("failed to invoke make for zettuce-c");
        assert!(status.success(), "make -C zettuce-c failed");
    }

    let canon_lib_dir = lib_dir.canonicalize().unwrap_or(lib_dir);
    println!("cargo:rustc-link-search=native={}", canon_lib_dir.display());
    println!("cargo:rustc-link-lib=dylib=valkey_rdma_ffm");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", canon_lib_dir.display());

    println!("cargo:rerun-if-env-changed=ZETTUCE_LIB_DIR");
    println!("cargo:rerun-if-env-changed=VALKEY_RDMA_LIB_DIR");
    println!("cargo:rerun-if-changed={}", native_dir.join("include").display());
    println!("cargo:rerun-if-changed={}", native_dir.join("src").display());
}
