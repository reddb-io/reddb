use std::path::PathBuf;
use std::process::Command;

fn main() {
    let src = "csrc/unreliable_libc.c";
    println!("cargo:rerun-if-changed={src}");
    println!("cargo:rerun-if-changed=build.rs");

    let out_dir = PathBuf::from(std::env::var("OUT_DIR").expect("cargo sets OUT_DIR"));
    let so_path = out_dir.join("libunreliable_libc.so");

    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os == "linux" {
        let compiler = cc::Build::new().get_compiler();
        let mut cmd = Command::new(compiler.path());
        cmd.args(compiler.args());
        cmd.arg("-shared")
            .arg("-fPIC")
            .arg("-O2")
            .arg("-o")
            .arg(&so_path)
            .arg(src)
            .arg("-ldl");

        let status = cmd
            .status()
            .expect("failed to spawn C compiler for unreliable-libc shim");
        assert!(
            status.success(),
            "C compiler failed to build the unreliable-libc shim ({status})"
        );
    } else {
        println!(
            "cargo:warning=unreliable-libc: LD_PRELOAD shim skipped on non-Linux target `{target_os}`"
        );
    }

    println!("cargo:rustc-env=UNRELIABLE_LIBC_SO={}", so_path.display());
}
