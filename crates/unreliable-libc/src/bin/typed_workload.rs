#![allow(clippy::unwrap_used)]

use std::path::PathBuf;
use std::process::ExitCode;
use unreliable_libc::run_typed_workload;

fn main() -> ExitCode {
    let seed = resolve_seed();
    println!("SEED={seed}");

    let dir = match std::env::var_os("UNRELIABLE_DIR") {
        Some(dir) => PathBuf::from(dir),
        None => {
            eprintln!("UNRELIABLE_DIR is required");
            return ExitCode::from(2);
        }
    };

    match run_typed_workload(&dir, seed) {
        Ok(model) => {
            println!(
                "OK committed={} lsn={}",
                model.txs.len(),
                model.last_committed_lsn()
            );
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("workload stopped on durability error: {err}");
            ExitCode::from(1)
        }
    }
}

fn resolve_seed() -> u64 {
    if let Some(arg) = std::env::args().nth(1) {
        if let Ok(seed) = arg.parse::<u64>() {
            return seed;
        }
    }
    for key in ["SEED", "UNRELIABLE_SEED"] {
        if let Ok(raw) = std::env::var(key) {
            if let Ok(seed) = raw.parse::<u64>() {
                return seed;
            }
        }
    }
    0
}
