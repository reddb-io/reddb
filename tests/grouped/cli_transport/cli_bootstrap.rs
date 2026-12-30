use crate::runtime_ext::red_binary;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::io::{ErrorKind, Write};
use std::process::{Command, Stdio};

fn run_bootstrap(args: &[&str], password: Option<&str>) -> (i32, String, String) {
    let mut cmd = Command::new(red_binary());
    cmd.args(args)
        .env_remove("REDDB_CERTIFICATE")
        .env_remove("REDDB_USERNAME")
        .env_remove("REDDB_PASSWORD")
        .env_remove("REDDB_USERNAME_FILE")
        .env_remove("REDDB_PASSWORD_FILE")
        .env_remove("REDDB_CERTIFICATE_FILE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("");
    if let Some(pw) = password {
        let stdin = child.stdin.as_mut().expect("");
        if let Err(error) = writeln!(stdin, "{pw}") {
            assert_eq!(error.kind(), ErrorKind::BrokenPipe);
        }
    }
    drop(child.stdin.take());
    let out = child.wait_with_output().expect("");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn bootstrap_succeeds_and_prints_certificate() {
    let dir = support::temp_data_dir("cli-bootstrap-ok");
    let path = dir.join("x.rdb");
    let path_str = path.display().to_string();
    let (code, stdout, stderr) = run_bootstrap(
        &[
            "bootstrap",
            "--path",
            &path_str,
            "--vault",
            "--username",
            "admin",
            "--password-stdin",
            "--print-certificate",
        ],
        Some("hunter2"),
    );
    assert_eq!(code, 0);
    let cert = stdout.trim().to_string();
    assert_eq!(cert.len(), 64);
    assert!(cert.chars().all(|c| c.is_ascii_hexdigit()));
}

#[test]
fn bootstrap_fails_when_already_bootstrapped() {
    let dir = support::temp_data_dir("cli-bootstrap-rerun");
    let path = dir.join("x.rdb");
    let path_str = path.display().to_string();
    let (code1, _, _) = run_bootstrap(
        &[
            "bootstrap",
            "--path",
            &path_str,
            "--vault",
            "--username",
            "admin",
            "--password-stdin",
            "--print-certificate",
        ],
        Some("hunter2"),
    );
    assert_eq!(code1, 0);
    let (code2, _, stderr2) = run_bootstrap(
        &[
            "bootstrap",
            "--path",
            &path_str,
            "--vault",
            "--username",
            "admin",
            "--password-stdin",
            "--print-certificate",
        ],
        Some("hunter2"),
    );
    assert_ne!(code2, 0);
    assert!(
        stderr2.to_lowercase().contains("bootstrap") || stderr2.to_lowercase().contains("already")
    );
}

#[test]
fn bootstrap_json_output_has_required_keys() {
    let dir = support::temp_data_dir("cli-bootstrap-json");
    let path = dir.join("x.rdb");
    let path_str = path.display().to_string();
    let (code, stdout, stderr) = run_bootstrap(
        &[
            "bootstrap",
            "--path",
            &path_str,
            "--vault",
            "--username",
            "admin",
            "--password-stdin",
            "--json",
        ],
        Some("p4ssw0rd"),
    );
    assert_eq!(code, 0);
    let line = stdout
        .lines()
        .find(|l| l.trim_start().starts_with('{'))
        .unwrap_or_else(|| panic!("{stdout}"));
    assert!(line.contains("\"username\":\"admin\""));
    assert!(line.contains("\"token\":\""));
    assert!(line.contains("\"certificate\":\""));
}

#[test]
fn bootstrap_requires_vault_flag() {
    let dir = support::temp_data_dir("cli-bootstrap-novault");
    let path = dir.join("x.rdb");
    let path_str = path.display().to_string();
    let (code, _, stderr) = run_bootstrap(
        &[
            "bootstrap",
            "--path",
            &path_str,
            "--username",
            "admin",
            "--password-stdin",
        ],
        Some("hunter2"),
    );
    assert_ne!(code, 0);
    assert!(stderr.contains("--vault") || stderr.contains("vault"));
}

#[test]
fn password_file_env_expanded_into_password_var() {
    let dir = support::temp_data_dir("cli-bootstrap-file-expand");
    let path = dir.join("x.rdb");
    let path_str = path.display().to_string();
    let pwfile = dir.join("pw");
    std::fs::write(&pwfile, "from-file-pw\n").unwrap();
    let mut cmd = Command::new(red_binary());
    cmd.args([
        "bootstrap",
        "--path",
        &path_str,
        "--vault",
        "--username",
        "admin",
        "--print-certificate",
    ])
    .env("REDDB_PASSWORD_FILE", &pwfile)
    .env_remove("REDDB_CERTIFICATE")
    .env_remove("REDDB_USERNAME")
    .env_remove("REDDB_PASSWORD")
    .env_remove("REDDB_USERNAME_FILE")
    .env_remove("REDDB_CERTIFICATE_FILE")
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let out = cmd.output().expect("");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code().unwrap_or(-1), 0, "{stdout} {stderr}");
    let cert = stdout.trim();
    assert_eq!(cert.len(), 64);
}

#[test]
fn password_file_and_password_var_conflict_fails_boot() {
    let dir = support::temp_data_dir("cli-bootstrap-conflict");
    let pwfile = dir.join("pw");
    std::fs::write(&pwfile, "from-file").unwrap();
    let mut cmd = Command::new(red_binary());
    cmd.args(["bootstrap", "--vault"])
        .env("REDDB_PASSWORD", "from-env")
        .env("REDDB_PASSWORD_FILE", &pwfile)
        .env_remove("REDDB_CERTIFICATE")
        .env_remove("REDDB_USERNAME")
        .env_remove("REDDB_USERNAME_FILE")
        .env_remove("REDDB_CERTIFICATE_FILE")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = cmd.output().expect("");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_ne!(out.status.code().unwrap_or(-1), 0);
    assert!(stderr.contains("REDDB_PASSWORD") || stderr.contains("_FILE"));
}
