use crate::runtime_ext::red_binary;
use std::process::{Command, Stdio};

fn xdg_open_present() -> bool {
    Command::new("xdg-open")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|_| true)
        .unwrap_or(false)
}

#[test]
fn desktop_with_registered_handler_emits_canonical_deep_link() {
    if cfg!(not(target_os = "linux")) || !xdg_open_present() {
        eprintln!("skipping: no spawnable xdg-open on this platform");
        return;
    }
    let output = Command::new(red_binary())
        .args(["ui", "--desktop", "--json", "file://./data.rdb"])
        .env("RED_UI_DEEPLINK_REGISTERED", "1")
        .current_dir(std::env::temp_dir())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"dispatch\":\"desktop\""));
    assert!(stdout.contains("redui://?connect=file:///"));
    assert!(stdout.contains("/data.rdb"));
    assert!(!stdout.contains("token"));
    assert!(!stdout.contains("password") && !stdout.contains("secret"));
}

#[test]
fn desktop_with_token_hands_off_via_nonce_not_url() {
    if cfg!(not(target_os = "linux")) || !xdg_open_present() {
        eprintln!("skipping: no spawnable xdg-open on this platform");
        return;
    }

    let secret = "rk_cli_handoff_secret_value";
    let output = Command::new(red_binary())
        .args([
            "ui",
            "--desktop",
            "--json",
            "--token",
            secret,
            "file://./data.rdb",
        ])
        .env("RED_UI_DEEPLINK_REGISTERED", "1")
        .env("RED_UI_HANDOFF_WAIT_MS", "300")
        .current_dir(std::env::temp_dir())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"auth\":\"handoff\""));
    assert!(stdout.contains("&handoff=http://127.0.0.1") && stdout.contains("/handoff/"));
    assert!(!stdout.contains(secret));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains(secret));
}

#[test]
fn desktop_without_handler_errors_with_install_guidance() {
    let output = Command::new(red_binary())
        .args(["ui", "--desktop", "--json", "file://./data.rdb"])
        .env("RED_UI_DEEPLINK_REGISTERED", "0")
        .current_dir(std::env::temp_dir())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("");

    assert!(!output.status.success());
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(combined.contains("redui:// handler") || combined.contains("not installed"));
}

#[test]
fn ui_help_documents_desktop_and_server_dispatch() {
    let output = Command::new(red_binary())
        .args(["ui", "--help"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("--desktop"));
    assert!(stdout.contains("--server"));
    assert!(stdout.contains("deep link") || stdout.contains("redui://"));
}
