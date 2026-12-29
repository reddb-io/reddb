use std::path::PathBuf;
use std::process::{Command, Stdio};

fn red_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_red"))
}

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
        .expect("run red ui --desktop");

    assert!(
        output.status.success(),
        "expected clean handoff exit; stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("\"dispatch\":\"desktop\""),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains("redui://?connect=file:///"),
        "deep link not canonicalized to an absolute path: {stdout}"
    );
    assert!(stdout.contains("/data.rdb"), "stdout: {stdout}");
    assert!(
        !stdout.contains("token"),
        "deep link leaked a token: {stdout}"
    );
    assert!(
        !stdout.contains("password") && !stdout.contains("secret"),
        "deep link leaked a credential: {stdout}"
    );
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
        .expect("run red ui --desktop --token");

    assert!(
        output.status.success(),
        "expected clean handoff exit; stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("\"auth\":\"handoff\""),
        "expected a credential-channel handoff: {stdout}"
    );
    assert!(
        stdout.contains("&handoff=http://127.0.0.1") && stdout.contains("/handoff/"),
        "deep link must carry the nonce handoff URL: {stdout}"
    );
    assert!(
        !stdout.contains(secret),
        "the token must never appear in the dispatched deep link: {stdout}"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains(secret),
        "the token must never appear in logs: {stderr}"
    );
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
        .expect("run red ui --desktop with no handler");

    assert!(
        !output.status.success(),
        "expected non-zero exit when the desktop app is not installed"
    );
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        combined.contains("redui:// handler") || combined.contains("not installed"),
        "expected install guidance; got: {combined}"
    );
}

#[test]
fn ui_help_documents_desktop_and_server_dispatch() {
    let output = Command::new(red_binary())
        .args(["ui", "--help"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("run red ui --help");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("--desktop"),
        "help missing --desktop: {stdout}"
    );
    assert!(
        stdout.contains("--server"),
        "help missing --server: {stdout}"
    );
    assert!(
        stdout.contains("deep link") || stdout.contains("redui://"),
        "help should mention the deep link: {stdout}"
    );
}
