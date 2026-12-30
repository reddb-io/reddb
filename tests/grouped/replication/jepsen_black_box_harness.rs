use std::path::PathBuf;
use std::process::Command;

#[test]
fn jepsen_black_box_harness_self_test_exercises_replay_artifacts_and_checkers() {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let output = Command::new("python3")
        .arg(repo.join("tests/system/jepsen_black_box_cluster.py"))
        .arg("--self-test")
        .output()
        .expect("");
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("");
    assert!(stdout.contains("seed="));
    assert!(stdout.contains("history_jsonl="));
    assert!(stdout.contains("schedule_json="));
    assert!(stdout.contains("process_kill_restart=true"));
    assert!(stdout.contains("message_isolation=true"));
    assert!(stdout.contains("committed_write_loss_checker=true"));
    assert!(stdout.contains("stale_leader_checker=true"));
    assert!(stdout.contains("single_writer_checker=true"));
}
