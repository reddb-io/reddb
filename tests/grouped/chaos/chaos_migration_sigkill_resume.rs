#![cfg(unix)]

#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use reddb::client::RedDBClient;
use reddb::{RedDBOptions, RedDBRuntime};

#[path = "../../support/free_port.rs"]
mod free_port;
use free_port::free_port;

fn spawn_server(port: u16, data_path: &PathBuf) -> Child {
    let bin = env!("CARGO_BIN_EXE_red");
    Command::new(bin)
        .args([
            "server",
            "--grpc-bind",
            &format!("127.0.0.1:{port}"),
            "--path",
            data_path.to_str().expect("utf-8 path"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn red server")
}

fn wait_until_ready(port: u16) -> Result<(), String> {
    let endpoint = format!("127.0.0.1:{port}");
    let deadline = Instant::now() + Duration::from_secs(15);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio rt");
    while Instant::now() < deadline {
        let probe = rt.block_on(async {
            let mut c = RedDBClient::connect(&endpoint, None).await?;
            c.health_status().await
        });
        if probe.is_ok() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    Err(format!("server at {endpoint} never became healthy"))
}

#[test]
#[ignore = "spawns a real red server subprocess; run with --ignored"]
fn sigkill_mid_batched_migration_resumes_without_double_apply() {
    let temp = support::temp_data_dir("chaos-sigkill-migration");
    let data_path = temp.join("data.rdb");
    let port = free_port();

    let mut child = spawn_server(port, &data_path);
    wait_until_ready(port).expect("server ready");

    let endpoint = format!("127.0.0.1:{port}");
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio");
    tokio_rt.block_on(async {
        let mut c = RedDBClient::connect(&endpoint, None)
            .await
            .expect("connect");
        c.query("CREATE TABLE work_items (id BIGINT, status TEXT)")
            .await
            .expect("create");
        for i in 0..200u64 {
            c.query(&format!(
                "INSERT INTO work_items (id, status) VALUES ({i}, 'pending')"
            ))
            .await
            .expect("insert");
        }
        c.query("VACUUM FULL").await.expect("vacuum full");

        c.query(
            "CREATE MIGRATION mark_done BATCH 5 ROWS AS \
             UPDATE work_items SET status = 'done' WHERE status = 'pending'",
        )
        .await
        .expect("create migration");
    });

    let endpoint_kill = endpoint.clone();
    let _apply_handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio");
        let _ = rt.block_on(async {
            let mut c = RedDBClient::connect(&endpoint_kill, None).await?;
            c.query("APPLY MIGRATION mark_done").await
        });
    });

    std::thread::sleep(Duration::from_millis(80));
    child.kill().expect("kill child");
    let _ = child.wait();

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path))
        .expect("reopen persistent");

    rt.execute_query("APPLY MIGRATION mark_done")
        .expect("re-apply");

    let done = rt
        .execute_query("SELECT * FROM work_items WHERE status = 'done'")
        .expect("select done");
    assert_eq!(
        done.result.records.len(),
        200,
        "every row should be 'done' after resume — got {}",
        done.result.records.len()
    );

    let pending = rt
        .execute_query("SELECT * FROM work_items WHERE status = 'pending'")
        .expect("select pending");
    assert_eq!(
        pending.result.records.len(),
        0,
        "no row should remain 'pending'"
    );
}
