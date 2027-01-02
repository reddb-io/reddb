use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

use crate::ai::{grpc_embeddings, resolve_connection_from_runtime, AiProvider};
use crate::application::ports::RuntimeEntityPort;
use crate::auth::{AuthConfig, AuthStore};
use crate::runtime::RedDBRuntime;
use crate::{RedDBOptions, StorageDeployPreset};
use reddb_types::Value as V;

#[derive(Default)]
struct CapturedRequest {
    path: String,
    headers: Vec<(String, String)>,
    body: String,
}

fn write_http(stream: &mut std::net::TcpStream, status_line: &str, body: &str) {
    let _ = write!(
        stream,
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
}

fn parse_http_request(stream: &mut std::net::TcpStream) -> CapturedRequest {
    let (mut buf, mut data) = ([0u8; 8192], Vec::new());
    while let Ok(read) = stream.read(&mut buf) {
        if read == 0 {
            break;
        }
        data.extend_from_slice(&buf[..read]);
        let Some(idx) = data.windows(4).position(|w| w == b"\r\n\r\n") else {
            continue;
        };
        let hlen = idx + 4;
        let hdr = String::from_utf8_lossy(&data[..idx]).into_owned();
        let mut lines = hdr.split("\r\n");
        let mut p = lines.next().unwrap_or("").split_whitespace();
        let _method = p.next().unwrap_or("");
        let path: String = p.next().unwrap_or("").into();
        let (mut headers, mut clen) = (Vec::new(), 0_usize);
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                let (k, v) = (k.trim().to_string(), v.trim().to_string());
                if k.eq_ignore_ascii_case("content-length") {
                    clen = v.parse().unwrap_or(0);
                }
                headers.push((k, v));
            }
        }
        while data.len() < hlen + clen {
            let n = stream.read(&mut buf).unwrap_or(0);
            if n == 0 {
                break;
            }
            data.extend_from_slice(&buf[..n]);
        }
        let body = String::from_utf8_lossy(&data[hlen..hlen + clen]).into();
        return CapturedRequest {
            path,
            headers,
            body,
        };
    }
    CapturedRequest::default()
}

fn spawn_mock(
    status: u16,
    response_body: &'static str,
) -> (String, Arc<Mutex<Option<CapturedRequest>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let addr = listener.local_addr().expect("");
    let captured = Arc::new(Mutex::new(None));
    let cap = Arc::clone(&captured);
    thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            *cap.lock().unwrap() = Some(parse_http_request(&mut stream));
            let sl = match status {
                400 => "400 Bad Request",
                401 => "401 Unauthorized",
                500 => "500 Internal Server Error",
                _ => "200 OK",
            };
            write_http(&mut stream, sl, response_body);
        }
    });
    (format!("http://{addr}"), captured)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_registration_drives_http_grpc_and_batch_with_saved_connection() {
    const GE: &str = "Gateway/Embedding";
    const GC: &str = "Gateway/Chat";
    let ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("")
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "reddb_gateway_roundtrip_{}_{ns}.rdb",
        std::process::id()
    ));
    let prof = StorageDeployPreset::Serverless.selection();
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path)
            .with_storage_profile(prof)
            .expect(""),
    )
    .expect("");
    let db = rt.db();
    let store = db.store();
    let cert = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    let pager = Arc::clone(store.pager().expect(""));
    let auth =
        Arc::new(AuthStore::with_vault_certificate(AuthConfig::default(), pager, cert).expect(""));
    let srv = crate::server::RedDBServer::new(rt.clone()).with_auth(auth);
    let emb_body = r#"{"data":[{"index":0,"embedding":[0.1,0.2]}],"model":"Gateway/Embedding"}"#;
    let ep_key = "ai.providers.red-router.base_url";
    let ops = [
        "prompt",
        "ask",
        "http-embeddings",
        "grpc-embeddings",
        "batch",
        "auto-embed",
        "embed",
    ];
    for op in ops {
        let body = match op {
            "prompt" => r#"{"choices":[{"message":{"content":"hello"}}],"model":"Gateway/Chat"}"#,
            "ask" => {
                r#"{"choices":[{"message":{"content":"{\"intent\":\"synthesis\",\"query\":null,\"rationale\":\"summarize the matching rows\"}"}}],"model":"Gateway/Chat"}"#
            }
            _ => emb_body,
        };
        let (base, captured) = spawn_mock(200, body);
        let ep = format!("{base}/Gateway/v1");
        let reg = format!(
            r#"{{"provider":"red-router","alias":"mine","api_key":"synthetic-gateway-key","endpoint":"{ep}","default":true,"model":"{GC}"}}"#
        );
        let resp = srv.handle_ai_credentials(reg.into_bytes());
        assert_eq!(resp.status, 200);
        assert!(!String::from_utf8_lossy(&resp.body).contains("synthetic-gateway-key"));
        let cfg = |k| rt.red_config_entry(k).expect("").map(|(v, _)| v);
        assert_eq!(store.get_config(ep_key), Some(V::text(ep.clone())));
        assert_eq!(cfg(ep_key), Some(V::text(ep.clone())));
        assert_eq!(cfg("ai.inference.provider"), Some(V::text("red-router")));
        match op {
            "prompt" => assert_eq!(
                srv.handle_ai_prompt(br#"{"prompt":"hi"}"#.to_vec()).status,
                200
            ),
            "ask" => {
                let b = br#"{"question":"summarize yesterday","credential":"mine"}"#.to_vec();
                assert_eq!(srv.handle_ai_ask(b).status, 200);
            }
            "auto-embed" => {
                rt.exec("INSERT INTO gateway_batch (body) VALUES ('hi') WITH AUTO EMBED (body) USING 'red-router' MODEL 'Gateway/Embedding'");
                assert_eq!(
                    rt.exec("SELECT * FROM gateway_batch").result.records.len(),
                    2
                );
            }
            "embed" => {
                store.set_config_tree(
                    "ai.providers.red-router.models.embeddings",
                    &crate::json!(GE),
                );
                for sql in [
                    "CREATE TABLE gateway_text (body TEXT)",
                    "CREATE TABLE gateway_vector (body TEXT, e VECTOR(2))",
                    "INSERT INTO gateway_text (body) VALUES ('hi')",
                    "INSERT INTO gateway_vector (body, e) SELECT body, EMBED(body) FROM gateway_text",
                ] {
                    rt.exec(sql);
                }
                let got = rt.exec("SELECT e FROM gateway_vector").result.records[0]
                    .get("e")
                    .cloned();
                assert_eq!(got, Some(V::Vector(vec![0.1, 0.2])));
            }
            "http-embeddings" => {
                let b = br#"{"model":"Gateway/Embedding","input":"hi"}"#.to_vec();
                assert_eq!(srv.handle_ai_embeddings(b).status, 200);
            }
            "grpc-embeddings" => {
                let q = crate::serde_json::json!({"model": GE, "input": "hi"});
                grpc_embeddings(&rt, &q).expect("");
            }
            "batch" => {
                let p = &AiProvider::RedRouter;
                let c = resolve_connection_from_runtime(p, None, &rt).expect("");
                let bc = crate::runtime::ai::batch_client::AiBatchClient::from_runtime(&rt);
                let v = bc
                    .embed_batch_at(p, GE, &c.api_key, &c.api_base, vec!["hi".into()])
                    .await
                    .expect("");
                assert_eq!(v, vec![vec![0.1, 0.2]]);
            }
            _ => unreachable!("listed operation"),
        }
        let req = captured.lock().expect("").take().expect("");
        let (suf, m) = if matches!(op, "prompt" | "ask") {
            ("chat/completions", GC)
        } else {
            ("embeddings", GE)
        };
        assert_eq!(req.path, format!("/Gateway/v1/{suf}"));
        let ok = req.headers.iter().any(|(n, v)| {
            n.eq_ignore_ascii_case("authorization") && v == "Bearer synthetic-gateway-key"
        });
        assert!(ok && req.body.contains(m));
    }
    drop((srv, rt, db));
    let _ = std::fs::remove_file(path);
}
