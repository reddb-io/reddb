use super::support::mock_ai_provider::{MockAiErrorKind, MockAiProvider, MockAiProviderConfig};

#[test]
fn mock_ai_provider_serves_openai_compatible_embeddings_and_counts_inputs() {
    let provider = MockAiProvider::start(MockAiProviderConfig {
        latency_ms: 1,
        dup_text_count: 1,
        ..MockAiProviderConfig::default()
    })
    .expect("mock provider should start");

    let response = post_json(
        &format!("{}/embeddings", provider.api_base()),
        r#"{"model":"mock-embed","input":["same","same","different"]}"#,
    );

    assert_eq!(response.status, 200);
    assert!(
        response.body.contains(r#""object":"list""#),
        "{}",
        response.body
    );
    assert!(
        response.body.contains(r#""embedding""#),
        "{}",
        response.body
    );

    let counters = provider.counters();
    assert_eq!(counters.total_requests, 1);
    assert_eq!(counters.total_inputs, 3);
    assert_eq!(counters.unique_inputs, 2);
    assert_eq!(wait_for_latency_sample(&provider), 1);
}

#[test]
fn mock_ai_provider_can_return_rate_limit_and_server_errors() {
    for (kind, status) in [
        (MockAiErrorKind::RateLimit, 429),
        (MockAiErrorKind::Server, 500),
    ] {
        let provider = MockAiProvider::start(MockAiProviderConfig {
            error_rate: 1.0,
            error_kind: kind,
            ..MockAiProviderConfig::default()
        })
        .expect("mock provider should start");

        let response = post_json(
            &format!("{}/embeddings", provider.api_base()),
            r#"{"model":"mock-embed","input":"hello"}"#,
        );

        assert_eq!(response.status, status);
        assert!(response.body.contains("mock"));
        assert_eq!(provider.counters().total_requests, 1);
    }
}

#[test]
fn nonblocking_accept_waits_for_the_complete_body_and_rejects_truncation() {
    use super::support::mock_ai_provider::read_request;
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    for complete in [true, false] {
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        server.set_nonblocking(true).unwrap();
        client
            .write_all(b"POST /embeddings HTTP/1.1\r\nContent-Length: 2\r\n\r\n{")
            .unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        let reader = thread::spawn(move || tx.send(read_request(&mut server)).unwrap());
        if complete {
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(20)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ));
            client.write_all(b"}").unwrap();
        }
        client.shutdown(std::net::Shutdown::Write).unwrap();
        let request = rx.recv().unwrap();
        reader.join().unwrap();
        if complete {
            assert_eq!(request.unwrap().body, b"{}");
        } else {
            assert!(request.is_none());
        }
    }
}

struct HttpResponse {
    status: u16,
    body: String,
}

fn post_json(url: &str, body: &str) -> HttpResponse {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .build()
        .into();
    let mut response = agent
        .post(url)
        .header("content-type", "application/json")
        .send(body)
        .expect("mock request should complete");
    HttpResponse {
        status: response.status().as_u16(),
        body: response
            .body_mut()
            .read_to_string()
            .expect("response body should read"),
    }
}

fn wait_for_latency_sample(provider: &MockAiProvider) -> usize {
    for _ in 0..50 {
        let sample_count = provider.latency().sample_count;
        if sample_count > 0 {
            return sample_count;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    provider.latency().sample_count
}
