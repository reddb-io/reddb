//! The HTTP and gRPC ports are open before the database is. A client that
//! connects during a long recovery waits in the queue of the port, just as it
//! would wait for a server that hangs. [`StartingPort`] answers
//! `GET /health/live` in the meantime, so that `red health` can tell the two
//! apart, and keeps every other connection for the server. Those include the
//! questions whether it is ready: they stay open until it is.

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

const ASKS_LIVE: &[u8] = b"GET /health/live ";
pub(super) const ANSWER: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 37\r\nconnection: close\r\n\r\n{\"status\":\"alive\",\"phase\":\"starting\"}";
/// Above this the oldest connection is closed. During a long start most of them
/// are readiness checks that gave up.
const MOST_CONNECTIONS: usize = 1024;
const PAUSE: Duration = Duration::from_millis(50);

pub(super) struct StartingPort {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<Vec<TcpStream>>>,
}

enum Opening {
    AsksLive,
    Other,
    /// Too little has arrived.
    Unknown,
    Closed,
}

impl StartingPort {
    /// `None` when the port can't be shared. Clients then wait, as described above.
    pub(super) fn answer(listener: &TcpListener) -> Option<Self> {
        let listener = listener.try_clone().ok()?;
        listener.set_nonblocking(true).ok()?;
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("red-starting-port".to_string())
            .spawn(move || answer_until(&listener, &stopped))
            .ok()?;
        Some(Self {
            stop,
            thread: Some(thread),
        })
    }

    /// The connections that the server has to serve.
    pub(super) fn finish(mut self) -> Vec<TcpStream> {
        self.stop()
    }

    fn stop(&mut self) -> Vec<TcpStream> {
        self.stop.store(true, Ordering::Release);
        let Some(thread) = self.thread.take() else {
            return Vec::new();
        };
        thread.thread().unpark();
        thread.join().unwrap_or_default()
    }
}

/// A start that failed must not keep the port.
impl Drop for StartingPort {
    fn drop(&mut self) {
        self.stop();
    }
}

fn answer_until(listener: &TcpListener, stopped: &AtomicBool) -> Vec<TcpStream> {
    let mut unknown: Vec<TcpStream> = Vec::new();
    let mut others = Vec::new();
    while !stopped.load(Ordering::Acquire) {
        while let Ok((stream, _)) = listener.accept() {
            if unknown.len() + others.len() >= MOST_CONNECTIONS {
                let oldest = if others.is_empty() {
                    &mut unknown
                } else {
                    &mut others
                };
                oldest.remove(0);
            }
            if stream.set_nonblocking(true).is_ok() {
                unknown.push(stream);
            }
        }
        for stream in std::mem::take(&mut unknown) {
            match opening(&stream) {
                Opening::AsksLive => answer(stream),
                Opening::Other => others.push(stream),
                Opening::Unknown => unknown.push(stream),
                Opening::Closed => {}
            }
        }
        std::thread::park_timeout(PAUSE);
    }
    others.append(&mut unknown);
    others
}

fn opening(stream: &TcpStream) -> Opening {
    let mut bytes = [0u8; ASKS_LIVE.len()];
    match stream.peek(&mut bytes) {
        Ok(0) => Opening::Closed,
        Ok(read) if !ASKS_LIVE.starts_with(&bytes[..read]) => Opening::Other,
        Ok(read) if read == ASKS_LIVE.len() => Opening::AsksLive,
        Ok(_) => Opening::Unknown,
        Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {
            Opening::Unknown
        }
        Err(_) => Opening::Closed,
    }
}

/// The request is small and the socket new, so neither call waits.
fn answer(mut stream: TcpStream) {
    let mut request = [0u8; 8192];
    let _ = stream.read(&mut request);
    let _ = stream.write_all(ANSWER);
    let _ = stream.shutdown(std::net::Shutdown::Write);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_answer_has_the_length_it_says() {
        let text = std::str::from_utf8(ANSWER).expect("text");
        let (head, body) = text.split_once("\r\n\r\n").expect("body");
        assert!(
            head.contains(&format!("content-length: {}\r\n", body.len())),
            "{head}"
        );
    }

    #[test]
    fn it_answers_the_check_after_more_connections_than_it_keeps() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let port = StartingPort::answer(&listener).expect("start");
        for _ in 0..MOST_CONNECTIONS + 20 {
            let mut gave_up = TcpStream::connect(address).expect("connect");
            gave_up
                .write_all(b"GET /health/ready HTTP/1.1\r\n\r\n")
                .expect("write");
        }
        let mut check = TcpStream::connect(address).expect("connect");
        check.write_all(ASKS_LIVE).expect("write");
        check
            .set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        let mut start = [0u8; 12];
        check.read_exact(&mut start).expect("answer");
        assert_eq!(&start, b"HTTP/1.1 200");
        assert!(port.finish().len() <= MOST_CONNECTIONS);
    }

    /// Only `/health/live` may say yes: a load balancer must not send requests
    /// before the server is ready.
    #[test]
    fn questions_whether_it_is_ready_get_no_answer_yet() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let port = StartingPort::answer(&listener).expect("start");
        for path in [
            "/health",
            "/health/ready",
            "/health/startup",
            "/health/live/x",
        ] {
            let mut stream = TcpStream::connect(address).expect("connect");
            write!(stream, "GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").expect("write");
            stream.set_read_timeout(Some(PAUSE * 6)).expect("timeout");
            let error = stream.read(&mut [0u8; 1]).expect_err(path);
            assert!(
                matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
                "{path}: {error}"
            );
        }
        assert_eq!(port.finish().len(), 4);
    }

    #[test]
    fn it_answers_the_check_and_keeps_every_other_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let port = StartingPort::answer(&listener).expect("start");

        let mut silent = TcpStream::connect(address).expect("connect");
        let mut query = TcpStream::connect(address).expect("connect");
        query.write_all(b"POST /query HTTP/1.1\r\n").expect("write");
        let mut check = TcpStream::connect(address).expect("connect");
        check.write_all(&ASKS_LIVE[..9]).expect("write");
        std::thread::sleep(PAUSE * 3);
        check.write_all(&ASKS_LIVE[9..]).expect("write");
        check.write_all(b"HTTP/1.1\r\n\r\n").expect("write");
        let mut answer = String::new();
        check
            .set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        check.read_to_string(&mut answer).expect("answer");
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
        assert!(answer.ends_with(r#""phase":"starting"}"#), "{answer}");

        let mut kept = port.finish();
        assert_eq!(kept.len(), 2);
        silent.write_all(b"later").expect("write");
        let mut openings: Vec<String> = kept
            .iter_mut()
            .map(|stream| {
                stream.set_nonblocking(false).expect("blocking");
                let mut bytes = [0u8; 5];
                stream.read_exact(&mut bytes).expect("nothing was read");
                String::from_utf8(bytes.to_vec()).expect("text")
            })
            .collect();
        openings.sort();
        assert_eq!(openings, ["POST ", "later"]);

        // The server takes over the same port.
        listener.set_nonblocking(false).expect("blocking");
        let _late = TcpStream::connect(address).expect("connect");
        listener.accept().expect("accept");
    }

    #[test]
    fn a_failed_start_gives_the_port_back() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let port = StartingPort::answer(&listener).expect("start");
        drop(listener);
        drop(port);
        TcpListener::bind(address).expect("the port is free");
    }
}
