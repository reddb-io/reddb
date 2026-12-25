//! A port for a server that opens it itself, mostly a server in another process.
//!
//! Prefer to bind the listener in the test and to hand it to the server. Where
//! that isn't possible, don't bind port 0 and close the socket again: the
//! system may give the same port to the next socket that asks for one.

use std::hash::{BuildHasher, RandomState};
use std::net::{Ipv4Addr, TcpListener, UdpSocket};
use std::sync::Mutex;

/// Below the ports that the system gives out for port 0 and for outgoing
/// connections: from 32768 on Linux, from 49152 on macOS and Windows.
const FIRST: u16 = 20_000;
const COUNT: u16 = 12_000;

/// A TCP port on 127.0.0.1 that nobody listens on. It stays reserved until this
/// process ends: a UDP socket with the same number keeps other tests away from
/// it, and the server can still open the TCP port, also a second time.
pub fn free_port() -> u16 {
    static RESERVED: Mutex<Vec<UdpSocket>> = Mutex::new(Vec::new());

    let start = (RandomState::new().hash_one(()) % u64::from(COUNT)) as u16;
    for step in 0..COUNT {
        let port = FIRST + (start + step) % COUNT;
        let Ok(reserved) = UdpSocket::bind((Ipv4Addr::LOCALHOST, port)) else {
            continue;
        };
        if TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok() {
            RESERVED.lock().unwrap().push(reserved);
            return port;
        }
    }
    panic!("no free port from {FIRST} on");
}
