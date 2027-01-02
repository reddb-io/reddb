use super::{key, Result, StreamIdentity, Upstream, EXCHANGE_TIMEOUT};
use reddb_mcu::transport::{UdpGateway, UdpPeer, MAX_UDP_PEERS};
use std::io::{self, BufRead, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

const MAX_CONFIG_BYTES: u64 = 64 * 1024;
const USAGE: &str = "expected gateway-many BIND URL PEERS_FILE [--stop-on-stdin]";

pub(super) fn run(args: &[String]) -> Result<()> {
    let [bind, url, file, options @ ..] = args else {
        return Err(USAGE.into());
    };
    let interactive = match options {
        [] => false,
        [flag] if flag == "--stop-on-stdin" => true,
        _ => return Err(USAGE.into()),
    };
    let upstream = Upstream::new(url)?;
    let peers = read_peers(std::fs::File::open(file)?, key)?;
    let gateway = UdpGateway::bind(bind.parse()?, peers, EXCHANGE_TIMEOUT)?;
    eprintln!("gateway-many listening on {}", gateway.local_addr()?);
    let stop = Arc::new(AtomicBool::new(false));
    let mut watcher = None;
    if interactive {
        let stop = Arc::clone(&stop);
        watcher = Some(thread::Builder::new().spawn(move || {
            let result = io::stdin().lock().skip_until(b'\n');
            stop.store(true, Ordering::Release);
            result
        })?);
    }
    gateway.serve_until(&stop, |id, path, body, reply| {
        upstream.post(id, path, body, reply).inspect_err(|e| {
            eprintln!("upstream request failed ({:?})", e.kind());
        })
    })?;
    if let Some(watcher) = watcher {
        watcher.join().map_err(|_| "stdin worker failed")??;
    }
    Ok(())
}

fn read_peers(input: impl Read, lookup: impl Fn(&str) -> Result<[u8; 32]>) -> Result<Vec<UdpPeer>> {
    let mut text = String::new();
    let len = input.take(MAX_CONFIG_BYTES + 1).read_to_string(&mut text)?;
    if u64::try_from(len)? > MAX_CONFIG_BYTES {
        return Err("peer file exceeds 64 KiB".into());
    }
    let mut peers = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if peers.len() == MAX_UDP_PEERS {
            return Err(format!("maximum of {MAX_UDP_PEERS} UDP peers").into());
        }
        let peer =
            parse_peer(line, &lookup).map_err(|e| format!("peer line {}: {e}", index + 1))?;
        peers.push(peer);
    }
    if peers.is_empty() {
        return Err("expected at least one UDP peer".into());
    }
    Ok(peers)
}

fn parse_peer(line: &str, lookup: impl Fn(&str) -> Result<[u8; 32]>) -> Result<UdpPeer> {
    let fields = line.split_ascii_whitespace().take(8).collect::<Vec<_>>();
    let [source, mtu, tenant, device, stream, generation, key_env] = fields.as_slice() else {
        return Err("expected SOURCE MTU TENANT DEVICE STREAM GENERATION KEY_ENV".into());
    };
    if key_env.starts_with(|c: char| c.is_ascii_digit())
        || !key_env
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err("expected a key environment variable name".into());
    }
    let identity = StreamIdentity::new(*tenant, *device, *stream, generation.parse()?)?;
    Ok(UdpPeer::new(
        source.parse()?,
        identity,
        lookup(key_env)?,
        mtu.parse()?,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_a_bounded_list_of_named_credentials() {
        let config = b"# source MTU tenant device stream generation key_variable\r\n\
                       127.0.0.1:7202 1200 default pump telemetry 1 LINK_A\r\n\
                       \n127.0.0.1:7203 128 default well telemetry 2 LINK_B\n";
        let peers = read_peers(&config[..], |name| match name {
            "LINK_A" => Ok([1; 32]),
            "LINK_B" => Ok([2; 32]),
            _ => panic!("unexpected credential lookup"),
        })
        .expect("two peers");
        assert_eq!(peers.len(), 2);
        UdpGateway::bind(
            "127.0.0.1:0".parse().expect("local address"),
            peers,
            EXCHANGE_TIMEOUT,
        )
        .expect("valid bindings");

        for config in [
            "# empty\n",
            "127.0.0.1:7202 1200 default pump telemetry 1",
            "127.0.0.1:7202 1200 default pump telemetry 1 LINK_A extra",
            "127.0.0.1:7202 1200 default pump telemetry 1 bad-key",
            "127.0.0.1:7202 1200 default pump telemetry 1 123",
        ] {
            assert!(read_peers(config.as_bytes(), |_| panic!("unexpected lookup")).is_err());
        }
        let too_many =
            "127.0.0.1:7202 1200 default pump telemetry 1 LINK_A\n".repeat(MAX_UDP_PEERS + 1);
        assert!(read_peers(too_many.as_bytes(), |_| Ok([1; 32])).is_err());
        assert!(read_peers(io::repeat(b' '), |_| panic!("unexpected lookup")).is_err());
    }

    #[test]
    fn gateway_origins_allow_plain_http_only_on_literal_loopback() {
        for url in ["http://127.0.0.1:8080", "http://[::1]:8080/"] {
            assert!(Upstream::new(url).is_ok());
        }
        for url in [
            "http://localhost",
            "http://192.0.2.1",
            "http://127.0.0.1@192.0.2.1",
            "https://user@127.0.0.1",
            "http://127.0.0.1/path",
            "http://127.0.0.1/?query",
            "http://127.0.0.1/#fragment",
        ] {
            assert!(Upstream::new(url).is_err());
        }
    }
}
