use super::{
    invalid, valid_link, valid_segment, Datagram, StreamIdentity, Transport, DATA, HEADER,
    MAX_MESSAGE, MAX_PACKET,
};
use std::collections::HashMap;
use std::io::{self, Error, ErrorKind};
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::thread;
use std::time::{Duration, Instant};

pub const MAX_UDP_PEERS: usize = 32;
const POLL: Duration = Duration::from_millis(50);

pub struct UdpPeer {
    source: SocketAddr,
    identity: StreamIdentity,
    key: [u8; 32],
    mtu: usize,
}

impl UdpPeer {
    pub fn new(
        source: SocketAddr,
        identity: StreamIdentity,
        key: [u8; 32],
        mtu: usize,
    ) -> io::Result<Self> {
        if source.port() == 0
            || source.ip().is_unspecified()
            || source.ip().is_multicast()
            || matches!(source.ip(), IpAddr::V4(ip) if ip.is_broadcast())
            || identity.validate().is_err()
            || !valid_segment(&identity.device)
            || !valid_segment(&identity.stream)
            || !valid_link(&key, mtu)
        {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid UDP peer"));
        }
        Ok(Self {
            source,
            identity,
            key,
            mtu,
        })
    }
}

pub struct UdpGateway {
    socket: UdpSocket,
    peers: Vec<UdpPeer>,
    timeout: Duration,
}

impl UdpGateway {
    pub fn bind(bind: SocketAddr, peers: Vec<UdpPeer>, timeout: Duration) -> io::Result<Self> {
        if !(1..=MAX_UDP_PEERS).contains(&peers.len())
            || timeout.is_zero()
            || Instant::now().checked_add(timeout).is_none()
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid peer count or timeout",
            ));
        }
        for (i, peer) in peers.iter().enumerate() {
            if peer.source.is_ipv4() != bind.is_ipv4()
                || peers[..i].iter().any(|p| {
                    p.source == peer.source || p.key == peer.key || p.identity == peer.identity
                })
            {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    "UDP peers must match the bind address family and have unique sources, keys and streams",
                ));
            }
        }
        let socket = UdpSocket::bind(bind)?;
        socket.set_read_timeout(Some(POLL))?;
        socket.set_write_timeout(Some(timeout.min(POLL)))?;
        Ok(Self {
            socket,
            peers,
            timeout,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub fn serve_until(
        self,
        stop: &AtomicBool,
        post: impl Fn(&StreamIdentity, &str, &[u8], &mut [u8]) -> io::Result<(u16, usize)> + Sync,
    ) -> io::Result<()> {
        let socket = &self.socket;
        let post = &post;
        thread::scope(|scope| {
            let mut routes = HashMap::with_capacity(self.peers.len());
            for peer in self.peers {
                let capacity = 2 * MAX_MESSAGE.div_ceil(peer.mtu - HEADER);
                let (sender, inbox) = sync_channel(capacity);
                routes.insert(
                    peer.source,
                    Route {
                        mtu: peer.mtu,
                        sender,
                    },
                );
                let link = PeerLink {
                    socket,
                    source: peer.source,
                    inbox,
                    first: None,
                };
                let mut transport = Transport::new(link, peer.key, peer.mtu, self.timeout)?;
                thread::Builder::new().spawn_scoped(scope, move || {
                    while let Ok(first) = transport.link.inbox.recv() {
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        transport.link.first = Some(first);
                        let _ = transport.serve_once(&peer.identity, |path, body, reply| {
                            post(&peer.identity, path, body, reply)
                        });
                    }
                })?;
            }
            dispatch(socket, &routes, stop)
        })
    }
}

struct Route {
    mtu: usize,
    sender: SyncSender<Box<[u8]>>,
}

fn dispatch(
    socket: &UdpSocket,
    routes: &HashMap<SocketAddr, Route>,
    stop: &AtomicBool,
) -> io::Result<()> {
    let mut buf = [0; MAX_PACKET + 1];
    while !stop.load(Ordering::Acquire) {
        let (n, source) = match socket.recv_from(&mut buf) {
            Ok(packet) => packet,
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock
                        | ErrorKind::TimedOut
                        | ErrorKind::Interrupted
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionRefused
                        | ErrorKind::HostUnreachable
                        | ErrorKind::NetworkUnreachable
                ) =>
            {
                continue
            }
            #[cfg(windows)]
            Err(e) if e.raw_os_error() == Some(10040) => continue,
            Err(e) => return Err(e),
        };
        let Some(route) = routes.get(&source) else {
            continue;
        };
        if n > HEADER && n <= route.mtu && buf[0] == DATA {
            let _ = route.sender.try_send(Box::from(&buf[..n]));
        }
    }
    Ok(())
}

struct PeerLink<'a> {
    socket: &'a UdpSocket,
    source: SocketAddr,
    inbox: Receiver<Box<[u8]>>,
    first: Option<Box<[u8]>>,
}

impl Datagram for PeerLink<'_> {
    fn send(&mut self, packet: &[u8], _: Duration) -> io::Result<()> {
        if self.socket.send_to(packet, self.source)? != packet.len() {
            return Err(ErrorKind::WriteZero.into());
        }
        Ok(())
    }

    fn receive(&mut self, packet: &mut [u8], timeout: Duration) -> io::Result<usize> {
        let bytes = match self.first.take() {
            Some(bytes) => bytes,
            None => self.inbox.recv_timeout(timeout).map_err(|e| match e {
                RecvTimeoutError::Timeout => ErrorKind::TimedOut,
                RecvTimeoutError::Disconnected => ErrorKind::BrokenPipe,
            })?,
        };
        packet
            .get_mut(..bytes.len())
            .ok_or_else(invalid)?
            .copy_from_slice(&bytes);
        Ok(bytes.len())
    }
}
