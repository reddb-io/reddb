use reddb_mcu::transport::{Datagram, Radio};
use std::io::{self, ErrorKind};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::time::{Duration, Instant};

struct Notification {
    packet: Vec<u8>,
    deadline: Instant,
    done: SyncSender<io::Result<()>>,
}

pub struct Host {
    session: u32,
    mtu: usize,
    outgoing: Receiver<Notification>,
    incoming: SyncSender<Vec<u8>>,
}

impl Host {
    pub fn receive(&self, session: u32, packet: &[u8]) -> bool {
        session == self.session
            && !packet.is_empty()
            && packet.len() <= self.mtu
            && self.incoming.try_send(packet.to_vec()).is_ok()
    }

    pub fn pump(&self, notify: impl FnOnce(u32, &[u8]) -> io::Result<()>) -> bool {
        let Ok(tx) = self.outgoing.try_recv() else {
            return false;
        };
        let result = if Instant::now() < tx.deadline {
            notify(self.session, &tx.packet)
        } else {
            Err(ErrorKind::TimedOut.into())
        };
        let _ = tx.done.try_send(result);
        true
    }
}

pub fn pair(session: u32, mtu: usize) -> io::Result<(Host, impl Datagram)> {
    if session == 0 || !(20..=512).contains(&mtu) {
        return Err(ErrorKind::InvalidInput.into());
    }
    let (tx, outgoing) = sync_channel(1);
    let (incoming, rx) = sync_channel::<Vec<u8>>(4);
    let host = Host {
        session,
        mtu,
        outgoing,
        incoming,
    };
    let link = Radio::new(
        move |packet: &[u8], timeout: Duration| {
            if packet.is_empty() || packet.len() > mtu {
                return Err(ErrorKind::InvalidInput.into());
            }
            let deadline = Instant::now()
                .checked_add(timeout)
                .ok_or(ErrorKind::InvalidInput)?;
            let (done, completion) = sync_channel(1);
            tx.try_send(Notification {
                packet: packet.to_vec(),
                deadline,
                done,
            })
            .map_err(|_| ErrorKind::WouldBlock)?;
            completion
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|_| ErrorKind::TimedOut)?
        },
        move |out: &mut [u8], timeout: Duration| {
            let packet = rx.recv_timeout(timeout).map_err(|_| ErrorKind::TimedOut)?;
            out.get_mut(..packet.len())
                .ok_or(ErrorKind::InvalidData)?
                .copy_from_slice(&packet);
            Ok(packet.len())
        },
    );
    Ok((host, link))
}
