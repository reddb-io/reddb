use crate::edge::{
    queued_ack, valid_segment, Preparation, Progress, Sensor, StreamIdentity, MAX_BATCH_BYTES,
    MAX_BATCH_RECORDS, MAX_REPLY_BYTES,
};
use crate::file::{edge_journal::EdgeJournalError, VfsFile};
use aes_gcm::{
    aead::{Aead, KeyInit, Payload},
    Aes256Gcm, Nonce,
};
use reddb_wire::edge_sync::{
    decode_custody_receipt, decode_custody_receipt_json, decode_sync_batch, encode_custody_receipt,
    encode_custody_receipt_json, encode_sync_batch, encode_sync_batch_json, SyncBatch,
};
use std::io::{self, Error, ErrorKind};
use std::net::UdpSocket;
use std::time::{Duration, Instant};

mod gateway;
pub use gateway::{UdpGateway, UdpPeer, MAX_UDP_PEERS};

const DATA: u8 = 0xd1;
const REPLY: u8 = 0xe1;
const HEADER: usize = 9;
const MAX_PACKET: usize = 1200;
const MAX_MESSAGE: usize = 2048;
const NONCE: usize = 12;
const QUEUED: &[u8] = br#"{"status":"queued","authorizes_eviction":false}"#;

pub trait Datagram {
    fn send(&mut self, packet: &[u8], timeout: Duration) -> io::Result<()>;
    fn receive(&mut self, packet: &mut [u8], timeout: Duration) -> io::Result<usize>;
}

pub struct UdpLink(UdpSocket);

impl UdpLink {
    pub fn new(socket: UdpSocket) -> io::Result<Self> {
        socket.peer_addr()?;
        socket.set_nonblocking(false)?;
        Ok(Self(socket))
    }
}

impl Datagram for UdpLink {
    fn send(&mut self, packet: &[u8], timeout: Duration) -> io::Result<()> {
        self.0.set_write_timeout(Some(timeout))?;
        if self.0.send(packet)? != packet.len() {
            return Err(Error::from(ErrorKind::WriteZero));
        }
        Ok(())
    }

    fn receive(&mut self, packet: &mut [u8], timeout: Duration) -> io::Result<usize> {
        self.0.set_read_timeout(Some(timeout))?;
        self.0.recv(packet)
    }
}

pub struct Radio<S, R> {
    send: S,
    receive: R,
}

impl<S, R> Radio<S, R>
where
    S: FnMut(&[u8], Duration) -> io::Result<()>,
    R: FnMut(&mut [u8], Duration) -> io::Result<usize>,
{
    pub fn new(send: S, receive: R) -> Self {
        Self { send, receive }
    }
}

impl<S, R> Datagram for Radio<S, R>
where
    S: FnMut(&[u8], Duration) -> io::Result<()>,
    R: FnMut(&mut [u8], Duration) -> io::Result<usize>,
{
    fn send(&mut self, packet: &[u8], timeout: Duration) -> io::Result<()> {
        (self.send)(packet, timeout)
    }

    fn receive(&mut self, packet: &mut [u8], timeout: Duration) -> io::Result<usize> {
        (self.receive)(packet, timeout)
    }
}

pub struct Transport<L> {
    link: L,
    cipher: Aes256Gcm,
    mtu: usize,
    timeout: Duration,
}

struct Assembly {
    id: [u8; 4],
    message: Vec<u8>,
    seen: Vec<bool>,
    missing: usize,
}

impl Assembly {
    fn new(id: [u8; 4], total: usize, chunk: usize) -> Self {
        Self {
            id,
            message: vec![0; total],
            seen: vec![false; total.div_ceil(chunk)],
            missing: total,
        }
    }

    fn insert(&mut self, total: usize, offset: usize, chunk: usize, data: &[u8]) -> io::Result<()> {
        if total != self.message.len() {
            return Err(invalid());
        }
        let target = &mut self.message[offset..offset + data.len()];
        if self.seen[offset / chunk] {
            if target != data {
                return Err(invalid());
            }
        } else {
            target.copy_from_slice(data);
            self.seen[offset / chunk] = true;
            self.missing -= data.len();
        }
        Ok(())
    }
}

fn invalid() -> Error {
    Error::new(ErrorKind::InvalidData, "invalid sensor datagram")
}

fn context(request: Option<&[u8; NONCE]>) -> Vec<u8> {
    match request {
        None => b"RedDB-Edge-v1-request".to_vec(),
        Some(id) => [b"RedDB-Edge-v1-response".as_slice(), id].concat(),
    }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|t| !t.is_zero())
        .ok_or_else(|| Error::from(ErrorKind::TimedOut))
}

fn validate(batch: &SyncBatch) -> io::Result<()> {
    if batch.records.len() > MAX_BATCH_RECORDS
        || batch
            .records
            .iter()
            .try_fold(MAX_BATCH_BYTES, |left, r| left.checked_sub(r.payload.len()))
            .is_none()
    {
        return Err(invalid());
    }
    Ok(())
}

fn valid_link(key: &[u8; 32], mtu: usize) -> bool {
    (20..=MAX_PACKET).contains(&mtu) && *key != [0; 32]
}

impl<L: Datagram> Transport<L> {
    pub fn new(link: L, key: [u8; 32], mtu: usize, timeout: Duration) -> io::Result<Self> {
        if !valid_link(&key, mtu) || timeout.is_zero() {
            return Err(Error::from(ErrorKind::InvalidInput));
        }
        Ok(Self {
            link,
            mtu,
            timeout,
            cipher: Aes256Gcm::new_from_slice(&key).map_err(|_| invalid())?,
        })
    }

    pub fn into_inner(self) -> L {
        self.link
    }

    fn deadline(&self) -> io::Result<Instant> {
        Instant::now()
            .checked_add(self.timeout)
            .ok_or_else(|| Error::from(ErrorKind::InvalidInput))
    }

    fn send_message(
        &mut self,
        data: &[u8],
        request: Option<&[u8; NONCE]>,
        deadline: Instant,
    ) -> io::Result<[u8; NONCE]> {
        let mut nonce = [0u8; NONCE];
        getrandom::fill(&mut nonce)
            .map_err(|_| Error::other("sensor transport needs fresh randomness"))?;
        let aad = context(request);
        let mut message = Vec::with_capacity(NONCE + data.len() + 16);
        message.extend_from_slice(&nonce);
        let payload = Payload {
            msg: data,
            aad: &aad,
        };
        message.extend(
            self.cipher
                .encrypt(&Nonce::from(nonce), payload)
                .map_err(|_| invalid())?,
        );
        if message.len() > MAX_MESSAGE {
            return Err(invalid());
        }
        let mut packet = [0; MAX_PACKET];
        packet[0] = if request.is_some() { REPLY } else { DATA };
        packet[1..5].copy_from_slice(&request.unwrap_or(&nonce)[..4]);
        packet[5..7].copy_from_slice(
            &u16::try_from(message.len())
                .map_err(|_| invalid())?
                .to_be_bytes(),
        );
        let chunk = self.mtu - HEADER;
        for (i, part) in message.chunks(chunk).enumerate() {
            packet[7..9].copy_from_slice(
                &u16::try_from(i * chunk)
                    .map_err(|_| invalid())?
                    .to_be_bytes(),
            );
            packet[HEADER..HEADER + part.len()].copy_from_slice(part);
            self.link
                .send(&packet[..HEADER + part.len()], remaining(deadline)?)?;
        }
        Ok(nonce)
    }

    fn receive_message(
        &mut self,
        request: Option<&[u8; NONCE]>,
        deadline: Instant,
    ) -> io::Result<([u8; NONCE], Vec<u8>)> {
        let mut packet = [0; MAX_PACKET + 1];
        let mut active: Option<Assembly> = None;
        let mut previous: Option<Assembly> = None;
        let chunk = self.mtu - HEADER;
        let direction = if request.is_some() { REPLY } else { DATA };
        let completed = loop {
            let n = self
                .link
                .receive(&mut packet[..=self.mtu], remaining(deadline)?)?;
            remaining(deadline)?;
            if n <= HEADER || n > self.mtu {
                return Err(invalid());
            }
            if packet[0] != direction || request.is_some_and(|r| packet[1..5] != r[..4]) {
                continue;
            }
            let total = usize::from(u16::from_be_bytes([packet[5], packet[6]]));
            let offset = usize::from(u16::from_be_bytes([packet[7], packet[8]]));
            if !(NONCE + 16..=MAX_MESSAGE).contains(&total)
                || offset >= total
                || offset % chunk != 0
                || n - HEADER != (total - offset).min(chunk)
            {
                return Err(invalid());
            }
            let id = [packet[1], packet[2], packet[3], packet[4]];
            if active.as_ref().is_none_or(|a| a.id != id) {
                if previous.as_ref().is_some_and(|a| a.id == id) {
                    std::mem::swap(&mut active, &mut previous);
                } else {
                    previous = active.replace(Assembly::new(id, total, chunk));
                }
            }
            let assembly = active.as_mut().ok_or_else(invalid)?;
            assembly.insert(total, offset, chunk, &packet[HEADER..n])?;
            if assembly.missing == 0 {
                break active.ok_or_else(invalid)?;
            }
        };
        let message = completed.message;
        let mut nonce = [0u8; NONCE];
        nonce.copy_from_slice(&message[..NONCE]);
        let aad = context(request);
        if request.is_none() && nonce[..4] != completed.id {
            return Err(invalid());
        }
        let payload = Payload {
            msg: &message[NONCE..],
            aad: &aad,
        };
        let body = self
            .cipher
            .decrypt(&Nonce::from(nonce), payload)
            .map_err(|_| invalid())?;
        Ok((nonce, body))
    }

    fn exchange(&mut self, data: &[u8], reply: &mut [u8]) -> io::Result<(u16, usize)> {
        let deadline = self.deadline()?;
        let nonce = self.send_message(data, None, deadline)?;
        let (_, bytes) = self.receive_message(Some(&nonce), deadline)?;
        let (code, body) = bytes.split_at_checked(2).ok_or_else(invalid)?;
        let status = u16::from_be_bytes([code[0], code[1]]);
        let result = match status {
            200 => {
                let receipt = decode_custody_receipt(body).map_err(|_| invalid())?;
                encode_custody_receipt_json(&receipt).map_err(|_| invalid())?
            }
            202 if body.is_empty() => QUEUED.to_vec(),
            400..=599 if body.is_empty() => Vec::new(),
            _ => return Err(invalid()),
        };
        reply
            .get_mut(..result.len())
            .ok_or_else(invalid)?
            .copy_from_slice(&result);
        Ok((status, result.len()))
    }

    pub fn sync<F: VfsFile>(
        &mut self,
        sensor: &mut Sensor<F>,
        now_ms: u64,
        connected: bool,
        reply: &mut [u8; MAX_REPLY_BYTES],
    ) -> Result<Progress, EdgeJournalError> {
        let upload = match sensor.prepare_encoded(now_ms, connected, encode_sync_batch)? {
            Preparation::Progress(progress) => return Ok(progress),
            Preparation::Ready(upload) => upload,
        };
        let response = self
            .exchange(upload.body(), reply)
            .map(|(status, n)| (status, &reply[..n]));
        sensor.finish_upload(now_ms, upload, response)
    }

    pub fn sync_shared<F: VfsFile>(
        &mut self,
        sensor: &std::sync::Mutex<Sensor<F>>,
        now_ms: u64,
        connected: bool,
        reply: &mut [u8; MAX_REPLY_BYTES],
    ) -> Result<Progress, EdgeJournalError> {
        let lock = || sensor.lock().map_err(|_| EdgeJournalError::LockPoisoned);
        let start = Instant::now();
        let prepared = lock()?.prepare_encoded(now_ms, connected, encode_sync_batch)?;
        let upload = match prepared {
            Preparation::Progress(progress) => return Ok(progress),
            Preparation::Ready(upload) => upload,
        };
        let response = self
            .exchange(upload.body(), reply)
            .map(|(status, n)| (status, &reply[..n]));
        let mut sensor = lock()?;
        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        sensor.finish_upload(now_ms.saturating_add(elapsed), upload, response)
    }

    pub fn serve_once(
        &mut self,
        expected: &StreamIdentity,
        post: impl FnOnce(&str, &[u8], &mut [u8]) -> io::Result<(u16, usize)>,
    ) -> io::Result<()> {
        let deadline = self.deadline()?;
        let (request, data) = self.receive_message(None, deadline)?;
        let batch = decode_sync_batch(&data).map_err(|_| invalid())?;
        validate(&batch)?;
        if &batch.stream != expected
            || !valid_segment(&expected.device)
            || !valid_segment(&expected.stream)
        {
            return Err(Error::from(ErrorKind::PermissionDenied));
        }
        let path = format!(
            "/v1/edge/streams/{}/{}/batches?receipt=required",
            expected.device, expected.stream
        );
        let json = encode_sync_batch_json(&batch).map_err(|_| invalid())?;
        let mut reply = [0u8; MAX_REPLY_BYTES];
        let deadline = self.deadline()?;
        let (status, n) = post(&path, &json, &mut reply)?;
        let body = reply.get(..n).ok_or_else(invalid)?;
        let mut response = status.to_be_bytes().to_vec();
        match status {
            200 => {
                let receipt = decode_custody_receipt_json(body).map_err(|_| invalid())?;
                if &receipt.payload.stream != expected {
                    return Err(invalid());
                }
                response.extend(encode_custody_receipt(&receipt).map_err(|_| invalid())?);
            }
            202 if queued_ack(body) => {}
            400..=599 => {}
            _ => return Err(invalid()),
        }
        self.send_message(&response, Some(&request), deadline)?;
        Ok(())
    }
}
