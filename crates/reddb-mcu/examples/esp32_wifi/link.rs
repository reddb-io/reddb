use reddb_mcu::transport::Datagram;
use std::io::{self, ErrorKind};
use std::time::Duration;

unsafe extern "C" {
    fn reddb_wifi_open() -> u32;
    fn reddb_wifi_close(session: u32);
    fn reddb_wifi_send(session: u32, data: *const u8, len: usize, timeout_ms: u32) -> i32;
    fn reddb_wifi_receive(session: u32, out: *mut u8, capacity: usize, timeout_ms: u32) -> i32;
}

fn millis(timeout: Duration) -> u32 {
    timeout.as_millis().try_into().unwrap_or(u32::MAX)
}

fn count(n: i32) -> io::Result<usize> {
    match n {
        0 => Err(ErrorKind::TimedOut.into()),
        -2 => Err(ErrorKind::InvalidData.into()),
        _ => usize::try_from(n).map_err(|_| ErrorKind::NotConnected.into()),
    }
}

struct Session(u32);

impl Drop for Session {
    fn drop(&mut self) {
        unsafe { reddb_wifi_close(self.0) };
    }
}

impl Datagram for Session {
    fn send(&mut self, packet: &[u8], wait: Duration) -> io::Result<()> {
        let n = unsafe { reddb_wifi_send(self.0, packet.as_ptr(), packet.len(), millis(wait)) };
        if count(n)? != packet.len() {
            return Err(ErrorKind::WriteZero.into());
        }
        Ok(())
    }

    fn receive(&mut self, out: &mut [u8], wait: Duration) -> io::Result<usize> {
        let n = unsafe { reddb_wifi_receive(self.0, out.as_mut_ptr(), out.len(), millis(wait)) };
        count(n)
    }
}

pub unsafe fn link() -> io::Result<impl Datagram> {
    match unsafe { reddb_wifi_open() } {
        0 => Err(ErrorKind::NotConnected.into()),
        session => Ok(Session(session)),
    }
}
