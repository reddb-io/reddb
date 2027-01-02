use reddb_mcu::transport::{Datagram, Radio};
use std::io::{self, ErrorKind};
use std::time::Duration;

unsafe extern "C" {
    fn reddb_zigbee_send(data: *const u8, len: usize, timeout_ms: u32) -> i32;
    fn reddb_zigbee_receive(out: *mut u8, capacity: usize, timeout_ms: u32) -> i32;
}

fn millis(timeout: Duration) -> u32 {
    timeout.as_millis().try_into().unwrap_or(u32::MAX)
}

fn count(n: i32) -> io::Result<usize> {
    match n {
        0 => Err(ErrorKind::TimedOut.into()),
        _ => usize::try_from(n).map_err(|_| ErrorKind::NotConnected.into()),
    }
}

pub unsafe fn link() -> impl Datagram {
    Radio::new(
        |packet, wait| {
            let n = unsafe { reddb_zigbee_send(packet.as_ptr(), packet.len(), millis(wait)) };
            if count(n)? != packet.len() {
                return Err(ErrorKind::WriteZero.into());
            }
            Ok(())
        },
        |out, wait| {
            let n = unsafe { reddb_zigbee_receive(out.as_mut_ptr(), out.len(), millis(wait)) };
            count(n)
        },
    )
}
