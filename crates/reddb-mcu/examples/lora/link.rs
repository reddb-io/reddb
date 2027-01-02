use reddb_mcu::transport::{Datagram, Radio};
use std::ffi::c_void;
use std::io::ErrorKind;
use std::ptr::NonNull;
use std::time::Duration;

unsafe extern "C" {
    fn reddb_lora_enqueue(p: *mut c_void, data: *const u8, len: usize) -> i32;
    fn reddb_lora_flush(p: *mut c_void) -> i32;
    fn reddb_lora_cancel(p: *mut c_void) -> i32;
    fn reddb_lora_receive(p: *mut c_void, out: *mut u8, cap: usize, n: *mut usize, ms: u16) -> i32;
}

pub unsafe fn link(
    radio: NonNull<c_void>,
    worst_case_send: Duration,
    receive_overhead: Duration,
) -> impl Datagram {
    Radio::new(
        move |packet, wait| {
            if worst_case_send.is_zero() || wait < worst_case_send {
                return Err(ErrorKind::TimedOut.into());
            }
            let p = radio.as_ptr();
            if unsafe { reddb_lora_enqueue(p, packet.as_ptr(), packet.len()) } != 0
                || unsafe { reddb_lora_flush(p) } != 0
            {
                unsafe { reddb_lora_cancel(p) };
                return Err(ErrorKind::WouldBlock.into());
            }
            Ok(())
        },
        move |out, wait| {
            let ms = wait
                .saturating_sub(receive_overhead)
                .as_millis()
                .try_into()
                .unwrap_or(u16::MAX);
            let mut n = 0;
            if receive_overhead.is_zero()
                || ms < 2
                || unsafe {
                    reddb_lora_receive(radio.as_ptr(), out.as_mut_ptr(), out.len(), &mut n, ms)
                } != 0
            {
                return Err(ErrorKind::TimedOut.into());
            }
            Ok(n)
        },
    )
}
