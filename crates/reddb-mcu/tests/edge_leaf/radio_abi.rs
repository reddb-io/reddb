use super::{lora_link, zigbee_link, Radio};
use reddb_mcu::transport::Datagram;
use std::cell::RefCell;
use std::ffi::c_void;
use std::io::ErrorKind;
use std::ptr::NonNull;
use std::sync::mpsc::{channel, sync_channel, Receiver, Sender};
use std::time::Duration;

const LORA_SIZE: i32 = 2;
const LORA_FULL: i32 = 3;
const LORA_EMPTY: i32 = 4;
const LORA_DEFERRED: i32 = 5;
const RADIO_RX_TIMEOUT: i32 = -6;

pub(super) struct Board {
    mtu: usize,
    uplink: Sender<Vec<u8>>,
    downlink: Receiver<Vec<u8>>,
    pending: Option<Vec<u8>>,
    defer: bool,
    flushes: usize,
    cancellations: usize,
    send_ms: u32,
    receive_ms: Vec<u32>,
}

pub(super) fn pair(mtu: usize) -> (Board, impl Datagram + Send) {
    let (uplink, requests) = channel::<Vec<u8>>();
    let (replies, downlink) = sync_channel(4);
    let board = Board {
        mtu,
        uplink,
        downlink,
        pending: None,
        defer: false,
        flushes: 0,
        cancellations: 0,
        send_ms: 0,
        receive_ms: Vec::new(),
    };
    let peer = Radio::new(
        move |packet, _| {
            replies
                .try_send(packet.to_vec())
                .map_err(|_| ErrorKind::WouldBlock.into())
        },
        move |out, wait| {
            let frame = requests
                .recv_timeout(wait)
                .map_err(|_| ErrorKind::TimedOut)?;
            out.get_mut(..frame.len())
                .ok_or(ErrorKind::InvalidData)?
                .copy_from_slice(&frame);
            Ok(frame.len())
        },
    );
    (board, peer)
}

impl Board {
    unsafe fn receive(&mut self, out: *mut u8, cap: usize, ms: u32) -> i32 {
        self.receive_ms.push(ms);
        if ms == 0 {
            return 0;
        }
        let Ok(frame) = self.downlink.recv_timeout(Duration::from_millis(ms.into())) else {
            return 0;
        };
        if frame.is_empty() || frame.len() > cap || frame.len() > self.mtu {
            return -1;
        }
        unsafe { out.copy_from_nonoverlapping(frame.as_ptr(), frame.len()) };
        i32::try_from(frame.len()).unwrap_or(-1)
    }
}

thread_local! {
    static ZIGBEE: RefCell<Option<Board>> = const { RefCell::new(None) };
    static WIFI: RefCell<(u32, Option<Board>)> = const { RefCell::new((0, None)) };
    static NEXT_SEND: RefCell<Option<i32>> = const { RefCell::new(None) };
}

pub(super) fn wifi(board: Board) -> impl Datagram {
    WIFI.with_borrow_mut(|(generation, slot)| {
        *generation += 1;
        *slot = Some(board);
    });
    unsafe { super::wifi_link::link().expect("Wi-Fi session") }
}

#[no_mangle]
extern "C" fn reddb_wifi_open() -> u32 {
    WIFI.with_borrow(|(generation, slot)| if slot.is_some() { *generation } else { 0 })
}

#[no_mangle]
extern "C" fn reddb_wifi_close(session: u32) {
    WIFI.with_borrow_mut(|(generation, slot)| {
        if session == *generation {
            *slot = None;
        }
    });
}

#[no_mangle]
unsafe extern "C" fn reddb_wifi_send(session: u32, data: *const u8, n: usize, ms: u32) -> i32 {
    WIFI.with_borrow_mut(|(generation, slot)| {
        let Some(board) = slot else { return -1 };
        if session != *generation || n == 0 || n > board.mtu {
            return -1;
        }
        board.send_ms = ms;
        if ms == 0 {
            return 0;
        }
        if let Some(result) = NEXT_SEND.take() {
            return result;
        }
        let packet = unsafe { std::slice::from_raw_parts(data, n) };
        if board.uplink.send(packet.to_vec()).is_err() {
            return -1;
        }
        i32::try_from(n).unwrap_or(-1)
    })
}

#[no_mangle]
unsafe extern "C" fn reddb_wifi_receive(session: u32, out: *mut u8, cap: usize, ms: u32) -> i32 {
    WIFI.with_borrow_mut(|(generation, slot)| match slot {
        Some(board) if *generation == session => unsafe { board.receive(out, cap, ms) },
        _ => -1,
    })
}

pub(super) fn zigbee(board: Board) -> impl Datagram {
    ZIGBEE.replace(Some(board));
    unsafe { zigbee_link::link() }
}

#[test]
fn wifi_reports_deadlines_and_closes_only_its_own_session() {
    let (board, _peer) = pair(32);
    let mut radio = wifi(board);
    let err = radio
        .send(&[1, 2], Duration::from_micros(999))
        .expect_err("no complete tick");
    assert_eq!(err.kind(), ErrorKind::TimedOut);
    for (rc, expected) in [
        (1, ErrorKind::WriteZero),
        (-2, ErrorKind::InvalidData),
        (-1, ErrorKind::NotConnected),
    ] {
        NEXT_SEND.replace(Some(rc));
        assert_eq!(
            radio
                .send(&[1, 2], Duration::from_millis(19))
                .expect_err("send failed")
                .kind(),
            expected
        );
    }
    WIFI.with_borrow(|(_, slot)| assert_eq!(slot.as_ref().unwrap().send_ms, 19));
    let (new_board, _new_peer) = pair(32);
    let mut active = wifi(new_board);
    drop(radio);
    active
        .send(&[1, 2], Duration::from_millis(5))
        .expect("still active");
    drop(active);
    assert_eq!(reddb_wifi_open(), 0);
}

#[no_mangle]
unsafe extern "C" fn reddb_zigbee_send(data: *const u8, n: usize, ms: u32) -> i32 {
    ZIGBEE.with_borrow_mut(|state| {
        let Some(board) = state else { return -1 };
        board.send_ms = ms;
        if n == 0 || n > board.mtu {
            return -1;
        }
        if ms == 0 {
            return 0;
        }
        let packet = unsafe { std::slice::from_raw_parts(data, n) };
        if board.uplink.send(packet.to_vec()).is_err() {
            return -1;
        }
        i32::try_from(n).unwrap_or(-1)
    })
}

#[no_mangle]
unsafe extern "C" fn reddb_zigbee_receive(out: *mut u8, cap: usize, ms: u32) -> i32 {
    ZIGBEE.with_borrow_mut(|state| match state {
        Some(board) => unsafe { board.receive(out, cap, ms) },
        None => -1,
    })
}

#[no_mangle]
unsafe extern "C" fn reddb_lora_enqueue(p: *mut c_void, data: *const u8, n: usize) -> i32 {
    let board = unsafe { &mut *p.cast::<Board>() };
    if n == 0 || n > board.mtu {
        return LORA_SIZE;
    }
    if board.pending.is_some() {
        return LORA_FULL;
    }
    board.pending = Some(unsafe { std::slice::from_raw_parts(data, n) }.to_vec());
    0
}

#[no_mangle]
unsafe extern "C" fn reddb_lora_flush(p: *mut c_void) -> i32 {
    let board = unsafe { &mut *p.cast::<Board>() };
    board.flushes += 1;
    let Some(packet) = board.pending.as_ref() else {
        return LORA_EMPTY;
    };
    if board.defer {
        return LORA_DEFERRED;
    }
    if board.uplink.send(packet.clone()).is_err() {
        return -1;
    }
    board.pending = None;
    0
}

#[no_mangle]
unsafe extern "C" fn reddb_lora_cancel(p: *mut c_void) -> i32 {
    let board = unsafe { &mut *p.cast::<Board>() };
    if board.pending.take().is_none() {
        return LORA_EMPTY;
    }
    board.cancellations += 1;
    0
}

#[no_mangle]
unsafe extern "C" fn reddb_lora_receive(
    p: *mut c_void,
    out: *mut u8,
    cap: usize,
    n: *mut usize,
    ms: u16,
) -> i32 {
    let board = unsafe { &mut *p.cast::<Board>() };
    unsafe { *n = 0 };
    if cap < board.mtu {
        return LORA_SIZE;
    }
    let received = unsafe { board.receive(out, cap, ms.into()) };
    if received == 0 {
        return RADIO_RX_TIMEOUT;
    }
    let Ok(length) = usize::try_from(received) else {
        return LORA_SIZE;
    };
    unsafe { *n = length };
    0
}

#[test]
fn zigbee_forwards_remaining_time_and_lora_cancels_deferred_packets() {
    let budget = Duration::from_millis(30);
    let short = Duration::from_millis(1);
    let (board, _peer) = pair(20);
    let mut zigbee = zigbee(board);
    zigbee.send(&[0; 20], budget).expect("bounded send");
    assert_eq!(
        zigbee
            .receive(&mut [0; 21], short)
            .expect_err("expired")
            .kind(),
        ErrorKind::TimedOut
    );
    let board = ZIGBEE.take().expect("initialized Zigbee");
    assert_eq!(board.send_ms, 30);
    assert_eq!(board.receive_ms, [1]);

    let (mut board, peer) = pair(20);
    drop(peer);
    board.defer = true;
    let overhead = Duration::from_millis(5);
    {
        let mut lora =
            unsafe { lora_link::link(NonNull::from(&mut board).cast(), budget, overhead) };
        assert_eq!(
            lora.send(&[0; 20], short).expect_err("no time").kind(),
            ErrorKind::TimedOut
        );
        assert_eq!(
            lora.send(&[0; 20], budget).expect_err("deferred").kind(),
            ErrorKind::WouldBlock
        );
        for wait in [short, overhead, overhead + short] {
            lora.receive(&mut [0; 21], wait).expect_err("no RX budget");
        }
        lora.receive(&mut [0; 21], budget)
            .expect_err("radio timeout");
    }
    assert_eq!(board.flushes, 1);
    assert_eq!(board.cancellations, 1);
    assert!(board.pending.is_none());
    assert_eq!(board.receive_ms, [25]);
}
