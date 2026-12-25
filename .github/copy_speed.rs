//! Nanoseconds of one `memcpy`, by length. The same source is built with the
//! copy of musl, with ours (`--cfg ours`), and with the one of glibc.
use std::{hint::black_box, time::Instant};

#[cfg(ours)]
#[path = "../src/bin/copy/mod.rs"]
mod copy;

extern "C" {
    fn memcpy(to: *mut u8, from: *const u8, length: usize) -> *mut u8;
    fn memmove(to: *mut u8, from: *const u8, length: usize) -> *mut u8;
}

fn best(mut round: impl FnMut() -> f64) -> f64 {
    (0..15).map(|_| round()).fold(f64::MAX, f64::min)
}

fn main() {
    let name = std::env::args().nth(1).expect("name");
    let from = vec![7u8; (8 << 20) + 4096];
    let mut to = vec![0u8; (8 << 20) + 4096];
    let mut state = 88172645463325252u64;
    let mut places = |lengths: &dyn Fn(u64) -> usize| -> Vec<(usize, usize, usize)> {
        (0..4096)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (lengths(state >> 20), (state % 61) as usize, (state >> 8) as usize % 59)
            })
            .collect()
    };
    let mut lines: Vec<(String, usize, Vec<(usize, usize, usize)>)> = Vec::new();
    for n in [1, 2, 4, 7, 8, 12, 16, 24, 32, 48, 64, 96, 128, 160, 200, 256, 512, 1024, 1536, 2047, 2300, 4096, 8192, 16384, 32768, 65536, 131072, 262144, 1 << 20, 8 << 20] {
        lines.push((n.to_string(), n, places(&|_| n)));
    }
    lines.push(("mixed 1-32".into(), 16, places(&|r| r as usize % 32 + 1)));
    lines.push(("mixed 1-256".into(), 128, places(&|r| r as usize % 256 + 1)));
    for (what, size, places) in &lines {
        let times = (40_000_000 / (size + 200)).clamp(24, 200_000);
        let mut speed = |copy: unsafe extern "C" fn(*mut u8, *const u8, usize) -> *mut u8| {
            let copy = black_box(copy);
            best(|| {
                let began = Instant::now();
                for i in 0..times {
                    let (n, a, b) = places[i & 4095];
                    // SAFETY: both vectors have 4096 bytes more than the longest copy.
                    unsafe { black_box(copy(to.as_mut_ptr().add(a), from.as_ptr().add(b), n)) };
                }
                began.elapsed().as_nanos() as f64 / times as f64
            })
        };
        println!("NS {name} {} {:.2} {:.2}", what.replace(' ', "_"), speed(memcpy), speed(memmove));
    }
    // Overlapping areas, 40 bytes apart, in both directions.
    for n in [100usize, 300, 4096, 65536, 1 << 20] {
        let times = (40_000_000 / (n + 200)).clamp(24, 200_000);
        for (what, a, b) in [("down", 0, 40), ("up", 40, 0)] {
            let ns = best(|| {
                let began = Instant::now();
                for _ in 0..times {
                    let start = to.as_mut_ptr();
                    // SAFETY: inside of the vector.
                    unsafe { black_box(memmove(start.add(a), start.add(b), black_box(n))) };
                }
                began.elapsed().as_nanos() as f64 / times as f64
            });
            println!("NS {name} overlap_{what}_{n} {ns:.2} {ns:.2}");
        }
    }
}
