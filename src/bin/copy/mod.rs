//! `memcpy` and `memmove` for the static x86_64 program.
//!
//! musl copies with `rep movsq`, which costs dozens of cycles before the first
//! byte moves. Most copies of a query are shorter than 128 bytes. These two
//! take their place in the static program, for the Rust and the C parts alike;
//! the linker then has no reason to take the ones of musl.
//!
//! Written in assembly, because a compiler may turn a copy loop back into a
//! call of `memcpy`. Only SSE2, which every x86_64 processor has.
//!
//! Every size reads all it needs before it writes, or walks away from the
//! overlap, so one function serves both names. It never touches a byte outside
//! of the two areas.

/// rdi: target, rsi: source, rdx: length. Returns the target in rax.
macro_rules! define_copy {
    ($($name:literal),+) => {
        std::arch::global_asm!(
            ".pushsection .text.reddb_copy,\"ax\",@progbits",
            ".p2align 6",
            $(
                concat!(".globl ", $name),
                concat!(".type ", $name, ",@function"),
                concat!($name, ":"),
            )+
            ".cfi_startproc",
            "mov rax, rdi",
            "cmp rdx, 16",
            "jb 20f",
            "cmp rdx, 32",
            "ja 30f",
            // 16 to 32 bytes: the first 16 and the last 16.
            "movups xmm0, [rsi]",
            "movups xmm1, [rsi + rdx - 16]",
            "movups [rdi], xmm0",
            "movups [rdi + rdx - 16], xmm1",
            "ret",

            // 0 to 15 bytes.
            ".p2align 4",
            "20:",
            "cmp edx, 8",
            "jb 21f",
            "mov rcx, [rsi]",
            "mov r8, [rsi + rdx - 8]",
            "mov [rdi], rcx",
            "mov [rdi + rdx - 8], r8",
            "ret",
            "21:",
            "cmp edx, 4",
            "jb 22f",
            "mov ecx, [rsi]",
            "mov r8d, [rsi + rdx - 4]",
            "mov [rdi], ecx",
            "mov [rdi + rdx - 4], r8d",
            "ret",
            "22:",
            "cmp edx, 1",
            "jb 24f",
            "movzx ecx, byte ptr [rsi]",
            "je 23f",
            "movzx r8d, word ptr [rsi + rdx - 2]",
            "mov [rdi + rdx - 2], r8w",
            "23:",
            "mov [rdi], cl",
            "24:",
            "ret",

            // 33 to 64 bytes.
            ".p2align 4",
            "30:",
            "cmp rdx, 64",
            "ja 40f",
            "movups xmm0, [rsi]",
            "movups xmm1, [rsi + 16]",
            "movups xmm2, [rsi + rdx - 32]",
            "movups xmm3, [rsi + rdx - 16]",
            "movups [rdi], xmm0",
            "movups [rdi + 16], xmm1",
            "movups [rdi + rdx - 32], xmm2",
            "movups [rdi + rdx - 16], xmm3",
            "ret",

            // 65 to 128 bytes.
            ".p2align 4",
            "40:",
            "cmp rdx, 128",
            "ja 50f",
            "movups xmm0, [rsi]",
            "movups xmm1, [rsi + 16]",
            "movups xmm2, [rsi + 32]",
            "movups xmm3, [rsi + 48]",
            "movups xmm4, [rsi + rdx - 64]",
            "movups xmm5, [rsi + rdx - 48]",
            "movups xmm6, [rsi + rdx - 32]",
            "movups xmm7, [rsi + rdx - 16]",
            "movups [rdi], xmm0",
            "movups [rdi + 16], xmm1",
            "movups [rdi + 32], xmm2",
            "movups [rdi + 48], xmm3",
            "movups [rdi + rdx - 64], xmm4",
            "movups [rdi + rdx - 48], xmm5",
            "movups [rdi + rdx - 32], xmm6",
            "movups [rdi + rdx - 16], xmm7",
            "ret",

            // More than 128 bytes. A target that begins inside of the source
            // is copied from the end.
            ".p2align 4",
            "50:",
            "lea r8, [rdi + rdx]",
            "mov rcx, rdi",
            "sub rcx, rsi",
            "cmp rcx, rdx",
            "jb 60f",
            // Forward. The first 16 and the last 64 bytes are read now and
            // written at the end. In between the target is aligned.
            "movups xmm8, [rsi]",
            "movups xmm4, [rsi + rdx - 64]",
            "movups xmm5, [rsi + rdx - 48]",
            "movups xmm6, [rsi + rdx - 32]",
            "movups xmm7, [rsi + rdx - 16]",
            "neg rcx",
            "lea r9, [rdi + 16]",
            "and r9, -16",
            "sub r9, rdi",
            "add rdi, r9",
            "add rsi, r9",
            "sub rdx, r9",
            // A large copy goes the way of musl, unless the areas are so close
            // that the processor would do it byte by byte.
            "cmp rdx, 2048",
            "jb 51f",
            "cmp rcx, 64",
            "jb 51f",
            "mov rcx, rdx",
            "shr rcx, 3",
            "rep movsq",
            "jmp 52f",
            ".p2align 4",
            "51:",
            "movups xmm0, [rsi]",
            "movups xmm1, [rsi + 16]",
            "movups xmm2, [rsi + 32]",
            "movups xmm3, [rsi + 48]",
            "movaps [rdi], xmm0",
            "movaps [rdi + 16], xmm1",
            "movaps [rdi + 32], xmm2",
            "movaps [rdi + 48], xmm3",
            "add rsi, 64",
            "add rdi, 64",
            "sub rdx, 64",
            "cmp rdx, 64",
            "ja 51b",
            "52:",
            "movups [r8 - 64], xmm4",
            "movups [r8 - 48], xmm5",
            "movups [r8 - 32], xmm6",
            "movups [r8 - 16], xmm7",
            "movups [rax], xmm8",
            "ret",

            // Backward. The last 16 and the first 64 bytes are read now and
            // written at the end. In between the end of the target is aligned.
            ".p2align 4",
            "60:",
            "movups xmm8, [rsi + rdx - 16]",
            "movups xmm4, [rsi]",
            "movups xmm5, [rsi + 16]",
            "movups xmm6, [rsi + 32]",
            "movups xmm7, [rsi + 48]",
            "lea rdx, [r8 - 1]",
            "and rdx, -16",
            "sub rdx, rdi",
            ".p2align 4",
            "61:",
            "movups xmm0, [rsi + rdx - 16]",
            "movups xmm1, [rsi + rdx - 32]",
            "movups xmm2, [rsi + rdx - 48]",
            "movups xmm3, [rsi + rdx - 64]",
            "movaps [rdi + rdx - 16], xmm0",
            "movaps [rdi + rdx - 32], xmm1",
            "movaps [rdi + rdx - 48], xmm2",
            "movaps [rdi + rdx - 64], xmm3",
            "sub rdx, 64",
            "cmp rdx, 64",
            "ja 61b",
            "movups [rdi], xmm4",
            "movups [rdi + 16], xmm5",
            "movups [rdi + 32], xmm6",
            "movups [rdi + 48], xmm7",
            "movups [r8 - 16], xmm8",
            "ret",
            ".cfi_endproc",
            $(concat!(".size ", $name, ", . - ", $name),)+
            ".popsection",
        );
    };
}

#[cfg(all(not(test), target_env = "musl"))]
define_copy!("memcpy", "memmove");

#[cfg(test)]
mod tests {
    use std::ffi::c_void;

    // Another name, so that the test itself still copies with the C library.
    define_copy!("reddb_copy_under_test");

    extern "C" {
        fn reddb_copy_under_test(to: *mut u8, from: *const u8, length: usize) -> *mut u8;
        fn mmap(
            at: *mut c_void,
            length: usize,
            rights: i32,
            kind: i32,
            file: i32,
            start: i64,
        ) -> *mut c_void;
        fn mprotect(at: *mut c_void, length: usize, rights: i32) -> i32;
        fn munmap(at: *mut c_void, length: usize) -> i32;
    }

    /// Every length up to 700, then the ones around each change of the method.
    fn lengths() -> impl Iterator<Item = usize> {
        (0..=700).chain(2_000..=2_200).chain(4_090..=4_100).chain([
            8_191,
            8_192,
            65_535,
            65_536,
            65_543,
            1 << 20,
        ])
    }

    /// Bytes in which no two places near each other look the same.
    fn pattern(length: usize) -> Vec<u8> {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        (0..length)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 32) as u8
            })
            .collect()
    }

    #[test]
    fn copies_every_length_and_alignment_and_nothing_else() {
        const EDGE: usize = 80;
        let source = pattern((1 << 20) + 2 * EDGE);
        for length in lengths() {
            let steps = if length > 5_000 { 5 } else { 1 };
            for from in (0..16).step_by(steps) {
                for to in (0..16).step_by(steps) {
                    let mut target = vec![0xA5u8; length + 2 * EDGE];
                    let mut wanted = target.clone();
                    wanted[EDGE + to..EDGE + to + length]
                        .copy_from_slice(&source[from..from + length]);
                    // SAFETY: both areas lie inside of their vectors.
                    let answer = unsafe {
                        let to = target.as_mut_ptr().add(EDGE + to);
                        reddb_copy_under_test(to, source.as_ptr().add(from), length) == to
                    };
                    assert!(answer, "the result is the target");
                    assert!(target == wanted, "length {length}, from {from}, to {to}");
                }
            }
        }
    }

    #[test]
    fn copies_areas_that_overlap() {
        const EDGE: usize = 300;
        for length in lengths().filter(|length| *length <= 8_192) {
            let start = pattern(length + 2 * EDGE);
            let near = (-130isize..=130).step_by(if length > 700 { 3 } else { 1 });
            let half = (length / 2).min(EDGE - 16) as isize;
            for distance in near.chain([-half, half]) {
                for from in [EDGE, EDGE + 5] {
                    let to = from.wrapping_add_signed(distance);
                    let mut bytes = start.clone();
                    let mut wanted = start.clone();
                    wanted.copy_within(from..from + length, to);
                    // SAFETY: `from` and `to` are at least 5 bytes away from
                    // both ends of the vector.
                    unsafe {
                        let bytes = bytes.as_mut_ptr();
                        reddb_copy_under_test(bytes.add(to), bytes.add(from), length);
                    }
                    assert!(bytes == wanted, "length {length}, distance {distance}");
                }
            }
        }
    }

    /// Two pages that can be used between two that cannot.
    struct Fenced(*mut u8);

    const PAGE: usize = 4096;
    const ROOM: usize = 2 * PAGE;

    impl Fenced {
        fn new() -> Self {
            // SAFETY: a new private mapping, of which only the middle is opened.
            unsafe {
                // Private and anonymous, first without any right.
                let start = mmap(std::ptr::null_mut(), ROOM + 2 * PAGE, 0, 0x22, -1, 0);
                assert_ne!(start as isize, -1, "mmap");
                let middle = start.cast::<u8>().add(PAGE);
                assert_eq!(mprotect(middle.cast(), ROOM, 3), 0, "mprotect");
                Self(middle)
            }
        }

        /// The place of `length` bytes at the first or the last byte.
        fn place(&self, length: usize, at_end: bool) -> *mut u8 {
            // SAFETY: `length` is at most `ROOM`.
            unsafe { self.0.add(if at_end { ROOM - length } else { 0 }) }
        }
    }

    impl Drop for Fenced {
        fn drop(&mut self) {
            // SAFETY: the mapping that `new` made.
            unsafe { munmap(self.0.sub(PAGE).cast(), ROOM + 2 * PAGE) };
        }
    }

    #[test]
    fn touches_no_byte_beyond_a_closed_page() {
        let (source, target) = (Fenced::new(), Fenced::new());
        let bytes = pattern(ROOM);
        for length in lengths().filter(|length| *length <= ROOM) {
            for (from_end, to_end) in [(false, false), (false, true), (true, false), (true, true)] {
                let (from, to) = (source.place(length, from_end), target.place(length, to_end));
                // SAFETY: both places have room for `length` bytes.
                let copied = unsafe {
                    std::ptr::copy_nonoverlapping(bytes.as_ptr(), from, length);
                    reddb_copy_under_test(to, from, length);
                    std::slice::from_raw_parts(to, length)
                };
                assert!(copied == &bytes[..length], "{length} {from_end} {to_end}");
            }
        }
        // The same within one area, whose both ends are closed.
        for distance in [1, 7, 16, 63, 64, 200] {
            let length = ROOM - distance;
            for (from, to) in [(0, distance), (distance, 0)] {
                // SAFETY: the two areas fill `ROOM` bytes together.
                let copied = unsafe {
                    let start = source.place(ROOM, false);
                    std::ptr::copy_nonoverlapping(bytes.as_ptr(), start, ROOM);
                    reddb_copy_under_test(start.add(to), start.add(from), length);
                    std::slice::from_raw_parts(start.add(to), length)
                };
                assert!(copied == &bytes[from..from + length], "{distance} {from}");
            }
        }
    }
}
