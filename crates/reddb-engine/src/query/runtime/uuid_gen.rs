//! RFC 9562 time-ordered UUIDv7 (with monotonic 12-bit sub-millisecond
//! counter per Section 6.2 Method 1) and random UUIDv4 generators shared by
//! SQL scalar functions (`UUIDV7()`, `GEN_RANDOM_UUID()`) and `DEFAULT`
//! column expressions on both native and WASM builds.

// Support 32-bit targets (such as ESP32 / Xtensa) without native 64-bit atomics.
#[cfg(not(target_has_atomic = "64"))]
use portable_atomic::AtomicU64;
#[cfg(target_has_atomic = "64")]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

/// Packed `(unix_ms << 12) | seq_12bit` ensuring strict monotonic ordering
/// even when thousands of UUIDv7 values are generated within the same ms.
static LAST_UUIDV7_STATE: AtomicU64 = AtomicU64::new(0);

#[cfg(not(feature = "full"))]
static FALLBACK_PRNG_COUNTER: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

fn fill_random_bytes(buf: &mut [u8]) {
    #[cfg(feature = "full")]
    {
        if reddb_crypto::os_random::fill_bytes(buf).is_ok() {
            return;
        }
    }
    #[cfg(not(feature = "full"))]
    {
        let mut seed = FALLBACK_PRNG_COUNTER.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            ^ (&buf as *const _ as u64);
        for chunk in buf.chunks_mut(8) {
            seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            let bytes = z.to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
        return;
    }
    #[cfg(feature = "full")]
    {
        // Defensive fallback if OS CSPRNG ever returned an error.
        let mut z = (&buf as *const _ as u64) ^ 0xA076_1D64_78BD_642F;
        for chunk in buf.chunks_mut(8) {
            z = z
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let bytes = z.to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}

/// Generate a strictly monotonic RFC 9562 UUIDv7 (`[u8; 16]`).
///
/// Layout:
/// - bytes `0..6`: 48-bit big-endian Unix timestamp in milliseconds
/// - byte `6`: `0x70 | (seq >> 8)` (version 7 + high 4 bits of 12-bit counter)
/// - byte `7`: `seq & 0xFF` (low 8 bits of 12-bit counter)
/// - byte `8`: `0x80 | (rand & 0x3F)` (RFC 4122/9562 variant `10xx`)
/// - bytes `9..16`: 56 random bits
pub fn generate_uuid_v7(now_ms: u64) -> [u8; 16] {
    let clamped_ms = now_ms & 0x0000_FFFF_FFFF_FFFF;
    let packed = loop {
        let prev = LAST_UUIDV7_STATE.load(Ordering::Acquire);
        let prev_ms = prev >> 12;
        let next = if clamped_ms > prev_ms {
            clamped_ms << 12
        } else {
            // Same millisecond (or slight clock regression): advance 12-bit
            // sub-ms sequence, carrying naturally into `ms + 1` on 4096 wrap.
            prev.saturating_add(1)
        };
        if LAST_UUIDV7_STATE
            .compare_exchange_weak(prev, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            break next;
        }
    };

    let ms = packed >> 12;
    let seq = (packed & 0x0FFF) as u16;
    let mut rand = [0u8; 8];
    fill_random_bytes(&mut rand);

    let mut bytes = [0u8; 16];
    bytes[0] = ((ms >> 40) & 0xFF) as u8;
    bytes[1] = ((ms >> 32) & 0xFF) as u8;
    bytes[2] = ((ms >> 24) & 0xFF) as u8;
    bytes[3] = ((ms >> 16) & 0xFF) as u8;
    bytes[4] = ((ms >> 8) & 0xFF) as u8;
    bytes[5] = (ms & 0xFF) as u8;
    bytes[6] = 0x70 | ((seq >> 8) as u8 & 0x0F);
    bytes[7] = (seq & 0xFF) as u8;
    bytes[8] = (rand[0] & 0x3F) | 0x80;
    bytes[9..16].copy_from_slice(&rand[1..8]);
    bytes
}

/// Generate an RFC 9562 random UUIDv4 (`[u8; 16]`).
pub fn generate_uuid_v4() -> [u8; 16] {
    let mut bytes = [0u8; 16];
    fill_random_bytes(&mut bytes);
    bytes[6] = (bytes[6] & 0x0F) | 0x40;
    bytes[8] = (bytes[8] & 0x3F) | 0x80;
    bytes
}

/// Format 16 UUID bytes into canonical lowercase hyphenated text.
pub fn format_uuid_bytes(b: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuidv7_is_strictly_monotonic_within_same_millisecond_and_rfc9562_compliant() {
        let base_ms = 1_800_000_000_000u64;
        let mut prev = generate_uuid_v7(base_ms);
        assert_eq!(prev[6] >> 4, 7, "version nibble must be 7");
        assert_eq!(prev[8] >> 6, 2, "variant bits must be 10xx");
        for _ in 0..5000 {
            let next = generate_uuid_v7(base_ms);
            assert_eq!(next[6] >> 4, 7);
            assert_eq!(next[8] >> 6, 2);
            assert!(
                next > prev,
                "UUIDv7 must remain strictly monotonic under burst generation"
            );
            prev = next;
        }
    }

    #[test]
    fn uuidv4_sets_version_4_and_rfc_variant() {
        let u = generate_uuid_v4();
        assert_eq!(u[6] >> 4, 4);
        assert_eq!(u[8] >> 6, 2);
        assert_eq!(format_uuid_bytes(&u).len(), 36);
    }
}
