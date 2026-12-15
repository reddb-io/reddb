//! Decimal digits for JSON and wire writers. Both signed and unsigned values
//! fit in 20 bytes, including the sign of i64::MIN.

// One shared, read-only 40 KB table. Four digits per lookup halves the
// number of loads and stores compared with formatting pairs of digits.
static QUADS: [[u8; 4]; 10_000] = {
    let mut quads = [[0; 4]; 10_000];
    let mut i = 0;
    while i < 10_000 {
        quads[i] = [
            b'0' + (i / 1_000) as u8,
            b'0' + (i / 100 % 10) as u8,
            b'0' + (i / 10 % 10) as u8,
            b'0' + (i % 10) as u8,
        ];
        i += 1;
    }
    quads
};

#[inline]
pub fn format_i64(buf: &mut [u8; 20], value: i64) -> &[u8] {
    decimal(buf, value.unsigned_abs(), value < 0)
}

#[inline]
pub fn format_u64(buf: &mut [u8; 20], value: u64) -> &[u8] {
    if value < 10_000 {
        return &QUADS[value as usize][leading_zeroes(value as u32)..];
    }
    decimal(buf, value, false)
}

#[inline]
fn leading_zeroes(n: u32) -> usize {
    usize::from(n < 1_000) + usize::from(n < 100) + usize::from(n < 10)
}

#[inline]
fn decimal(buf: &mut [u8; 20], n: u64, negative: bool) -> &[u8] {
    let mut pos = buf.len();
    // Split at most twice. Both four-digit lookups in each chunk use
    // 32-bit arithmetic and keep their leading zeroes.
    let mut head = n;
    while head >= 100_000_000 {
        let chunk = (head % 100_000_000) as u32;
        head /= 100_000_000;
        pos -= 8;
        buf[pos..pos + 4].copy_from_slice(&QUADS[(chunk / 10_000) as usize]);
        buf[pos + 4..pos + 8].copy_from_slice(&QUADS[(chunk % 10_000) as usize]);
    }
    // Only the most significant group may lose leading zeroes. Keep
    // one digit even for zero, and space for the sign of i64::MIN.
    let mut head = head as u32;
    if head >= 10_000 {
        pos -= 4;
        buf[pos..pos + 4].copy_from_slice(&QUADS[(head % 10_000) as usize]);
        head /= 10_000;
    }
    pos -= 4;
    buf[pos..pos + 4].copy_from_slice(&QUADS[head as usize]);
    pos += leading_zeroes(head);
    if negative {
        pos -= 1;
        buf[pos] = b'-';
    }
    &buf[pos..]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(buf: &mut [u8; 20], value: u64) {
        assert_eq!(format_u64(buf, value), value.to_string().as_bytes());
        let signed = value as i64;
        for v in [signed, signed.wrapping_neg()] {
            assert_eq!(format_i64(buf, v), v.to_string().as_bytes());
        }
    }

    #[test]
    fn decimal_boundaries_match_display() {
        let mut buf = [0xff; 20];
        for n in (0..=19)
            .map(|i| 10u64.pow(i))
            .chain([u64::MAX, i64::MAX as u64])
        {
            for value in [n - 1, n, n.saturating_add(1)] {
                check(&mut buf, value);
            }
        }
    }

    #[test]
    fn every_four_digit_group_at_every_representable_position() {
        let mut buf = [0xff; 20];
        for digits in 0..10_000u64 {
            for position in 0..5 {
                let shift = 10_000u64.pow(position);
                if let Some(n) = digits.checked_mul(shift) {
                    check(&mut buf, n);
                    // Force the group into the middle, retaining zeroes.
                    if let Some(padded) = n.checked_add(10_000_000_000_000_000) {
                        check(&mut buf, padded);
                    }
                }
            }
        }
    }

    #[test]
    fn mixed_signs_and_widths_reusing_one_buffer() {
        let mut buf = [0xff; 20];
        let mut state = 17u64;
        for i in 0..100_000 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            check(&mut buf, state);
            check(&mut buf, state >> (i % 64));
        }
    }
}
