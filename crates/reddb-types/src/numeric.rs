//! Decimal digits for JSON and wire writers. Both signed and unsigned values
//! fit in 20 bytes, including the sign of i64::MIN.
const PAIRS: [[u8; 2]; 100] = {
    let mut pairs = [[0; 2]; 100];
    let mut i = 0;
    while i < 100 {
        pairs[i] = [b'0' + (i / 10) as u8, b'0' + (i % 10) as u8];
        i += 1;
    }
    pairs
};

#[inline]
pub fn format_i64(buf: &mut [u8; 20], value: i64) -> &[u8] {
    decimal(buf, value.unsigned_abs(), value < 0)
}

#[inline]
pub fn format_u64(buf: &mut [u8; 20], value: u64) -> &[u8] {
    if value < 10 {
        buf[0] = b'0' + value as u8;
        return &buf[..1];
    }
    if value < 100 {
        return &PAIRS[value as usize];
    }
    decimal(buf, value, false)
}

#[inline]
fn decimal(buf: &mut [u8; 20], mut n: u64, negative: bool) -> &[u8] {
    let mut pos = buf.len();
    // Split eight digits at a time so the two halves can be formatted independently.
    while n >= 100_000_000 {
        let chunk = (n % 100_000_000) as u32;
        n /= 100_000_000;
        pos -= 8;
        four_digits(&mut buf[pos..pos + 4], chunk / 10_000);
        four_digits(&mut buf[pos + 4..pos + 8], chunk % 10_000);
    }
    let mut n = n as u32;
    if n >= 10_000 {
        pos -= 4;
        four_digits(&mut buf[pos..pos + 4], n % 10_000);
        n /= 10_000;
    }
    if n >= 100 {
        pos -= 2;
        buf[pos..pos + 2].copy_from_slice(&PAIRS[(n % 100) as usize]);
        n /= 100;
    }
    if n >= 10 {
        pos -= 2;
        buf[pos..pos + 2].copy_from_slice(&PAIRS[n as usize]);
    } else {
        pos -= 1;
        buf[pos] = b'0' + n as u8;
    }
    if negative {
        pos -= 1;
        buf[pos] = b'-';
    }
    &buf[pos..]
}

#[inline]
fn four_digits(out: &mut [u8], n: u32) {
    out[..2].copy_from_slice(&PAIRS[(n / 100) as usize]);
    out[2..].copy_from_slice(&PAIRS[(n % 100) as usize]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_boundaries_match_display() {
        let mut buf = [0; 20];
        for n in (0..=19)
            .map(|i| 10u64.pow(i))
            .chain([u64::MAX, i64::MAX as u64])
        {
            for value in [n - 1, n, n.saturating_add(1)] {
                assert_eq!(format_u64(&mut buf, value), value.to_string().as_bytes());
                let signed = value as i64;
                for v in [signed, signed.wrapping_neg()] {
                    assert_eq!(format_i64(&mut buf, v), v.to_string().as_bytes());
                }
            }
        }
    }
}
