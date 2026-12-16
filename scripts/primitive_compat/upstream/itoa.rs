//! Adapted from itoa 1.0.18, tests/test.rs. Narrow inputs are widened
//! exactly as they are before reaching the two RedDB formatters.
use primitive_compat::numeric::{format_i64, format_u64};

#[test]
fn test_u64_0() {
    assert_eq!(format_u64(&mut [0; 20], 0u64), b"0");
}

#[test]
fn test_u64_half() {
    assert_eq!(format_u64(&mut [0; 20], u64::from(u32::MAX)), b"4294967295");
}

#[test]
fn test_u64_max() {
    assert_eq!(format_u64(&mut [0; 20], u64::MAX), b"18446744073709551615");
}

#[test]
fn test_i64_min() {
    assert_eq!(format_i64(&mut [0; 20], i64::MIN), b"-9223372036854775808");
}

#[test]
fn test_i16_0() {
    assert_eq!(format_i64(&mut [0; 20], i64::from(0i16)), b"0");
}

#[test]
fn test_i16_min() {
    assert_eq!(format_i64(&mut [0; 20], i64::from(i16::MIN)), b"-32768");
}

#[test]
fn test_max_str_len() {
    assert_eq!(format_i64(&mut [0; 20], i64::MIN).len(), 20);
    assert_eq!(format_u64(&mut [0; 20], u64::MAX).len(), 20);
}
