#[inline]
pub fn to_hex(bytes: &[u8]) -> String {
    reddb_types::encoding::hex::encode(bytes)
}

#[inline]
pub fn to_hex_prefix(bytes: &[u8], n: usize) -> String {
    to_hex(&bytes[..n.min(bytes.len())])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_input_yields_empty_string() {
        assert_eq!(to_hex(&[]), "");
    }

    #[test]
    fn known_bytes_round_trip() {
        assert_eq!(to_hex(&[0x01, 0x02, 0xab, 0xff]), "0102abff");
    }

    #[test]
    fn prefix_caps_at_n() {
        assert_eq!(to_hex_prefix(&[0xde, 0xad, 0xbe, 0xef], 2), "dead");
        assert_eq!(to_hex_prefix(&[0xde, 0xad], 8), "dead");
    }
}
