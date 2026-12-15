//! The two RFC 4648 encodings used by RedDB. Decoding rejects non-canonical
//! padding and nonzero unused bits, including in authentication messages.

const STANDARD: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const URL_SAFE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

// Two output characters per lookup. Each 12-bit half of a triple fits
// in one table, shared by all calls for the same alphabet.
const fn pairs(alphabet: &[u8; 64]) -> [[u8; 2]; 4096] {
    let mut table = [[0; 2]; 4096];
    let mut i = 0;
    while i < 4096 {
        table[i] = [alphabet[i >> 6], alphabet[i & 63]];
        i += 1;
    }
    table
}

// Pre-position the four sextets in the low 24 bits. The high bit marks
// an invalid symbol in any position, so one check covers a full group.
const fn decode_tables(alphabet: &[u8; 64]) -> [[u32; 256]; 4] {
    let mut tables = [[1 << 31; 256]; 4];
    let mut i = 0;
    while i < 64 {
        let symbol = alphabet[i] as usize;
        tables[0][symbol] = (i as u32) << 18;
        tables[1][symbol] = (i as u32) << 12;
        tables[2][symbol] = (i as u32) << 6;
        tables[3][symbol] = i as u32;
        i += 1;
    }
    tables
}

#[derive(Clone, Copy)]
pub enum Base64 {
    Standard,
    UrlSafeNoPad,
}

impl Base64 {
    #[inline]
    pub fn encode(self, input: impl AsRef<[u8]>) -> String {
        let input = input.as_ref();
        let mut bytes = vec![0; input.len().div_ceil(3) * 4];
        let len = self.encode_into(input, &mut bytes);
        bytes.truncate(len);
        String::from_utf8(bytes).expect("base64 alphabet is ASCII")
    }

    pub fn append(self, input: &[u8], out: &mut String) {
        out.reserve(input.len().div_ceil(3) * 4);
        // Only the final block can require padding. Bound temporary storage
        // even when appending large payloads to an existing string.
        const GROUPS: usize = 128;
        let mut block = [0; GROUPS * 4];
        for chunk in input.chunks(GROUPS * 3) {
            let len = self.encode_into(chunk, &mut block);
            out.push_str(std::str::from_utf8(&block[..len]).expect("base64 alphabet is ASCII"));
        }
    }

    /// Requires space for padded output. Returns the number of bytes to keep.
    #[inline]
    fn encode_into(self, mut input: &[u8], mut out: &mut [u8]) -> usize {
        let table = match self {
            Self::Standard => &const { pairs(STANDARD) },
            Self::UrlSafeNoPad => &const { pairs(URL_SAFE) },
        };
        let size = out.len();
        // Read eight bytes only when available. The top 48 bits encode
        // six bytes as four pairs. Leave the other two for the next read.
        while let Some(bytes) = input.first_chunk::<8>() {
            let bits = u64::from_be_bytes(*bytes);
            let (dst, next) = out.split_at_mut(8);
            dst[..2].copy_from_slice(&table[(bits >> 52) as usize]);
            dst[2..4].copy_from_slice(&table[((bits >> 40) & 4095) as usize]);
            dst[4..6].copy_from_slice(&table[((bits >> 28) & 4095) as usize]);
            dst[6..].copy_from_slice(&table[((bits >> 16) & 4095) as usize]);
            input = &input[6..];
            out = next;
        }
        // At most seven bytes remain.
        while let Some(&[a, b, c]) = input.first_chunk::<3>() {
            let (dst, next) = out.split_at_mut(4);
            dst[..2].copy_from_slice(&table[usize::from(a) << 4 | usize::from(b >> 4)]);
            dst[2..].copy_from_slice(&table[usize::from(b & 15) << 8 | usize::from(c)]);
            out = next;
            input = &input[3..];
        }
        let written = size - out.len();
        let &[a, ..] = input else {
            return written;
        };
        let b = input.get(1).copied().unwrap_or(0);
        let dst = &mut out[..4];
        dst[..2].copy_from_slice(&table[usize::from(a) << 4 | usize::from(b >> 4)]);
        dst[2] = if input.len() == 2 {
            table[usize::from(b & 15) << 8][0]
        } else {
            b'='
        };
        dst[3] = b'=';
        match self {
            Self::Standard => written + 4,
            Self::UrlSafeNoPad => written + input.len() + 1,
        }
    }

    pub fn decode(self, input: impl AsRef<[u8]>) -> Option<Vec<u8>> {
        let input = input.as_ref();
        let (data, tables) = match self {
            Self::Standard => {
                if !input.len().is_multiple_of(4) {
                    return None;
                }
                let data = input
                    .strip_suffix(b"==")
                    .or_else(|| input.strip_suffix(b"="))
                    .unwrap_or(input);
                (data, &const { decode_tables(STANDARD) })
            }
            Self::UrlSafeNoPad => (input, &const { decode_tables(URL_SAFE) }),
        };
        let (groups, tail) = data.as_chunks::<4>();
        if tail.len() == 1 {
            return None;
        }
        let mut bytes = vec![0; groups.len() * 3 + tail.len().saturating_sub(1)];
        let (full, last) = bytes.split_at_mut(groups.len() * 3);
        for (&[a, b, c, d], dst) in groups.iter().zip(full.chunks_exact_mut(3)) {
            let word = tables[0][usize::from(a)]
                | tables[1][usize::from(b)]
                | tables[2][usize::from(c)]
                | tables[3][usize::from(d)];
            if word >> 24 != 0 {
                return None;
            }
            dst.copy_from_slice(&word.to_be_bytes()[1..]);
        }
        if let &[a, b, ..] = tail {
            let mut word = tables[0][usize::from(a)] | tables[1][usize::from(b)];
            if tail.len() == 3 {
                word |= tables[2][usize::from(tail[2])];
            }
            // A two-symbol tail has four unused low bits in its last sextet.
            // A three-symbol tail has two. Both must decode to zero.
            let unused = if tail.len() == 2 { 0xffff } else { 0xff };
            if word >> 24 != 0 || word & unused != 0 {
                return None;
            }
            last.copy_from_slice(&word.to_be_bytes()[1..=last.len()]);
        }
        Some(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::Base64::{self, *};

    #[test]
    fn canonical_padding_and_alphabets() {
        assert_eq!(Standard.encode([251, 255]), "+/8=");
        assert_eq!(UrlSafeNoPad.encode([251, 255]), "-_8");
        for s in [
            "A", "AA", "AA=", "A===", "====", "AA=A", "A AA", "AB==", "AAB=", "-_8=", "AAAA====",
        ] {
            assert_eq!(Standard.decode(s), None, "{s}");
        }
        for s in ["A", "AA=", "AA==", "AB", "AAB", "+/8", "-_?", "AAAAA"] {
            assert_eq!(UrlSafeNoPad.decode(s), None, "{s}");
        }
    }

    // Independent scalar reference. Consume a stream of bits, six at a time,
    // without using the encoder's tables, word loads or tail handling.
    fn reference(input: &[u8], codec: Base64) -> String {
        let alphabet = match codec {
            Standard => b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/",
            UrlSafeNoPad => b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_",
        };
        let mut output = String::new();
        let mut bits = 0u16;
        let mut count = 0;
        for &byte in input {
            bits = (bits << 8) | u16::from(byte);
            count += 8;
            while count >= 6 {
                count -= 6;
                output.push(alphabet[usize::from((bits >> count) & 63)] as char);
            }
        }
        if count != 0 {
            output.push(alphabet[usize::from((bits << (6 - count)) & 63)] as char);
        }
        if matches!(codec, Standard) {
            while !output.len().is_multiple_of(4) {
                output.push('=');
            }
        }
        output
    }

    fn check(input: &[u8]) {
        for codec in [Standard, UrlSafeNoPad] {
            let expected = reference(input, codec);
            assert_eq!(codec.encode(input), expected);
            assert_eq!(codec.decode(&expected).as_deref(), Some(input));
            let mut out = String::from("pré:");
            codec.append(input, &mut out);
            assert_eq!(out.strip_prefix("pré:"), Some(expected.as_str()));
        }
    }

    #[test]
    fn rfc_4648_vectors() {
        for (n, expected) in [
            "", "Zg==", "Zm8=", "Zm9v", "Zm9vYg==", "Zm9vYmE=", "Zm9vYmFy",
        ]
        .into_iter()
        .enumerate()
        {
            let bytes = &b"foobar"[..n];
            assert_eq!(Standard.encode(bytes), expected);
            assert_eq!(UrlSafeNoPad.encode(bytes), expected.trim_end_matches('='));
            check(bytes);
        }
    }

    #[test]
    fn every_one_and_two_byte_tail() {
        for byte in 0..=u8::MAX {
            check(&[byte]);
        }
        for pair in 0..=u16::MAX {
            check(&pair.to_be_bytes());
        }
    }

    #[test]
    fn every_pair_index_in_each_word_position() {
        for index in 0..4096u64 {
            // Distinct consecutive indices catch swapped or repeated lanes.
            let mut word = 0;
            for offset in 0..4 {
                word = (word << 12) | ((index + offset) & 4095);
            }
            check(&((word << 16) | 0xabcd).to_be_bytes());
        }
    }

    #[test]
    fn unaligned_inputs_and_append_block_boundaries() {
        let data: Vec<_> = (0..=255).cycle().take(65544).collect();
        for len in (0..=780).chain([4095, 4096, 4097, 65535, 65536]) {
            let start = len % 8;
            check(&data[start..start + len]);
        }
    }

    #[test]
    fn invalid_symbols_and_noncanonical_trailing_bits() {
        for codec in [Standard, UrlSafeNoPad] {
            for byte in 0..=u8::MAX {
                let valid = byte.is_ascii_alphanumeric()
                    || match codec {
                        Standard => b"+/".contains(&byte),
                        UrlSafeNoPad => b"-_".contains(&byte),
                    };
                for index in 0..4 {
                    let mut input = *b"AAAAAAAA";
                    input[index] = byte;
                    assert_eq!(codec.decode(input).is_some(), valid, "{input:?}");
                }
            }
            for sextet in 0..64u8 {
                let symbol = reference(&[sextet << 2], codec).as_bytes()[0];
                for (prefix, padding, mask) in [("A", "==", 15), ("AA", "=", 3)] {
                    let mut input = prefix.as_bytes().to_vec();
                    input.push(symbol);
                    if matches!(codec, Standard) {
                        input.extend_from_slice(padding.as_bytes());
                    }
                    assert_eq!(
                        codec.decode(&input).is_some(),
                        sextet & mask == 0,
                        "{input:?}"
                    );
                }
            }
        }
    }
}
