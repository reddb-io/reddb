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
        let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
        self.append(input, &mut out);
        out
    }

    pub fn append(self, input: &[u8], out: &mut String) {
        let (alphabet, table) = match self {
            Self::Standard => (STANDARD, &const { pairs(STANDARD) }),
            Self::UrlSafeNoPad => (URL_SAFE, &const { pairs(URL_SAFE) }),
        };
        out.reserve(input.len().div_ceil(3) * 4);
        let (triples, tail) = input.as_chunks::<3>();
        // Batch the ASCII check and append into the caller's buffer.
        const TRIPLES_PER_BLOCK: usize = 48;
        let mut block = [0; TRIPLES_PER_BLOCK * 4];
        for batch in triples.chunks(TRIPLES_PER_BLOCK) {
            let encoded = &mut block[..batch.len() * 4];
            for (&[a, b, c], dst) in batch.iter().zip(encoded.chunks_exact_mut(4)) {
                let high = usize::from(a) << 4 | usize::from(b >> 4);
                let low = usize::from(b & 15) << 8 | usize::from(c);
                dst[..2].copy_from_slice(&table[high]);
                dst[2..].copy_from_slice(&table[low]);
            }
            out.push_str(std::str::from_utf8(encoded).expect("base64 alphabet is ASCII"));
        }
        if let &[a, ..] = tail {
            let b = tail.get(1).copied().unwrap_or(0);
            out.push(alphabet[usize::from(a >> 2)] as char);
            out.push(alphabet[usize::from((a & 3) << 4 | b >> 4)] as char);
            if tail.len() == 2 {
                out.push(alphabet[usize::from((b & 15) << 2)] as char);
            }
            if matches!(self, Self::Standard) {
                out.push_str(if tail.len() == 1 { "==" } else { "=" });
            }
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
    use super::Base64::*;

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

    #[test]
    fn round_trip_across_block_boundaries() {
        let data: Vec<_> = (0..=255).cycle().take(1540).collect();
        for codec in [Standard, UrlSafeNoPad] {
            for n in [0, 1, 2, 3, 4, 143, 144, 145, 146, 147, 1539, 1540] {
                let mut out = String::from("prefix");
                codec.append(&data[..n], &mut out);
                assert_eq!(codec.decode(&out[6..]).unwrap(), &data[..n]);
            }
        }
    }
}
