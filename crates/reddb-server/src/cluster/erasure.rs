use std::collections::BTreeMap;

const SHARD_FILE_MAGIC: [u8; 4] = *b"RDES";
const SHARD_FILE_VERSION: u8 = 1;
const MAX_SHARD_FILE_BYTES: usize = 256 * 1024 * 1024;

const GF_POLY: u16 = 0x11d;

struct GfTables {
    exp: [u8; 512],
    log: [u8; 256],
}

const GF: GfTables = build_gf_tables();

const fn build_gf_tables() -> GfTables {
    let mut exp = [0u8; 512];
    let mut log = [0u8; 256];
    let mut x: u16 = 1;
    let mut i: usize = 0;
    while i < 255 {
        exp[i] = x as u8;
        log[x as usize] = i as u8;
        x <<= 1;
        if (x & 0x100) != 0 {
            x ^= GF_POLY;
        }
        i += 1;
    }
    let mut j: usize = 255;
    while j < 512 {
        exp[j] = exp[j - 255];
        j += 1;
    }
    GfTables { exp, log }
}

#[inline]
pub(crate) fn gf_mul(a: u8, b: u8) -> u8 {
    if a == 0 || b == 0 {
        0
    } else {
        GF.exp[GF.log[a as usize] as usize + GF.log[b as usize] as usize]
    }
}

#[inline]
pub(crate) fn gf_inv(a: u8) -> u8 {
    debug_assert!(a != 0, "cannot invert zero in GF(2^8)");
    GF.exp[255 - GF.log[a as usize] as usize]
}

#[inline]
fn mul_slice_xor(dst: &mut [u8], src: &[u8], coeff: u8) {
    debug_assert_eq!(dst.len(), src.len());
    if coeff == 0 {
        return;
    }
    if coeff == 1 {
        for (d, &s) in dst.iter_mut().zip(src.iter()) {
            *d ^= s;
        }
        return;
    }
    let log_c = GF.log[coeff as usize] as usize;
    let mut mul_tbl = [0u8; 256];
    for (x, entry) in mul_tbl.iter_mut().enumerate().skip(1) {
        *entry = GF.exp[log_c + GF.log[x] as usize];
    }
    for (d, &s) in dst.iter_mut().zip(src.iter()) {
        *d ^= mul_tbl[s as usize];
    }
}

#[inline]
fn generator_entry(k: usize, row: usize, col: usize) -> u8 {
    if row < k {
        u8::from(row == col)
    } else {
        gf_inv((row as u8) ^ (col as u8))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErasureError {
    InvalidParams {
        data_shards: u8,
        parity_shards: u8,
        reason: &'static str,
    },
    InsufficientShards {
        needed: u8,
        available: usize,
        corrupt_rejected: usize,
    },
    PayloadChecksumMismatch {
        expected: u32,
        computed: u32,
    },
    MalformedShardFile(String),
    SingularMatrix,
}

impl std::fmt::Display for ErasureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidParams {
                data_shards,
                parity_shards,
                reason,
            } => write!(
                f,
                "invalid Reed-Solomon parameters ({data_shards}+{parity_shards}): {reason}"
            ),
            Self::InsufficientShards {
                needed,
                available,
                corrupt_rejected,
            } => write!(
                f,
                "insufficient valid erasure shards: need {needed}, have {available} valid ({corrupt_rejected} corrupt rejected)"
            ),
            Self::PayloadChecksumMismatch { expected, computed } => write!(
                f,
                "reconstructed erasure payload CRC32 mismatch: expected {expected:#010x}, computed {computed:#010x}"
            ),
            Self::MalformedShardFile(msg) => write!(f, "malformed erasure shard file: {msg}"),
            Self::SingularMatrix => write!(f, "erasure decoding matrix was singular"),
        }
    }
}

impl std::error::Error for ErasureError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErasureShard {
    pub archive_id: String,
    pub data_shards: u8,
    pub parity_shards: u8,
    pub shard_index: u8,
    pub original_len: u64,
    pub payload_crc32: u32,
    pub shard_crc32: u32,
    pub bytes: Vec<u8>,
}

impl ErasureShard {
    pub fn is_data_shard(&self) -> bool {
        self.shard_index < self.data_shards
    }

    pub fn verify_shard_crc(&self) -> bool {
        crc32fast::hash(&self.bytes) == self.shard_crc32
    }

    pub fn encode_file(&self) -> Result<Vec<u8>, ErasureError> {
        let id_bytes = self.archive_id.as_bytes();
        if id_bytes.len() > u16::MAX as usize {
            return Err(ErasureError::MalformedShardFile(
                "archive_id exceeds u16::MAX bytes".to_string(),
            ));
        }
        if self.bytes.len() > MAX_SHARD_FILE_BYTES {
            return Err(ErasureError::MalformedShardFile(
                "shard payload exceeds maximum size".to_string(),
            ));
        }
        let mut out = Vec::with_capacity(30 + id_bytes.len() + self.bytes.len());
        out.extend_from_slice(&SHARD_FILE_MAGIC);
        out.push(SHARD_FILE_VERSION);
        out.push(self.data_shards);
        out.push(self.parity_shards);
        out.push(self.shard_index);
        out.extend_from_slice(&self.original_len.to_le_bytes());
        out.extend_from_slice(&self.payload_crc32.to_le_bytes());
        out.extend_from_slice(&self.shard_crc32.to_le_bytes());
        out.extend_from_slice(&(id_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(id_bytes);
        out.extend_from_slice(&(self.bytes.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.bytes);
        Ok(out)
    }

    pub fn decode_file(raw: &[u8]) -> Result<Self, ErasureError> {
        if raw.len() < 30 {
            return Err(ErasureError::MalformedShardFile(
                "shard file truncated before header".to_string(),
            ));
        }
        if raw[0..4] != SHARD_FILE_MAGIC {
            return Err(ErasureError::MalformedShardFile(
                "invalid shard file magic".to_string(),
            ));
        }
        if raw[4] != SHARD_FILE_VERSION {
            return Err(ErasureError::MalformedShardFile(format!(
                "unsupported shard file version {}",
                raw[4]
            )));
        }
        let data_shards = raw[5];
        let parity_shards = raw[6];
        let shard_index = raw[7];
        validate_params(data_shards, parity_shards)?;
        if usize::from(shard_index) >= usize::from(data_shards) + usize::from(parity_shards) {
            return Err(ErasureError::MalformedShardFile(format!(
                "shard_index {shard_index} out of range for {data_shards}+{parity_shards}"
            )));
        }
        let original_len = u64::from_le_bytes(raw[8..16].try_into().unwrap());
        let payload_crc32 = u32::from_le_bytes(raw[16..20].try_into().unwrap());
        let shard_crc32 = u32::from_le_bytes(raw[20..24].try_into().unwrap());
        let id_len = u16::from_le_bytes(raw[24..26].try_into().unwrap()) as usize;
        let id_end = 26 + id_len;
        if raw.len() < id_end + 4 {
            return Err(ErasureError::MalformedShardFile(
                "shard file truncated inside archive_id".to_string(),
            ));
        }
        let archive_id = std::str::from_utf8(&raw[26..id_end])
            .map_err(|_| ErasureError::MalformedShardFile("archive_id is not UTF-8".to_string()))?
            .to_string();
        let bytes_len = u32::from_le_bytes(raw[id_end..id_end + 4].try_into().unwrap()) as usize;
        if bytes_len > MAX_SHARD_FILE_BYTES {
            return Err(ErasureError::MalformedShardFile(
                "shard payload length exceeds limit".to_string(),
            ));
        }
        let body_start = id_end + 4;
        if raw.len() != body_start + bytes_len {
            return Err(ErasureError::MalformedShardFile(format!(
                "shard file length mismatch: expected {}, got {}",
                body_start + bytes_len,
                raw.len()
            )));
        }
        Ok(Self {
            archive_id,
            data_shards,
            parity_shards,
            shard_index,
            original_len,
            payload_crc32,
            shard_crc32,
            bytes: raw[body_start..].to_vec(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErasureDecodeOutcome {
    pub payload: Vec<u8>,
    pub data_shards_used: usize,
    pub parity_shards_used: usize,
    pub corrupt_shards_rejected: usize,
}

fn validate_params(data_shards: u8, parity_shards: u8) -> Result<(), ErasureError> {
    if data_shards == 0 {
        return Err(ErasureError::InvalidParams {
            data_shards,
            parity_shards,
            reason: "data_shards (k) must be >= 1",
        });
    }
    if parity_shards == 0 {
        return Err(ErasureError::InvalidParams {
            data_shards,
            parity_shards,
            reason: "parity_shards (m) must be >= 1",
        });
    }
    if usize::from(data_shards) + usize::from(parity_shards) > 255 {
        return Err(ErasureError::InvalidParams {
            data_shards,
            parity_shards,
            reason: "k + m must be <= 255 in GF(2^8)",
        });
    }
    Ok(())
}

pub fn encode_erasure_shards(
    archive_id: impl Into<String>,
    payload: &[u8],
    data_shards: u8,
    parity_shards: u8,
) -> Result<Vec<ErasureShard>, ErasureError> {
    validate_params(data_shards, parity_shards)?;
    let archive_id = archive_id.into();
    let k = usize::from(data_shards);
    let m = usize::from(parity_shards);
    let original_len = payload.len() as u64;
    let payload_crc32 = crc32fast::hash(payload);
    let shard_len = payload.len().div_ceil(k).max(1);

    let mut data_bufs: Vec<Vec<u8>> = Vec::with_capacity(k);
    for j in 0..k {
        let start = j * shard_len;
        let mut buf = vec![0u8; shard_len];
        if start < payload.len() {
            let copy_len = (payload.len() - start).min(shard_len);
            buf[..copy_len].copy_from_slice(&payload[start..start + copy_len]);
        }
        data_bufs.push(buf);
    }

    let mut out = Vec::with_capacity(k + m);
    for (j, buf) in data_bufs.iter().enumerate() {
        let shard_crc32 = crc32fast::hash(buf);
        out.push(ErasureShard {
            archive_id: archive_id.clone(),
            data_shards,
            parity_shards,
            shard_index: j as u8,
            original_len,
            payload_crc32,
            shard_crc32,
            bytes: buf.clone(),
        });
    }

    for i in 0..m {
        let row = k + i;
        let mut parity = vec![0u8; shard_len];
        for (j, data_buf) in data_bufs.iter().enumerate() {
            let coeff = generator_entry(k, row, j);
            mul_slice_xor(&mut parity, data_buf, coeff);
        }
        let shard_crc32 = crc32fast::hash(&parity);
        out.push(ErasureShard {
            archive_id: archive_id.clone(),
            data_shards,
            parity_shards,
            shard_index: row as u8,
            original_len,
            payload_crc32,
            shard_crc32,
            bytes: parity,
        });
    }

    Ok(out)
}

fn invert_gf_matrix(mut a: Vec<Vec<u8>>) -> Result<Vec<Vec<u8>>, ErasureError> {
    let k = a.len();
    let mut inv = vec![vec![0u8; k]; k];
    for (i, row) in inv.iter_mut().enumerate() {
        row[i] = 1;
    }

    for col in 0..k {
        let Some(pivot_row) = (col..k).find(|&r| a[r][col] != 0) else {
            return Err(ErasureError::SingularMatrix);
        };
        if pivot_row != col {
            a.swap(col, pivot_row);
            inv.swap(col, pivot_row);
        }
        let pivot_inv = gf_inv(a[col][col]);
        if pivot_inv != 1 {
            for val in &mut a[col] {
                *val = gf_mul(*val, pivot_inv);
            }
            for val in &mut inv[col] {
                *val = gf_mul(*val, pivot_inv);
            }
        }
        let pivot_a = a[col].clone();
        let pivot_inv_row = inv[col].clone();
        for r in 0..k {
            if r == col {
                continue;
            }
            let factor = a[r][col];
            if factor == 0 {
                continue;
            }
            for c in 0..k {
                a[r][c] ^= gf_mul(factor, pivot_a[c]);
                inv[r][c] ^= gf_mul(factor, pivot_inv_row[c]);
            }
        }
    }

    Ok(inv)
}

pub fn decode_erasure_shards(
    candidate_shards: &[ErasureShard],
    expected_data_shards: u8,
    expected_parity_shards: u8,
    expected_original_len: u64,
    expected_payload_crc32: u32,
) -> Result<ErasureDecodeOutcome, ErasureError> {
    validate_params(expected_data_shards, expected_parity_shards)?;
    let k = usize::from(expected_data_shards);
    let total = k + usize::from(expected_parity_shards);
    let expected_shard_len = (expected_original_len as usize).div_ceil(k).max(1);

    let mut valid_by_idx: BTreeMap<usize, &ErasureShard> = BTreeMap::new();
    let mut corrupt_rejected = 0usize;

    for shard in candidate_shards {
        let idx = usize::from(shard.shard_index);
        let meta_ok = shard.data_shards == expected_data_shards
            && shard.parity_shards == expected_parity_shards
            && idx < total
            && shard.original_len == expected_original_len
            && shard.payload_crc32 == expected_payload_crc32
            && shard.bytes.len() == expected_shard_len;
        if !meta_ok || !shard.verify_shard_crc() {
            corrupt_rejected += 1;
            continue;
        }
        valid_by_idx.entry(idx).or_insert(shard);
    }

    if valid_by_idx.len() < k {
        return Err(ErasureError::InsufficientShards {
            needed: expected_data_shards,
            available: valid_by_idx.len(),
            corrupt_rejected,
        });
    }

    if (0..k).all(|j| valid_by_idx.contains_key(&j)) {
        let mut payload = Vec::with_capacity(k * expected_shard_len);
        for j in 0..k {
            payload.extend_from_slice(&valid_by_idx[&j].bytes);
        }
        payload.truncate(expected_original_len as usize);
        let computed = crc32fast::hash(&payload);
        if computed != expected_payload_crc32 {
            return Err(ErasureError::PayloadChecksumMismatch {
                expected: expected_payload_crc32,
                computed,
            });
        }
        return Ok(ErasureDecodeOutcome {
            payload,
            data_shards_used: k,
            parity_shards_used: 0,
            corrupt_shards_rejected: corrupt_rejected,
        });
    }

    let selected: Vec<(usize, &ErasureShard)> = valid_by_idx.into_iter().take(k).collect();
    let data_shards_used = selected.iter().filter(|(idx, _)| *idx < k).count();
    let parity_shards_used = k - data_shards_used;

    let mut sub_matrix = vec![vec![0u8; k]; k];
    for (row_pos, &(shard_idx, _)) in selected.iter().enumerate() {
        for (col, entry) in sub_matrix[row_pos].iter_mut().enumerate() {
            *entry = generator_entry(k, shard_idx, col);
        }
    }
    let inv = invert_gf_matrix(sub_matrix)?;

    let mut present_data: BTreeMap<usize, &[u8]> = BTreeMap::new();
    for &(idx, shard) in &selected {
        if idx < k {
            present_data.insert(idx, shard.bytes.as_slice());
        }
    }

    let mut payload = Vec::with_capacity(k * expected_shard_len);
    let mut scratch = vec![0u8; expected_shard_len];
    for (data_col, coefficients) in inv.iter().enumerate() {
        if let Some(intact) = present_data.get(&data_col) {
            payload.extend_from_slice(intact);
            continue;
        }
        scratch.fill(0);
        for (src_pos, &(_, shard)) in selected.iter().enumerate() {
            let coeff = coefficients[src_pos];
            mul_slice_xor(&mut scratch, &shard.bytes, coeff);
        }
        payload.extend_from_slice(&scratch);
    }
    payload.truncate(expected_original_len as usize);

    let computed = crc32fast::hash(&payload);
    if computed != expected_payload_crc32 {
        return Err(ErasureError::PayloadChecksumMismatch {
            expected: expected_payload_crc32,
            computed,
        });
    }

    Ok(ErasureDecodeOutcome {
        payload,
        data_shards_used,
        parity_shards_used,
        corrupt_shards_rejected: corrupt_rejected,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn choose_indices(n: usize, k: usize) -> Vec<Vec<usize>> {
        fn rec(start: usize, n: usize, k: usize, cur: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
            if cur.len() == k {
                out.push(cur.clone());
                return;
            }
            for i in start..=(n - (k - cur.len())) {
                cur.push(i);
                rec(i + 1, n, k, cur, out);
                cur.pop();
            }
        }
        let mut out = Vec::new();
        rec(0, n, k, &mut Vec::new(), &mut out);
        out
    }

    #[test]
    fn gf256_field_axioms_and_inverses() {
        for a in 1u8..=255 {
            let inv = gf_inv(a);
            assert_eq!(gf_mul(a, inv), 1, "a={a} inv={inv}");
            assert_eq!(gf_mul(inv, a), 1);
            assert_eq!(gf_mul(a, 0), 0);
            assert_eq!(gf_mul(0, a), 0);
            assert_eq!(gf_mul(a, 1), a);
        }
        for a in [2u8, 7, 19, 131, 255] {
            for b in [3u8, 41, 173, 254] {
                for c in [5u8, 99, 200] {
                    assert_eq!(gf_mul(gf_mul(a, b), c), gf_mul(a, gf_mul(b, c)));
                    assert_eq!(gf_mul(a, b ^ c), gf_mul(a, b) ^ gf_mul(a, c));
                }
            }
        }
    }

    #[test]
    fn rs_2_plus_1_4_plus_2_and_6_plus_3_exhaustive_failure_subsets() {
        let payload: Vec<u8> = (0..13_579usize)
            .map(|i| ((i.wrapping_mul(31) ^ (i >> 3)) & 0xff) as u8)
            .collect();
        let payload_crc = crc32fast::hash(&payload);

        for (k, m) in [(2u8, 1u8), (4u8, 2u8), (6u8, 3u8)] {
            let shards = encode_erasure_shards(format!("arch-{k}-{m}"), &payload, k, m).unwrap();
            assert_eq!(shards.len(), usize::from(k + m));

            let total_shard_bytes: usize = shards.iter().map(|s| s.bytes.len()).sum();
            let ratio = total_shard_bytes as f64 / payload.len() as f64;
            assert!(
                ratio <= 1.51,
                "RS {k}+{m} overhead ratio {ratio:.3} should be ~1.5x (half of RF=3 3.0x)"
            );

            let subsets = choose_indices(usize::from(k + m), usize::from(k));
            for subset in subsets {
                let surviving: Vec<ErasureShard> =
                    subset.iter().map(|&idx| shards[idx].clone()).collect();
                let decoded =
                    decode_erasure_shards(&surviving, k, m, payload.len() as u64, payload_crc)
                        .expect("every k-subset of Cauchy RS shards must decode");
                assert_eq!(decoded.payload, payload);
                assert_eq!(decoded.corrupt_shards_rejected, 0);
                let expected_parity = subset.iter().filter(|&&idx| idx >= usize::from(k)).count();
                assert_eq!(decoded.parity_shards_used, expected_parity);
            }
        }
    }

    #[test]
    fn rs_detects_and_heals_corrupted_bitrot_shards() {
        let payload: Vec<u8> = (0..40_963usize).map(|i| (i * 17 % 251) as u8).collect();
        let payload_crc = crc32fast::hash(&payload);

        let mut shards_2_1 = encode_erasure_shards("arch-bitrot-21", &payload, 2, 1).unwrap();
        shards_2_1[0].bytes[123] ^= 0x40;
        assert!(!shards_2_1[0].verify_shard_crc());
        let decoded = decode_erasure_shards(&shards_2_1, 2, 1, payload.len() as u64, payload_crc)
            .expect("2+1 must detect bit-rot via CRC32 and heal from parity");
        assert_eq!(decoded.payload, payload);
        assert_eq!(decoded.corrupt_shards_rejected, 1);
        assert_eq!(decoded.parity_shards_used, 1);

        let mut shards_4_2 = encode_erasure_shards("arch-bitrot-42", &payload, 4, 2).unwrap();
        shards_4_2[1].bytes[0] ^= 0xff;
        shards_4_2[3].bytes[500] ^= 0x01;
        let decoded = decode_erasure_shards(&shards_4_2, 4, 2, payload.len() as u64, payload_crc)
            .expect("4+2 must detect 2 corrupt data shards and heal from both parities");
        assert_eq!(decoded.payload, payload);
        assert_eq!(decoded.corrupt_shards_rejected, 2);
        assert_eq!(decoded.parity_shards_used, 2);
    }

    #[test]
    fn rs_handles_empty_single_byte_and_large_unaligned_payloads() {
        for len in [0usize, 1, 2, 3, 7, 4097, 1_048_579] {
            let payload: Vec<u8> = (0..len).map(|i| ((i * 73 + 11) & 0xff) as u8).collect();
            let crc = crc32fast::hash(&payload);
            let shards = encode_erasure_shards("arch-sizes", &payload, 4, 2).unwrap();
            let surviving = vec![
                shards[1].clone(),
                shards[3].clone(),
                shards[4].clone(),
                shards[5].clone(),
            ];
            let decoded =
                decode_erasure_shards(&surviving, 4, 2, payload.len() as u64, crc).unwrap();
            assert_eq!(decoded.payload, payload, "failed for payload len={len}");
            assert_eq!(decoded.parity_shards_used, 2);
        }
    }

    #[test]
    fn rs_rejects_insufficient_shards_and_shard_file_roundtrip() {
        let payload = b"sealed-hypertable-rdcc-chunk-payload-example-0123456789";
        let crc = crc32fast::hash(payload);
        let shards = encode_erasure_shards("arch-rt-001", payload, 2, 1).unwrap();

        let reloaded: Vec<ErasureShard> = shards
            .iter()
            .map(|s| ErasureShard::decode_file(&s.encode_file().unwrap()).unwrap())
            .collect();
        assert_eq!(reloaded, shards);

        let err =
            decode_erasure_shards(&reloaded[2..], 2, 1, payload.len() as u64, crc).unwrap_err();
        assert_eq!(
            err,
            ErasureError::InsufficientShards {
                needed: 2,
                available: 1,
                corrupt_rejected: 0,
            }
        );

        let mut degraded = vec![reloaded[0].clone(), reloaded[2].clone()];
        degraded[0].bytes[0] ^= 0x80;
        let err = decode_erasure_shards(&degraded, 2, 1, payload.len() as u64, crc).unwrap_err();
        assert_eq!(
            err,
            ErasureError::InsufficientShards {
                needed: 2,
                available: 1,
                corrupt_rejected: 1,
            }
        );
    }
}
