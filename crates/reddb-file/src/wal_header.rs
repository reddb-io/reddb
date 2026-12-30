use std::io::{self, Read};

pub const WAL_FILE_MAGIC: &[u8; 4] = b"RDBW";
pub const WAL_FILE_VERSION: u8 = 3;
pub const WAL_FILE_VERSION_V2: u8 = 2;
pub const WAL_FILE_VERSION_V4: u8 = 4;
pub const WAL_FILE_HEADER_BYTES: usize = 8;
const MARKED_BYTE: usize = 5;
pub const PREALLOC_WAL_INITIAL_BYTES: u64 = 256 * 1024;
pub const MAIN_WAL_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalFileHeader {
    pub version: u8,
    pub marked: bool,
}

pub fn encode_wal_file_header() -> [u8; WAL_FILE_HEADER_BYTES] {
    let mut header = [0u8; WAL_FILE_HEADER_BYTES];
    header[0..4].copy_from_slice(WAL_FILE_MAGIC);
    header[4] = WAL_FILE_VERSION;
    header
}

pub fn encode_wal_file_header_v4() -> [u8; WAL_FILE_HEADER_BYTES] {
    let mut header = [0u8; WAL_FILE_HEADER_BYTES];
    header[0..4].copy_from_slice(WAL_FILE_MAGIC);
    header[4] = WAL_FILE_VERSION_V4;
    header
}

pub fn encode_marked_wal_file_header() -> [u8; WAL_FILE_HEADER_BYTES] {
    let mut header = encode_wal_file_header_v4();
    header[MARKED_BYTE] = 1;
    header
}

pub fn decode_wal_file_header(header: &[u8; WAL_FILE_HEADER_BYTES]) -> io::Result<WalFileHeader> {
    if &header[0..4] != WAL_FILE_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid WAL magic bytes",
        ));
    }

    let version = header[4];
    if version != WAL_FILE_VERSION
        && version != WAL_FILE_VERSION_V2
        && version != WAL_FILE_VERSION_V4
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unsupported WAL version: {version}"),
        ));
    }

    Ok(WalFileHeader {
        version,
        marked: version == WAL_FILE_VERSION_V4 && header[MARKED_BYTE] == 1,
    })
}

pub fn read_wal_file_header<R: Read>(reader: &mut R) -> io::Result<Option<WalFileHeader>> {
    let mut start = Vec::with_capacity(WAL_FILE_HEADER_BYTES + 1);
    reader
        .by_ref()
        .take(WAL_FILE_HEADER_BYTES as u64)
        .read_to_end(&mut start)?;
    let Ok(header) = <[u8; WAL_FILE_HEADER_BYTES]>::try_from(start.as_slice()) else {
        return Ok(None);
    };
    if header == [0; WAL_FILE_HEADER_BYTES] && reader.by_ref().take(1).read_to_end(&mut start)? == 0
    {
        return Ok(None);
    }
    decode_wal_file_header(&header).map(Some)
}

pub fn next_prealloc_wal_size_with_cap(needed: u64, target_cap: Option<u64>) -> u64 {
    let cap = match target_cap {
        Some(raw) if raw > 0 => raw.clamp(512 * 1024, MAIN_WAL_SEGMENT_BYTES),
        _ => 8 * 1024 * 1024,
    };
    let mut tier = PREALLOC_WAL_INITIAL_BYTES;
    while tier < cap {
        if needed <= tier {
            return tier;
        }
        tier = tier.saturating_mul(2).min(cap);
    }
    if needed <= cap {
        return cap;
    }
    let step = (cap / 2).clamp(512 * 1024, 4 * 1024 * 1024);
    let rem = needed % step;
    if rem == 0 {
        needed
    } else {
        needed.saturating_add(step - rem)
    }
}

pub fn next_prealloc_wal_size(needed: u64) -> u64 {
    next_prealloc_wal_size_with_cap(needed, None)
}

pub fn next_main_wal_segment_boundary(pos: u64) -> u64 {
    (pos / MAIN_WAL_SEGMENT_BYTES + 1) * MAIN_WAL_SEGMENT_BYTES
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_log_without_room_for_a_record_is_empty() {
        let header = encode_marked_wal_file_header();
        for empty in [&[][..], &header[..5], &[0; WAL_FILE_HEADER_BYTES]] {
            assert_eq!(read_wal_file_header(&mut &*empty).expect("empty"), None);
        }
        let read = read_wal_file_header(&mut &header[..]).expect("header");
        assert!(read.is_some_and(|header| header.marked));
        for behind in [0, 1] {
            let damaged = [0, 0, 0, 0, 0, 0, 0, 0, behind];
            assert!(read_wal_file_header(&mut &damaged[..]).is_err());
        }
    }

    #[test]
    fn wal_file_header_encodes_current_version() {
        let header = encode_wal_file_header();
        assert_eq!(&header[0..4], WAL_FILE_MAGIC);
        assert_eq!(header[4], WAL_FILE_VERSION);
        assert_eq!(
            decode_wal_file_header(&header).unwrap().version,
            WAL_FILE_VERSION
        );
    }

    #[test]
    fn wal_file_header_accepts_legacy_v2() {
        let mut header = encode_wal_file_header();
        header[4] = WAL_FILE_VERSION_V2;
        assert_eq!(
            decode_wal_file_header(&header).unwrap().version,
            WAL_FILE_VERSION_V2
        );
    }

    #[test]
    fn wal_file_header_rejects_bad_magic_and_version() {
        let mut bad_magic = encode_wal_file_header();
        bad_magic[0] = b'X';
        assert_eq!(
            decode_wal_file_header(&bad_magic).unwrap_err().to_string(),
            "Invalid WAL magic bytes"
        );

        let mut bad_version = encode_wal_file_header();
        bad_version[4] = 99;
        assert_eq!(
            decode_wal_file_header(&bad_version)
                .unwrap_err()
                .to_string(),
            "Unsupported WAL version: 99"
        );
    }

    #[test]
    fn main_wal_segment_boundary_rounds_strictly_above_position() {
        assert_eq!(next_main_wal_segment_boundary(0), MAIN_WAL_SEGMENT_BYTES);
        assert_eq!(next_main_wal_segment_boundary(8), MAIN_WAL_SEGMENT_BYTES);
        assert_eq!(
            next_main_wal_segment_boundary(MAIN_WAL_SEGMENT_BYTES - 1),
            MAIN_WAL_SEGMENT_BYTES
        );
        assert_eq!(
            next_main_wal_segment_boundary(MAIN_WAL_SEGMENT_BYTES),
            2 * MAIN_WAL_SEGMENT_BYTES
        );
        assert_eq!(
            next_main_wal_segment_boundary(MAIN_WAL_SEGMENT_BYTES + 1),
            2 * MAIN_WAL_SEGMENT_BYTES
        );
    }

    #[test]
    fn hardware_tuned_prealloc_wal_size_scales_cap_without_bloating_initial_tier() {
        assert_eq!(
            next_prealloc_wal_size_with_cap(1024, Some(16 * 1024 * 1024)),
            PREALLOC_WAL_INITIAL_BYTES
        );
        assert_eq!(
            next_prealloc_wal_size_with_cap(9 * 1024 * 1024, Some(16 * 1024 * 1024)),
            16 * 1024 * 1024
        );
        assert_eq!(
            next_prealloc_wal_size_with_cap(9 * 1024 * 1024, None),
            12 * 1024 * 1024
        );
        assert_eq!(
            next_prealloc_wal_size_with_cap(3 * 1024 * 1024, Some(2 * 1024 * 1024)),
            3 * 1024 * 1024
        );
    }
}
