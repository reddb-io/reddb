use super::*;
use crate::wal_header::{decode_wal_file_header, encode_marked_wal_file_header};
use crate::wal_record::encode_main_wal_record_frame_into;
use std::io::Cursor;
use std::io::ErrorKind::{InvalidData, UnexpectedEof};

const BLOCK_SIZE: usize = BLOCK as usize;

/// A commit whose action is `size` bytes that are not zero.
fn commit(tx_id: u64, size: usize) -> Vec<u8> {
    commit_of(tx_id, vec![0xA5; size])
}

fn commit_of(tx_id: u64, action: Vec<u8>) -> Vec<u8> {
    let mut bytes = Vec::new();
    let actions = &[action];
    let frame = MainWalRecordFrameRef::TxCommitBatch { tx_id, actions };
    encode_main_wal_record_frame_into(frame, 1, &mut bytes).expect("encode");
    bytes
}

/// A log without its reserve of zeros.
struct Log(Vec<u8>);

impl Log {
    fn new() -> Self {
        Self(encode_marked_wal_file_header().to_vec())
    }

    fn wave(&mut self, records: &[Vec<u8>]) -> std::ops::Range<usize> {
        let start = self.0.len();
        let mut wave = vec![0; WAL_WAVE_MARK_BYTES];
        wave.extend(records.concat());
        complete_wal_wave_mark(&mut wave, start as u64).expect("mark");
        self.0.extend(wave);
        start..self.0.len()
    }

    /// A wave that makes the next one begin at `offset` in its block.
    fn wave_up_to(&mut self, tx_id: u64, offset: usize) {
        let begin = self.0.len() + WAL_WAVE_MARK_BYTES + commit(tx_id, 1).len() - 1;
        let size = 1 + (offset + 2 * BLOCK_SIZE - 1 - begin % BLOCK_SIZE) % BLOCK_SIZE;
        self.wave(&[commit(tx_id, size)]);
        assert_eq!(self.0.len() % BLOCK_SIZE, offset);
    }
}

/// The commits that can be read, and how the log ends.
fn read(log: &[u8]) -> (Vec<u64>, Option<io::ErrorKind>) {
    read_from(log, 0)
}

/// Read all, but start again in the middle after `restart` records.
fn read_from(log: &[u8], restart: usize) -> (Vec<u64>, Option<io::ErrorKind>) {
    let mut image = log.to_vec();
    image.resize(log.len().next_multiple_of(BLOCK_SIZE) + 2 * BLOCK_SIZE, 0);
    read_file(&image, restart)
}

/// As [`read_from`], for a file that ends where `image` does.
fn read_file(image: &[u8], restart: usize) -> (Vec<u64>, Option<io::ErrorKind>) {
    let frames = || {
        let header = decode_wal_file_header(&image[..8].try_into().unwrap()).expect("header");
        let mut file = Cursor::new(image);
        file.set_position(8);
        WalFrames::new(file, header, 1)
    };
    let mut records = frames();
    let mut found = Vec::new();
    loop {
        if restart > 0 && found.len() == restart {
            let position = records.position();
            records = frames();
            records.resume_at(position).expect("resume");
        }
        match records.next() {
            Some(Ok((_, MainWalRecordFrame::TxCommitBatch { tx_id, .. }))) => found.push(tx_id),
            Some(Ok(other)) => panic!("unexpected {other:?}"),
            Some(Err(error)) => return (found, Some(error.kind())),
            None => return (found, None),
        }
    }
}

/// The log after a power cut that lost the blocks in `lost` of a wave.
fn without_blocks(log: &[u8], wave: &std::ops::Range<usize>, lost: usize) -> Vec<u8> {
    let mut image = log.to_vec();
    let first = wave.start / BLOCK_SIZE;
    for (at, byte) in image[wave.clone()].iter_mut().enumerate() {
        if lost >> ((wave.start + at) / BLOCK_SIZE - first) & 1 == 1 {
            *byte = 0;
        }
    }
    image
}

fn blocks(wave: &std::ops::Range<usize>) -> usize {
    (wave.end - 1) / BLOCK_SIZE - wave.start / BLOCK_SIZE + 1
}

/// Three commits, the second one with blocks that are zeros.
fn three_commits() -> Vec<Vec<u8>> {
    vec![commit(2, 90), commit_of(3, vec![0; 1100]), commit(4, 300)]
}

#[test]
fn the_last_wave_is_dropped_whichever_of_its_blocks_are_missing() {
    for offset in 0..BLOCK_SIZE {
        let mut log = Log::new();
        log.wave_up_to(1, offset);
        let wave = log.wave(&three_commits());
        assert_eq!(read(&log.0), (vec![1, 2, 3, 4], None));
        for lost in 1..1 << blocks(&wave) {
            let image = without_blocks(&log.0, &wave, lost);
            for restart in [0, 1] {
                let (found, end) = read_from(&image, restart);
                let context = format!("offset {offset}, lost {lost:b}, {found:?}, {end:?}");
                assert!([1, 2, 3, 4].starts_with(&found), "{context}");
                assert!(!found.is_empty(), "{context}");
                assert_ne!(end, Some(InvalidData), "{context}");
                assert!(found.len() == 4 || image != log.0, "{context}");
            }
        }
    }
}

/// A full disk can stop a write at any byte.
#[test]
fn the_last_wave_is_dropped_wherever_its_write_stopped() {
    for offset in [8, 100, 490, 505] {
        let mut log = Log::new();
        log.wave_up_to(1, offset);
        let wave = log.wave(&three_commits());
        for stop in wave.clone() {
            for restart in [0, 1] {
                let (found, end) = read_from(&log.0[..stop], restart);
                let context = format!("offset {offset}, stop {stop}, {found:?}, {end:?}");
                assert!([1, 2, 3].starts_with(&found), "{context}");
                assert!(!found.is_empty(), "{context}");
                // Without a part of the last checksum only, it can be damage.
                if stop + 4 <= wave.end {
                    assert_ne!(end, Some(InvalidData), "{context}");
                } else {
                    assert!(end.is_some(), "{context}");
                }
            }
        }
        // The mark that a start writes behind the log stopped.
        let end = log.0.len();
        let mark = log.wave(&[]);
        for stop in mark {
            let (found, ends) = read(&log.0[..stop]);
            assert_eq!(found, [1, 2, 3, 4], "{offset}, {stop}");
            assert_eq!(ends.is_none(), stop == end, "{offset}, {stop}");
            assert_ne!(ends, Some(InvalidData), "{offset}, {stop}");
        }
    }
}

/// The same without zeros behind the log: the end of the file is the proof,
/// also when only a part of the last checksum is missing.
#[test]
fn the_last_wave_is_dropped_wherever_the_file_ends() {
    for offset in [8, 100, 490, 505] {
        let mut log = Log::new();
        log.wave_up_to(1, offset);
        let wave = log.wave(&three_commits());
        for restart in [0, 1] {
            assert_eq!(read_file(&log.0, restart), (vec![1, 2, 3, 4], None));
            for stop in wave.clone() {
                let (found, end) = read_file(&log.0[..stop], restart);
                let context = format!("offset {offset}, stop {stop}, {found:?}, {end:?}");
                assert!([1, 2, 3].starts_with(&found), "{context}");
                assert!(!found.is_empty(), "{context}");
                assert_ne!(end, Some(InvalidData), "{context}");
            }
        }
    }
}

/// The missing end of a later write says nothing about the one before it.
#[test]
fn a_damaged_wave_is_not_dropped_because_the_next_one_was_cut_off() {
    for offset in [8, 100, 490, 505] {
        let mut log = Log::new();
        log.wave_up_to(1, offset);
        let damaged = log.wave(&[commit(2, 90)]);
        let last = log.wave(&[commit(3, 40)]);
        for at in damaged {
            let mut image = log.0.clone();
            image[at] ^= 0x80;
            for stop in last.start..=last.end {
                let (found, end) = read_file(&image[..stop], 0);
                assert_eq!(found, [1], "offset {offset}, byte {at}, stop {stop}");
                assert_eq!(end, Some(InvalidData), "{offset}, byte {at}, stop {stop}");
            }
        }
    }
}

#[test]
fn the_first_wave_after_a_checkpoint_is_dropped_too() {
    let mut log = Log::new();
    let wave = log.wave(&three_commits());
    for lost in 1..1 << blocks(&wave) {
        let (found, end) = read(&without_blocks(&log.0, &wave, lost));
        assert!([2, 3, 4].starts_with(&found), "{lost:b}: {found:?}");
        assert_ne!(end, Some(InvalidData), "{lost:b}");
    }
}

#[test]
fn a_damaged_byte_in_the_last_wave_is_never_an_unfinished_write() {
    for offset in [8, 100, 490, 505] {
        let mut log = Log::new();
        log.wave_up_to(1, offset);
        let wave = log.wave(&three_commits());
        for at in wave {
            for damage in [1, 0x80, log.0[at]] {
                let mut image = log.0.clone();
                image[at] ^= damage;
                if image == log.0 {
                    continue;
                }
                for restart in [0, 1] {
                    let (found, end) = read_from(&image, restart);
                    assert!([1, 2, 3, 4].starts_with(&found), "{at}: {found:?}");
                    assert_eq!(end, Some(InvalidData), "offset {offset}, byte {at}");
                }
            }
        }
    }
}

#[test]
fn a_wave_with_another_one_behind_it_is_never_dropped() {
    for offset in [8, 100, 490, 505] {
        // The later wave can be of a version that writes no marks.
        for marked in [true, false] {
            let mut log = Log::new();
            log.wave_up_to(1, offset);
            let wave = log.wave(&three_commits());
            if marked {
                log.wave(&[commit(5, 40)]);
            } else {
                log.0.extend(commit(5, 40));
            }
            assert_eq!(read(&log.0), (vec![1, 2, 3, 4, 5], None));
            for lost in 1..1 << blocks(&wave) {
                let image = without_blocks(&log.0, &wave, lost);
                // The mark is all that tells such a wave from an old one.
                let mark = wave.start..wave.start + WAL_WAVE_MARK_BYTES;
                let mark_lost = image[mark.clone()] != log.0[mark];
                if image != log.0 && (marked || !mark_lost) {
                    let end = read(&image).1;
                    assert_eq!(end, Some(InvalidData), "{offset}, {marked}, {lost:b}");
                }
            }
            for at in wave {
                let mut image = log.0.clone();
                image[at] ^= 1;
                assert_eq!(
                    read(&image).1,
                    Some(InvalidData),
                    "{offset}, {marked}, {at}"
                );
            }
        }
    }
}

#[test]
fn a_length_beyond_the_end_of_the_file_does_not_drop_what_follows() {
    let mut log = Log::new();
    let wave = log.wave(&[commit(1, 100)]);
    log.wave(&[commit(2, 100)]);
    // The length of the action: behind type, term, epoch, number and count.
    let length = wave.start + WAL_WAVE_MARK_BYTES + 1 + 8 + 8 + 8 + 4;
    log.0[length + 2] = 0x40;
    assert_eq!(read(&log.0), (vec![], Some(InvalidData)));
}

#[test]
fn a_wave_that_was_cut_does_not_judge_the_next_one() {
    for offset in 0..BLOCK_SIZE {
        let mut log = Log::new();
        log.wave_up_to(1, offset);
        let wave = log.wave(&three_commits());
        let cut = wave.start + WAL_WAVE_MARK_BYTES + commit(2, 90).len();
        log.0.truncate(cut);
        // What a start writes behind the cut, itself unfinished.
        let mark = log.wave(&[]);
        for lost in 1..1 << blocks(&mark) {
            let (found, end) = read(&without_blocks(&log.0, &mark, lost));
            assert_eq!(found, [1, 2], "{offset}, {lost:b}");
            assert_ne!(end, Some(InvalidData), "{offset}, {lost:b}");
        }
        let next = log.wave(&[commit(5, 700), commit(6, 700)]);
        assert_eq!(read(&log.0), (vec![1, 2, 5, 6], None));
        for lost in 1..1 << blocks(&next) {
            let (found, end) = read(&without_blocks(&log.0, &next, lost));
            assert!([1, 2, 5, 6].starts_with(&found) && found.len() >= 2);
            assert_ne!(end, Some(InvalidData), "{offset}, {lost:b}");
        }
    }
}

/// The mark of a wave that a start cut still names its old end, and all that
/// was written after that start can stand in front of it.
#[test]
fn a_damaged_mark_behind_a_cut_does_not_drop_later_waves() {
    let mut log = Log::new();
    let wave = log.wave(&three_commits());
    let cut = wave.start + WAL_WAVE_MARK_BYTES + commit(2, 90).len();
    log.0.truncate(cut);
    let mark = log.wave(&[]);
    log.wave(&[commit(5, 40)]);
    assert!(log.0.len() < wave.end);
    assert_eq!(read(&log.0), (vec![2, 5], None));
    for at in mark {
        for damage in [1, 0x80, log.0[at]] {
            let mut image = log.0.clone();
            image[at] ^= damage;
            if image != log.0 {
                assert_eq!(read(&image), (vec![2], Some(InvalidData)), "byte {at}");
            }
        }
    }
}

#[test]
fn a_log_without_marks_keeps_its_rules() {
    let mut log = crate::wal_header::encode_wal_file_header_v4().to_vec();
    log.extend(commit(1, 700));
    let last = log.len();
    log.extend(commit(2, 700));
    // The end is missing, or a part in the middle.
    let (found, end) = read(&log[..last + 300]);
    assert_eq!((found, end), (vec![1], Some(UnexpectedEof)));
    let mut image = log.clone();
    image[last..last + 40].fill(0);
    assert_eq!(read(&image), (vec![1], Some(InvalidData)));

    // Marks behind it are the proof that it was flushed.
    let mut marked = Log(log);
    marked.wave(&[commit(3, 40)]);
    assert_eq!(read(&marked.0), (vec![1, 2, 3], None));
    let mut image = marked.0.clone();
    let length = last + 1 + 8 + 8 + 8 + 4;
    image[length + 2] = 0x40;
    assert_eq!(read(&image), (vec![1], Some(InvalidData)));
}

#[test]
fn a_mark_at_another_place_is_no_mark() {
    let mut other = Log::new();
    other.wave_up_to(9, 77);
    let copied = other.wave(&[commit(8, 10)]);
    let mut log = Log::new();
    let value = other.0[copied].to_vec();
    let wave = log.wave(&[commit(1, 600), commit_of(2, value)]);
    let image = without_blocks(&log.0, &wave, 1);
    assert_eq!(read(&image), (vec![], Some(UnexpectedEof)));
}
