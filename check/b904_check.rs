//! Check of B-904: the same damaged logs, read by the decoder before and after.
//! Prints one character per log: k = all commits, d = the last, never confirmed
//! commit dropped, R = refuses to open, L = CONFIRMED commits dropped silently.
use reddb_file::{
    decode_main_wal_record_frame, encode_main_wal_record_frame_into, encode_store_wal_action_frame,
    MainWalRecordFrameRef, StoreWalActionFrame as Action, WAL_FILE_VERSION, WAL_FILE_VERSION_V4,
};
use std::collections::BTreeMap;
use std::io::{Cursor, ErrorKind};

const HEADER: usize = 8;
const PAGE: usize = 4096;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn chance(&mut self, part: f64) -> bool {
        (self.next() >> 11) as f64 / ((1u64 << 53) as f64) < part
    }
}

/// What `WalIterator` does with a preallocated log (`storage/wal/reader.rs`).
fn open(log: &[u8]) -> Result<usize, String> {
    let (mut at, mut commits) = (HEADER, 0);
    loop {
        let mut cursor = Cursor::new(&log[at..]);
        match decode_main_wal_record_frame(&mut cursor, WAL_FILE_VERSION_V4, 1) {
            Ok(Some(_)) => {
                at += cursor.position() as usize;
                commits += 1;
            }
            Ok(None) => {
                return match log[at..].iter().any(|byte| *byte != 0) {
                    true => Err("non-zero bytes behind the end".into()),
                    false => Ok(commits),
                }
            }
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => return Ok(commits),
            Err(error) => {
                if let Some(last) = log[at..].iter().rposition(|byte| *byte != 0) {
                    let mut trimmed = Cursor::new(&log[at..at + last + 1]);
                    let again = decode_main_wal_record_frame(&mut trimmed, WAL_FILE_VERSION, 1);
                    if again.is_err_and(|error| error.kind() == ErrorKind::UnexpectedEof) {
                        return Ok(commits);
                    }
                }
                return Err(error.to_string());
            }
        }
    }
}

fn frame(tx_id: u64, actions: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    let frame = MainWalRecordFrameRef::TxCommitBatch { tx_id, actions };
    encode_main_wal_record_frame_into(frame, 3, &mut out).unwrap();
    out
}

fn bytes(rng: &mut Rng, from: usize, to: usize) -> Vec<u8> {
    let length = from + rng.below(to - from);
    (0..length).map(|_| rng.next() as u8).collect()
}

fn action(action: Action) -> Vec<u8> {
    encode_store_wal_action_frame(&action).unwrap()
}

fn rows(rng: &mut Rng, count: usize, from: usize, to: usize) -> Vec<u8> {
    action(Action::BulkUpsertEntityRecords {
        collection: "item".into(),
        records: (0..count).map(|_| bytes(rng, from, to)).collect(),
    })
}

fn one_row(rng: &mut Rng) -> Vec<u8> {
    action(Action::UpsertEntityRecord {
        collection: "item".into(),
        record: bytes(rng, 60, 200),
    })
}

fn ids(count: u64) -> Vec<u8> {
    action(Action::BulkDeleteEntityRecords {
        collection: "item".into(),
        entity_ids: (5000..5000 + count).collect(),
    })
}

fn stamps(count: u64) -> Vec<u8> {
    action(Action::BulkStampXmax {
        collection: "item".into(),
        stamp: 77,
        branch_epoch: None,
        entity_ids: (5000..5000 + count).collect(),
    })
}

/// Some confirmed commits, each forced to the disk.
fn confirmed(rng: &mut Rng, count: usize) -> Vec<u8> {
    let mut log = vec![1; HEADER];
    for tx in 0..count {
        let actions: Vec<_> = (0..1 + rng.below(3)).map(|_| one_row(rng)).collect();
        log.extend(frame(tx as u64 + 1, &actions));
    }
    log
}

/// The commits that the power cut meets: one write, one flush, no answer yet.
fn unconfirmed(rng: &mut Rng, shape: &str) -> Vec<u8> {
    match shape {
        "INSERT of 200 rows" => frame(90, &[rows(rng, 200, 100, 400)]),
        "INSERT of 20 rows of 10 KB" => frame(90, &[rows(rng, 20, 9_000, 11_000)]),
        "transaction, 500 rows" => {
            let actions: Vec<_> = (0..500).map(|_| one_row(rng)).collect();
            frame(90, &actions)
        }
        "DELETE of 20,000 rows" => frame(90, &[ids(20_000)]),
        "UPDATE of 2,000 rows" => frame(90, &[stamps(2_000), rows(rng, 2_000, 100, 200)]),
        "20 small commits together" => (0..20)
            .flat_map(|tx| {
                let actions = [one_row(rng), one_row(rng)];
                frame(90 + tx, &actions)
            })
            .collect(),
        "INSERT of 280 MB" => {
            let record = bytes(rng, 1000, 1001);
            frame(
                90,
                &[action(Action::BulkUpsertEntityRecords {
                    collection: "item".into(),
                    records: vec![record; 280_000],
                })],
            )
        }
        _ => unreachable!(),
    }
}

/// The disk has kept some of the pages, the others are as before: zero.
fn power_cut(rng: &mut Rng, sure: &[u8], new: &[u8], pattern: &str) -> Vec<u8> {
    let end = sure.len() + new.len();
    let mut log = sure.to_vec();
    log.extend_from_slice(new);
    log.resize(end.next_multiple_of(256 * 1024), 0);
    let pages = sure.len() / PAGE..end.div_ceil(PAGE);
    let kept_share = [0.3, 0.7, 0.95][rng.below(3)];
    let from = pages.start + rng.below(pages.len());
    let to = from + 1 + rng.below(pages.len() / 4 + 1);
    for page in pages.clone() {
        let kept = match pattern {
            "a prefix" => page < from,
            "single pages missing" => rng.chance(kept_share),
            "one hole" => !(from..to).contains(&page),
            "a hole and the end" => !(from..to).contains(&page) && page < to + (pages.end - to.min(pages.end)) / 2,
            _ => unreachable!(),
        };
        if !kept {
            let range = (page * PAGE).max(sure.len())..((page + 1) * PAGE).min(log.len());
            if range.start < range.end {
                log[range].fill(0);
            }
        }
    }
    log
}

fn show(name: &str, results: &str) {
    let mut counts = BTreeMap::new();
    for result in results.chars() {
        *counts.entry(result).or_insert(0) += 1;
    }
    println!("== {name}: {counts:?}\n   {results}");
}

#[test]
fn power_cuts() {
    for shape in [
        "INSERT of 200 rows",
        "INSERT of 20 rows of 10 KB",
        "transaction, 500 rows",
        "DELETE of 20,000 rows",
        "UPDATE of 2,000 rows",
        "20 small commits together",
        "INSERT of 280 MB",
    ] {
        for pattern in ["a prefix", "single pages missing", "one hole", "a hole and the end"] {
            let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
            let trials = if shape == "INSERT of 280 MB" { 12 } else { 2000 };
            let mut results = String::new();
            let mut errors: BTreeMap<String, usize> = BTreeMap::new();
            for _ in 0..trials {
                let commits = 3 + rng.below(30);
                let sure = confirmed(&mut rng, commits);
                let new = unconfirmed(&mut rng, shape);
                let mut whole = sure.clone();
                whole.extend_from_slice(&new);
                let all = if trials == 12 { commits + 1 } else { open(&whole).unwrap() };
                let log = power_cut(&mut rng, &sure, &new, pattern);
                results.push(match open(&log) {
                    Ok(there) if there == all => 'k',
                    Ok(there) if there >= commits => 'd',
                    Ok(_) => 'L',
                    Err(error) => {
                        let words: String = error.chars().filter(|c| !c.is_ascii_digit()).collect();
                        *errors.entry(words).or_default() += 1;
                        'R'
                    }
                });
            }
            show(&format!("power cut, {shape}, {pattern}"), &results);
            println!("   {errors:?}");
        }
    }
}

const COUNT_AT: usize = 1 + 8 + 8 + 8;

/// `commits` confirmed commits, one number in one of them damaged.
fn damaged(name: &str, trials: usize, mut change: impl FnMut(&mut Rng, &mut Vec<Vec<u8>>) -> bool) {
    let mut rng = Rng(0xD1B5_4A32_D192_ED03);
    let mut results = String::new();
    let mut examples = Vec::new();
    while results.len() < trials {
        let commits = 2 + rng.below(12);
        let mut frames: Vec<Vec<u8>> = (0..commits)
            .map(|tx| {
                let actions: Vec<_> = (0..1 + rng.below(4)).map(|_| one_row(&mut rng)).collect();
                frame(tx as u64 + 1, &actions)
            })
            .collect();
        let before = frames.clone();
        if !change(&mut rng, &mut frames) || frames == before {
            continue;
        }
        let mut log = vec![1; HEADER];
        log.extend(frames.concat());
        log.resize(256 * 1024, 0);
        results.push(match open(&log) {
            Ok(there) if there == frames.len() => 'k',
            Ok(there) => {
                if examples.len() < 3 {
                    examples.push(format!("{there} of {} left", frames.len()));
                }
                'L'
            }
            Err(_) => 'R',
        });
    }
    show(&format!("damaged, {name}"), &results);
    println!("   {examples:?}");
}

fn put(frame: &mut [u8], at: usize, value: u32) {
    frame[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

fn get(frame: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(frame[at..at + 4].try_into().unwrap())
}

/// Where the length of a random entry of the commit stands.
fn a_length(rng: &mut Rng, frame: &[u8]) -> usize {
    let mut at = COUNT_AT + 4;
    for _ in 0..rng.below(get(frame, COUNT_AT) as usize) {
        at += 4 + get(frame, at) as usize;
    }
    at
}

#[test]
fn damaged_numbers() {
    damaged("one bit of a length", 20_000, |rng, frames| {
        let which = rng.below(frames.len());
        let at = a_length(rng, &frames[which]);
        let value = get(&frames[which], at) ^ (1 << rng.below(32));
        put(&mut frames[which], at, value);
        true
    });
    damaged("one bit of a count", 20_000, |rng, frames| {
        let which = rng.below(frames.len());
        let value = get(&frames[which], COUNT_AT) ^ (1 << rng.below(32));
        put(&mut frames[which], COUNT_AT, value);
        true
    });
    damaged("any length", 20_000, |rng, frames| {
        let which = rng.below(frames.len());
        let at = a_length(rng, &frames[which]);
        put(&mut frames[which], at, rng.next() as u32);
        true
    });
    damaged("any count", 20_000, |rng, frames| {
        let which = rng.below(frames.len());
        put(&mut frames[which], COUNT_AT, rng.next() as u32);
        true
    });
    for before_end in 0..6 {
        let name = format!("the last length of a commit points {before_end} bytes before the end of the log");
        damaged(&name, 2_000, |rng, frames| {
            let which = rng.below(frames.len());
            let mut at = COUNT_AT + 4;
            for _ in 1..get(&frames[which], COUNT_AT) {
                at += 4 + get(&frames[which], at) as usize;
            }
            let rest = frames[which].len() - at - 4 + frames[which + 1..].concat().len();
            put(&mut frames[which], at, (rest - before_end) as u32);
            true
        });
    }
    damaged("count too large, and the checksum is a small number", 300, |rng, frames| {
        // The checksum is then read as the length of the next entry.
        let which = rng.below(frames.len() - 1);
        let action = one_row(rng);
        let rest = frames[which + 1..].concat().len() as u32;
        for tx in 1_000..3_000_000u64 {
            let good = frame(tx, std::slice::from_ref(&action));
            if get(&good, good.len() - 4) < rest {
                frames[which] = good;
                let more = 2 + rng.below(1000) as u32;
                put(&mut frames[which], COUNT_AT, more);
                return true;
            }
        }
        false
    });
    damaged("count above 1,000,000 in the last commit, whose checksum ends in 0", 300, |rng, frames| {
        let action = one_row(rng);
        let last = frames.len() - 1;
        for tx in 1_000.. {
            let good = frame(tx, std::slice::from_ref(&action));
            if good[good.len() - 1] == 0 && good[good.len() - 2] != 0 {
                frames[last] = good;
                put(&mut frames[last], COUNT_AT, 1 | 1 << (20 + rng.below(12)));
                return true;
            }
        }
        false
    });
    damaged("one bit of the length of a page image before the commits", 20_000, |rng, frames| {
        let data = bytes(rng, 4000, 4001);
        let mut image = Vec::new();
        let record = MainWalRecordFrameRef::FullPageImage { tx_id: 1, page_id: 4, ckpt_epoch: 2, data: &data };
        encode_main_wal_record_frame_into(record, 3, &mut image).unwrap();
        let at = image.len() - 4 - 4000 - 4;
        assert_eq!(get(&image, at), 4000);
        put(&mut image, at, 4000 ^ (1 << rng.below(32)));
        frames.insert(0, image);
        true
    });
}

/// How much the decoder asks for, for a length without bytes behind it.
#[test]
fn a_large_length_without_bytes() {
    let mut log = vec![1; HEADER];
    let mut broken = frame(1, &[vec![1, 3, 4, 0, 0, 0, b'i', b't', b'e', b'm']]);
    put(&mut broken, COUNT_AT, u32::MAX);
    put(&mut broken, COUNT_AT + 4, u32::MAX);
    log.extend(broken);
    log.resize(64 << 20, 0);
    let started = std::time::Instant::now();
    println!("== 4 GB length and count, 64 MB log: {:?} in {:?}", open(&log), started.elapsed());
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    println!("   {:?}", status.lines().find(|line| line.starts_with("VmHWM")));
    // A count without entries: the zero reserve is read as empty entries.
    let mut log = vec![1; HEADER];
    let mut broken = frame(1, &[]);
    put(&mut broken, COUNT_AT, u32::MAX);
    log.extend(broken);
    log.resize(64 << 20, 0);
    println!("== 4 G entries, 64 MB of zeros: {:?}", open(&log));
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    println!("   {:?}", status.lines().find(|line| line.starts_with("VmHWM")));
}

#[test]
fn one_byte_of_a_log() {
    damaged("any one byte of a commit", 40_000, |rng, frames| {
        let which = rng.below(frames.len());
        let at = rng.below(frames[which].len());
        frames[which][at] ^= 1 + rng.below(255) as u8;
        true
    });
}

/// A confirmed commit of 1,000,001 entries, then three others.
#[test]
fn a_commit_of_many_entries() {
    let mut rng = Rng(0xA24B_AED4_963E_E407);
    let entry = one_row(&mut rng);
    let entries = vec![entry.clone(); 1_000_001];
    let mut log = vec![1; HEADER];
    log.extend(frame(1, &entries));
    let end = log.len();
    for tx in 2..5 {
        log.extend(frame(tx, &[one_row(&mut rng)]));
    }
    log.resize(log.len() + 256 * 1024, 0);
    println!("== intact, 1,000,001 entries: {:?} (4 is right)", open(&log));
    for name in ["a length", "any byte"] {
        let mut results = String::new();
        for _ in 0..60 {
            let at = match name {
                "a length" => {
                    HEADER + COUNT_AT + 4 + rng.below(entries.len()) * (4 + entry.len()) + rng.below(4)
                }
                _ => HEADER + rng.below(end - HEADER),
            };
            let old = log[at];
            log[at] ^= 1 + rng.below(255) as u8;
            results.push(match open(&log) {
                Ok(4) => 'k',
                Ok(_) => 'L',
                Err(_) => 'R',
            });
            log[at] = old;
        }
        show(&format!("damaged, 1,000,001 entries, {name}"), &results);
    }
    // The same commit, never confirmed: cut off, and with pages missing.
    let sure = confirmed(&mut rng, 5);
    let new = frame(90, &entries);
    for pattern in ["a prefix", "single pages missing", "one hole", "a hole and the end"] {
        let mut results = String::new();
        for _ in 0..40 {
            let log = power_cut(&mut rng, &sure, &new, pattern);
            results.push(match open(&log) {
                Ok(6) => 'k',
                Ok(5) => 'd',
                Ok(_) => 'L',
                Err(_) => 'R',
            });
        }
        show(&format!("power cut, 1,000,001 entries, {pattern}"), &results);
    }
}
