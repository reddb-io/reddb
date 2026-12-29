//! Reading a main WAL file, and telling a write that never finished from
//! damage.
//!
//! A log is written in waves: all records that wait are written together and
//! flushed once, and the next wave is written only after that. So a power cut
//! can leave only the last wave incomplete. Any of its 512-byte blocks can be
//! missing, not only its end, and a missing block reads as zeros, because the
//! space of a V4 log is zeroed and flushed before it is used. A write that the
//! system stopped, for example on a full disk, can end at any byte.
//!
//! Nobody was told that the records of an unfinished wave are stored, so
//! recovery drops them. Every other record was confirmed: if it can't be read,
//! the log is damaged and must not be cut (B-909, B-910).
//!
//! To know where the last wave begins, each wave begins with a mark. It is an
//! empty commit (`tx_id` 0, no actions), which versions without marks read and
//! apply as nothing, in every lane of the log. Its `term` is its own position
//! in the file, so a copied mark, or a value that looks like one, does not
//! count. Its `ownership_epoch` holds the length of the wave and how many of
//! its blocks are zeros because that is their content.

use crate::wal_header::{WalFileHeader, WAL_FILE_HEADER_BYTES, WAL_FILE_VERSION_V4};
use crate::wal_record::{
    decode_main_wal_record_frame_with_authority, encode_main_wal_record_frame_with_authority_into,
    MainWalRecordAuthority, MainWalRecordFrame, MainWalRecordFrameRef, MainWalRecordType,
};
use crate::WAL_FILE_VERSION;
use std::io::{self, Read, Seek, SeekFrom};

/// What a disk writes as a whole: a power cut leaves all of it or none.
const BLOCK: u64 = 512;
/// Size of the mark at the beginning of a wave.
pub const WAL_WAVE_MARK_BYTES: usize = 33;
/// Every record, and so every wave, ends with a checksum.
const CHECKSUM_BYTES: u64 = 4;
const LENGTH_BITS: u32 = 36;
const LENGTH_MASK: u64 = (1 << LENGTH_BITS) - 1;

/// Fill in the mark in the first [`WAL_WAVE_MARK_BYTES`] of `wave`, which is
/// written at `position`.
pub fn complete_wal_wave_mark(wave: &mut [u8], position: u64) -> io::Result<()> {
    let zero_blocks = zero_blocks_in(
        &wave[WAL_WAVE_MARK_BYTES..],
        position + WAL_WAVE_MARK_BYTES as u64,
    );
    // A wave beyond 64 GB is given as shorter than it is. That can only turn
    // an unfinished write into a refused start, never drop a confirmed one.
    let length = (wave.len() as u64).min(LENGTH_MASK);
    let mut mark = Vec::with_capacity(WAL_WAVE_MARK_BYTES);
    encode_main_wal_record_frame_with_authority_into(
        MainWalRecordFrameRef::TxCommitBatch {
            tx_id: 0,
            actions: &[],
        },
        MainWalRecordAuthority {
            term: position,
            ownership_epoch: Some((zero_blocks << LENGTH_BITS) | length),
        },
        &mut mark,
    )?;
    wave[..WAL_WAVE_MARK_BYTES].copy_from_slice(&mark);
    Ok(())
}

/// Whether a record is the mark of a wave, at its place or copied. No
/// transaction has the number 0, and none is written without an action.
pub fn is_wal_wave_mark(frame: &MainWalRecordFrame) -> bool {
    matches!(
        frame,
        MainWalRecordFrame::TxCommitBatch { tx_id: 0, actions } if actions.is_empty()
    )
}

/// Blocks that are all zeros, from the first one that begins in `bytes`. The
/// blocks that hold the mark itself are not counted: it can be read.
fn zero_blocks_in(bytes: &[u8], position: u64) -> u64 {
    let skipped = position.next_multiple_of(BLOCK) - position;
    let blocks = usize::try_from(skipped)
        .ok()
        .and_then(|skipped| bytes.get(skipped..))
        .unwrap_or_default();
    let zeros = |block: &&[u8]| block.iter().all(|byte| *byte == 0);
    blocks.chunks(BLOCK as usize).filter(zeros).count() as u64
}

#[derive(Debug, Clone, Copy)]
struct Wave {
    start: u64,
    end: u64,
    zero_blocks: u64,
}

impl Wave {
    fn at(position: u64, authority: MainWalRecordAuthority) -> Option<Self> {
        let content = authority.ownership_epoch?;
        let length = content & LENGTH_MASK;
        let true_mark = authority.term == position && length >= WAL_WAVE_MARK_BYTES as u64;
        true_mark.then_some(Self {
            start: position,
            end: position.saturating_add(length),
            zero_blocks: content >> LENGTH_BITS,
        })
    }
}

/// What is known about the waves before a position.
#[derive(Debug, Clone, Copy)]
struct Waves {
    /// The wave of the last record, if it has a mark.
    last: Option<Wave>,
    /// No record without a mark stands before the position.
    marked: bool,
}

impl Waves {
    fn new(header: WalFileHeader) -> Self {
        Self {
            last: None,
            marked: header.marked,
        }
    }

    fn after(wave: Wave) -> Self {
        Self {
            last: Some(wave),
            marked: true,
        }
    }

    fn passed(&mut self, position: u64, frame: &MainWalRecordFrame, by: MainWalRecordAuthority) {
        if is_wal_wave_mark(frame) {
            if let Some(wave) = Wave::at(position, by) {
                *self = Self::after(wave);
                return;
            }
        }
        if self.last.is_none_or(|wave| position >= wave.end) {
            // Written by a version without marks.
            *self = Self {
                last: None,
                marked: false,
            };
        }
    }

    /// Whether the next record must be the mark of a new wave.
    fn end_at(&self, position: u64) -> bool {
        self.last
            .map_or(self.marked, |wave| wave.end == position && self.marked)
    }
}

/// Why the record at a position can't be read.
enum Unreadable {
    /// Its wave never reached the disk as a whole.
    Unfinished,
    Damaged(&'static str),
    /// It belongs to a part of the log without marks.
    Unmarked,
}

/// Reads the records of a main WAL file, without the marks of its waves.
pub struct WalFrames<R> {
    reader: R,
    header: WalFileHeader,
    default_term: u64,
    position: u64,
    records_end: u64,
    stop: u64,
    /// `None` after a start in the middle of the file, up to the next mark.
    waves: Option<Waves>,
    unfinished: bool,
    failed: bool,
}

impl<R: Read + Seek> WalFrames<R> {
    /// `reader` stands behind the header of the file.
    pub fn new(reader: R, header: WalFileHeader, default_term: u64) -> Self {
        Self {
            reader,
            header,
            default_term,
            position: WAL_FILE_HEADER_BYTES as u64,
            records_end: WAL_FILE_HEADER_BYTES as u64,
            stop: u64::MAX,
            waves: Some(Waves::new(header)),
            unfinished: false,
            failed: false,
        }
    }

    /// Go on at `position`, the end of a record that was read before.
    pub fn resume_at(&mut self, position: u64) -> io::Result<()> {
        if position > self.position {
            self.reader.seek(SeekFrom::Start(position))?;
            self.position = position;
            self.records_end = position;
            self.waves = None;
        }
        Ok(())
    }

    /// Read nothing from `end` on: the log can be written there meanwhile.
    pub fn stop_at(&mut self, end: u64) {
        self.stop = end;
    }

    /// Byte offset behind everything that could be read, marks included. The
    /// zeros of a V4 log are not part of it.
    pub fn position(&self) -> u64 {
        self.position
    }

    /// Byte offset behind the last record. Only marks can stand between it and
    /// [`Self::position`].
    pub fn records_end(&self) -> u64 {
        self.records_end
    }

    /// Whether the marks prove that the log ends inside a write that never
    /// finished.
    pub fn unfinished(&self) -> bool {
        self.unfinished
    }

    /// Whether the last wave is longer than what could be read of it.
    pub fn last_wave_is_shorter(&self) -> bool {
        let last = self.waves.and_then(|waves| waves.last);
        last.is_some_and(|wave| self.position < wave.end)
    }

    /// Where the last wave begins, if it has a mark.
    pub fn last_wave_start(&self) -> Option<u64> {
        Some(self.waves?.last?.start)
    }

    /// Where the last wave ends, if it has a mark. All its space was in the
    /// file before it was written, so a file that ends earlier was cut later,
    /// and the wave can have been confirmed.
    pub fn last_wave_end(&self) -> Option<u64> {
        Some(self.waves?.last?.end)
    }

    pub fn reader_mut(&mut self) -> &mut R {
        &mut self.reader
    }

    fn read_frame(&mut self) -> io::Result<Option<(u64, MainWalRecordFrame)>> {
        loop {
            let position = self.position;
            if position >= self.stop {
                return Ok(None);
            }
            let Some((by, frame, length)) =
                decode_counted(&mut self.reader, self.header, self.default_term)?
            else {
                return Ok(None);
            };
            self.position += length;
            if let Some(waves) = &mut self.waves {
                waves.passed(position, &frame, by);
            } else if is_wal_wave_mark(&frame) {
                self.waves = Wave::at(position, by).map(Waves::after);
            }
            if !is_wal_wave_mark(&frame) {
                self.records_end = self.position;
                return Ok(Some((position, frame)));
            }
        }
    }

    /// The end of the log, or an error for something behind it.
    fn end(&mut self) -> Option<io::Error> {
        if self.header.version != WAL_FILE_VERSION_V4 || self.position >= self.stop {
            return None;
        }
        match has_content(&mut self.reader, self.position, None) {
            Ok(false) => None,
            Ok(true) => {
                let error = io::Error::new(
                    io::ErrorKind::InvalidData,
                    "non-zero bytes found past preallocated WAL zero tail",
                );
                Some(self.explain(error))
            }
            Err(error) => Some(error),
        }
    }

    /// `UnexpectedEof` if the log ends here in a write that was cut off,
    /// `InvalidData` if it is damaged.
    fn explain(&mut self, error: io::Error) -> io::Error {
        use io::ErrorKind::{InvalidData, UnexpectedEof};
        let position = self.position;
        let marked_format = self.header.version == WAL_FILE_VERSION_V4;
        if !marked_format || !matches!(error.kind(), InvalidData | UnexpectedEof) {
            return located(error, position);
        }
        let unreadable = match self.judge() {
            Ok(unreadable) => unreadable,
            Err(error) => return error,
        };
        match unreadable {
            Unreadable::Unfinished => {
                self.unfinished = true;
                io::Error::new(
                    UnexpectedEof,
                    format!("the write at byte {position} of the log never finished: {error}"),
                )
            }
            Unreadable::Damaged(proof) => io::Error::new(
                InvalidData,
                format!("the log is damaged at byte {position}, {proof}: {error}"),
            ),
            Unreadable::Unmarked if error.kind() == UnexpectedEof => error,
            Unreadable::Unmarked => match self.cut_off_without_marks() {
                Ok(true) => io::Error::new(
                    UnexpectedEof,
                    format!("incomplete preallocated WAL tail frame at {position}: {error}"),
                ),
                Ok(false) => located(error, position),
                Err(error) => error,
            },
        }
    }

    fn judge(&mut self) -> io::Result<Unreadable> {
        let at = self.position;
        let waves = match self.waves {
            Some(waves) => waves,
            None => self.waves_before(at)?,
        };
        let begins_unfinished = begins_unfinished(&mut self.reader, at)?;
        // Nothing stands behind the place of a mark, so no record is lost with
        // it: the write stopped inside of its mark.
        let mark_alone = !has_content(&mut self.reader, at + WAL_WAVE_MARK_BYTES as u64, None)?
            && (begins_unfinished || begins_a_mark(&mut self.reader, at)?);
        if let Some(wave) = waves.last.filter(|wave| at < wave.end) {
            // The wave was cut here at a start, and the mark that closes it
            // was not finished.
            if mark_alone {
                return Ok(Unreadable::Unfinished);
            }
            // Behind a cut, later waves stand in front of the end that the
            // mark of the cut one still names.
            if has_content(&mut self.reader, wave.end, None)? || self.mark_behind(at)? {
                return Ok(Unreadable::Damaged("and a later write is there"));
            }
            // The file was not even extended to the end of the write. With zeros
            // behind the log only a whole checksum tells: one to three zeros at
            // its end can also be damage.
            let too_short = self.reader.seek(SeekFrom::End(0))? < wave.end;
            let stopped =
                too_short || !has_content(&mut self.reader, wave.end - CHECKSUM_BYTES, None)?;
            if stopped || self.zero_blocks(wave)? > wave.zero_blocks {
                return Ok(Unreadable::Unfinished);
            }
            return Ok(Unreadable::Damaged("and nothing of its write is missing"));
        }
        if self.mark_behind(at)? {
            return Ok(Unreadable::Damaged("and a later write is there"));
        }
        if waves.end_at(at) {
            if begins_unfinished || mark_alone {
                return Ok(Unreadable::Unfinished);
            }
            let term = read_at(&mut self.reader, at + 1, size_of::<u64>())?;
            if term == at.to_le_bytes() {
                return Ok(Unreadable::Damaged("in the mark of a write"));
            }
        }
        Ok(Unreadable::Unmarked)
    }

    /// The waves of a log that is read from the middle. Everything before
    /// `at` could be read.
    fn waves_before(&mut self, at: u64) -> io::Result<Waves> {
        let mut waves = Waves::new(self.header);
        let mut position = WAL_FILE_HEADER_BYTES as u64;
        self.reader.seek(SeekFrom::Start(position))?;
        while position < at {
            let decoded = decode_counted(&mut self.reader, self.header, self.default_term)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
            let Some((by, frame, length)) = decoded else {
                break;
            };
            waves.passed(position, &frame, by);
            position += length;
        }
        Ok(waves)
    }

    fn zero_blocks(&mut self, wave: Wave) -> io::Result<u64> {
        const PART: u64 = 128 * BLOCK;
        let mut at = (wave.start + WAL_WAVE_MARK_BYTES as u64).next_multiple_of(BLOCK);
        let mut count = 0;
        while at < wave.end {
            let length = (wave.end - at).min(PART);
            let mut bytes = read_at(&mut self.reader, at, length as usize)?;
            // A file that ends earlier was not extended before the power went.
            bytes.resize(length as usize, 0);
            count += zero_blocks_in(&bytes, at);
            at += length;
        }
        Ok(count)
    }

    /// Whether a mark stands at its place anywhere behind `at`. Its wave was
    /// written after everything before it was flushed.
    fn mark_behind(&mut self, at: u64) -> io::Result<bool> {
        const PART: usize = 1024 * 1024;
        let mut from = at + 1;
        loop {
            let bytes = read_at(&mut self.reader, from, PART + WAL_WAVE_MARK_BYTES)?;
            for (index, mark) in bytes.windows(WAL_WAVE_MARK_BYTES).enumerate() {
                let position = from + index as u64;
                if mark[0] != MainWalRecordType::TxCommitBatch as u8
                    || mark[1..9] != position.to_le_bytes()
                {
                    continue;
                }
                let decoded = decode_counted(&mut &mark[..], self.header, self.default_term);
                if let Ok(Some((by, frame, _))) = decoded {
                    if is_wal_wave_mark(&frame) && Wave::at(position, by).is_some() {
                        return Ok(true);
                    }
                }
            }
            if bytes.len() < PART + WAL_WAVE_MARK_BYTES {
                return Ok(false);
            }
            from += PART as u64;
        }
    }

    /// The rule for a log without marks: its last record is cut off if the
    /// record runs beyond the last byte that is not zero.
    fn cut_off_without_marks(&mut self) -> io::Result<bool> {
        self.reader.seek(SeekFrom::Start(self.position))?;
        let mut tail = Vec::new();
        self.reader.read_to_end(&mut tail)?;
        let Some(last) = tail.iter().rposition(|byte| *byte != 0) else {
            return Ok(false);
        };
        let header = WalFileHeader {
            version: WAL_FILE_VERSION,
            ..self.header
        };
        let decoded = decode_counted(&mut &tail[..=last], header, self.default_term);
        Ok(decoded.is_err_and(|error| error.kind() == io::ErrorKind::UnexpectedEof))
    }
}

impl<R: Read + Seek> Iterator for WalFrames<R> {
    type Item = io::Result<(u64, MainWalRecordFrame)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let error = match self.read_frame() {
            Ok(Some(found)) => return Some(Ok(found)),
            Ok(None) => self.end()?,
            Err(error) => self.explain(error),
        };
        self.failed = true;
        Some(Err(error))
    }
}

fn located(error: io::Error, position: u64) -> io::Error {
    if error.kind() != io::ErrorKind::InvalidData {
        return error;
    }
    io::Error::new(
        error.kind(),
        format!("log record at byte {position}: {error}"),
    )
}

type Counted = (MainWalRecordAuthority, MainWalRecordFrame, u64);

fn decode_counted<R: Read>(
    reader: &mut R,
    header: WalFileHeader,
    default_term: u64,
) -> io::Result<Option<Counted>> {
    struct Counting<'a, R> {
        inner: &'a mut R,
        count: u64,
    }
    impl<R: Read> Read for Counting<'_, R> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let read = self.inner.read(buffer)?;
            self.count += read as u64;
            Ok(read)
        }
    }
    let mut counting = Counting {
        inner: reader,
        count: 0,
    };
    let authority = MainWalRecordAuthority {
        term: default_term,
        ownership_epoch: None,
    };
    let decoded =
        decode_main_wal_record_frame_with_authority(&mut counting, header.version, authority)?;
    Ok(decoded.map(|(by, frame)| (by, frame, counting.count)))
}

/// Up to `length` bytes at `position`, fewer if the file ends before.
fn read_at<R: Read + Seek>(reader: &mut R, position: u64, length: usize) -> io::Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(position))?;
    let mut bytes = Vec::with_capacity(length);
    reader.take(length as u64).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Whether a byte in `[from, to)` is not zero, or up to the end of the file.
fn has_content<R: Read + Seek>(reader: &mut R, from: u64, to: Option<u64>) -> io::Result<bool> {
    reader.seek(SeekFrom::Start(from))?;
    let mut left = to.map_or(u64::MAX, |to| to.saturating_sub(from));
    let mut buffer = [0u8; 64 * 1024];
    while left > 0 {
        let length = left.min(buffer.len() as u64) as usize;
        let read = reader.read(&mut buffer[..length])?;
        if read == 0 {
            break;
        }
        if buffer[..read].iter().any(|byte| *byte != 0) {
            return Ok(true);
        }
        left -= read as u64;
    }
    Ok(false)
}

/// Whether `at` can be the beginning of a wave whose mark did not reach the
/// disk: its first block is missing, or the next one that holds its rest.
fn begins_unfinished<R: Read + Seek>(reader: &mut R, at: u64) -> io::Result<bool> {
    let border = (at / BLOCK + 1) * BLOCK;
    if !has_content(reader, at, Some(border))? {
        return Ok(true);
    }
    Ok(at + WAL_WAVE_MARK_BYTES as u64 > border
        && begins_a_mark(reader, at)?
        && !has_content(reader, border, Some(border + BLOCK))?)
}

fn begins_a_mark<R: Read + Seek>(reader: &mut R, at: u64) -> io::Result<bool> {
    Ok(read_at(reader, at, 1)? == [MainWalRecordType::TxCommitBatch as u8])
}

#[cfg(test)]
#[path = "wal_waves/tests.rs"]
mod tests;
