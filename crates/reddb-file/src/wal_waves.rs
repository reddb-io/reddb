use crate::wal_header::{WalFileHeader, WAL_FILE_HEADER_BYTES, WAL_FILE_VERSION_V4};
use crate::wal_record::{
    decode_main_wal_record_frame_with_authority, encode_main_wal_record_frame_with_authority_into,
    MainWalRecordAuthority, MainWalRecordFrame, MainWalRecordFrameRef, MainWalRecordType,
};
use crate::WAL_FILE_VERSION;
use std::io::{self, Read, Seek, SeekFrom};

const BLOCK: u64 = 512;
pub const WAL_WAVE_MARK_BYTES: usize = 33;
const CHECKSUM_BYTES: u64 = 4;
const LENGTH_BITS: u32 = 36;
const LENGTH_MASK: u64 = (1 << LENGTH_BITS) - 1;

pub fn complete_wal_wave_mark(wave: &mut [u8], position: u64) -> io::Result<()> {
    let zero_blocks = zero_blocks_in(
        &wave[WAL_WAVE_MARK_BYTES..],
        position + WAL_WAVE_MARK_BYTES as u64,
    );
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

pub fn is_wal_wave_mark(frame: &MainWalRecordFrame) -> bool {
    matches!(
        frame,
        MainWalRecordFrame::TxCommitBatch { tx_id: 0, actions } if actions.is_empty()
    )
}

/// Whether a record is internal 4 KiB sector-alignment padding within a wave.
pub fn is_wal_padding(frame: &MainWalRecordFrame) -> bool {
    matches!(frame, MainWalRecordFrame::Padding { .. })
}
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

#[derive(Debug, Clone, Copy)]
struct Waves {
    last: Option<Wave>,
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
            *self = Self {
                last: None,
                marked: false,
            };
        }
    }

    fn end_at(&self, position: u64) -> bool {
        self.last
            .map_or(self.marked, |wave| wave.end == position && self.marked)
    }
}

enum Unreadable {
    Unfinished,
    Damaged(&'static str),
    Unmarked,
}

pub struct WalFrames<R> {
    reader: R,
    header: WalFileHeader,
    default_term: u64,
    position: u64,
    records_end: u64,
    stop: u64,
    waves: Option<Waves>,
    unfinished: bool,
    failed: bool,
}

impl<R: Read + Seek> WalFrames<R> {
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

    pub fn resume_at(&mut self, position: u64) -> io::Result<()> {
        if position > self.position {
            self.reader.seek(SeekFrom::Start(position))?;
            self.position = position;
            self.records_end = position;
            self.waves = None;
        }
        Ok(())
    }

    pub fn stop_at(&mut self, end: u64) {
        self.stop = end;
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    pub fn records_end(&self) -> u64 {
        self.records_end
    }

    pub fn unfinished(&self) -> bool {
        self.unfinished
    }

    pub fn last_wave_is_shorter(&self) -> bool {
        let last = self.waves.and_then(|waves| waves.last);
        last.is_some_and(|wave| self.position < wave.end)
    }

    pub fn last_wave_start(&self) -> Option<u64> {
        Some(self.waves?.last?.start)
    }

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
            if is_wal_padding(&frame) {
                if self.records_end == position {
                    self.records_end = self.position;
                }
            } else if !is_wal_wave_mark(&frame) {
                self.records_end = self.position;
                return Ok(Some((position, frame)));
            }
        }
    }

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
        let mark_alone = !has_content(&mut self.reader, at + WAL_WAVE_MARK_BYTES as u64, None)?
            && (begins_unfinished || begins_a_mark(&mut self.reader, at)?);
        if let Some(wave) = waves.last.filter(|wave| at < wave.end) {
            if mark_alone {
                return Ok(Unreadable::Unfinished);
            }
            if has_content(&mut self.reader, wave.end, None)? || self.mark_behind(at)? {
                return Ok(Unreadable::Damaged("and a later write is there"));
            }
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
            bytes.resize(length as usize, 0);
            count += zero_blocks_in(&bytes, at);
            at += length;
        }
        Ok(count)
    }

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

fn read_at<R: Read + Seek>(reader: &mut R, position: u64, length: usize) -> io::Result<Vec<u8>> {
    reader.seek(SeekFrom::Start(position))?;
    let mut bytes = Vec::with_capacity(length);
    reader.take(length as u64).read_to_end(&mut bytes)?;
    Ok(bytes)
}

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
