use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::hash::{BuildHasher, Hash, RandomState};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const PARTITION_COUNT: usize = 48;

pub trait Mergeable {
    fn merge(&mut self, other: Self);
}

#[derive(Debug)]
pub enum SpillError {
    Io(std::io::Error),
    BatchTooLarge { size: usize, limit: usize },
    PartitionTooLarge { limit: usize },
    Codec(String),
}

impl From<std::io::Error> for SpillError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl std::fmt::Display for SpillError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "spill i/o: {e}"),
            Self::BatchTooLarge { size, limit } => {
                write!(f, "spill batch {size} bytes exceeds limit {limit}")
            }
            Self::PartitionTooLarge { limit } => {
                write!(f, "spill partition exceeds its {limit}-group memory limit")
            }
            Self::Codec(msg) => write!(f, "spill codec: {msg}"),
        }
    }
}

impl std::error::Error for SpillError {}

struct SpillBatch {
    path: PathBuf,
    bytes: u64,
    partitions: [SpillRange; PARTITION_COUNT],
    _space: Option<reddb_file::host::ScratchReservation>,
}

#[derive(Clone, Copy, Default)]
struct SpillRange {
    offset: u64,
    bytes: u64,
    entries: usize,
}

impl Drop for SpillBatch {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(crate) fn read_spill_header<R: Read, const N: usize>(
    reader: &mut R,
) -> std::io::Result<Option<[u8; N]>> {
    assert!(N > 0, "invariant: spill headers have a positive size");
    let mut bytes = [0; N];
    let read = loop {
        match reader.read(&mut bytes) {
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            result => break result?,
        }
    };
    if read == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut bytes[read..])?;
    Ok(Some(bytes))
}

pub const DEFAULT_SPILL_DECODE_BYTES: usize = 64 * 1024 * 1024;

pub struct SpillDecodeBudget {
    limit_bytes: usize,
    remaining_bytes: usize,
}

impl SpillDecodeBudget {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes,
            remaining_bytes: limit_bytes,
        }
    }
    pub fn remaining_bytes(&self) -> usize {
        self.remaining_bytes
    }
    pub fn charge_bytes(&mut self, bytes: usize) -> std::io::Result<()> {
        let Some(remaining) = self.remaining_bytes.checked_sub(bytes) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                format!(
                    "spill decode allocation limit {} exceeded: needs {bytes}, remaining {}",
                    self.limit_bytes, self.remaining_bytes
                ),
            ));
        };
        self.remaining_bytes = remaining;
        Ok(())
    }
    pub fn charge_elements<T>(&mut self, count: usize) -> std::io::Result<()> {
        let bytes = count.checked_mul(std::mem::size_of::<T>()).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "spill decode allocation limit: element count overflow",
            )
        })?;
        self.charge_bytes(bytes)
    }
}

pub trait SpillCodec: Sized {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError>;
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError>;

    fn decode_with_budget<R: Read>(
        _r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Err(SpillError::Codec(
            "bounded spill decoding is not implemented for this codec".into(),
        ))
    }
}

impl SpillCodec for u64 {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        w.write_all(&self.to_le_bytes())?;
        Ok(8)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Ok(read_spill_header(r)?.map(u64::from_le_bytes))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

impl SpillCodec for i64 {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        w.write_all(&self.to_le_bytes())?;
        Ok(8)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Ok(read_spill_header(r)?.map(i64::from_le_bytes))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

impl SpillCodec for f64 {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        w.write_all(&self.to_le_bytes())?;
        Ok(8)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Ok(read_spill_header(r)?.map(f64::from_le_bytes))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

impl SpillCodec for String {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        let bytes = self.as_bytes();
        let len = bytes.len() as u32;
        w.write_all(&len.to_le_bytes())?;
        w.write_all(bytes)?;
        Ok(4 + bytes.len())
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Self::decode_with_budget(r, &mut SpillDecodeBudget::new(DEFAULT_SPILL_DECODE_BYTES))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        let Some(lenbuf) = read_spill_header(r)? else {
            return Ok(None);
        };
        let len = u32::from_le_bytes(lenbuf) as usize;
        budget.charge_bytes(len)?;
        let mut buf = vec![0u8; len];
        r.read_exact(&mut buf)?;
        String::from_utf8(buf)
            .map(Some)
            .map_err(|e| SpillError::Codec(format!("invalid utf-8: {e}")))
    }
}

enum SpillDirectory {
    Provided(PathBuf),
    Temporary(Option<tempfile::TempDir>),
}

impl SpillDirectory {
    fn for_write(&mut self) -> std::io::Result<&Path> {
        match self {
            Self::Provided(path) => Ok(path),
            Self::Temporary(directory) => {
                let dir = match directory {
                    Some(dir) => dir,
                    None => directory.insert(
                        tempfile::Builder::new()
                            .prefix("reddb-agg-")
                            .tempdir_in(reddb_file::host::scratch_dir())?,
                    ),
                };
                Ok(dir.path())
            }
        }
    }
}

pub struct SpilledHashAgg<K, S>
where
    K: Hash + Eq + Clone + SpillCodec,
    S: Clone + Mergeable + SpillCodec,
{
    partitions: Vec<HashMap<K, S>>,
    groups: usize,
    partition_hash: RandomState,
    avg_entry_bytes: usize,
    mem_limit_bytes: usize,
    spill_dir: SpillDirectory,
    spilled_batches: Vec<SpillBatch>,
    next_seq: u64,
    pub total_spilled_bytes: u64,
    pub spill_count: u64,
}

impl<K, S> SpilledHashAgg<K, S>
where
    K: Hash + Eq + Clone + SpillCodec,
    S: Clone + Mergeable + SpillCodec,
{
    pub fn new(
        spill_dir: impl AsRef<Path>,
        mem_limit_bytes: usize,
        avg_entry_bytes: usize,
    ) -> Self {
        Self::with_directory(
            SpillDirectory::Provided(spill_dir.as_ref().to_owned()),
            mem_limit_bytes,
            avg_entry_bytes,
        )
    }

    pub(crate) fn temporary(mem_limit_bytes: usize, avg_entry_bytes: usize) -> Self {
        Self::with_directory(
            SpillDirectory::Temporary(None),
            mem_limit_bytes,
            avg_entry_bytes,
        )
    }

    fn with_directory(
        spill_dir: SpillDirectory,
        mem_limit_bytes: usize,
        avg_entry_bytes: usize,
    ) -> Self {
        Self {
            partitions: Vec::new(),
            groups: 0,
            partition_hash: RandomState::new(),
            avg_entry_bytes,
            mem_limit_bytes,
            spill_dir,
            spilled_batches: Vec::new(),
            next_seq: 0,
            total_spilled_bytes: 0,
            spill_count: 0,
        }
    }

    pub fn accumulate(&mut self, key: K, increment: S) -> Result<(), SpillError> {
        use std::collections::hash_map::Entry;
        if self.partitions.is_empty() {
            self.partitions.resize_with(PARTITION_COUNT, HashMap::new);
        }
        let index = Self::partition_index(&self.partition_hash, &key);
        match self.partitions[index].entry(key) {
            Entry::Occupied(mut entry) => entry.get_mut().merge(increment),
            Entry::Vacant(entry) => {
                entry.insert(increment);
                self.groups += 1;
                if self.should_spill() {
                    self.spill_partition()?;
                }
            }
        }
        Ok(())
    }

    fn should_spill(&self) -> bool {
        if self.mem_limit_bytes == 0 {
            return false;
        }
        let estimated = self.groups.saturating_mul(self.avg_entry_bytes);
        estimated > self.mem_limit_bytes
    }

    fn partition_index(hash: &RandomState, key: &K) -> usize {
        (hash.hash_one(key) % PARTITION_COUNT as u64) as usize
    }

    pub fn spill_partition(&mut self) -> Result<(), SpillError> {
        if self.groups == 0 {
            return Ok(());
        }
        let path = self
            .spill_dir
            .for_write()?
            .join(format!("spill_{}.bin", self.next_seq));
        self.next_seq += 1;
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let mut batch = SpillBatch {
            path,
            bytes: 0,
            partitions: [SpillRange::default(); PARTITION_COUNT],
            _space: None,
        };
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        let mut bytes_written = 0usize;
        let overflow = || SpillError::Codec("spill byte count overflow".into());
        for (range, entries) in batch.partitions.iter_mut().zip(&self.partitions) {
            let offset = bytes_written;
            range.entries = entries.len();
            for (key, state) in entries {
                bytes_written = bytes_written
                    .checked_add(key.encode(&mut writer)?)
                    .ok_or_else(overflow)?;
                bytes_written = bytes_written
                    .checked_add(state.encode(&mut writer)?)
                    .ok_or_else(overflow)?;
            }
            range.offset = u64::try_from(offset).map_err(|_| overflow())?;
            range.bytes = u64::try_from(bytes_written - offset).map_err(|_| overflow())?;
        }
        writer.flush()?;
        batch.bytes = u64::try_from(bytes_written).map_err(|_| overflow())?;
        batch._space = Some(reddb_file::host::ScratchReservation::reserve(batch.bytes)?);
        let total_bytes = self
            .total_spilled_bytes
            .checked_add(batch.bytes)
            .ok_or_else(|| SpillError::Codec("spill byte count overflow".into()))?;
        for partition in &mut self.partitions {
            partition.clear();
        }
        self.groups = 0;
        self.total_spilled_bytes = total_bytes;
        self.spill_count += 1;
        self.spilled_batches.push(batch);
        Ok(())
    }

    pub fn drain(self) -> Result<HashMap<K, S>, SpillError> {
        let mut groups = HashMap::with_capacity(self.groups);
        self.drain_partitions(
            None,
            |partition| {
                groups.extend(partition);
                Ok(())
            },
            std::convert::identity,
        )?;
        Ok(groups)
    }

    pub fn try_drain_partitions<E>(
        self,
        groups_max: usize,
        mut visit: impl FnMut(HashMap<K, S>) -> Result<(), E>,
        spill_error: impl Fn(SpillError) -> E,
    ) -> Result<(), E> {
        if self.spilled_batches.is_empty() {
            return visit(self.drain().map_err(spill_error)?);
        }
        self.drain_partitions(Some(groups_max), visit, spill_error)
    }

    fn drain_partitions<E>(
        self,
        groups_max: Option<usize>,
        mut visit: impl FnMut(HashMap<K, S>) -> Result<(), E>,
        spill_error: impl Fn(SpillError) -> E,
    ) -> Result<(), E> {
        let decode_limit = if self.mem_limit_bytes == 0 {
            DEFAULT_SPILL_DECODE_BYTES
        } else {
            self.mem_limit_bytes
        };
        let partitioned = groups_max.is_some();
        let groups_max = groups_max.unwrap_or(usize::MAX);
        let mut batch_budgets = Vec::new();
        if !partitioned {
            batch_budgets.resize_with(self.spilled_batches.len(), || {
                SpillDecodeBudget::new(decode_limit)
            });
        }
        let mut buffer = Vec::new();
        for (index, mut groups) in self.partitions.into_iter().enumerate() {
            if groups.len() > groups_max {
                return Err(spill_error(SpillError::PartitionTooLarge {
                    limit: groups_max,
                }));
            }
            for (batch_index, batch) in self.spilled_batches.iter().enumerate() {
                let mut range_budget = SpillDecodeBudget::new(decode_limit);
                let budget = batch_budgets
                    .get_mut(batch_index)
                    .unwrap_or(&mut range_budget);
                let size = if partitioned {
                    batch.partitions[index].bytes
                } else {
                    batch.bytes
                };
                let size = usize::try_from(size).unwrap_or(usize::MAX);
                if self.mem_limit_bytes > 0 && size > self.mem_limit_bytes {
                    return Err(spill_error(SpillError::BatchTooLarge {
                        size,
                        limit: self.mem_limit_bytes,
                    }));
                }
                Self::merge_range(batch, index, groups_max, budget, &mut groups, &mut buffer)
                    .map_err(&spill_error)?;
            }
            if !groups.is_empty() {
                visit(groups)?;
            }
        }
        Ok(())
    }

    fn merge_range(
        batch: &SpillBatch,
        index: usize,
        groups_max: usize,
        budget: &mut SpillDecodeBudget,
        groups: &mut HashMap<K, S>,
        buffer: &mut Vec<u8>,
    ) -> Result<(), SpillError> {
        let range = batch.partitions[index];
        if range.entries == 0 {
            return Ok(());
        }
        let mut file = File::open(&batch.path)?;
        let file_bytes = file.metadata()?.len();
        if file_bytes != batch.bytes {
            return Err(SpillError::Codec(
                "spill batch length changed after publication".into(),
            ));
        }
        file.seek(SeekFrom::Start(range.offset))?;
        if range.bytes <= 512 * 1024 {
            buffer.resize(range.bytes as usize, 0);
            file.read_exact(buffer)?;
            return Self::merge_entries(
                buffer.as_slice(),
                range.entries,
                groups_max,
                budget,
                groups,
            );
        }
        let reader = BufReader::with_capacity(64 * 1024, file.take(range.bytes));
        Self::merge_entries(reader, range.entries, groups_max, budget, groups)
    }

    fn merge_entries(
        mut reader: impl Read,
        entries: usize,
        groups_max: usize,
        budget: &mut SpillDecodeBudget,
        groups: &mut HashMap<K, S>,
    ) -> Result<(), SpillError> {
        use std::collections::hash_map::Entry;

        for _ in 0..entries {
            let key = K::decode_with_budget(&mut reader, budget)?.ok_or_else(|| {
                SpillError::Codec("spill batch ended before its published entry count".into())
            })?;
            let state = S::decode_with_budget(&mut reader, budget)?.ok_or_else(|| {
                SpillError::Codec("spill batch ended mid-entry: state missing".into())
            })?;
            let full = groups.len() >= groups_max;
            match groups.entry(key) {
                Entry::Occupied(mut entry) => entry.get_mut().merge(state),
                Entry::Vacant(_) if full => {
                    return Err(SpillError::PartitionTooLarge { limit: groups_max });
                }
                Entry::Vacant(entry) => {
                    entry.insert(state);
                }
            }
        }
        if read_spill_header::<_, 1>(&mut reader)?.is_some() {
            return Err(SpillError::Codec("spill batch has trailing entries".into()));
        }
        Ok(())
    }

    pub fn spilled_batch_count(&self) -> usize {
        self.spilled_batches.len()
    }

    pub fn in_memory_groups(&self) -> usize {
        self.groups
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SumState<T>(pub T);

impl Mergeable for SumState<i64> {
    fn merge(&mut self, other: Self) {
        self.0 = self.0.saturating_add(other.0);
    }
}
impl SpillCodec for SumState<i64> {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        self.0.encode(w)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Ok(i64::decode(r)?.map(SumState))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

impl Mergeable for SumState<f64> {
    fn merge(&mut self, other: Self) {
        self.0 += other.0;
    }
}
impl SpillCodec for SumState<f64> {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        self.0.encode(w)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Ok(f64::decode(r)?.map(SumState))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CountState(pub u64);

impl Mergeable for CountState {
    fn merge(&mut self, other: Self) {
        self.0 = self.0.saturating_add(other.0);
    }
}
impl SpillCodec for CountState {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        self.0.encode(w)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Ok(u64::decode(r)?.map(CountState))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MinState<T>(pub T);
#[derive(Debug, Clone, Copy)]
pub struct MaxState<T>(pub T);

impl Mergeable for MinState<i64> {
    fn merge(&mut self, other: Self) {
        if other.0 < self.0 {
            self.0 = other.0;
        }
    }
}
impl SpillCodec for MinState<i64> {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        self.0.encode(w)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Ok(i64::decode(r)?.map(MinState))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

impl Mergeable for MaxState<i64> {
    fn merge(&mut self, other: Self) {
        if other.0 > self.0 {
            self.0 = other.0;
        }
    }
}
impl SpillCodec for MaxState<i64> {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        self.0.encode(w)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        Ok(i64::decode(r)?.map(MaxState))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AvgState {
    pub sum: f64,
    pub count: u64,
}

impl Mergeable for AvgState {
    fn merge(&mut self, other: Self) {
        self.sum += other.sum;
        self.count += other.count;
    }
}
impl SpillCodec for AvgState {
    fn encode<W: Write>(&self, w: &mut W) -> Result<usize, SpillError> {
        let a = self.sum.encode(w)?;
        let b = self.count.encode(w)?;
        Ok(a + b)
    }
    fn decode<R: Read>(r: &mut R) -> Result<Option<Self>, SpillError> {
        let sum = match f64::decode(r)? {
            Some(v) => v,
            None => return Ok(None),
        };
        let count = match u64::decode(r)? {
            Some(v) => v,
            None => {
                return Err(SpillError::Codec(
                    "AvgState ended after sum: count missing".to_string(),
                ))
            }
        };
        Ok(Some(AvgState { sum, count }))
    }
    fn decode_with_budget<R: Read>(
        r: &mut R,
        _budget: &mut SpillDecodeBudget,
    ) -> Result<Option<Self>, SpillError> {
        Self::decode(r)
    }
}

impl AvgState {
    pub fn finalize(self) -> Option<f64> {
        if self.count == 0 {
            None
        } else {
            Some(self.sum / self.count as f64)
        }
    }
}

pub fn spilled_hash_agg_default<K, S>() -> std::io::Result<SpilledHashAgg<K, S>>
where
    K: std::hash::Hash + Eq + Clone + SpillCodec,
    S: Clone + Mergeable + SpillCodec,
{
    Ok(SpilledHashAgg::temporary(64 * 1024 * 1024, 128))
}

#[cfg(test)]
mod temporary_directory_tests {
    use super::*;

    #[test]
    fn partition_drain_admits_a_batch_larger_than_its_decoded_window() {
        let mut agg = SpilledHashAgg::<u64, CountState>::temporary(16, 1);
        agg.accumulate(1, CountState(10)).unwrap();
        agg.accumulate(2, CountState(20)).unwrap();
        agg.spill_partition().unwrap();
        let batch = &mut agg.spilled_batches[0];
        assert_eq!(batch.bytes, 32);
        let path = batch.path.clone();
        batch.partitions.fill(SpillRange::default());
        for (index, range) in batch.partitions[..2].iter_mut().enumerate() {
            *range = SpillRange {
                offset: index as u64 * 16,
                bytes: 16,
                entries: 1,
            };
        }
        let mut rows = Vec::new();
        let mut visits = 0;
        agg.try_drain_partitions(
            1,
            |groups| {
                visits += 1;
                rows.extend(groups.into_iter().map(|(key, state)| (key, state.0)));
                Ok(())
            },
            std::convert::identity,
        )
        .unwrap();
        rows.sort_unstable();
        assert_eq!(visits, 2);
        assert_eq!(rows, [(1, 10), (2, 20)]);
        assert!(!path.exists());
    }

    #[test]
    fn creates_directory_only_on_spill_and_removes_it_after_drain() {
        let mut agg = SpilledHashAgg::<i64, CountState>::temporary(1024, 600);
        agg.spill_partition().expect("empty partition");
        agg.accumulate(1, CountState(2)).expect("in-memory group");
        assert!(matches!(agg.spill_dir, SpillDirectory::Temporary(None)));
        agg.accumulate(2, CountState(1)).expect("first spill");
        let path = agg.spilled_batches[0].path.clone();
        assert!(path.is_file());
        agg.accumulate(1, CountState(5))
            .expect("merge with spilled group");
        let groups = agg.drain().expect("drain spilled and resident groups");
        assert_eq!(groups[&1].0, 7);
        assert_eq!(groups[&2].0, 1);
        assert!(!path.parent().expect("spill directory").exists());
    }
}
