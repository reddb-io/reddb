use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use reddb_file::{StdVfs, Vfs};
use reddb_mcu::edge::{relay::MAX_RELAY_HOPS, MAX_BATCH_BYTES, MAX_BATCH_RECORDS};
use reddb_wire::edge_sync::{
    decode_custody_receipt, decode_sync_batch, encode_custody_receipt, encode_sync_batch,
    CustodyReceipt, StreamIdentity, SyncBatch, EDGE_ID_LEN_MAX,
};

const PAGE_BYTES: usize = 4096;
const PAGE_SIZE: u64 = PAGE_BYTES as u64;
const MAGIC: &[u8; 8] = b"RDMSPL01";
const HEADER_BYTES: usize = 37;
const CHECKSUM_OFFSET: usize = PAGE_BYTES - blake3::OUT_LEN;
type Page = [u8; PAGE_BYTES];

pub(super) struct Spool {
    file: File,
    capacity: usize,
    revision: u64,
    failed: bool,
    slots: Vec<Entry>,
    streams: HashMap<StreamIdentity, HashSet<usize>>,
    pending: VecDeque<usize>,
    completed: VecDeque<usize>,
}

struct Entry {
    revision: u64,
    batch: SyncBatch,
    prior_hops: u8,
    previous: String,
    receipt: Option<CustodyReceipt>,
}

impl Spool {
    pub(super) fn available(&self) -> bool {
        !self.failed
    }

    pub(super) fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn load(&self) -> u8 {
        if self.failed {
            return 100;
        }
        ((self.pending.len() as u128 * 100) / self.capacity as u128) as u8
    }

    pub(super) fn open(path: &Path, max_bytes: u64) -> Result<Self, String> {
        let capacity = usize::try_from((max_bytes / PAGE_SIZE).saturating_sub(1))
            .map_err(|_| "relay spool capacity exceeds platform limits")?;
        if capacity == 0 {
            return Err("relay spool requires at least 8192 bytes".into());
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(storage_error)?;
        fs2::FileExt::try_lock_exclusive(&file).map_err(storage_error)?;
        file.sync_all().map_err(storage_error)?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        StdVfs.sync_dir(parent).map_err(storage_error)?;
        let mut spool = Self {
            file,
            capacity,
            revision: 0,
            failed: false,
            slots: Vec::new(),
            streams: HashMap::new(),
            pending: VecDeque::new(),
            completed: VecDeque::new(),
        };
        spool.recover()?;
        Ok(spool)
    }

    pub(super) fn put(
        &mut self,
        batch: &SyncBatch,
        prior_hops: u8,
        previous: &str,
    ) -> Result<(), String> {
        self.ready()?;
        check_limits(batch, prior_hops, previous)?;
        batch.validate().map_err(storage_error)?;
        let mut shorter = None;
        for index in self.indices(batch) {
            let existing = &self.slots[index];
            if &existing.batch == batch {
                if existing.receipt.is_some() || existing.prior_hops <= prior_hops {
                    return Ok(());
                }
                shorter = Some(index);
                break;
            }
            for sample in &batch.records {
                if existing
                    .batch
                    .records
                    .iter()
                    .any(|old| old.sequence == sample.sequence && old != sample)
                {
                    return Err(format!(
                        "relay spool conflict at sequence {}",
                        sample.sequence
                    ));
                }
            }
        }
        let index = if let Some(index) = shorter {
            index
        } else if self.slots.len() < self.capacity {
            self.slots.len()
        } else {
            *self.completed.front().ok_or("relay spool full")?
        };
        let entry = Entry {
            revision: self.next_revision()?,
            batch: batch.clone(),
            prior_hops,
            previous: previous.to_owned(),
            receipt: None,
        };
        self.persist(index, &entry)?;
        if shorter.is_some() {
            self.slots[index] = entry;
            return Ok(());
        }
        if index < self.slots.len() {
            self.completed.pop_front();
            let stream = &self.slots[index].batch.stream;
            if let Some(indices) = self.streams.get_mut(stream) {
                indices.remove(&index);
                if indices.is_empty() {
                    self.streams.remove(stream);
                }
            }
            self.slots[index] = entry;
        } else {
            self.slots.push(entry);
        }
        self.streams
            .entry(batch.stream.clone())
            .or_default()
            .insert(index);
        self.pending.push_back(index);
        Ok(())
    }

    pub(super) fn next(&mut self) -> Option<(SyncBatch, u8, String)> {
        if self.failed {
            return None;
        }
        let index = self.pending.pop_front()?;
        self.pending.push_back(index);
        let entry = &self.slots[index];
        Some((
            entry.batch.clone(),
            entry.prior_hops,
            entry.previous.clone(),
        ))
    }

    pub(super) fn complete(
        &mut self,
        batch: &SyncBatch,
        receipt: &CustodyReceipt,
    ) -> Result<(), String> {
        self.ready()?;
        let index = self.find(batch).ok_or("relay spool batch is not pending")?;
        let current = &self.slots[index];
        if let Some(cached) = &current.receipt {
            return if cached == receipt {
                Ok(())
            } else {
                Err("relay spool receipt conflict".into())
            };
        }
        check_coverage(batch, receipt)?;
        let entry = Entry {
            revision: self.next_revision()?,
            batch: batch.clone(),
            prior_hops: current.prior_hops,
            previous: current.previous.clone(),
            receipt: Some(receipt.clone()),
        };
        self.persist(index, &entry)?;
        self.slots[index] = entry;
        if self.pending.back() == Some(&index) {
            self.pending.pop_back();
        } else {
            self.pending.retain(|&slot| slot != index);
        }
        self.completed.push_back(index);
        Ok(())
    }

    pub(super) fn receipt(&self, batch: &SyncBatch) -> Option<CustodyReceipt> {
        if self.failed {
            return None;
        }
        self.slots[self.find(batch)?].receipt.clone()
    }

    fn indices(&self, batch: &SyncBatch) -> impl Iterator<Item = usize> + '_ {
        self.streams
            .get(&batch.stream)
            .into_iter()
            .flatten()
            .copied()
    }

    fn find(&self, batch: &SyncBatch) -> Option<usize> {
        self.indices(batch)
            .find(|&index| &self.slots[index].batch == batch)
    }

    fn ready(&self) -> Result<(), String> {
        if self.failed {
            return Err("relay spool write failed; reopen for recovery".into());
        }
        Ok(())
    }

    fn next_revision(&self) -> Result<u64, String> {
        self.revision
            .checked_add(1)
            .ok_or_else(|| "relay spool revision overflow".into())
    }

    fn persist(&mut self, index: usize, entry: &Entry) -> Result<(), String> {
        let page = entry.encode(index, self.slots.len().max(index + 1))?;
        self.failed = true;
        write_page(&mut self.file, 0, &page).map_err(storage_error)?;
        write_page(&mut self.file, index + 1, &page).map_err(storage_error)?;
        self.revision = entry.revision;
        self.failed = false;
        Ok(())
    }

    fn recover(&mut self) -> Result<(), String> {
        let length = self.file.metadata().map_err(storage_error)?.len();
        let pages = usize::try_from(length / PAGE_SIZE).map_err(storage_error)?;
        let mut journal = [0; PAGE_BYTES];
        let size = length.min(PAGE_SIZE) as usize;
        self.file
            .read_exact(&mut journal[..size])
            .map_err(storage_error)?;
        let prefix = size.min(MAGIC.len());
        if pages < 2 && journal[..prefix] != MAGIC[..prefix] && journal.iter().any(|&b| b != 0) {
            return Err("invalid relay spool format".into());
        }
        let redo = if size == PAGE_BYTES && intact(&journal) {
            Some(page_header(&journal)?)
        } else {
            None
        };
        let count = redo.map_or(pages.saturating_sub(1), |(_, count)| count);
        if count > self.capacity {
            return Err("existing relay spool exceeds configured capacity".into());
        }
        if let Some((index, _)) = redo {
            if pages < count || (pages == count && index + 1 != count) {
                return Err("truncated relay spool".into());
            }
            if pages > count + 1 {
                return Err("relay spool has pages beyond the journal".into());
            }
        }
        let mut repair = None;
        for index in 0..count {
            let mut page = [0; PAGE_BYTES];
            if index + 1 < pages {
                self.file.read_exact(&mut page).map_err(storage_error)?;
            }
            if redo.is_some_and(|(target, _)| target == index) && page != journal {
                if intact(&page) && revision(&page)? >= revision(&journal)? {
                    return Err("stale relay spool journal".into());
                }
                repair = Some(index);
                page = journal;
            }
            if !intact(&page) {
                return Err(format!("damaged relay spool slot {index}"));
            }
            let (slot, used) = page_header(&page)?;
            if slot != index || used > count {
                return Err("invalid relay spool slot ordering".into());
            }
            let entry = Entry::decode(&page)?;
            self.revision = self.revision.max(entry.revision);
            self.streams
                .entry(entry.batch.stream.clone())
                .or_default()
                .insert(index);
            if entry.receipt.is_some() {
                self.completed.push_back(index);
            } else {
                self.pending.push_back(index);
            }
            self.slots.push(entry);
        }
        if redo.is_some() && self.revision != revision(&journal)? {
            return Err("stale relay spool journal".into());
        }
        self.pending
            .make_contiguous()
            .sort_unstable_by_key(|&i| self.slots[i].revision);
        self.completed
            .make_contiguous()
            .sort_unstable_by_key(|&i| self.slots[i].revision);
        if let Some(index) = repair {
            write_page(&mut self.file, index + 1, &journal).map_err(storage_error)?;
        }
        let end = if count == 0 {
            0
        } else {
            (count as u64 + 1) * PAGE_SIZE
        };
        if length != end {
            self.file.set_len(end).map_err(storage_error)?;
            self.file.sync_all().map_err(storage_error)?;
        }
        Ok(())
    }
}

impl Entry {
    fn encode(&self, index: usize, count: usize) -> Result<Page, String> {
        let batch = encode_sync_batch(&self.batch).map_err(storage_error)?;
        let receipt = self
            .receipt
            .as_ref()
            .map(encode_custody_receipt)
            .transpose()
            .map_err(storage_error)?
            .unwrap_or_default();
        let end = HEADER_BYTES + batch.len() + receipt.len();
        let peer_end = end + 1 + self.previous.len();
        if peer_end > CHECKSUM_OFFSET {
            return Err("relay spool record exceeds page capacity".into());
        }
        let mut page = [0; PAGE_BYTES];
        page[..8].copy_from_slice(MAGIC);
        page[8..16].copy_from_slice(&(index as u64).to_le_bytes());
        page[16..24].copy_from_slice(&(count as u64).to_le_bytes());
        page[24..32].copy_from_slice(&self.revision.to_le_bytes());
        page[32..34].copy_from_slice(
            &u16::try_from(batch.len())
                .map_err(storage_error)?
                .to_le_bytes(),
        );
        page[34..36].copy_from_slice(
            &u16::try_from(receipt.len())
                .map_err(storage_error)?
                .to_le_bytes(),
        );
        page[36] = self.prior_hops;
        page[HEADER_BYTES..HEADER_BYTES + batch.len()].copy_from_slice(&batch);
        page[HEADER_BYTES + batch.len()..end].copy_from_slice(&receipt);
        page[end] = u8::try_from(self.previous.len()).map_err(storage_error)?;
        page[end + 1..peer_end].copy_from_slice(self.previous.as_bytes());
        let checksum = blake3::hash(&page[..CHECKSUM_OFFSET]);
        page[CHECKSUM_OFFSET..].copy_from_slice(checksum.as_bytes());
        Ok(page)
    }

    fn decode(page: &Page) -> Result<Self, String> {
        let revision = revision(page)?;
        let batch_len = usize::from(u16::from_le_bytes([page[32], page[33]]));
        let receipt_len = usize::from(u16::from_le_bytes([page[34], page[35]]));
        let prior_hops = page[36];
        let split = HEADER_BYTES + batch_len;
        let end = split + receipt_len;
        if revision == 0 || end >= CHECKSUM_OFFSET {
            return Err("invalid relay spool record".into());
        }
        let peer_end = end + 1 + usize::from(page[end]);
        if peer_end > CHECKSUM_OFFSET {
            return Err("invalid relay spool previous peer length".into());
        }
        let previous = std::str::from_utf8(&page[end + 1..peer_end]).map_err(storage_error)?;
        let batch = decode_sync_batch(&page[HEADER_BYTES..split]).map_err(storage_error)?;
        check_limits(&batch, prior_hops, previous)?;
        let receipt = if receipt_len == 0 {
            None
        } else {
            let receipt = decode_custody_receipt(&page[split..end]).map_err(storage_error)?;
            check_coverage(&batch, &receipt)?;
            Some(receipt)
        };
        Ok(Self {
            revision,
            batch,
            prior_hops,
            previous: previous.to_owned(),
            receipt,
        })
    }
}

fn page_header(page: &Page) -> Result<(usize, usize), String> {
    let index = u64::from_le_bytes(page[8..16].try_into().map_err(storage_error)?);
    let count = u64::from_le_bytes(page[16..24].try_into().map_err(storage_error)?);
    if &page[..8] != MAGIC || index >= count {
        return Err("invalid relay spool header".into());
    }
    Ok((
        usize::try_from(index).map_err(storage_error)?,
        usize::try_from(count).map_err(storage_error)?,
    ))
}

fn intact(page: &Page) -> bool {
    blake3::hash(&page[..CHECKSUM_OFFSET]).as_bytes() == &page[CHECKSUM_OFFSET..]
}

fn revision(page: &Page) -> Result<u64, String> {
    Ok(u64::from_le_bytes(
        page[24..32].try_into().map_err(storage_error)?,
    ))
}

fn write_page(file: &mut File, number: usize, page: &Page) -> io::Result<()> {
    file.seek(SeekFrom::Start(number as u64 * PAGE_SIZE))?;
    file.write_all(page)?;
    file.sync_all()
}

pub(super) fn check_limits(
    batch: &SyncBatch,
    prior_hops: u8,
    previous: &str,
) -> Result<(), String> {
    if previous.len() > EDGE_ID_LEN_MAX || previous.chars().any(char::is_control) {
        return Err("invalid relay spool previous peer".into());
    }
    if prior_hops >= MAX_RELAY_HOPS {
        return Err("relay hop limit reached".into());
    }
    if batch.records.len() > MAX_BATCH_RECORDS
        || batch
            .records
            .iter()
            .try_fold(MAX_BATCH_BYTES, |left, record| {
                left.checked_sub(record.payload.len())
            })
            .is_none()
    {
        return Err("relay batch exceeds sensor limits".into());
    }
    Ok(())
}

fn check_coverage(batch: &SyncBatch, receipt: &CustodyReceipt) -> Result<(), String> {
    if receipt.payload.stream != batch.stream
        || batch
            .records
            .last()
            .is_none_or(|r| r.sequence > receipt.payload.contiguous_seq)
    {
        return Err("relay receipt does not cover the batch".into());
    }
    Ok(())
}

fn storage_error(error: impl std::fmt::Display) -> String {
    format!("relay spool: {error}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_wire::edge_sync::{
        CustodyReceiptPayload, CustodyTier, SampleRecord, EDGE_SYNC_PROTOCOL_VERSION,
    };

    const CAPACITY: u64 = 4 * PAGE_SIZE;
    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn batch(sequences: &[u64]) -> SyncBatch {
        let stream =
            StreamIdentity::new("tenant", "pump", "pressure", 1).expect("valid test stream");
        let samples = sequences
            .iter()
            .map(|&sequence| {
                SampleRecord::new(sequence, 17, vec![9; 32]).expect("valid test record")
            })
            .collect();
        SyncBatch::new(stream, samples).expect("valid test batch")
    }

    fn receipt(batch: &SyncBatch) -> CustodyReceipt {
        CustodyReceipt::new(
            CustodyReceiptPayload {
                protocol_version: EDGE_SYNC_PROTOCOL_VERSION,
                custody_tier: CustodyTier::Cloud,
                authority_id: "cloud".into(),
                key_id: "test-key".into(),
                stream: batch.stream.clone(),
                contiguous_seq: batch.records.last().expect("nonempty batch").sequence,
                durable_replica_count: 2,
                issued_at_ms: 25,
            },
            vec![3; 64],
        )
        .expect("valid receipt structure")
    }

    #[test]
    fn restart_preserves_hops_exact_dedup_and_fair_rotation() -> TestResult {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay");
        let first = batch(&[1, 2]);
        let second = batch(&[2, 3]);
        let mut spool = Spool::open(&path, CAPACITY)?;
        assert!(Spool::open(&path, CAPACITY).is_err());
        spool.put(&first, 5, "distant")?;
        spool.put(&first, 2, "relay")?;
        spool.put(&second, 4, "relay")?;
        assert_eq!(spool.next(), Some((first.clone(), 2, "relay".into())));
        drop(spool);
        let mut spool = Spool::open(&path, CAPACITY)?;
        spool.put(&first, 3, "distant")?;
        spool.put(&first, 2, "tied")?;
        spool.put(&second, 0, "")?;
        for _ in 0..2 {
            assert_eq!(spool.next(), Some((first.clone(), 2, "relay".into())));
            assert_eq!(spool.next(), Some((second.clone(), 0, String::new())));
        }
        Ok(())
    }

    #[test]
    fn full_spool_replays_shorter_route_without_duplicate_or_partial_completion() -> TestResult {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay");
        let item = batch(&[1, 2]);
        let mut spool = Spool::open(&path, 2 * PAGE_SIZE)?;
        assert_eq!(spool.load(), 0);
        spool.put(&item, 6, "far")?;
        spool.put(&item, 1, "near")?;
        assert_eq!(spool.pending_count(), 1);
        assert_eq!(spool.load(), 100);
        let mut partial = receipt(&item);
        partial.payload.contiguous_seq = 1;
        assert!(spool.complete(&item, &partial).is_err());
        drop(spool);
        OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_len(PAGE_SIZE)?;
        let mut spool = Spool::open(&path, 2 * PAGE_SIZE)?;
        assert_eq!(spool.next(), Some((item.clone(), 1, "near".into())));
        assert_eq!(spool.receipt(&item), None);
        spool.put(&item, 0, "")?;
        drop(spool);
        let mut spool = Spool::open(&path, 2 * PAGE_SIZE)?;
        assert_eq!(spool.next(), Some((item.clone(), 0, String::new())));
        spool.complete(&item, &receipt(&item))?;
        assert_eq!(spool.load(), 0);
        spool.failed = true;
        assert_eq!(spool.load(), 100);
        Ok(())
    }

    #[test]
    fn conflicting_overlap_and_wrong_completion_never_discard_pending() -> TestResult {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay");
        let mut spool = Spool::open(&path, CAPACITY)?;
        let original = batch(&[1, 3]);
        let mut conflict = batch(&[2, 3]);
        conflict.records[1] = SampleRecord::new(3, 17, vec![8])?;
        let mut changed_time = original.clone();
        changed_time.records[0].event_time_ns += 1;
        spool.put(&original, 1, "relay")?;
        for other in [&conflict, &changed_time] {
            assert!(spool.put(other, 0, "").is_err());
            assert!(spool.complete(other, &receipt(other)).is_err());
        }
        let mut wrong = receipt(&original);
        wrong.payload.contiguous_seq = 2;
        assert!(spool.complete(&original, &wrong).is_err());
        wrong.payload.contiguous_seq = 4;
        wrong.payload.stream.generation += 1;
        assert!(spool.complete(&original, &wrong).is_err());
        assert_eq!(spool.next(), Some((original.clone(), 1, "relay".into())));
        let accepted = receipt(&original);
        spool.complete(&original, &accepted)?;
        drop(spool);
        let mut spool = Spool::open(&path, CAPACITY)?;
        assert_eq!(spool.receipt(&original), Some(accepted));
        assert_eq!(spool.receipt(&batch(&[1])), None);
        assert_eq!(spool.receipt(&changed_time), None);
        assert!(spool.put(&conflict, 0, "").is_err());
        spool.put(&original, 0, "")?;
        assert_eq!(spool.next(), None);
        conflict.stream.generation += 1;
        spool.put(&conflict, 2, "relay")?;
        assert_eq!(spool.next(), Some((conflict, 2, "relay".into())));
        Ok(())
    }

    #[test]
    fn capacity_reuses_only_the_oldest_completed_slots() -> TestResult {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay");
        let mut spool = Spool::open(&path, CAPACITY)?;
        let [first, second, third, fourth] = [1, 2, 3, 4].map(|seq| batch(&[seq]));
        for item in [&first, &second, &third] {
            spool.put(item, 0, "")?;
        }
        assert!(spool.put(&fourth, 0, "").is_err());
        spool.put(&first, 1, "relay")?;
        spool.complete(&second, &receipt(&second))?;
        assert_eq!(spool.load(), 66);
        spool.complete(&first, &receipt(&first))?;
        drop(spool);
        assert!(Spool::open(&path, CAPACITY - PAGE_SIZE).is_err());
        let mut spool = Spool::open(&path, CAPACITY)?;
        assert_eq!(spool.load(), 33);
        spool.put(&fourth, 0, "")?;
        assert_eq!(spool.receipt(&second), None);
        assert_eq!(spool.receipt(&first), Some(receipt(&first)));
        assert_eq!(spool.next(), Some((third.clone(), 0, String::new())));
        assert_eq!(spool.next(), Some((fourth.clone(), 0, String::new())));
        for sequence in 5..=15 {
            let item = batch(&[sequence]);
            spool.put(&item, 1, "relay")?;
            spool.complete(&item, &receipt(&item))?;
        }
        drop(spool);
        assert_eq!(std::fs::metadata(&path)?.len(), CAPACITY);
        let mut spool = Spool::open(&path, CAPACITY)?;
        assert_eq!(spool.next(), Some((third, 0, String::new())));
        assert_eq!(spool.next(), Some((fourth, 0, String::new())));
        assert_eq!(spool.receipt(&batch(&[15])), Some(receipt(&batch(&[15]))));
        Ok(())
    }

    #[test]
    fn recovery_repairs_a_torn_last_slot_and_discards_tail_garbage() -> TestResult {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay");
        let mut spool = Spool::open(&path, CAPACITY)?;
        let first = batch(&[1]);
        let second = batch(&[2]);
        spool.put(&first, 0, "")?;
        spool.put(&second, 3, "relay")?;
        spool.complete(&second, &receipt(&second))?;
        drop(spool);
        OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_len(2 * PAGE_SIZE + 29)?;
        let mut spool = Spool::open(&path, CAPACITY)?;
        assert_eq!(spool.next(), Some((first.clone(), 0, String::new())));
        assert_eq!(spool.receipt(&second), Some(receipt(&second)));
        drop(spool);
        OpenOptions::new()
            .append(true)
            .open(&path)?
            .write_all(b"torn tail")?;
        let mut spool = Spool::open(&path, CAPACITY)?;
        assert_eq!(std::fs::metadata(&path)?.len(), 3 * PAGE_SIZE);
        assert_eq!(spool.receipt(&second), Some(receipt(&second)));
        assert_eq!(spool.next(), Some((first, 0, String::new())));
        Ok(())
    }

    #[test]
    fn torn_journal_preserves_old_state_and_unrecoverable_damage_fails_closed() -> TestResult {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay");
        let first = batch(&[1]);
        let second = batch(&[2]);
        let mut spool = Spool::open(&path, CAPACITY)?;
        spool.put(&first, 0, "")?;
        spool.put(&second, 1, "relay")?;
        drop(spool);
        let mut file = OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(24))?;
        file.write_all(&[0xff; 8])?;
        drop(file);
        let mut spool = Spool::open(&path, CAPACITY)?;
        assert_eq!(spool.next(), Some((first.clone(), 0, String::new())));
        assert_eq!(spool.next(), Some((second.clone(), 1, "relay".into())));
        spool.complete(&second, &receipt(&second))?;
        drop(spool);
        let mut file = OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(PAGE_SIZE + 24))?;
        file.write_all(&[0xff; 8])?;
        drop(file);
        assert!(Spool::open(&path, CAPACITY).is_err());
        Ok(())
    }

    #[test]
    fn durable_journal_replays_before_reuse_and_never_rolls_back_a_newer_slot() -> TestResult {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay");
        let first = batch(&[1]);
        let second = batch(&[2]);
        let mut spool = Spool::open(&path, 2 * PAGE_SIZE)?;
        spool.put(&first, 1, "relay")?;
        let completed = Entry {
            revision: spool.next_revision()?,
            batch: first.clone(),
            prior_hops: 1,
            previous: "relay".into(),
            receipt: Some(receipt(&first)),
        }
        .encode(0, 1)?;
        write_page(&mut spool.file, 0, &completed)?;
        drop(spool);
        let mut spool = Spool::open(&path, 2 * PAGE_SIZE)?;
        assert_eq!(spool.next(), None);
        assert_eq!(spool.receipt(&first), Some(receipt(&first)));
        spool.put(&second, 0, "")?;
        write_page(&mut spool.file, 0, &completed)?;
        drop(spool);
        let before = std::fs::read(&path)?;
        assert!(Spool::open(&path, 2 * PAGE_SIZE).is_err());
        assert_eq!(std::fs::read(&path)?, before);
        Ok(())
    }

    #[test]
    fn largest_sensor_batch_and_receipt_fit_even_when_full() -> TestResult {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay");
        let mut spool = Spool::open(&path, 2 * PAGE_SIZE)?;
        let mut item = batch(&[1, 2, 3, 4]);
        let name = "x".repeat(reddb_wire::edge_sync::EDGE_ID_LEN_MAX);
        item.stream = StreamIdentity::new(&name, &name, &name, 1)?;
        for record in &mut item.records {
            *record = SampleRecord::new(
                record.sequence,
                0,
                vec![1; MAX_BATCH_BYTES / MAX_BATCH_RECORDS],
            )?;
        }
        let mut accepted = receipt(&item);
        accepted.payload.authority_id = name.clone();
        accepted.payload.key_id = name;
        accepted.signature = vec![5; reddb_wire::edge_sync::EDGE_SIGNATURE_BYTES_MAX];
        assert!(spool.put(&item, MAX_RELAY_HOPS, "relay").is_err());
        assert!(spool
            .put(&item, 1, &"x".repeat(EDGE_ID_LEN_MAX + 1))
            .is_err());
        assert!(spool.put(&item, 1, "bad\npeer").is_err());
        spool.put(&item, MAX_RELAY_HOPS - 1, &accepted.payload.authority_id)?;
        assert!(spool.put(&batch(&[5]), 0, "").is_err());
        spool.complete(&item, &accepted)?;
        drop(spool);
        let spool = Spool::open(&path, 2 * PAGE_SIZE)?;
        assert_eq!(spool.receipt(&item), Some(accepted));
        Ok(())
    }
}
