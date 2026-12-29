use reddb_types::encoding::hex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reddb_file::{ReplicationSlot, ReplicationSlotInvalidationCause};
use tracing::warn;

mod pg_slots;
mod slots;
use slots::{
    load_replication_slot_catalog, load_replication_slots, persist_replication_slot_catalog,
    persist_replication_slots,
};

fn term_from_payload(payload: &[u8]) -> u64 {
    crate::replication::cdc::ChangeRecord::decode(payload)
        .map(|record| record.term)
        .unwrap_or(crate::replication::DEFAULT_REPLICATION_TERM)
}

fn authority_from_payload(payload: &[u8]) -> (u64, Option<u64>) {
    crate::replication::cdc::ChangeRecord::decode(payload)
        .map(|record| (record.term, record.ownership_epoch))
        .unwrap_or((crate::replication::DEFAULT_REPLICATION_TERM, None))
}

#[inline]
pub(crate) fn owned_vec_to_bounded_bytes(mut data: Vec<u8>) -> bytes::Bytes {
    if data.is_empty() {
        return bytes::Bytes::new();
    }
    let max_cap = data.len().saturating_add((data.len() / 4).min(4096));
    if data.capacity() > max_cap {
        data.shrink_to_fit();
    }
    bytes::Bytes::from(data)
}

#[derive(Clone)]
enum WalPayload {
    Arc(Arc<[u8]>),
    Bytes(bytes::Bytes),
}

impl WalPayload {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Arc(data) => data.len(),
            Self::Bytes(data) => data.len(),
        }
    }

    #[inline]
    fn to_arc(&self) -> Arc<[u8]> {
        match self {
            Self::Arc(data) => Arc::clone(data),
            Self::Bytes(data) => Arc::from(data.as_ref()),
        }
    }

    #[inline]
    fn to_bytes(&self) -> bytes::Bytes {
        match self {
            Self::Arc(data) => bytes::Bytes::from_owner(Arc::clone(data)),
            Self::Bytes(data) => data.clone(),
        }
    }

    #[cfg(test)]
    fn is_bytes(&self) -> bool {
        matches!(self, Self::Bytes(_))
    }
}

pub struct WalBuffer {
    records: RwLock<VecDeque<(u64, WalPayload)>>,
    current_lsn: RwLock<u64>,
    max_size: usize,
    monotonic: std::sync::atomic::AtomicBool,
}

impl WalBuffer {
    pub fn new(max_size: usize) -> Self {
        Self {
            records: RwLock::new(VecDeque::new()),
            current_lsn: RwLock::new(0),
            max_size: max_size.max(1),
            monotonic: std::sync::atomic::AtomicBool::new(true),
        }
    }

    pub fn append(&self, lsn: u64, data: Vec<u8>) {
        self.append_payload(
            lsn,
            WalPayload::Arc(Arc::from(data.into_boxed_slice())),
            false,
        );
    }

    pub fn append_bounded(&self, lsn: u64, data: Vec<u8>) {
        self.append_payload(
            lsn,
            WalPayload::Arc(Arc::from(data.into_boxed_slice())),
            true,
        );
    }

    pub(crate) fn append_bytes(&self, lsn: u64, data: bytes::Bytes, bounded: bool) {
        self.append_payload(lsn, WalPayload::Bytes(data), bounded);
    }

    fn append_payload(&self, lsn: u64, payload: WalPayload, bounded: bool) {
        let mut records = self.records.write().unwrap_or_else(|e| e.into_inner());
        if records.back().is_some_and(|(last_lsn, _)| lsn < *last_lsn) {
            self.monotonic
                .store(false, std::sync::atomic::Ordering::Release);
        }
        records.push_back((lsn, payload));
        if bounded {
            while records.len() > self.max_size {
                records.pop_front();
            }
        }

        let mut current = self.current_lsn.write().unwrap_or_else(|e| e.into_inner());
        *current = (*current).max(lsn);
    }

    pub fn append_shared_batch(&self, items: &[(u64, Arc<[u8]>)], bounded: bool) {
        if items.is_empty() {
            return;
        }
        let mut records = self.records.write().unwrap_or_else(|e| e.into_inner());
        let mut current = self.current_lsn.write().unwrap_or_else(|e| e.into_inner());
        for (lsn, data) in items {
            if *current >= *lsn {
                continue;
            }
            if records.back().is_some_and(|(last_lsn, _)| *lsn < *last_lsn) {
                self.monotonic
                    .store(false, std::sync::atomic::Ordering::Release);
            }
            records.push_back((*lsn, WalPayload::Arc(Arc::clone(data))));
            *current = (*current).max(*lsn);
        }
        if bounded {
            while records.len() > self.max_size {
                records.pop_front();
            }
        }
    }

    pub(crate) fn append_bytes_batch(&self, items: &[(u64, bytes::Bytes)], bounded: bool) {
        if items.is_empty() {
            return;
        }
        let mut records = self.records.write().unwrap_or_else(|e| e.into_inner());
        let mut current = self.current_lsn.write().unwrap_or_else(|e| e.into_inner());
        for (lsn, data) in items {
            if *current >= *lsn {
                continue;
            }
            if records.back().is_some_and(|(last_lsn, _)| *lsn < *last_lsn) {
                self.monotonic
                    .store(false, std::sync::atomic::Ordering::Release);
            }
            records.push_back((*lsn, WalPayload::Bytes(data.clone())));
            *current = (*current).max(*lsn);
        }
        if bounded {
            while records.len() > self.max_size {
                records.pop_front();
            }
        }
    }

    pub fn read_since(&self, since_lsn: u64, max_count: usize) -> Vec<(u64, Vec<u8>)> {
        self.read_since_shared(since_lsn, max_count)
            .into_iter()
            .map(|(lsn, data)| (lsn, data.to_vec()))
            .collect()
    }

    pub fn read_since_shared(&self, since_lsn: u64, max_count: usize) -> Vec<(u64, Arc<[u8]>)> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        if self.monotonic.load(std::sync::atomic::Ordering::Acquire) {
            let start = Self::start_index_monotone(&records, since_lsn);
            return records
                .range(start..)
                .take(max_count)
                .map(|(lsn, data)| (*lsn, data.to_arc()))
                .collect();
        }
        records
            .iter()
            .filter(|(lsn, _)| *lsn > since_lsn)
            .take(max_count)
            .map(|(lsn, data)| (*lsn, data.to_arc()))
            .collect()
    }

    pub fn read_since_shared_bounded(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> Vec<(u64, Arc<[u8]>)> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        Self::collect_bounded_locked(
            &records,
            self.monotonic.load(std::sync::atomic::Ordering::Acquire),
            since_lsn,
            max_count,
            max_payload_bytes,
            WalPayload::to_arc,
        )
    }

    pub fn read_since_shared_bounded_if_covered(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> Option<Vec<(u64, Arc<[u8]>)>> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        let current = *self.current_lsn.read().unwrap_or_else(|e| e.into_inner());
        if records.is_empty() {
            return (current <= since_lsn).then(Vec::new);
        }
        let oldest = records.front().map(|(lsn, _)| *lsn)?;
        if oldest > since_lsn.saturating_add(1) {
            return None;
        }
        Some(Self::collect_bounded_locked(
            &records,
            self.monotonic.load(std::sync::atomic::Ordering::Acquire),
            since_lsn,
            max_count,
            max_payload_bytes,
            WalPayload::to_arc,
        ))
    }

    pub(crate) fn read_since_bytes_bounded(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> Vec<(u64, bytes::Bytes)> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        Self::collect_bounded_locked(
            &records,
            self.monotonic.load(std::sync::atomic::Ordering::Acquire),
            since_lsn,
            max_count,
            max_payload_bytes,
            WalPayload::to_bytes,
        )
    }

    pub(crate) fn read_since_bytes_bounded_if_covered(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> Option<Vec<(u64, bytes::Bytes)>> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        let current = *self.current_lsn.read().unwrap_or_else(|e| e.into_inner());
        if records.is_empty() {
            return (current <= since_lsn).then(Vec::new);
        }
        let oldest = records.front().map(|(lsn, _)| *lsn)?;
        if oldest > since_lsn.saturating_add(1) {
            return None;
        }
        Some(Self::collect_bounded_locked(
            &records,
            self.monotonic.load(std::sync::atomic::Ordering::Acquire),
            since_lsn,
            max_count,
            max_payload_bytes,
            WalPayload::to_bytes,
        ))
    }

    #[inline]
    fn start_index_monotone(records: &VecDeque<(u64, WalPayload)>, since_lsn: u64) -> usize {
        let Some((last_lsn, _)) = records.back() else {
            return 0;
        };
        if since_lsn >= *last_lsn {
            return records.len();
        }
        let guess = usize::try_from(last_lsn - since_lsn)
            .ok()
            .and_then(|delta| records.len().checked_sub(delta));
        if let Some(i) = guess.filter(|&i| {
            i < records.len()
                && records[i].0 > since_lsn
                && (i == 0 || records[i - 1].0 <= since_lsn)
        }) {
            return i;
        }
        records.partition_point(|(lsn, _)| *lsn <= since_lsn)
    }

    fn collect_bounded_locked<T>(
        records: &VecDeque<(u64, WalPayload)>,
        monotonic: bool,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
        project: impl Fn(&WalPayload) -> T,
    ) -> Vec<(u64, T)> {
        if max_count == 0 {
            return Vec::new();
        }
        if monotonic {
            let start = Self::start_index_monotone(records, since_lsn);
            let end = records.len().min(start.saturating_add(max_count));
            let mut out = Vec::with_capacity((end - start).min(128));
            let mut payload_bytes = 0usize;
            for (lsn, data) in records.range(start..end) {
                let next_payload_bytes = payload_bytes.saturating_add(data.len());
                if payload_bytes != 0 && next_payload_bytes > max_payload_bytes {
                    break;
                }
                payload_bytes = next_payload_bytes;
                out.push((*lsn, project(data)));
            }
            return out;
        }
        let mut out = Vec::with_capacity(max_count.min(records.len()).min(128));
        let mut payload_bytes = 0usize;
        for (lsn, data) in records
            .iter()
            .filter(|(lsn, _)| *lsn > since_lsn)
            .take(max_count)
        {
            let next_payload_bytes = payload_bytes.saturating_add(data.len());
            if payload_bytes != 0 && next_payload_bytes > max_payload_bytes {
                break;
            }
            payload_bytes = next_payload_bytes;
            out.push((*lsn, project(data)));
        }
        out
    }

    #[cfg(test)]
    fn back_is_bytes(&self) -> Option<bool> {
        self.records
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .back()
            .map(|(_, payload)| payload.is_bytes())
    }

    pub fn len(&self) -> usize {
        self.records.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn current_lsn(&self) -> u64 {
        *self.current_lsn.read().unwrap_or_else(|e| e.into_inner())
    }

    pub fn set_current_lsn(&self, lsn: u64) {
        let mut current = self.current_lsn.write().unwrap_or_else(|e| e.into_inner());
        *current = (*current).max(lsn);
    }

    pub fn prune_through(&self, upto_lsn: u64) {
        let mut records = self.records.write().unwrap_or_else(|e| e.into_inner());
        while records
            .front()
            .map(|(lsn, _)| *lsn <= upto_lsn)
            .unwrap_or(false)
        {
            records.pop_front();
        }
    }

    pub fn oldest_lsn(&self) -> Option<u64> {
        let records = self.records.read().unwrap_or_else(|e| e.into_inner());
        records.front().map(|(lsn, _)| *lsn)
    }
}

fn logical_wal_entry_term(entry: &reddb_file::LogicalWalEntry) -> u64 {
    if entry.term == 0 {
        term_from_payload(&entry.data)
    } else {
        entry.term
    }
}

fn logical_wal_data_with_framing_term(entry: &reddb_file::LogicalWalEntry) -> Vec<u8> {
    let term = logical_wal_entry_term(entry);
    match crate::replication::cdc::ChangeRecord::decode(&entry.data) {
        Ok(mut record)
            if record.term != term || record.ownership_epoch != entry.ownership_epoch =>
        {
            record.term = term;
            if entry.ownership_epoch.is_some() {
                record.ownership_epoch = entry.ownership_epoch;
            }
            record.encode()
        }
        _ => entry.data.clone(),
    }
}

#[derive(Debug, Default)]
struct LogicalWalSpoolState {
    current_lsn: u64,
    seek_index: Vec<(u64, u64)>,
    write_offset: u64,
    record_count: u64,
    writer: Option<File>,
    dirty: bool,
    cut_before_append: bool,
    closed: bool,
}

impl LogicalWalSpoolState {
    fn note_record(&mut self, ordinal: u64, lsn: u64, offset: u64) {
        if ordinal.is_multiple_of(reddb_file::LOGICAL_WAL_SEEK_INDEX_INTERVAL) {
            if self.seek_index.last().map(|(l, _)| *l) != Some(lsn) {
                self.seek_index.push((lsn, offset));
            }
        }
    }

    fn seek_floor_offset(&self, since_lsn: u64) -> u64 {
        match self
            .seek_index
            .binary_search_by(|(lsn, _)| lsn.cmp(&since_lsn))
        {
            Ok(idx) => self.seek_index[idx].1,
            Err(0) => 0,
            Err(idx) => self.seek_index[idx - 1].1,
        }
    }
}

pub struct LogicalWalSpool {
    path: PathBuf,
    state: Mutex<LogicalWalSpoolState>,
    cleanup: Mutex<()>,
}

const CLEANUP_STEP_BYTES: u64 = 64 * 1024 * 1024;
const CLEANUP_LAST_STEP_BYTES: u64 = 1024 * 1024;
const CLEANUP_HELD_BYTES_MAX: u64 = 4 * 1024 * 1024;
const CLEANUP_TRIES: u32 = 6;
const CLEANUP_MIN_BYTES: u64 = 64 * 1024 * 1024;

struct KeptRecords<'a> {
    copy: reddb_file::LogicalWalCopy,
    upto_lsn: u64,
    _turn: std::sync::MutexGuard<'a, ()>,
}

fn complete_legacy_entry(entry: &mut reddb_file::LogicalWalEntry) {
    entry.term = logical_wal_entry_term(entry);
    if entry.timestamp_ms == 0 {
        entry.timestamp_ms = crate::utils::now_unix_millis();
    }
}

impl LogicalWalSpool {
    pub fn path_for(data_path: &Path) -> PathBuf {
        reddb_file::layout::logical_wal_path(data_path)
    }

    pub fn open(data_path: &Path) -> io::Result<Self> {
        let path = Self::path_for(data_path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        if !path.exists() {
            File::create(&path)?;
        }
        let reddb_file::LogicalWalSpoolIndex {
            last_lsn: current_lsn,
            seek_index,
            write_offset,
            record_count,
        } = reddb_file::repair_and_index_logical_wal(&path)?;
        Ok(Self {
            path,
            state: Mutex::new(LogicalWalSpoolState {
                current_lsn,
                seek_index,
                write_offset,
                record_count,
                writer: None,
                dirty: false,
                cut_before_append: false,
                closed: false,
            }),
            cleanup: Mutex::new(()),
        })
    }

    fn ensure_writer<'a>(
        path: &Path,
        state: &'a mut LogicalWalSpoolState,
    ) -> io::Result<&'a mut File> {
        if state.writer.is_none() {
            if state.cut_before_append {
                let file = OpenOptions::new().write(true).open(path)?;
                if file.metadata()?.len() > state.write_offset {
                    file.set_len(state.write_offset)?;
                }
                state.cut_before_append = false;
            }
            let file = OpenOptions::new().create(true).append(true).open(path)?;
            state.writer = Some(file);
        }
        Ok(state
            .writer
            .as_mut()
            .expect("invariant: spool writer initialized above"))
    }

    pub fn sync_data(&self) -> io::Result<()> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Self::sync_written(&self.path, &mut state)
    }

    fn sync_written(path: &Path, state: &mut LogicalWalSpoolState) -> io::Result<()> {
        if state.dirty {
            Self::ensure_writer(path, state)?.sync_data()?;
            state.dirty = false;
        }
        Ok(())
    }

    pub fn close_writer(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let _ = Self::sync_written(&self.path, &mut state);
        state.dirty = false;
        state.writer = None;
        state.cut_before_append = false;
        state.closed = true;
    }

    pub fn append(&self, lsn: u64, data: &[u8]) -> io::Result<()> {
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        self.append_with_timestamp(lsn, timestamp_ms, data)
    }

    pub fn append_batch(&self, records: &[(u64, &[u8])]) -> io::Result<()> {
        self.append_batch_with_sync(records, true)
    }

    pub fn append_batch_buffered(&self, records: &[(u64, &[u8])]) -> io::Result<()> {
        self.append_batch_with_sync(records, false)
    }

    fn append_batch_with_sync(&self, records: &[(u64, &[u8])], sync: bool) -> io::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut encoded = Vec::with_capacity(records.len());
        let mut total_bytes = 0usize;
        for &(lsn, data) in records {
            let (term, ownership_epoch) = authority_from_payload(data);
            let frame =
                reddb_file::encode_logical_wal_v3(term, ownership_epoch, lsn, timestamp_ms, data)?;
            total_bytes = total_bytes.saturating_add(frame.len());
            encoded.push((lsn, frame));
        }

        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut pending: Vec<(u64, usize)> = Vec::with_capacity(encoded.len());
        let mut joined = Vec::with_capacity(total_bytes);
        let mut single_frame: Option<(u64, Vec<u8>)> = None;
        for (lsn, frame) in encoded {
            if lsn <= state.current_lsn {
                continue;
            }
            if pending.is_empty() && single_frame.is_none() {
                single_frame = Some((lsn, frame));
            } else {
                if let Some((first_lsn, first_frame)) = single_frame.take() {
                    pending.push((first_lsn, first_frame.len()));
                    joined.extend_from_slice(&first_frame);
                }
                pending.push((lsn, frame.len()));
                joined.extend_from_slice(&frame);
            }
        }

        if let Some((lsn, frame)) = single_frame {
            let write_result = {
                let file = Self::ensure_writer(&self.path, &mut state)?;
                if sync {
                    file.write_all(&frame).and_then(|()| file.sync_data())
                } else {
                    file.write_all(&frame)
                }
            };
            if let Err(err) = write_result {
                state.writer = None;
                state.cut_before_append = true;
                return Err(err);
            }
            state.dirty = !sync;
            state.current_lsn = state.current_lsn.max(lsn);
            let record_start = state.write_offset;
            let ordinal = state.record_count;
            state.note_record(ordinal, lsn, record_start);
            state.write_offset = record_start + frame.len() as u64;
            state.record_count = ordinal + 1;
            return Ok(());
        }

        if pending.is_empty() {
            return Ok(());
        }

        let write_result = {
            let file = Self::ensure_writer(&self.path, &mut state)?;
            if sync {
                file.write_all(&joined).and_then(|()| file.sync_data())
            } else {
                file.write_all(&joined)
            }
        };
        if let Err(err) = write_result {
            state.writer = None;
            state.cut_before_append = true;
            return Err(err);
        }
        state.dirty = !sync;

        for (lsn, frame_len) in pending {
            state.current_lsn = state.current_lsn.max(lsn);
            let record_start = state.write_offset;
            let ordinal = state.record_count;
            state.note_record(ordinal, lsn, record_start);
            state.write_offset = record_start + frame_len as u64;
            state.record_count = ordinal + 1;
        }
        Ok(())
    }

    pub fn append_with_timestamp(
        &self,
        lsn: u64,
        timestamp_ms: u64,
        data: &[u8],
    ) -> io::Result<()> {
        let (term, ownership_epoch) = authority_from_payload(data);
        self.append_with_term_epoch_and_timestamp(term, ownership_epoch, lsn, timestamp_ms, data)
    }

    pub fn append_with_term_and_timestamp(
        &self,
        term: u64,
        lsn: u64,
        timestamp_ms: u64,
        data: &[u8],
    ) -> io::Result<()> {
        let (_, ownership_epoch) = authority_from_payload(data);
        self.append_with_term_epoch_and_timestamp(term, ownership_epoch, lsn, timestamp_ms, data)
    }

    pub fn append_with_term_epoch_and_timestamp(
        &self,
        term: u64,
        ownership_epoch: Option<u64>,
        lsn: u64,
        timestamp_ms: u64,
        data: &[u8],
    ) -> io::Result<()> {
        let frame =
            reddb_file::encode_logical_wal_v3(term, ownership_epoch, lsn, timestamp_ms, data)?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let write_result = {
            let file = Self::ensure_writer(&self.path, &mut state)?;
            file.write_all(&frame).and_then(|()| file.sync_all())
        };
        if let Err(err) = write_result {
            state.writer = None;
            state.cut_before_append = true;
            return Err(err);
        }

        state.current_lsn = state.current_lsn.max(lsn);
        let record_start = state.write_offset;
        let ordinal = state.record_count;
        state.note_record(ordinal, lsn, record_start);
        state.write_offset = record_start + frame.len() as u64;
        state.record_count = ordinal + 1;
        Ok(())
    }

    pub fn read_since(&self, since_lsn: u64, max_count: usize) -> io::Result<Vec<(u64, Vec<u8>)>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let start_offset = state.seek_floor_offset(since_lsn);
        let entries = reddb_file::read_logical_wal_entries_from(&self.path, start_offset)?;
        drop(state);
        Ok(entries
            .into_iter()
            .filter(|entry| entry.lsn > since_lsn)
            .take(max_count)
            .map(|entry| (entry.lsn, logical_wal_data_with_framing_term(&entry)))
            .collect())
    }

    pub fn read_since_bounded(
        &self,
        since_lsn: u64,
        max_count: usize,
        max_payload_bytes: usize,
    ) -> io::Result<Vec<(u64, Vec<u8>)>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let start_offset = state.seek_floor_offset(since_lsn);
        let entries = reddb_file::read_logical_wal_entries_from_bounded(
            &self.path,
            start_offset,
            since_lsn,
            max_count,
            max_payload_bytes,
        )?;
        drop(state);
        Ok(entries
            .into_iter()
            .map(|entry| (entry.lsn, logical_wal_data_with_framing_term(&entry)))
            .collect())
    }

    #[cfg(test)]
    fn seek_floor_offset(&self, since_lsn: u64) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .seek_floor_offset(since_lsn)
    }

    pub fn current_lsn(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current_lsn
    }

    pub(crate) fn restore_lsn_floor(&self, lsn: u64) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.current_lsn = state.current_lsn.max(lsn);
    }

    pub fn oldest_lsn(&self) -> io::Result<Option<u64>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(state.seek_index.first().map(|&(lsn, _)| lsn))
    }

    pub fn prune_through(&self, upto_lsn: u64) -> io::Result<()> {
        if let Some(kept) = self.copy_kept(upto_lsn)? {
            self.finish_prune(kept)?;
        }
        Ok(())
    }

    fn split_at(&self, upto_lsn: u64) -> (u64, u64) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let removable = state.seek_floor_offset(upto_lsn);
        (removable, state.write_offset.saturating_sub(removable))
    }

    fn copy_kept(&self, upto_lsn: u64) -> io::Result<Option<KeptRecords<'_>>> {
        let turn = match self.cleanup.try_lock() {
            Ok(turn) => turn,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
        };
        let start_offset = self.open_state()?.seek_floor_offset(upto_lsn);
        let copy = reddb_file::LogicalWalCopy::begin(
            &self.path,
            &reddb_file::layout::logical_wal_temp_path(&self.path),
            start_offset,
            upto_lsn,
        )?;
        let mut kept = KeptRecords {
            copy,
            upto_lsn,
            _turn: turn,
        };
        self.copy_on(&mut kept)?;
        Ok(Some(kept))
    }

    fn copy_on(&self, kept: &mut KeptRecords<'_>) -> io::Result<()> {
        let copy = &mut kept.copy;
        for _ in 0..4 {
            let end_offset = self.open_state()?.write_offset;
            if end_offset.saturating_sub(copy.copied_to()) <= CLEANUP_LAST_STEP_BYTES {
                break;
            }
            while copy.copied_to() < end_offset {
                copy.copy_until(end_offset, CLEANUP_STEP_BYTES, complete_legacy_entry)?;
                drop(self.open_state()?);
            }
        }
        Ok(())
    }

    fn finish_prune<'a>(&self, kept: KeptRecords<'a>) -> io::Result<Option<KeptRecords<'a>>> {
        let mut state = self.open_state()?;
        if state.write_offset.saturating_sub(kept.copy.copied_to()) > CLEANUP_HELD_BYTES_MAX {
            return Ok(Some(kept));
        }
        let KeptRecords {
            mut copy, upto_lsn, ..
        } = kept;
        copy.copy_until(state.write_offset, u64::MAX, complete_legacy_entry)?;
        state.writer = None;
        let index = copy.replace_log()?;
        state.dirty = false;
        state.cut_before_append = false;
        state.current_lsn = state.current_lsn.max(upto_lsn);
        state.seek_index = index.seek_index;
        state.write_offset = index.write_offset;
        state.record_count = index.record_count;
        Ok(None)
    }

    fn open_state(&self) -> io::Result<std::sync::MutexGuard<'_, LogicalWalSpoolState>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(io::Error::other("this primary was shut down"));
        }
        Ok(state)
    }
}

#[derive(Debug, Clone)]
pub struct ReplicaState {
    pub id: String,
    pub last_acked_lsn: u64,
    pub last_sent_lsn: u64,
    pub last_durable_lsn: u64,
    pub apply_error_count: u64,
    pub divergence_count: u64,
    pub connected_at_unix_ms: u128,
    pub last_seen_at_unix_ms: u128,
    pub region: Option<String>,
    pub rebootstrapping: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationProgress {
    pub lag_lsn: u64,
    pub safe_replay_lsn: u64,
}

impl ReplicationProgress {
    pub fn from_replicas(replicas: &[ReplicaState]) -> Option<Self> {
        let max_sent_lsn = replicas.iter().map(|replica| replica.last_sent_lsn).max()?;
        let min_acked_lsn = replicas
            .iter()
            .map(|replica| replica.last_acked_lsn)
            .min()?;
        let safe_replay_lsn = replicas
            .iter()
            .map(|replica| replica.last_durable_lsn)
            .min()?;

        Some(Self {
            lag_lsn: max_sent_lsn.saturating_sub(min_acked_lsn),
            safe_replay_lsn,
        })
    }
}

const PINNED_SNAPSHOT_TTL: Duration = Duration::from_secs(600);
const PINNED_SNAPSHOT_MAX_ENTRIES: usize = 4;
const PINNED_SNAPSHOT_IN_USE: Duration = Duration::from_secs(30);

struct PinnedReplicationSnapshot {
    _snapshot: reddb_file::ServerlessWriterLeaseTempFile,
    path: PathBuf,
    total_bytes: u64,
    snapshot_lsn: u64,
    checksum: Option<u32>,
    replica_id: String,
}

pub(crate) struct PinnedSnapshotPiece {
    pub bytes: Vec<u8>,
    pub total_bytes: u64,
    pub snapshot_lsn: u64,
    pub checksum: Option<u32>,
}

pub(crate) fn file_checksum(path: &Path) -> std::io::Result<u32> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let (mut checksum, mut buffer) = (0, vec![0u8; 1024 * 1024]);
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            return Ok(checksum);
        }
        checksum = reddb_engine::storage::crc32::crc32_update(checksum, &buffer[..read]);
    }
}

pub struct PrimaryReplication {
    pub wal_buffer: Arc<WalBuffer>,
    pub logical_wal_spool: Option<Arc<LogicalWalSpool>>,
    pub replicas: RwLock<Vec<ReplicaState>>,
    pub(crate) routing_endpoints: RwLock<BTreeMap<String, reddb_wire::routing::RoutingEndpoints>>,
    wal_appended: (Mutex<u64>, Condvar),
    wal_published: tokio::sync::Notify,
    demoted: std::sync::atomic::AtomicBool,
    pub(crate) wal_read_admission: crate::transport::execution_admission::ExecutionAdmission,
    metadata_store: Option<Arc<crate::storage::unified::UnifiedStore>>,
    metadata_error: Arc<Mutex<Option<String>>>,
    slot_path: Option<PathBuf>,
    slot_catalog_path: Option<PathBuf>,
    primary_replica_file_plan: Option<reddb_file::PrimaryReplicaFilePlan>,
    wal_append_cache: Arc<Mutex<reddb_file::PrimaryWalAppendCache>>,
    pinned_snapshots: Mutex<HashMap<String, (Instant, Arc<PinnedReplicationSnapshot>)>>,
    primary_replica_wal_lock: Arc<Mutex<()>>,
    slots: Arc<RwLock<BTreeMap<String, ReplicationSlot>>>,
    slots_dirty: Arc<std::sync::atomic::AtomicBool>,
    slots_last_persisted_lsn: Arc<std::sync::atomic::AtomicU64>,
    slots_last_persisted_unix_ms: Arc<std::sync::atomic::AtomicU64>,
    last_pruned_wal_segment: std::sync::atomic::AtomicU64,
    last_spool_check_lsn: std::sync::atomic::AtomicU64,
    cleanup_min_bytes: std::sync::atomic::AtomicU64,
    pg_slots: parking_lot::Mutex<pg_slots::PgSlots>,
    rebuild_pins: parking_lot::Mutex<BTreeMap<String, u64>>,
    backup_pins: Arc<parking_lot::Mutex<Vec<u64>>>,
    slot_timeline: reddb_file::TimelineId,
    slot_retention_max_lag_lsn: u64,
    slot_idle_timeout_ms: u64,
    pub commit_waiter: Arc<crate::replication::commit_waiter::CommitWaiter>,
    topology_epoch: std::sync::atomic::AtomicU64,
    partial_resync_count: std::sync::atomic::AtomicU64,
    full_resync_count: std::sync::atomic::AtomicU64,
    durable_projection_lsn: Arc<std::sync::atomic::AtomicU64>,
    written_projection_lsn: Arc<std::sync::atomic::AtomicU64>,
    projection_broken: Arc<std::sync::atomic::AtomicBool>,
    waiting_projections: Arc<std::sync::atomic::AtomicUsize>,
    waiting_projection_bytes: Arc<std::sync::atomic::AtomicUsize>,
    projection_failures_total: Arc<std::sync::atomic::AtomicU64>,
    unsynced_projection_records: Arc<std::sync::atomic::AtomicU64>,
    boot_projection_reconcile_needed: Arc<std::sync::atomic::AtomicBool>,
    projection_syncs_total: Arc<std::sync::atomic::AtomicU64>,
    projection_records_total: Arc<std::sync::atomic::AtomicU64>,
    last_projection_error: Arc<Mutex<Option<String>>>,
    active_wal_streams: Arc<std::sync::atomic::AtomicUsize>,
    async_projection_worker: Mutex<Option<PrimaryProjectionWorkerHandle>>,
    prune_in_flight: Arc<std::sync::atomic::AtomicBool>,
}

pub struct ActiveWalStreamGuard {
    counter: Arc<std::sync::atomic::AtomicUsize>,
}

impl Drop for ActiveWalStreamGuard {
    fn drop(&mut self) {
        self.counter
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

pub(crate) struct BackgroundPruneGuard {
    flag: Arc<std::sync::atomic::AtomicBool>,
}

impl Drop for BackgroundPruneGuard {
    fn drop(&mut self) {
        self.flag.store(false, std::sync::atomic::Ordering::Release);
    }
}

pub(crate) struct BackupLogHold {
    pins: Arc<parking_lot::Mutex<Vec<u64>>>,
    lsn: u64,
}

impl Drop for BackupLogHold {
    fn drop(&mut self) {
        let mut pins = self.pins.lock();
        if let Some(index) = pins.iter().position(|lsn| *lsn == self.lsn) {
            pins.swap_remove(index);
        }
    }
}

pub(crate) struct DueLogCleanup {
    pub(crate) segments: bool,
    pub(crate) spool: bool,
    _turn: BackgroundPruneGuard,
}

const PRIMARY_PROJECTION_SYNC_BATCH: u64 = 2_048;
const WAITING_PROJECTION_BYTES_MAX: usize = 16 * 1024 * 1024;

fn primary_wal_prune_keep_tail() -> u64 {
    static KEEP_TAIL: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *KEEP_TAIL.get_or_init(|| {
        std::env::var("RED_PRIMARY_WAL_PRUNE_KEEP_TAIL")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(1_024)
    })
}

fn primary_wal_prune_stride() -> u64 {
    static STRIDE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *STRIDE.get_or_init(|| {
        std::env::var("RED_PRIMARY_WAL_PRUNE_STRIDE")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(2_048)
            .max(1)
    })
}

const SLOT_PERSIST_STRIDE_LSN: u64 = 1_024;
const SLOT_PERSIST_INTERVAL_MS: u64 = 1_000;

fn records_len(records: &[(u64, bytes::Bytes)]) -> usize {
    records.iter().map(|(_, bytes)| bytes.len()).sum()
}

enum ProjectionMsg {
    Append(Vec<(u64, bytes::Bytes)>),
    Flush {
        sync_disk: bool,
        reply: std::sync::mpsc::SyncSender<io::Result<()>>,
    },
    FlushSlots,
    Shutdown,
}

struct PrimaryProjectionWorkerHandle {
    tx: std::sync::mpsc::SyncSender<ProjectionMsg>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl PrimaryProjectionWorkerHandle {
    fn shutdown_and_join(&mut self) {
        let _ = self.tx.send(ProjectionMsg::Shutdown);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for PrimaryReplication {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.async_projection_worker.lock() {
            if let Some(mut worker) = guard.take() {
                worker.shutdown_and_join();
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeMode {
    PartialResync {
        resume_lsn: u64,
    },
    FullRebootstrap {
        cause: ReplicationSlotInvalidationCause,
    },
}

const REBOOTSTRAP_PROOF_TOKEN_BYTES_MAX: usize = 1024;

#[derive(Debug)]
struct ReplicaRebootstrapProof {
    replica_id: String,
    timeline: u64,
    checkpoint_lsn: u64,
    token: String,
}

impl ReplicaRebootstrapProof {
    const MAGIC: &'static [u8; 5] = b"RBRP1";

    fn encode(&self) -> io::Result<Vec<u8>> {
        let replica_id_bytes = self.replica_id.as_bytes();
        let token_bytes = self.token.as_bytes();
        let replica_id_len = u16::try_from(replica_id_bytes.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "replica identity is too long")
        })?;
        let token_len = u16::try_from(token_bytes.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "snapshot token is too long")
        })?;
        let mut bytes = Vec::with_capacity(25 + replica_id_bytes.len() + token_bytes.len());
        bytes.extend_from_slice(Self::MAGIC);
        bytes.extend_from_slice(&self.timeline.to_le_bytes());
        bytes.extend_from_slice(&self.checkpoint_lsn.to_le_bytes());
        bytes.extend_from_slice(&replica_id_len.to_le_bytes());
        bytes.extend_from_slice(&token_len.to_le_bytes());
        bytes.extend_from_slice(replica_id_bytes);
        bytes.extend_from_slice(token_bytes);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < 25 || &bytes[..5] != Self::MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid replica rebootstrap proof header",
            ));
        }
        let timeline = u64::from_le_bytes(
            bytes[5..13]
                .try_into()
                .expect("invariant: proof timeline slice has eight bytes"),
        );
        let checkpoint_lsn = u64::from_le_bytes(
            bytes[13..21]
                .try_into()
                .expect("invariant: proof checkpoint slice has eight bytes"),
        );
        let replica_id_len = usize::from(u16::from_le_bytes(
            bytes[21..23]
                .try_into()
                .expect("invariant: proof identity length slice has two bytes"),
        ));
        let token_len = usize::from(u16::from_le_bytes(
            bytes[23..25]
                .try_into()
                .expect("invariant: proof token length slice has two bytes"),
        ));
        let expected_len = 25usize
            .checked_add(replica_id_len)
            .and_then(|len| len.checked_add(token_len))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "rebootstrap proof length overflow",
                )
            })?;
        if bytes.len() != expected_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid replica rebootstrap proof length",
            ));
        }
        let replica_id_end = 25 + replica_id_len;
        let replica_id = std::str::from_utf8(&bytes[25..replica_id_end])
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
            .to_string();
        let token = std::str::from_utf8(&bytes[replica_id_end..expected_len])
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?
            .to_string();
        Ok(Self {
            replica_id,
            timeline,
            checkpoint_lsn,
            token,
        })
    }
}

fn replica_rebootstrap_proof_key(replica_id: &str) -> String {
    format!("replication.rebootstrap.proof.{}", hex::encode(replica_id))
}

impl PrimaryReplication {
    pub fn slot_path_for(data_path: &Path) -> PathBuf {
        reddb_file::layout::legacy_logical_slots_path(data_path)
    }

    pub fn primary_replica_root_for(data_path: &Path) -> PathBuf {
        reddb_file::layout::primary_replica_root(data_path)
    }

    pub fn slot_catalog_path_for(data_path: &Path) -> PathBuf {
        Self::primary_replica_file_plan_for(data_path).slots_path()
    }

    fn primary_replica_file_plan_for(data_path: &Path) -> reddb_file::PrimaryReplicaFilePlan {
        let root = Self::primary_replica_root_for(data_path);
        let timeline =
            Self::primary_replica_current_timeline_for_root(&root).unwrap_or_else(|err| {
                warn!(
                    target: "reddb::replication::primary",
                    error = %err,
                    "failed to read primary-replica timeline history; using initial timeline"
                );
                reddb_file::TimelineId::initial()
            });
        reddb_file::PrimaryReplicaFilePlan::new(root, timeline)
    }

    fn primary_replica_current_timeline_for_root(
        root: &Path,
    ) -> Result<reddb_file::TimelineId, reddb_file::RdbFileError> {
        let path = reddb_file::PrimaryReplicaFilePlan::new(root, reddb_file::TimelineId::initial())
            .timeline_history_path();
        match reddb_file::TimelineHistory::read_from_path(&path) {
            Ok(history) => Ok(history
                .current()
                .unwrap_or_else(reddb_file::TimelineId::initial)),
            Err(reddb_file::RdbFileError::Io(err))
                if err.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(reddb_file::TimelineId::initial())
            }
            Err(err) => Err(err),
        }
    }

    pub fn new(data_path: Option<&Path>) -> Self {
        Self::new_with_config(data_path, &crate::replication::ReplicationConfig::primary())
    }

    pub fn new_with_config(
        data_path: Option<&Path>,
        config: &crate::replication::ReplicationConfig,
    ) -> Self {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let slot_path = data_path.map(Self::slot_path_for);
        let slot_catalog_path = data_path.map(Self::slot_catalog_path_for);
        let wal_append_cache = Arc::new(Mutex::new(reddb_file::PrimaryWalAppendCache::new()));
        let primary_replica_file_plan = data_path.map(|path| {
            Self::primary_replica_file_plan_for(path)
                .with_append_cache(Arc::clone(&wal_append_cache))
        });
        let mut slots = load_replication_slot_catalog(slot_catalog_path.as_deref(), now_ms);
        slots.extend(load_replication_slots(slot_path.as_deref(), now_ms));
        let logical_wal_spool = data_path
            .and_then(|path| LogicalWalSpool::open(path).ok())
            .map(Arc::new);
        let current_lsn = logical_wal_spool
            .as_ref()
            .map(|spool| spool.current_lsn())
            .unwrap_or(0);
        let wal_buffer_capacity = if logical_wal_spool.is_some() {
            16_384
        } else {
            100_000
        };
        Self {
            wal_buffer: Arc::new(WalBuffer::new(wal_buffer_capacity)),
            logical_wal_spool,
            replicas: RwLock::new(Vec::new()),
            routing_endpoints: RwLock::new(BTreeMap::new()),
            wal_appended: (Mutex::new(current_lsn), Condvar::new()),
            wal_published: tokio::sync::Notify::new(),
            demoted: std::sync::atomic::AtomicBool::new(false),
            wal_read_admission: crate::transport::execution_admission::ExecutionAdmission::for_host(
            ),
            metadata_store: None,
            metadata_error: Arc::new(Mutex::new(None)),
            slot_path,
            slot_catalog_path,
            primary_replica_file_plan,
            wal_append_cache,
            pinned_snapshots: Mutex::new(HashMap::new()),
            primary_replica_wal_lock: Arc::new(Mutex::new(())),
            pg_slots: Default::default(),
            rebuild_pins: Default::default(),
            backup_pins: Default::default(),
            cleanup_min_bytes: std::sync::atomic::AtomicU64::new(CLEANUP_MIN_BYTES),
            slots: Arc::new(RwLock::new(slots)),
            slots_dirty: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            slots_last_persisted_lsn: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            slots_last_persisted_unix_ms: Arc::new(std::sync::atomic::AtomicU64::new(
                u64::try_from(now_ms).unwrap_or(u64::MAX),
            )),
            last_pruned_wal_segment: std::sync::atomic::AtomicU64::new(0),
            last_spool_check_lsn: std::sync::atomic::AtomicU64::new(0),
            slot_timeline: reddb_file::TimelineId::initial(),
            slot_retention_max_lag_lsn: config.slot_retention_max_lag_lsn,
            slot_idle_timeout_ms: config.slot_idle_timeout_ms,
            commit_waiter: Arc::new(crate::replication::commit_waiter::CommitWaiter::new()),
            topology_epoch: std::sync::atomic::AtomicU64::new(0),
            partial_resync_count: std::sync::atomic::AtomicU64::new(0),
            full_resync_count: std::sync::atomic::AtomicU64::new(0),
            durable_projection_lsn: Arc::new(std::sync::atomic::AtomicU64::new(current_lsn)),
            written_projection_lsn: Arc::new(std::sync::atomic::AtomicU64::new(current_lsn)),
            projection_broken: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            waiting_projections: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            waiting_projection_bytes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            projection_failures_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            unsynced_projection_records: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            boot_projection_reconcile_needed: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            projection_syncs_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            projection_records_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            last_projection_error: Arc::new(Mutex::new(None)),
            active_wal_streams: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            async_projection_worker: Mutex::new(None),
            prune_in_flight: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    pub(crate) fn new_with_store(
        data_path: Option<&Path>,
        config: &crate::replication::ReplicationConfig,
        store: Arc<crate::storage::unified::UnifiedStore>,
    ) -> io::Result<Self> {
        let mut primary = Self::new_with_config(data_path, config);
        if let Some(path) = data_path.filter(|_| primary.logical_wal_spool.is_none()) {
            primary.logical_wal_spool = Some(Arc::new(LogicalWalSpool::open(path)?));
        }
        let stored_catalog = super::metadata::read(&store, super::metadata::SLOTS)?;
        if let Some(bytes) = &stored_catalog {
            let catalog =
                reddb_file::ReplicationSlotCatalog::decode(bytes).map_err(io::Error::other)?;
            primary.slots = Arc::new(RwLock::new(
                catalog
                    .slots
                    .into_iter()
                    .map(|slot| (slot.replica_id.clone(), slot))
                    .collect(),
            ));
        } else {
            let mut valid_source = false;
            let mut import_error = None;
            for path in [&primary.slot_catalog_path, &primary.slot_path]
                .into_iter()
                .flatten()
            {
                if path.try_exists()? {
                    let result = if primary.slot_catalog_path.as_ref() == Some(path) {
                        reddb_file::ReplicationSlotCatalog::read_from_path(path)
                    } else {
                        reddb_file::ReplicationSlotCatalog::read_legacy_json_from_path(
                            path,
                            crate::utils::now_unix_millis() as u128,
                        )
                    };
                    match result {
                        Ok(_) => valid_source = true,
                        Err(error) => import_error = Some(error),
                    }
                }
            }
            if !valid_source {
                if let Some(error) = import_error {
                    return Err(io::Error::other(error));
                }
            }
        }
        {
            let now_ms = crate::utils::now_unix_millis();
            let history = match &primary.primary_replica_file_plan {
                Some(plan) => super::metadata::timeline(&store, &plan.timeline_history_path())?,
                None => reddb_file::TimelineHistory::new(now_ms),
            };
            let mut slots = primary
                .slots
                .write()
                .unwrap_or_else(|error| error.into_inner());
            primary.slot_timeline =
                slots::align_slots_with_timeline(&mut slots, &history, u128::from(now_ms))?;
            if let Some(plan) = &mut primary.primary_replica_file_plan {
                plan.timeline = primary.slot_timeline;
            }
            let bytes = slots::slot_catalog_from_map(&slots, primary.slot_timeline)
                .and_then(|catalog| catalog.encode())
                .map_err(io::Error::other)?;
            if stored_catalog.as_deref() != Some(bytes.as_slice()) {
                super::metadata::write(&store, super::metadata::SLOTS, &bytes)?;
            }
            for slot in slots.values().filter(|s| s.invalidation_reason.is_some()) {
                let key = replica_rebootstrap_proof_key(&slot.replica_id);
                let stored = super::metadata::read(&store, &key)?.filter(|b| !b.is_empty());
                let proof = stored.and_then(|b| ReplicaRebootstrapProof::decode(&b).ok());
                if let Some(proof) = proof.filter(|p| p.timeline == primary.slot_timeline.0) {
                    let pins = primary.rebuild_pins.get_mut();
                    pins.insert(slot.replica_id.clone(), proof.checkpoint_lsn);
                }
            }
        }
        for path in [&primary.slot_catalog_path, &primary.slot_path]
            .into_iter()
            .flatten()
        {
            super::metadata::retire_legacy(path)?;
        }
        primary.pg_slots = parking_lot::Mutex::new(pg_slots::PgSlots::load(&store)?);
        store.set_replicated_entity_limit(crate::transport::max_replicated_entity_bytes());
        primary.metadata_store = Some(store);
        Ok(primary)
    }

    pub fn append_logical_record(&self, lsn: u64, encoded: Vec<u8>) {
        if let Err(error) = self.try_append_logical_records(&mut [(lsn, encoded)]) {
            warn!(%error, lsn, "failed to publish logical replication record");
        }
    }

    pub fn durable_projection_lsn(&self) -> u64 {
        self.durable_projection_lsn
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn projection_stats(&self) -> (u64, u64, u64, u64) {
        (
            self.current_logical_lsn(),
            self.durable_projection_lsn(),
            self.projection_syncs_total
                .load(std::sync::atomic::Ordering::Relaxed),
            self.projection_records_total
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    pub fn projection_failures_total(&self) -> u64 {
        self.projection_failures_total
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn complete_logical_spool(&self) -> io::Result<Option<&LogicalWalSpool>> {
        self.drain_async_projections(false)?;
        Ok(self.logical_wal_spool.as_deref())
    }

    pub(crate) fn needs_boot_projection_reconcile(&self) -> bool {
        self.boot_projection_reconcile_needed
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn begin_projection_repair(&self) {
        let _ = self.drain_async_projections(false);
        let _ = self.take_latched_projection_error();
        self.projection_broken
            .store(false, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn break_projection_for_test(&self, reported: bool) {
        self.projection_broken
            .store(true, std::sync::atomic::Ordering::Release);
        if reported {
            self.boot_projection_reconcile_needed
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }

    pub(crate) fn mark_boot_projection_reconciled(&self) {
        if let Ok(mut guard) = self.last_projection_error.lock() {
            *guard = None;
        }
        self.boot_projection_reconcile_needed
            .store(false, std::sync::atomic::Ordering::Release);
    }

    pub fn register_active_wal_stream(&self) -> ActiveWalStreamGuard {
        self.active_wal_streams
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        ActiveWalStreamGuard {
            counter: Arc::clone(&self.active_wal_streams),
        }
    }

    pub(crate) fn try_begin_background_prune(&self) -> Option<BackgroundPruneGuard> {
        self.prune_in_flight
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .ok()
            .map(|_| BackgroundPruneGuard {
                flag: Arc::clone(&self.prune_in_flight),
            })
    }

    pub(crate) fn sync_coalesce_target(&self, staged_writers: usize) -> usize {
        if self
            .active_wal_streams
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return 0;
        }
        self.commit_waiter.sync_coalesce_target(staged_writers)
    }

    pub(crate) fn note_primary_wave_outcome(&self, coalesced_count: usize) {
        if self
            .active_wal_streams
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            self.commit_waiter
                .note_primary_wave_outcome(coalesced_count);
        }
    }

    fn take_latched_projection_error(&self) -> Option<String> {
        self.last_projection_error
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
    }

    pub fn sync_durable_projections(&self) -> io::Result<()> {
        if let Err(error) = self.drain_async_projections(true) {
            let _ = self.take_latched_projection_error();
            return Err(error);
        }
        if let Some(error) = self.take_latched_projection_error() {
            return Err(io::Error::other(error));
        }
        let _guard = self
            .primary_replica_wal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.sync_durable_projections_locked()
    }

    fn drain_async_projections(&self, sync_disk: bool) -> io::Result<()> {
        let tx = {
            let guard = self
                .async_projection_worker
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            guard.as_ref().map(|worker| worker.tx.clone())
        };
        let Some(tx) = tx else {
            return Ok(());
        };
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        if tx
            .send(ProjectionMsg::Flush {
                sync_disk,
                reply: reply_tx,
            })
            .is_err()
        {
            return Ok(());
        }
        reply_rx.recv().unwrap_or(Ok(()))
    }

    fn ensure_async_projection_tx(&self) -> Option<std::sync::mpsc::SyncSender<ProjectionMsg>> {
        if self.primary_replica_file_plan.is_none() && self.logical_wal_spool.is_none() {
            return None;
        }
        let mut guard = self
            .async_projection_worker
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(worker) = guard.as_ref() {
            return Some(worker.tx.clone());
        }
        let (tx, rx) = std::sync::mpsc::sync_channel::<ProjectionMsg>(256);
        let plan = self.primary_replica_file_plan.clone();
        let metadata_store = self.metadata_store.clone();
        let metadata_error = Arc::clone(&self.metadata_error);
        let slot_path = self.slot_path.clone();
        let slot_catalog_path = self.slot_catalog_path.clone();
        let slots = Arc::clone(&self.slots);
        let slots_dirty = Arc::clone(&self.slots_dirty);
        let slots_last_persisted_lsn = Arc::clone(&self.slots_last_persisted_lsn);
        let slots_last_persisted_unix_ms = Arc::clone(&self.slots_last_persisted_unix_ms);
        let slot_timeline = self.slot_timeline;
        let wal_append_cache = Arc::clone(&self.wal_append_cache);
        let logical_wal_spool = self.logical_wal_spool.clone();
        let wal_lock = Arc::clone(&self.primary_replica_wal_lock);
        let durable_projection_lsn = Arc::clone(&self.durable_projection_lsn);
        let written_projection_lsn = Arc::clone(&self.written_projection_lsn);
        let projection_broken = Arc::clone(&self.projection_broken);
        let waiting_projections = Arc::clone(&self.waiting_projections);
        let waiting_projection_bytes = Arc::clone(&self.waiting_projection_bytes);
        let projection_failures_total = Arc::clone(&self.projection_failures_total);
        let unsynced_projection_records = Arc::clone(&self.unsynced_projection_records);
        let projection_syncs_total = Arc::clone(&self.projection_syncs_total);
        let projection_records_total = Arc::clone(&self.projection_records_total);
        let last_projection_error = Arc::clone(&self.last_projection_error);
        let boot_projection_reconcile_needed = Arc::clone(&self.boot_projection_reconcile_needed);
        let spawn_result = std::thread::Builder::new()
            .name("reddb-primary-proj".to_string())
            .spawn(move || {
                let flush_slots_bg = || {
                    if !slots_dirty.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                    let _publication = match metadata_store.as_ref() {
                        Some(store) => match store.vault_publication_lock.try_lock() {
                            Some(guard) => Some(guard),
                            None => return,
                        },
                        None => None,
                    };
                    let Ok(slots_guard) = slots.try_read() else {
                        return;
                    };
                    if !slots_dirty.load(std::sync::atomic::Ordering::Acquire) {
                        return;
                    }
                    persist_slots_with_parts(
                        metadata_store.as_deref(),
                        &metadata_error,
                        slot_path.as_deref(),
                        slot_catalog_path.as_deref(),
                        slot_timeline,
                        &slots_guard,
                        &slots_dirty,
                        &slots_last_persisted_lsn,
                        &slots_last_persisted_unix_ms,
                    );
                };
                let write_batch_locked = |batch: &[(u64, bytes::Bytes)],
                                          force_sync: bool|
                 -> io::Result<()> {
                    let Some(&(last_lsn, _)) = batch.last() else {
                        return Ok(());
                    };
                    let record_count = batch.len() as u64;
                    let entries: Vec<(u64, &[u8])> = batch
                        .iter()
                        .map(|(lsn, bytes)| (*lsn, bytes.as_ref()))
                        .collect();
                    let spool_entries: Option<(&LogicalWalSpool, Vec<(u64, &[u8])>)> =
                        logical_wal_spool.as_deref().and_then(|spool| {
                            let spool_lsn = spool.current_lsn();
                            let to_spool: Vec<(u64, &[u8])> = entries
                                .iter()
                                .copied()
                                .filter(|(lsn, _)| *lsn > spool_lsn)
                                .collect();
                            (!to_spool.is_empty()).then_some((spool, to_spool))
                        });
                    if let Some(plan) = &plan {
                        plan.append_wal_records_buffered(&entries)
                            .map_err(io::Error::other)?;
                    }
                    if let Some((spool, to_spool)) = spool_entries {
                        spool.append_batch_buffered(&to_spool)?;
                    }
                    written_projection_lsn.fetch_max(last_lsn, std::sync::atomic::Ordering::AcqRel);
                    projection_records_total
                        .fetch_add(record_count, std::sync::atomic::Ordering::Relaxed);
                    let next_unsynced = unsynced_projection_records
                        .load(std::sync::atomic::Ordering::Acquire)
                        .saturating_add(record_count);
                    if force_sync || next_unsynced >= PRIMARY_PROJECTION_SYNC_BATCH {
                        if let Ok(mut cache) = wal_append_cache.lock() {
                            cache.sync_active().map_err(io::Error::other)?;
                        }
                        if let Some(spool) = &logical_wal_spool {
                            spool.sync_data()?;
                        }
                        durable_projection_lsn
                            .fetch_max(last_lsn, std::sync::atomic::Ordering::AcqRel);
                        unsynced_projection_records.store(0, std::sync::atomic::Ordering::Release);
                        projection_syncs_total.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    } else {
                        unsynced_projection_records
                            .fetch_add(record_count, std::sync::atomic::Ordering::AcqRel);
                    }
                    Ok(())
                };

                let write_batch =
                    |batch: &[(u64, bytes::Bytes)], force_sync: bool| -> io::Result<()> {
                        let _guard = wal_lock.lock().unwrap_or_else(|error| error.into_inner());
                        if projection_broken.load(std::sync::atomic::Ordering::Acquire) {
                            return Ok(());
                        }
                        let result = write_batch_locked(batch, force_sync);
                        if result.is_err() {
                            projection_broken.store(true, std::sync::atomic::Ordering::Release);
                            boot_projection_reconcile_needed
                                .store(true, std::sync::atomic::Ordering::Release);
                        }
                        result
                    };

                let sync_now = || -> io::Result<()> {
                    let _guard = wal_lock.lock().unwrap_or_else(|error| error.into_inner());
                    let target = written_projection_lsn.load(std::sync::atomic::Ordering::Acquire);
                    let prev_durable =
                        durable_projection_lsn.load(std::sync::atomic::Ordering::Acquire);
                    let unsynced =
                        unsynced_projection_records.load(std::sync::atomic::Ordering::Acquire);
                    if target <= prev_durable && unsynced == 0 {
                        return Ok(());
                    }
                    if let Ok(mut cache) = wal_append_cache.lock() {
                        cache.sync_active().map_err(io::Error::other)?;
                    }
                    if let Some(spool) = &logical_wal_spool {
                        spool.sync_data()?;
                    }
                    durable_projection_lsn.fetch_max(target, std::sync::atomic::Ordering::AcqRel);
                    unsynced_projection_records.store(0, std::sync::atomic::Ordering::Release);
                    projection_syncs_total.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Ok(())
                };

                let failed = |error: &io::Error| {
                    warn!(%error, "background primary WAL projection failed");
                    if let Ok(mut latched) = last_projection_error.lock() {
                        *latched = Some(error.to_string());
                    }
                    projection_failures_total.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                };
                let mut coalesced: Vec<(u64, bytes::Bytes)> = Vec::new();
                while let Ok(msg) = rx.recv() {
                    match msg {
                        ProjectionMsg::Append(batch) => {
                            coalesced.extend(batch);
                            let mut batches = 1;
                            let mut pending_flush: Option<(
                                bool,
                                std::sync::mpsc::SyncSender<io::Result<()>>,
                            )> = None;
                            let mut saw_flush_slots = false;
                            let mut saw_shutdown = false;
                            while coalesced.len() < 1024 {
                                match rx.try_recv() {
                                    Ok(ProjectionMsg::Append(more)) => {
                                        coalesced.extend(more);
                                        batches += 1;
                                    }
                                    Ok(ProjectionMsg::Flush { sync_disk, reply }) => {
                                        pending_flush = Some((sync_disk, reply));
                                        break;
                                    }
                                    Ok(ProjectionMsg::FlushSlots) => {
                                        saw_flush_slots = true;
                                    }
                                    Ok(ProjectionMsg::Shutdown) => {
                                        saw_shutdown = true;
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            let force_sync = pending_flush
                                .as_ref()
                                .is_some_and(|(sync_disk, _)| *sync_disk);
                            let res = write_batch(&coalesced, force_sync);
                            waiting_projections
                                .fetch_sub(batches, std::sync::atomic::Ordering::AcqRel);
                            waiting_projection_bytes.fetch_sub(
                                records_len(&coalesced),
                                std::sync::atomic::Ordering::AcqRel,
                            );
                            coalesced.clear();
                            if coalesced.capacity() > 1024 {
                                coalesced.shrink_to_fit();
                            }
                            if let Err(error) = &res {
                                failed(error);
                            }
                            if let Some((sync_disk, reply)) = pending_flush {
                                let final_res = match res {
                                    Ok(()) if sync_disk => {
                                        let sync_res = sync_now();
                                        if let Err(error) = &sync_res {
                                            failed(error);
                                            boot_projection_reconcile_needed
                                                .store(true, std::sync::atomic::Ordering::Release);
                                        }
                                        sync_res
                                    }
                                    other => other,
                                };
                                let _ = reply.send(final_res);
                            }
                            if saw_flush_slots {
                                flush_slots_bg();
                            }
                            if saw_shutdown {
                                break;
                            }
                        }
                        ProjectionMsg::Flush { sync_disk, reply } => {
                            let res = if sync_disk {
                                let sync_res = sync_now();
                                if let Err(error) = &sync_res {
                                    failed(error);
                                    boot_projection_reconcile_needed
                                        .store(true, std::sync::atomic::Ordering::Release);
                                }
                                sync_res
                            } else {
                                Ok(())
                            };
                            let _ = reply.send(res);
                        }
                        ProjectionMsg::FlushSlots => {
                            flush_slots_bg();
                        }
                        ProjectionMsg::Shutdown => break,
                    }
                }
            });
        match spawn_result {
            Ok(join) => {
                *guard = Some(PrimaryProjectionWorkerHandle {
                    tx: tx.clone(),
                    join: Some(join),
                });
                Some(tx)
            }
            Err(error) => {
                warn!(%error, "failed to spawn primary WAL projection worker; falling back to inline projection");
                None
            }
        }
    }

    fn sync_durable_projections_locked(&self) -> io::Result<()> {
        let target = self
            .written_projection_lsn
            .load(std::sync::atomic::Ordering::Acquire);
        let prev_durable = self
            .durable_projection_lsn
            .load(std::sync::atomic::Ordering::Acquire);
        let unsynced = self
            .unsynced_projection_records
            .load(std::sync::atomic::Ordering::Acquire);
        if target <= prev_durable && unsynced == 0 {
            return Ok(());
        }
        if let Ok(mut cache) = self.wal_append_cache.lock() {
            cache.sync_active().map_err(io::Error::other)?;
        }
        if let Some(spool) = &self.logical_wal_spool {
            spool.sync_data()?;
        }
        self.durable_projection_lsn
            .fetch_max(target, std::sync::atomic::Ordering::AcqRel);
        self.unsynced_projection_records
            .store(0, std::sync::atomic::Ordering::Release);
        self.projection_syncs_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn try_append_logical_records(
        &self,
        records: &mut [(u64, Vec<u8>)],
    ) -> io::Result<()> {
        self.try_append_logical_records_with_mode(records, true)
    }

    pub(crate) fn try_append_logical_records_outbox_backed(
        &self,
        records: &mut [(u64, Vec<u8>)],
    ) -> io::Result<()> {
        let Some(&(last_lsn, _)) = records.last() else {
            return Ok(());
        };
        if let Some(error) = self.take_latched_projection_error() {
            return Err(io::Error::other(error));
        }
        if let Some(tx) = self.ensure_async_projection_tx() {
            let bytes: usize = records.iter().map(|(_, encoded)| encoded.len()).sum();
            let waiting = self
                .waiting_projection_bytes
                .load(std::sync::atomic::Ordering::Acquire);
            if waiting > 0 && waiting.saturating_add(bytes) > WAITING_PROJECTION_BYTES_MAX {
                self.drain_async_projections(false)?;
            }
            let bounded = self.logical_wal_spool.is_some();
            let shared: Vec<(u64, bytes::Bytes)> = records
                .iter_mut()
                .map(|(lsn, encoded)| (*lsn, owned_vec_to_bounded_bytes(std::mem::take(encoded))))
                .collect();
            self.wal_buffer.append_bytes_batch(&shared, bounded);
            {
                let (lock, cvar) = &self.wal_appended;
                let mut latest = lock.lock().unwrap_or_else(|error| error.into_inner());
                if last_lsn > *latest {
                    *latest = last_lsn;
                    cvar.notify_all();
                    self.wal_published.notify_waiters();
                }
            }
            self.waiting_projections
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            self.waiting_projection_bytes
                .fetch_add(bytes, std::sync::atomic::Ordering::AcqRel);
            if tx.send(ProjectionMsg::Append(shared)).is_ok() {
                return Ok(());
            }
            self.waiting_projections
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            self.waiting_projection_bytes
                .fetch_sub(bytes, std::sync::atomic::Ordering::AcqRel);
            let cached = self.wal_buffer.read_since_bytes_bounded(
                records.first().map_or(0, |(lsn, _)| lsn.saturating_sub(1)),
                records.len(),
                usize::MAX,
            );
            let mut owned: Vec<(u64, Vec<u8>)> = cached
                .into_iter()
                .map(|(lsn, data)| (lsn, data.to_vec()))
                .collect();
            if !owned.is_empty() {
                return self.try_append_logical_records_with_mode(&mut owned, false);
            }
            return Ok(());
        }
        self.try_append_logical_records_with_mode(records, false)
    }

    fn try_append_logical_records_with_mode(
        &self,
        records: &mut [(u64, Vec<u8>)],
        sync_immediately: bool,
    ) -> io::Result<()> {
        if self
            .waiting_projections
            .load(std::sync::atomic::Ordering::Acquire)
            > 0
        {
            self.drain_async_projections(false)?;
        }
        let Some(&(last_lsn, _)) = records.last() else {
            return Ok(());
        };
        let record_count = records.len() as u64;
        let _guard = self
            .primary_replica_wal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if self
            .projection_broken
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(io::Error::other(
                "earlier records are missing in the replication log and are written again first",
            ));
        }
        let entries: Vec<(u64, &[u8])> = records
            .iter()
            .map(|(lsn, bytes)| (*lsn, bytes.as_slice()))
            .collect();
        let spool_entries: Option<(&LogicalWalSpool, Vec<(u64, &[u8])>)> =
            self.logical_wal_spool.as_deref().and_then(|spool| {
                let spool_lsn = spool.current_lsn();
                let to_spool: Vec<(u64, &[u8])> = entries
                    .iter()
                    .copied()
                    .filter(|(lsn, _)| *lsn > spool_lsn)
                    .collect();
                (!to_spool.is_empty()).then_some((spool, to_spool))
            });
        let should_sync = sync_immediately
            || self
                .unsynced_projection_records
                .load(std::sync::atomic::Ordering::Acquire)
                .saturating_add(record_count)
                >= PRIMARY_PROJECTION_SYNC_BATCH;

        if let Some(plan) = &self.primary_replica_file_plan {
            plan.append_wal_records_buffered(&entries)
                .map_err(io::Error::other)?;
        }
        if let Some((spool, to_spool)) = spool_entries {
            spool.append_batch_buffered(&to_spool)?;
        }
        self.written_projection_lsn
            .fetch_max(last_lsn, std::sync::atomic::Ordering::AcqRel);
        self.projection_records_total
            .fetch_add(record_count, std::sync::atomic::Ordering::Relaxed);
        if should_sync {
            if let Ok(mut cache) = self.wal_append_cache.lock() {
                cache.sync_active().map_err(io::Error::other)?;
            }
            if let Some(spool) = &self.logical_wal_spool {
                spool.sync_data()?;
            }
            self.durable_projection_lsn
                .fetch_max(last_lsn, std::sync::atomic::Ordering::AcqRel);
            self.unsynced_projection_records
                .store(0, std::sync::atomic::Ordering::Release);
            self.projection_syncs_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if sync_immediately {
                let _ = self.take_latched_projection_error();
            }
        } else {
            self.unsynced_projection_records
                .fetch_add(record_count, std::sync::atomic::Ordering::AcqRel);
        }
        let bounded = self.logical_wal_spool.is_some();
        let active_streams = self
            .active_wal_streams
            .load(std::sync::atomic::Ordering::Acquire)
            > 0;
        for (lsn, encoded) in records {
            if self.wal_buffer.current_lsn() < *lsn {
                if active_streams {
                    let bytes = owned_vec_to_bounded_bytes(std::mem::take(encoded));
                    self.wal_buffer.append_bytes(*lsn, bytes, bounded);
                } else if bounded {
                    self.wal_buffer
                        .append_bounded(*lsn, std::mem::take(encoded));
                } else {
                    self.wal_buffer.append(*lsn, std::mem::take(encoded));
                }
            }
        }
        let (lock, cvar) = &self.wal_appended;
        let mut latest = lock.lock().unwrap_or_else(|error| error.into_inner());
        if last_lsn > *latest {
            *latest = last_lsn;
            cvar.notify_all();
            self.wal_published.notify_waiters();
        }
        Ok(())
    }

    pub fn is_demoted(&self) -> bool {
        self.demoted.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn shutdown(&self) {
        self.demoted
            .store(true, std::sync::atomic::Ordering::Release);
        let _ = self.sync_durable_projections();
        if let Ok(mut guard) = self.async_projection_worker.lock() {
            if let Some(mut worker) = guard.take() {
                worker.shutdown_and_join();
            }
        }
        self.flush_dirty_slots();
        if let Some(store) = &self.metadata_store {
            store.set_replicated_entity_limit(0);
        }
        if let Ok(mut cache) = self.wal_append_cache.lock() {
            cache.clear();
        }
        if let Some(spool) = &self.logical_wal_spool {
            spool.close_writer();
        }
        if let Ok(mut pinned) = self.pinned_snapshots.lock() {
            pinned.clear();
        }
        self.commit_waiter.cancel_all();
        let (_lock, cvar) = &self.wal_appended;
        cvar.notify_all();
        self.wal_published.notify_waiters();
    }

    pub(crate) async fn await_logical_lsn_after(&self, since_lsn: u64, timeout: Duration) {
        let wait = async {
            loop {
                let published = self.wal_published.notified();
                if self.is_demoted() || self.current_logical_lsn() > since_lsn {
                    return;
                }
                published.await;
            }
        };
        let _ = tokio::time::timeout(timeout, wait).await;
    }

    pub fn wait_for_logical_lsn_after(&self, since_lsn: u64, timeout: Duration) -> bool {
        if self.current_logical_lsn() > since_lsn {
            return true;
        }
        let deadline = Instant::now() + timeout;
        let (lock, cvar) = &self.wal_appended;
        let mut latest = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *latest <= since_lsn {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let remaining = deadline.saturating_duration_since(now);
            let (guard, result) = cvar
                .wait_timeout(latest, remaining)
                .unwrap_or_else(|e| e.into_inner());
            latest = guard;
            if result.timed_out() && *latest <= since_lsn {
                return false;
            }
        }
        true
    }

    pub fn register_replica(&self, id: String) -> u64 {
        self.register_replica_with_region(id, None)
    }

    pub fn register_replica_with_region(&self, id: String, region: Option<String>) -> u64 {
        self.register_replica_with_region_at(id, region, self.current_logical_lsn())
    }

    fn register_replica_with_region_at(
        &self,
        id: String,
        region: Option<String>,
        initial_lsn: u64,
    ) -> u64 {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let resume_lsn = self.ensure_slot(&id, initial_lsn);
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = replicas.iter_mut().find(|r| r.id == id) {
            existing.last_seen_at_unix_ms = now_ms;
            if region.is_some() {
                existing.region = region;
            }
            return resume_lsn;
        }
        replicas.push(ReplicaState {
            id,
            last_acked_lsn: resume_lsn,
            last_sent_lsn: resume_lsn,
            last_durable_lsn: resume_lsn,
            apply_error_count: 0,
            divergence_count: 0,
            connected_at_unix_ms: now_ms,
            last_seen_at_unix_ms: now_ms,
            region,
            rebootstrapping: false,
        });
        drop(replicas);
        self.bump_topology_epoch();
        resume_lsn
    }

    pub fn set_replica_rebootstrapping(&self, id: &str, rebootstrapping: bool) -> bool {
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        let Some(state) = replicas.iter_mut().find(|r| r.id == id) else {
            return false;
        };
        if state.rebootstrapping == rebootstrapping {
            return true;
        }
        state.rebootstrapping = rebootstrapping;
        drop(replicas);
        self.bump_topology_epoch();
        true
    }

    pub fn ensure_replica_registered(&self, id: &str, requested_since_lsn: u64) -> bool {
        let already = self
            .replicas
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|r| r.id == id);
        if already {
            return false;
        }
        let initial_lsn = requested_since_lsn.min(self.current_logical_lsn());
        self.register_replica_with_region_at(id.to_string(), None, initial_lsn);
        true
    }

    pub fn unregister_replica(&self, id: &str) -> bool {
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        let before = replicas.len();
        replicas.retain(|r| r.id != id);
        let removed = replicas.len() != before;
        drop(replicas);
        if removed {
            self.routing_endpoints
                .write()
                .expect("replica routing endpoint map lock must not be poisoned")
                .remove(id);
            self.commit_waiter.drop_replica(id);
            self.bump_topology_epoch();
        }
        removed
    }

    pub fn topology_epoch(&self) -> u64 {
        self.topology_epoch
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn bump_topology_epoch(&self) {
        self.topology_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn ack_replica(&self, id: &str, lsn: u64) {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = replicas.iter_mut().find(|r| r.id == id) {
            r.last_acked_lsn = r.last_acked_lsn.max(lsn);
            r.last_durable_lsn = r.last_durable_lsn.max(lsn);
            r.last_seen_at_unix_ms = now_ms;
        }
        drop(replicas);
        self.commit_waiter.record_replica_ack(id, lsn);
    }

    pub fn ack_replica_lsn(&self, id: &str, applied_lsn: u64, durable_lsn: u64) {
        self.ack_replica_lsn_with_observability(id, applied_lsn, durable_lsn, 0, 0);
    }

    pub fn ack_replica_lsn_with_observability(
        &self,
        id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_error_count: u64,
        divergence_count: u64,
    ) {
        self.ack_replica_lsn_inner(
            id,
            applied_lsn,
            durable_lsn,
            apply_error_count,
            divergence_count,
            true,
        );
    }

    pub(crate) fn ack_replica_lsn_from_rpc(
        &self,
        id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_error_count: u64,
        divergence_count: u64,
    ) {
        self.ack_replica_lsn_inner(
            id,
            applied_lsn,
            durable_lsn,
            apply_error_count,
            divergence_count,
            false,
        );
    }

    fn ack_replica_lsn_inner(
        &self,
        id: &str,
        applied_lsn: u64,
        durable_lsn: u64,
        apply_error_count: u64,
        divergence_count: u64,
        persist_immediately: bool,
    ) {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = replicas.iter_mut().find(|r| r.id == id) {
            r.last_acked_lsn = r.last_acked_lsn.max(applied_lsn);
            r.last_durable_lsn = r.last_durable_lsn.max(durable_lsn);
            r.apply_error_count = r.apply_error_count.max(apply_error_count);
            r.divergence_count = r.divergence_count.max(divergence_count);
            r.last_seen_at_unix_ms = now_ms;
        }
        drop(replicas);
        self.commit_waiter.record_replica_ack(id, durable_lsn);
        self.advance_slot(id, applied_lsn, durable_lsn, now_ms, persist_immediately);
    }

    pub fn note_replica_pull(&self, id: &str, last_sent_lsn: u64) {
        let now_ms = crate::utils::now_unix_millis() as u128;
        self.touch_slot_in_memory(id, now_ms);
        let mut replicas = self.replicas.write().unwrap_or_else(|e| e.into_inner());
        if let Some(r) = replicas.iter_mut().find(|r| r.id == id) {
            r.last_sent_lsn = r.last_sent_lsn.max(last_sent_lsn);
            r.last_seen_at_unix_ms = now_ms;
        }
    }

    pub(crate) fn clear_wal_append_cache(&self) {
        let _ = self.drain_async_projections(false);
        let _guard = self
            .primary_replica_wal_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Ok(mut cache) = self.wal_append_cache.lock() {
            cache.clear();
        }
    }

    pub(crate) fn has_room_for_snapshot(&self) -> bool {
        let mut cache = self
            .pinned_snapshots
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        Self::make_room_for_snapshot(&mut cache, Instant::now())
    }

    fn make_room_for_snapshot(
        cache: &mut HashMap<String, (Instant, Arc<PinnedReplicationSnapshot>)>,
        now: Instant,
    ) -> bool {
        cache.retain(|_, (used, _)| now.duration_since(*used) < PINNED_SNAPSHOT_TTL);
        if cache.len() < PINNED_SNAPSHOT_MAX_ENTRIES {
            return true;
        }
        let unused = cache
            .iter()
            .filter(|(_, (used, _))| now.duration_since(*used) >= PINNED_SNAPSHOT_IN_USE)
            .min_by_key(|(_, (used, _))| *used)
            .map(|(token, _)| token.clone());
        unused.is_some_and(|token| cache.remove(&token).is_some())
    }

    pub(crate) fn drop_unused_snapshots(&self) -> bool {
        let mut cache = self
            .pinned_snapshots
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        cache.retain(|_, (used, _)| now.duration_since(*used) < PINNED_SNAPSHOT_TTL);
        !cache.is_empty()
    }

    pub(crate) fn unpin_replication_snapshot(&self, token: &str) {
        self.pinned_snapshots
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(token);
    }

    pub(crate) fn pin_replication_snapshot(
        &self,
        token: String,
        replica_id: String,
        snapshot_lsn: u64,
        total_bytes: u64,
        checksum: Option<u32>,
        snapshot: reddb_file::ServerlessWriterLeaseTempFile,
    ) -> bool {
        let mut cache = self
            .pinned_snapshots
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        if !Self::make_room_for_snapshot(&mut cache, now) {
            return false;
        }
        let path = snapshot.path().to_path_buf();
        cache.insert(
            token,
            (
                now,
                Arc::new(PinnedReplicationSnapshot {
                    _snapshot: snapshot,
                    path,
                    total_bytes,
                    snapshot_lsn,
                    checksum,
                    replica_id,
                }),
            ),
        );
        true
    }

    pub(crate) fn read_pinned_snapshot_chunk(
        &self,
        token: &str,
        replica_id: &str,
        offset: usize,
        max_bytes: usize,
    ) -> io::Result<Option<PinnedSnapshotPiece>> {
        let entry = {
            let mut cache = self
                .pinned_snapshots
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let now = Instant::now();
            cache.retain(|_, (used, _)| now.duration_since(*used) < PINNED_SNAPSHOT_TTL);
            cache
                .get_mut(token)
                .filter(|(_, entry)| entry.replica_id == replica_id)
                .map(|(used, entry)| {
                    *used = now;
                    Arc::clone(entry)
                })
        };
        let Some(entry) = entry else {
            return Ok(None);
        };
        let offset_u64 = offset as u64;
        if offset_u64 > entry.total_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "x-reddb-snapshot-offset is beyond snapshot size",
            ));
        }
        let next_offset = offset_u64
            .saturating_add(max_bytes.max(1) as u64)
            .min(entry.total_bytes);
        let read_len = usize::try_from(next_offset - offset_u64).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot chunk length overflow",
            )
        })?;
        let mut buf = vec![0u8; read_len];
        if read_len > 0 {
            let mut file = File::open(&entry.path)?;
            file.seek(SeekFrom::Start(offset_u64))?;
            file.read_exact(&mut buf)?;
        }
        Ok(Some(PinnedSnapshotPiece {
            bytes: buf,
            total_bytes: entry.total_bytes,
            snapshot_lsn: entry.snapshot_lsn,
            checksum: entry.checksum,
        }))
    }

    pub(crate) fn has_dirty_slots(&self) -> bool {
        self.slots_dirty.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn flush_dirty_slots(&self) {
        if !self.slots_dirty.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
        if !self.slots_dirty.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        self.persist_slots_locked(&slots);
    }

    pub(crate) fn should_check_wal_segment_prune(
        &self,
        current_lsn: u64,
        segment_bytes: u64,
    ) -> bool {
        let current_segment = current_lsn / segment_bytes.max(1);
        let prev = self
            .last_pruned_wal_segment
            .load(std::sync::atomic::Ordering::Acquire);
        if current_segment <= prev {
            return false;
        }
        self.last_pruned_wal_segment
            .store(current_segment, std::sync::atomic::Ordering::Release);
        true
    }

    pub(crate) fn wal_segment_bytes(&self) -> Option<u64> {
        self.primary_replica_file_plan
            .as_ref()
            .map(|plan| plan.segment_bytes)
    }

    pub(crate) fn begin_due_log_cleanup(&self, current_lsn: u64) -> Option<DueLogCleanup> {
        let turn = self.try_begin_background_prune()?;
        let segments = self
            .wal_segment_bytes()
            .is_some_and(|bytes| self.should_check_wal_segment_prune(current_lsn, bytes));
        let spool = self.spool_prune_candidate();
        (segments || spool).then_some(DueLogCleanup {
            segments,
            spool,
            _turn: turn,
        })
    }

    pub(crate) fn spool_prune_candidate(&self) -> bool {
        if self.logical_wal_spool.is_none() {
            return false;
        }
        let Some(floor) = self.retention_floor_lsn() else {
            return false;
        };
        let checked = self
            .last_spool_check_lsn
            .load(std::sync::atomic::Ordering::Acquire);
        floor >= checked.saturating_add(primary_wal_prune_stride())
    }

    #[doc(hidden)]
    pub fn set_cleanup_min_bytes_for_test(&self, bytes: u64) {
        self.cleanup_min_bytes
            .store(bytes, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn hold_log_for_backup(&self, lsn: u64) -> BackupLogHold {
        self.backup_pins.lock().push(lsn);
        BackupLogHold {
            pins: Arc::clone(&self.backup_pins),
            lsn,
        }
    }

    fn spool_prune_target(&self, floor: u64) -> Option<u64> {
        let target = floor.saturating_sub(primary_wal_prune_keep_tail());
        self.is_cleanup_worth_it(target).then_some(target)
    }

    fn is_cleanup_worth_it(&self, target: u64) -> bool {
        let Some(spool) = &self.logical_wal_spool else {
            return false;
        };
        let (removable, kept) = spool.split_at(target);
        let least = self
            .cleanup_min_bytes
            .load(std::sync::atomic::Ordering::Acquire);
        removable >= least.max(kept).max(1)
    }

    pub(crate) fn maybe_prune_logical_wal_spool(
        &self,
        held_lsns: &[u64],
    ) -> io::Result<Option<u64>> {
        if self.logical_wal_spool.is_none() {
            return Ok(None);
        }
        let _ = self.drain_async_projections(false);
        let Some(mut floor) = self.retention_floor_lsn() else {
            return Ok(None);
        };
        self.last_spool_check_lsn
            .store(floor, std::sync::atomic::Ordering::Release);
        if let Some(&held) = held_lsns.iter().min() {
            floor = floor.min(held);
        }
        let Some(target) = self.spool_prune_target(floor) else {
            return Ok(None);
        };
        self.flush_dirty_slots();
        let pruned = self.prune_released_wal_through(target)?;
        Ok((pruned > 0).then_some(pruned))
    }

    pub fn replica_snapshots(&self) -> Vec<ReplicaState> {
        self.replicas
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn replication_progress(&self) -> Option<ReplicationProgress> {
        let replicas = self.replicas.read().unwrap_or_else(|e| e.into_inner());
        ReplicationProgress::from_replicas(&replicas)
    }

    pub fn slot_snapshots(&self) -> Vec<ReplicationSlot> {
        self.slots
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect()
    }

    pub fn retention_floor_lsn(&self) -> Option<u64> {
        let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
        if self.ensure_slot_metadata_durable().is_err() {
            return Some(0);
        }
        slots
            .values()
            .filter_map(|slot| match slot.invalidation_reason {
                None => Some(slot.restart_lsn),
                Some(_) => self.rebuild_pins.lock().get(&slot.replica_id).copied(),
            })
            .chain(self.pg_slots.lock().floor())
            .chain(self.backup_pins.lock().iter().copied())
            .min()
    }

    pub(crate) fn tell_the_disk_room(
        self: &Arc<Self>,
        store: &crate::storage::unified::UnifiedStore,
    ) {
        if self.logical_wal_spool.is_some() {
            let primary = Arc::downgrade(self);
            store.has_log_for_replicas(Arc::new(move |missing| {
                primary.upgrade()?.what_the_log_holds(missing)
            }));
        }
    }

    pub(crate) fn what_the_log_holds(
        &self,
        missing: u64,
    ) -> Option<crate::storage::unified::store::disk_room::HeldByLog> {
        let spool = self
            .logical_wal_spool
            .as_ref()
            .and_then(|spool| fs::metadata(&spool.path).ok())
            .map_or(0, |file| file.len());
        let segments = self
            .primary_replica_file_plan
            .as_ref()
            .map_or(0, |plan| plan.wal_bytes_on_disk().unwrap_or(0));
        let bytes = spool.saturating_add(segments);
        if bytes == 0 || bytes < missing {
            return None;
        }
        let mut text = format!(
            "The log for the replicas holds {} MB, and each DELETE adds to it",
            bytes.div_ceil(1 << 20)
        );
        let now = self
            .wal_buffer
            .current_lsn()
            .max(self.durable_projection_lsn());
        let mut replica = None;
        if let Ok(slots) = self.slots.try_read() {
            let last = slots
                .values()
                .filter(|slot| slot.invalidation_reason.is_none())
                .min_by_key(|slot| slot.restart_lsn);
            if let Some(slot) = last
                .filter(|slot| now.saturating_sub(slot.restart_lsn) > primary_wal_prune_keep_tail())
            {
                text.push_str(&format!(
                    ". A replica is {} changes behind",
                    now - slot.restart_lsn
                ));
                replica = Some(slot.replica_id.clone());
            }
        }
        Some(crate::storage::unified::store::disk_room::HeldByLog { text, replica })
    }

    pub fn prune_retained_wal_through(&self, archived_lsn: u64) -> io::Result<u64> {
        self.enforce_retention_limits(crate::utils::now_unix_millis() as u128);
        self.prune_released_wal_through(archived_lsn)
    }

    pub(crate) fn prune_archived_wal_through(&self, archived_lsn: u64) -> io::Result<u64> {
        self.enforce_retention_limits(crate::utils::now_unix_millis() as u128);
        self.sync_durable_projections()?;
        let released = self
            .retention_floor_lsn()
            .map_or(archived_lsn, |floor| floor.min(archived_lsn));
        if self.logical_wal_spool.is_some() && !self.is_cleanup_worth_it(released) {
            return Ok(0);
        }
        self.prune_released_wal_through(released)
    }

    fn prune_released_wal_through(&self, upto_lsn: u64) -> io::Result<u64> {
        self.sync_durable_projections()?;
        let released = || {
            self.retention_floor_lsn()
                .map_or(upto_lsn, |floor| floor.min(upto_lsn))
        };
        let prune_lsn = released();
        if prune_lsn == 0 {
            return Ok(0);
        }
        let mut kept = match &self.logical_wal_spool {
            Some(spool) => match spool.copy_kept(prune_lsn)? {
                Some(kept) => Some((spool, kept)),
                None => return Ok(0),
            },
            None => None,
        };
        for attempt in 0..CLEANUP_TRIES {
            if let Some((spool, kept)) = kept.as_mut().filter(|_| attempt > 0) {
                spool.copy_on(kept)?;
            }
            #[cfg(test)]
            tests::kept_records_copied(self);
            {
                let _publication = self
                    .metadata_store
                    .as_ref()
                    .map(|store| store.vault_publication_lock.lock());
                if released() < prune_lsn {
                    return Ok(0);
                }
                kept = match kept {
                    Some((spool, kept)) => spool.finish_prune(kept)?.map(|kept| (spool, kept)),
                    None => None,
                };
                if kept.is_none() {
                    self.wal_buffer.prune_through(prune_lsn);
                    return Ok(prune_lsn);
                }
            }
        }
        if let Some(oldest) = kept.and_then(|(spool, _)| spool.oldest_lsn().ok().flatten()) {
            let removable = prune_lsn.saturating_sub(oldest);
            self.last_spool_check_lsn.store(
                prune_lsn.saturating_add(removable),
                std::sync::atomic::Ordering::Release,
            );
        }
        tracing::warn!("writers are faster than the cleanup of the replication log; it is tried again when the log is longer");
        Ok(0)
    }

    pub fn replica_count(&self) -> usize {
        self.replicas
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn current_logical_lsn(&self) -> u64 {
        let spool_lsn = self
            .logical_wal_spool
            .as_ref()
            .map_or(0, |spool| spool.current_lsn());
        spool_lsn.max(self.wal_buffer.current_lsn())
    }

    pub(crate) fn pg_identify_system(&self) -> io::Result<(u64, u64, u64)> {
        const KEY: &str = "replication.pg_system_id";
        let store = self
            .metadata_store
            .as_ref()
            .ok_or_else(|| io::Error::other("logical replication requires a persistent primary"))?;
        let _publication = store.vault_publication_lock.lock();
        let system_id = match super::metadata::read(store, KEY)? {
            Some(bytes) => {
                let id = u64::from_be_bytes(bytes.try_into().map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid PostgreSQL system identifier",
                    )
                })?);
                store.sync_control_metadata().map_err(io::Error::other)?;
                id
            }
            None => {
                let mut bytes = [0; 8];
                crate::crypto::os_random::fill_bytes(&mut bytes).map_err(io::Error::other)?;
                super::metadata::write(store, KEY, &bytes)?;
                u64::from_be_bytes(bytes)
            }
        };
        Ok((system_id, self.slot_timeline.0, self.current_logical_lsn()))
    }

    fn ensure_slot(&self, id: &str, initial_lsn: u64) -> u64 {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = slots.get_mut(id) {
            slot.last_seen_at_unix_ms = now_ms;
            let restart_lsn = slot.restart_lsn;
            self.persist_slots_locked(&slots);
            return restart_lsn;
        }
        let mut slot = ReplicationSlot::new(id.to_string(), self.slot_timeline, initial_lsn);
        slot.last_seen_at_unix_ms = now_ms;
        slots.insert(id.to_string(), slot);
        let restart_lsn = initial_lsn;
        self.persist_slots_locked(&slots);
        restart_lsn
    }

    fn advance_slot(
        &self,
        id: &str,
        confirmed_lsn: u64,
        restart_lsn: u64,
        now_ms: u128,
        persist_immediately: bool,
    ) {
        let now_u64 = u64::try_from(now_ms).unwrap_or(u64::MAX);
        if !persist_immediately {
            let mut need_persist = false;
            {
                let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
                let existed = slots.contains_key(id);
                let slot = slots.entry(id.to_string()).or_insert_with(|| {
                    let mut slot = ReplicationSlot::new(id.to_string(), self.slot_timeline, 0);
                    slot.last_seen_at_unix_ms = now_ms;
                    slot
                });
                if slot.invalidation_reason.is_some() {
                    return;
                }
                let prev_restart = slot.restart_lsn;
                let prev_confirmed = slot.confirmed_write_lsn;
                slot.confirmed_write_lsn = slot.confirmed_lsn().max(confirmed_lsn).max(restart_lsn);
                slot.restart_lsn = slot.restart_lsn.max(restart_lsn);
                slot.confirmed_flush_lsn = slot.confirmed_flush_lsn.max(slot.restart_lsn);
                slot.confirmed_apply_lsn = slot.confirmed_apply_lsn.max(slot.restart_lsn);
                slot.last_seen_at_unix_ms = now_ms;
                let advanced = !existed
                    || slot.restart_lsn > prev_restart
                    || slot.confirmed_write_lsn > prev_confirmed;
                if advanced {
                    self.slots_dirty
                        .store(true, std::sync::atomic::Ordering::Release);
                    let last_lsn = self
                        .slots_last_persisted_lsn
                        .load(std::sync::atomic::Ordering::Acquire);
                    let last_ms = self
                        .slots_last_persisted_unix_ms
                        .load(std::sync::atomic::Ordering::Acquire);
                    if !existed
                        || slot.restart_lsn.saturating_sub(last_lsn) >= SLOT_PERSIST_STRIDE_LSN
                        || now_u64.saturating_sub(last_ms) >= SLOT_PERSIST_INTERVAL_MS
                    {
                        need_persist = true;
                    }
                }
            }
            if need_persist {
                let offloaded = self
                    .active_wal_streams
                    .load(std::sync::atomic::Ordering::Acquire)
                    > 0
                    && self
                        .ensure_async_projection_tx()
                        .is_some_and(|tx| tx.try_send(ProjectionMsg::FlushSlots).is_ok());
                if !offloaded {
                    self.flush_dirty_slots();
                }
            }
            return;
        }

        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let slot = slots.entry(id.to_string()).or_insert_with(|| {
            let mut slot = ReplicationSlot::new(id.to_string(), self.slot_timeline, 0);
            slot.last_seen_at_unix_ms = now_ms;
            slot
        });
        if slot.invalidation_reason.is_some() {
            return;
        }
        slot.confirmed_write_lsn = slot.confirmed_lsn().max(confirmed_lsn).max(restart_lsn);
        slot.restart_lsn = slot.restart_lsn.max(restart_lsn);
        slot.confirmed_flush_lsn = slot.confirmed_flush_lsn.max(slot.restart_lsn);
        slot.confirmed_apply_lsn = slot.confirmed_apply_lsn.max(slot.restart_lsn);
        slot.last_seen_at_unix_ms = now_ms;
        self.persist_slots_locked(&slots);
    }

    fn touch_slot_in_memory(&self, id: &str, now_ms: u128) {
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = slots.get_mut(id) {
            if slot.invalidation_reason.is_none() {
                slot.last_seen_at_unix_ms = now_ms;
            }
        }
    }

    pub fn touch_slot(&self, id: &str, now_ms: u128) {
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let mut changed = false;
        if let Some(slot) = slots.get_mut(id) {
            if slot.invalidation_reason.is_none() {
                slot.last_seen_at_unix_ms = now_ms;
                changed = true;
            }
        }
        if changed {
            self.persist_slots_locked(&slots);
        }
    }

    pub fn enforce_retention_limits(
        &self,
        now_ms: u128,
    ) -> Vec<(String, ReplicationSlotInvalidationCause)> {
        let current_lsn = self.current_logical_lsn();
        let mut invalidated = Vec::new();
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        for slot in slots.values_mut() {
            if slot.invalidation_reason.is_some() {
                continue;
            }
            let reason = if self.slot_retention_max_lag_lsn > 0
                && current_lsn.saturating_sub(slot.restart_lsn) > self.slot_retention_max_lag_lsn
            {
                Some(ReplicationSlotInvalidationCause::Horizon)
            } else if self.slot_idle_timeout_ms > 0
                && now_ms.saturating_sub(slot.last_seen_at_unix_ms)
                    > u128::from(self.slot_idle_timeout_ms)
            {
                Some(ReplicationSlotInvalidationCause::IdleTimeout)
            } else {
                None
            };
            if let Some(reason) = reason {
                slot.invalidation_reason = Some(reason);
                slot.invalidated_at_unix_ms = Some(now_ms);
                invalidated.push((slot.replica_id.clone(), reason));
            }
        }
        if !invalidated.is_empty() {
            self.persist_slots_locked(&slots);
        }
        invalidated
    }

    pub fn slot_rebootstrap_reason(
        &self,
        id: &str,
        requested_since_lsn: u64,
        oldest_available_lsn: Option<u64>,
    ) -> Option<ReplicationSlotInvalidationCause> {
        let now_ms = crate::utils::now_unix_millis() as u128;
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self.slots.write().unwrap_or_else(|e| e.into_inner());
        let slot = slots.get_mut(id)?;
        if let Some(reason) = slot.invalidation_reason {
            return Some(reason);
        }
        let slot_floor = slot.restart_lsn.max(requested_since_lsn);
        if oldest_available_lsn
            .map(|oldest| oldest > slot_floor.saturating_add(1))
            .unwrap_or(false)
        {
            slot.invalidation_reason = Some(ReplicationSlotInvalidationCause::WalRemoved);
            slot.invalidated_at_unix_ms = Some(now_ms);
            self.persist_slots_locked(&slots);
            return Some(ReplicationSlotInvalidationCause::WalRemoved);
        }
        None
    }

    pub fn record_replica_rebootstrap_snapshot(
        &self,
        replica_id: &str,
        token: &str,
        timeline: reddb_file::TimelineId,
        checkpoint_lsn: u64,
        resumed_transfer: bool,
    ) -> io::Result<bool> {
        if token.is_empty() || token.len() > REBOOTSTRAP_PROOF_TOKEN_BYTES_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid replica rebootstrap snapshot token",
            ));
        }
        if timeline != self.slot_timeline || checkpoint_lsn > self.current_logical_lsn() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "replica rebootstrap snapshot is outside the primary frontier",
            ));
        }
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let slots = self.slots.read().unwrap_or_else(|error| error.into_inner());
        let Some(slot) = slots.get(replica_id) else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "replica rebootstrap slot is not registered",
            ));
        };
        if slot.invalidation_reason.is_none() {
            return Ok(false);
        }
        let store = self.metadata_store.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "replica rebootstrap proof requires native metadata",
            )
        })?;
        let key = replica_rebootstrap_proof_key(replica_id);
        let proof = ReplicaRebootstrapProof {
            replica_id: replica_id.to_string(),
            timeline: timeline.0,
            checkpoint_lsn,
            token: token.to_string(),
        };
        if resumed_transfer {
            let bytes = super::metadata::read(store, &key)?
                .filter(|bytes| !bytes.is_empty())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "replica rebootstrap snapshot token is no longer active",
                    )
                })?;
            let recorded = ReplicaRebootstrapProof::decode(&bytes)?;
            if recorded.replica_id != proof.replica_id
                || recorded.timeline != proof.timeline
                || recorded.checkpoint_lsn != proof.checkpoint_lsn
                || !crate::crypto::constant_time_eq(
                    recorded.token.as_bytes(),
                    proof.token.as_bytes(),
                )
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "replica rebootstrap snapshot token does not match the issued snapshot",
                ));
            }
            return Ok(true);
        }
        let bytes = proof.encode()?;
        super::metadata::write(store, &key, &bytes)?;
        self.rebuild_pins
            .lock()
            .insert(replica_id.to_string(), checkpoint_lsn);
        Ok(true)
    }

    pub fn accept_replica_rebootstrap_snapshot(
        &self,
        replica_id: &str,
        token: Option<&str>,
        installed_lsn: u64,
    ) -> io::Result<bool> {
        let Some(token) = token else {
            return Ok(false);
        };
        if token.is_empty() || token.len() > REBOOTSTRAP_PROOF_TOKEN_BYTES_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid installed replica snapshot token",
            ));
        }
        let current_lsn = self.current_logical_lsn();
        let _publication = self
            .metadata_store
            .as_ref()
            .map(|store| store.vault_publication_lock.lock());
        let mut slots = self
            .slots
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let Some(slot) = slots.get(replica_id) else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "installed replica snapshot has no registered slot",
            ));
        };
        if slot.invalidation_reason.is_none() {
            return Ok(false);
        }
        let store = self.metadata_store.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "installed replica snapshot proof requires native metadata",
            )
        })?;
        let key = replica_rebootstrap_proof_key(replica_id);
        let Some(bytes) = super::metadata::read(store, &key)?.filter(|bytes| !bytes.is_empty())
        else {
            return Ok(false);
        };
        let proof = ReplicaRebootstrapProof::decode(&bytes)?;
        if proof.replica_id != replica_id
            || proof.timeline != self.slot_timeline.0
            || slot.timeline != self.slot_timeline
            || proof.checkpoint_lsn != installed_lsn
            || installed_lsn > current_lsn
            || !crate::crypto::constant_time_eq(proof.token.as_bytes(), token.as_bytes())
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "installed replica snapshot does not match the issued checkpoint",
            ));
        }

        super::metadata::write(store, &key, &[])?;
        let mut repaired = slots.clone();
        let repaired_slot = repaired
            .get_mut(replica_id)
            .expect("invariant: repaired slot was cloned from the registered slot map");
        repaired_slot.timeline = self.slot_timeline;
        repaired_slot.restart_lsn = installed_lsn;
        repaired_slot.confirmed_write_lsn = installed_lsn;
        repaired_slot.confirmed_flush_lsn = installed_lsn;
        repaired_slot.confirmed_apply_lsn = installed_lsn;
        repaired_slot.active = true;
        repaired_slot.last_seen_at_unix_ms = crate::utils::now_unix_millis() as u128;
        repaired_slot.invalidation_reason = None;
        repaired_slot.invalidated_at_unix_ms = None;
        let bytes = slots::slot_catalog_from_map(&repaired, self.slot_timeline)
            .and_then(|catalog| catalog.encode())
            .map_err(io::Error::other)?;
        super::metadata::write(store, super::metadata::SLOTS, &bytes)?;
        *slots = repaired;
        self.rebuild_pins.lock().remove(replica_id);
        drop(slots);
        self.set_replica_rebootstrapping(replica_id, false);
        Ok(true)
    }

    pub fn plan_replica_resume(
        &self,
        id: &str,
        requested_since_lsn: u64,
        oldest_available_lsn: Option<u64>,
    ) -> ResumeMode {
        if let Some(cause) =
            self.slot_rebootstrap_reason(id, requested_since_lsn, oldest_available_lsn)
        {
            self.full_resync_count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return ResumeMode::FullRebootstrap { cause };
        }
        let resume_lsn = self
            .slot_snapshots()
            .into_iter()
            .find(|slot| slot.replica_id == id)
            .map(|slot| requested_since_lsn.max(slot.restart_lsn))
            .unwrap_or(requested_since_lsn);
        self.partial_resync_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ResumeMode::PartialResync { resume_lsn }
    }

    pub fn partial_resync_count(&self) -> u64 {
        self.partial_resync_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn full_resync_count(&self) -> u64 {
        self.full_resync_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn persist_slots_locked(&self, slots: &BTreeMap<String, ReplicationSlot>) {
        persist_slots_with_parts(
            self.metadata_store.as_deref(),
            &self.metadata_error,
            self.slot_path.as_deref(),
            self.slot_catalog_path.as_deref(),
            self.slot_timeline,
            slots,
            &self.slots_dirty,
            &self.slots_last_persisted_lsn,
            &self.slots_last_persisted_unix_ms,
        );
    }

    pub(crate) fn ensure_slot_metadata_durable(&self) -> io::Result<()> {
        match self
            .metadata_error
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
        {
            Some(error) => Err(io::Error::other(error.clone())),
            None => Ok(()),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn persist_slots_with_parts(
    metadata_store: Option<&crate::storage::unified::UnifiedStore>,
    metadata_error: &Mutex<Option<String>>,
    slot_path: Option<&Path>,
    slot_catalog_path: Option<&Path>,
    slot_timeline: reddb_file::TimelineId,
    slots: &BTreeMap<String, ReplicationSlot>,
    slots_dirty: &std::sync::atomic::AtomicBool,
    slots_last_persisted_lsn: &std::sync::atomic::AtomicU64,
    slots_last_persisted_unix_ms: &std::sync::atomic::AtomicU64,
) {
    let max_restart = slots
        .values()
        .map(|slot| slot.restart_lsn)
        .max()
        .unwrap_or(0);
    let now_u64 = crate::utils::now_unix_millis();
    if let Some(store) = metadata_store {
        let result = slots::slot_catalog_from_map(slots, slot_timeline)
            .and_then(|catalog| catalog.encode())
            .map_err(io::Error::other)
            .and_then(|bytes| super::metadata::write(store, super::metadata::SLOTS, &bytes));
        let mut last_error = metadata_error
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Err(error) = result {
            *last_error = Some(error.to_string());
            warn!(target: "reddb::replication::slots", %error,
                "failed to persist replication slots inside database");
        } else {
            *last_error = None;
            slots_dirty.store(false, std::sync::atomic::Ordering::Release);
            slots_last_persisted_lsn.store(max_restart, std::sync::atomic::Ordering::Release);
            slots_last_persisted_unix_ms.store(now_u64, std::sync::atomic::Ordering::Release);
        }
        return;
    }
    if let Err(err) = persist_replication_slots(slot_path, slots, slot_timeline) {
        warn!(
            target: "reddb::replication::slots",
            error = %err,
            "failed to persist replication slots"
        );
    }
    if let Err(err) = persist_replication_slot_catalog(slot_catalog_path, slots, slot_timeline) {
        warn!(
            target: "reddb::replication::slots",
            error = %err,
            "failed to persist binary replication slot catalog"
        );
    } else {
        slots_dirty.store(false, std::sync::atomic::Ordering::Release);
        slots_last_persisted_lsn.store(max_restart, std::sync::atomic::Ordering::Release);
        slots_last_persisted_unix_ms.store(now_u64, std::sync::atomic::Ordering::Release);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod b55_deadlock_tests {
    use super::*;
    use crate::api::{DurabilityMode, RedDBOptions};
    use crate::replication::ReplicationConfig;
    use crate::RedDBRuntime;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    #[test]
    fn b55_flush_slots_bg_never_deadlocks_against_vault_publication_lock_holder() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b55_primary.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&db_path)
                .with_durability_mode(DurabilityMode::WalDurableGrouped)
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("open primary runtime");
        let primary = rt.primary_replication().expect("primary replication");
        let store = rt.db().store();
        let opened = primary.current_logical_lsn();
        let _stream = primary.register_active_wal_stream();
        primary.register_replica("r1".to_string());

        let _pub_guard = store.vault_publication_lock.lock();
        let started = Instant::now();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let primary_c = Arc::clone(&primary);
        let ack_thread = std::thread::spawn(move || {
            for step in 1u64..=8 {
                let lsn = step * SLOT_PERSIST_STRIDE_LSN;
                primary_c.ack_replica_lsn_from_rpc("r1", lsn, lsn, 0, 0);
            }
            let _ = done_tx.send(());
        });
        std::thread::sleep(Duration::from_millis(20));

        let mut rec = [(opened + 1, b"b55-catalog-record".to_vec())];
        primary
            .try_append_logical_records(&mut rec)
            .expect("try_append_logical_records must not deadlock");
        primary
            .sync_durable_projections()
            .expect("sync_durable_projections must not deadlock");

        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("replica ack thread completed");
        ack_thread.join().expect("join ack thread");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "projection flush stalled while vault_publication_lock was held: {:?}",
            started.elapsed()
        );

        drop(_pub_guard);
        primary.flush_dirty_slots();
        assert!(
            !primary.has_dirty_slots(),
            "dirty slots must flush cleanly after vault_publication_lock is released"
        );
    }

    #[test]
    fn b55_create_kv_with_active_stream_and_concurrent_slot_acks_never_deadlocks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b55_create_kv.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&db_path)
                .with_durability_mode(DurabilityMode::Strict)
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("open primary runtime");
        let primary = rt.primary_replication().expect("primary replication");
        let _stream = primary.register_active_wal_stream();
        primary.register_replica("r1".to_string());

        let stop = Arc::new(AtomicBool::new(false));
        let stop_c = Arc::clone(&stop);
        let primary_c = Arc::clone(&primary);
        let ack_worker = std::thread::spawn(move || {
            let mut step = 1u64;
            while !stop_c.load(Ordering::Acquire) {
                let lsn = step * SLOT_PERSIST_STRIDE_LSN;
                primary_c.ack_replica_lsn_from_rpc("r1", lsn, lsn, 0, 0);
                step = step.saturating_add(1);
                std::thread::yield_now();
            }
        });

        let started = Instant::now();
        rt.execute_query("SET CONFIG durability.mode = 'strict'")
            .expect("set strict");
        rt.execute_query("CREATE KV IF NOT EXISTS bench_kv_strict")
            .expect("create kv under strict + concurrent slot acks");
        rt.execute_query("SET CONFIG durability.mode = 'async_window(1000)'")
            .expect("set async_window");
        rt.execute_query("CREATE KV IF NOT EXISTS bench_kv_async")
            .expect("create kv under async_window + concurrent slot acks");

        stop.store(true, Ordering::Release);
        ack_worker.join().expect("join ack worker");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "CREATE KV stalled under concurrent replica slot ACKs: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn b62_shared_bytes_are_handed_over_once_and_bound_their_capacity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b62_primary.rdb");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&db_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("open primary runtime");
        let primary = rt.primary_replication().expect("primary replication");
        let opened = primary.current_logical_lsn();

        let mut no_stream_rec = [(opened + 1, vec![0x11u8; 256])];
        primary
            .try_append_logical_records_outbox_backed(&mut no_stream_rec)
            .expect("append without streams");
        assert_eq!(primary.wal_buffer.back_is_bytes(), Some(true));

        let _stream_guard = primary.register_active_wal_stream();
        let tight = vec![0x22u8; 256];
        let tight_ptr = tight.as_ptr();
        let mut active_rec = [(opened + 2, tight)];
        primary
            .try_append_logical_records_outbox_backed(&mut active_rec)
            .expect("append with active stream");
        assert_eq!(primary.wal_buffer.back_is_bytes(), Some(true));

        let r1 = primary
            .wal_buffer
            .read_since_bytes_bounded_if_covered(opened + 1, 8, usize::MAX)
            .expect("r1 covered");
        let r2 = primary
            .wal_buffer
            .read_since_bytes_bounded_if_covered(opened + 1, 8, usize::MAX)
            .expect("r2 covered");
        let r3 = primary
            .wal_buffer
            .read_since_bytes_bounded_if_covered(opened + 1, 8, usize::MAX)
            .expect("r3 covered");
        let r4 = primary
            .wal_buffer
            .read_since_bytes_bounded_if_covered(opened + 1, 8, usize::MAX)
            .expect("r4 covered");
        assert_eq!(r1.len(), 1);
        assert_eq!(r1[0].0, opened + 2);
        assert_eq!(r1[0].1.as_ptr(), tight_ptr);
        assert_eq!(r2[0].1.as_ptr(), tight_ptr);
        assert_eq!(r3[0].1.as_ptr(), tight_ptr);
        assert_eq!(r4[0].1.as_ptr(), tight_ptr);

        let mut bloated = Vec::with_capacity(16 * 1024);
        bloated.extend_from_slice(&[0x33u8; 256]);
        let bloated_ptr = bloated.as_ptr();
        let bounded_bytes = owned_vec_to_bounded_bytes(bloated);
        assert_eq!(bounded_bytes.as_ref(), &[0x33u8; 256]);
        assert_eq!(bounded_bytes.len(), 256);
        let _ = bloated_ptr;
        let empty_bloated: Vec<u8> = Vec::with_capacity(16 * 1024);
        let empty_bytes = owned_vec_to_bounded_bytes(empty_bloated);
        assert!(empty_bytes.is_empty());

        primary
            .sync_durable_projections()
            .expect("sync durable projections");
        let spool = primary
            .logical_wal_spool
            .as_ref()
            .expect("persistent primary has logical_wal_spool");
        let spooled = spool.read_since(opened, 16).expect("read spool");
        assert_eq!(spooled.len(), 2);
        assert_eq!(spooled[0], (opened + 1, vec![0x11u8; 256]));
        assert_eq!(spooled[1], (opened + 2, vec![0x22u8; 256]));
    }

    #[test]
    fn b62_monotone_tail_lookup_matches_linear_across_dense_sparse_and_disordered_rings() {
        let cases: &[&[u64]] = &[
            &[],
            &[0],
            &[u64::MAX],
            &[1, 2, 3, 4, 5, 6, 7, 8],
            &[0, 0, 1, 1, 4, 9, 9, 127, 128, 16384, u64::MAX],
            &[2, 4, 2, 1, 0, 7],
        ];
        for lsns in cases {
            let buf = WalBuffer::new(32);
            for (idx, &lsn) in lsns.iter().enumerate() {
                let payload = vec![(idx as u8).wrapping_add(1); (idx + 1) * 16];
                if idx % 2 == 0 {
                    buf.append_bytes(lsn, owned_vec_to_bounded_bytes(payload), false);
                } else {
                    buf.append(lsn, payload);
                }
            }
            for since in [0u64, 1, 2, 3, 4, 6, 8, 9, 127, 128, u64::MAX - 1, u64::MAX] {
                for max_count in [0usize, 1, 3, 8, usize::MAX] {
                    for budget in [0usize, 1, 32, 96, 512, usize::MAX] {
                        let got = buf.read_since_bytes_bounded(since, max_count, budget);
                        let mut expected = Vec::new();
                        let mut used = 0usize;
                        for (idx, &lsn) in lsns.iter().enumerate() {
                            if lsn <= since {
                                continue;
                            }
                            if expected.len() >= max_count {
                                break;
                            }
                            let payload = vec![(idx as u8).wrapping_add(1); (idx + 1) * 16];
                            let next = used.saturating_add(payload.len());
                            if used != 0 && next > budget {
                                break;
                            }
                            used = next;
                            expected.push((lsn, bytes::Bytes::from(payload)));
                        }
                        assert_eq!(
                            got, expected,
                            "mismatch for lsns={lsns:?} since={since} max_count={max_count} budget={budget}"
                        );
                    }
                }
            }
        }
    }
}
