use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Instant;

fn recover_read_guard<'a, T>(lock: &'a RwLock<T>) -> RwLockReadGuard<'a, T> {
    match lock.read() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn recover_write_guard<'a, T>(lock: &'a RwLock<T>) -> RwLockWriteGuard<'a, T> {
    match lock.write() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn spill_lock_error(context: &'static str) -> SpillError {
    SpillError::Io(io::Error::other(format!("{context} lock poisoned")))
}

fn read_guard_or_err<'a, T>(
    lock: &'a RwLock<T>,
    context: &'static str,
) -> Result<RwLockReadGuard<'a, T>, SpillError> {
    lock.read().map_err(|_| spill_lock_error(context))
}

fn write_guard_or_err<'a, T>(
    lock: &'a RwLock<T>,
    context: &'static str,
) -> Result<RwLockWriteGuard<'a, T>, SpillError> {
    lock.write().map_err(|_| spill_lock_error(context))
}

#[derive(Debug, Clone)]
pub struct SpillConfig {
    pub max_memory: usize,
    pub spill_threshold: f64,
    pub spill_dir: PathBuf,
    pub target_after_spill: f64,
    pub min_spill_size: usize,
    pub access_decay: f64,
}

impl SpillConfig {
    pub fn new() -> Self {
        Self {
            max_memory: 512 * 1024 * 1024,
            spill_threshold: 0.80,
            spill_dir: reddb_file::default_spill_dir(),
            target_after_spill: 0.60,
            min_spill_size: 1024 * 1024,
            access_decay: 0.95,
        }
    }

    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.max_memory = bytes;
        self
    }

    pub fn spill_threshold(mut self, threshold: f64) -> Self {
        self.spill_threshold = threshold.clamp(0.1, 0.99);
        self
    }

    pub fn spill_dir<P: AsRef<Path>>(mut self, path: P) -> Self {
        self.spill_dir = path.as_ref().to_path_buf();
        self
    }

    pub fn target_after_spill(mut self, target: f64) -> Self {
        self.target_after_spill = target.clamp(0.1, 0.9);
        self
    }

    pub fn min_spill_size(mut self, size: usize) -> Self {
        self.min_spill_size = size;
        self
    }
}

impl Default for SpillConfig {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug)]
struct SegmentInfo {
    name: String,
    size: AtomicUsize,
    access_score: AtomicU64,
    access_count: AtomicU64,
    last_access: RwLock<Instant>,
    is_spilled: RwLock<bool>,
    spill_path: RwLock<Option<PathBuf>>,
}

impl SegmentInfo {
    fn new(name: String, size: usize) -> Self {
        Self {
            name,
            size: AtomicUsize::new(size),
            access_score: AtomicU64::new(100),
            access_count: AtomicU64::new(0),
            last_access: RwLock::new(Instant::now()),
            is_spilled: RwLock::new(false),
            spill_path: RwLock::new(None),
        }
    }

    fn touch(&self) {
        self.access_count.fetch_add(1, Ordering::Relaxed);
        self.access_score.fetch_add(10, Ordering::Relaxed);
        *recover_write_guard(&self.last_access) = Instant::now();
    }

    fn decay_score(&self, factor: f64) {
        let current = self.access_score.load(Ordering::Relaxed);
        let new = (current as f64 * factor) as u64;
        self.access_score.store(new.max(1), Ordering::Relaxed);
    }

    fn coldness_score(&self) -> u64 {
        let access = self.access_score.load(Ordering::Relaxed).max(1);
        let size = self.size.load(Ordering::Relaxed) as u64;

        size / access
    }
}

#[derive(Debug, Clone, Default)]
pub struct SpillStats {
    pub current_memory: usize,
    pub max_memory: usize,
    pub segment_count: usize,
    pub spilled_count: usize,
    pub bytes_spilled: u64,
    pub bytes_reloaded: u64,
    pub spill_operations: u64,
    pub reload_operations: u64,
    pub disk_usage: u64,
}

impl SpillStats {
    pub fn utilization(&self) -> f64 {
        if self.max_memory == 0 {
            0.0
        } else {
            self.current_memory as f64 / self.max_memory as f64
        }
    }

    pub fn at_threshold(&self, threshold: f64) -> bool {
        self.utilization() >= threshold
    }
}

#[derive(Debug)]
pub enum SpillError {
    Io(io::Error),
    SegmentNotFound(String),
    NotSpilled(String),
    AlreadySpilled(String),
    DirectoryCreation(io::Error),
    ChecksumMismatch,
    InvalidName(String),
}

impl std::fmt::Display for SpillError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "IO error: {}", e),
            Self::SegmentNotFound(s) => write!(f, "Segment not found: {}", s),
            Self::NotSpilled(s) => write!(f, "Segment not spilled: {}", s),
            Self::AlreadySpilled(s) => write!(f, "Segment already spilled: {}", s),
            Self::DirectoryCreation(e) => write!(f, "Failed to create spill dir: {}", e),
            Self::ChecksumMismatch => write!(f, "Checksum mismatch on reload"),
            Self::InvalidName(s) => write!(f, "Invalid spill segment name: {}", s),
        }
    }
}

fn sanitize_spill_name(name: &str) -> Result<(), SpillError> {
    if name.is_empty() || name.contains('/') || name.contains('\\') || name.contains("..") {
        return Err(SpillError::InvalidName(name.to_string()));
    }
    Ok(())
}

impl std::error::Error for SpillError {}

impl From<io::Error> for SpillError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

pub struct SpillManager {
    config: SpillConfig,
    segments: RwLock<HashMap<String, SegmentInfo>>,
    current_memory: AtomicUsize,
    stats: RwLock<SpillStats>,
    access_history: RwLock<VecDeque<String>>,
    spilled_segments: RwLock<HashSet<String>>,
}

impl SpillManager {
    pub fn new(config: SpillConfig) -> Self {
        let max_memory = config.max_memory;

        Self {
            config,
            segments: RwLock::new(HashMap::new()),
            current_memory: AtomicUsize::new(0),
            stats: RwLock::new(SpillStats {
                max_memory,
                ..Default::default()
            }),
            access_history: RwLock::new(VecDeque::with_capacity(1000)),
            spilled_segments: RwLock::new(HashSet::new()),
        }
    }

    fn ensure_spill_dir(&self) -> Result<(), SpillError> {
        if !self.config.spill_dir.exists() {
            fs::create_dir_all(&self.config.spill_dir).map_err(SpillError::DirectoryCreation)?;
        }
        Ok(())
    }

    pub fn register_segment(&self, name: &str, size: usize) {
        let info = SegmentInfo::new(name.to_string(), size);

        {
            let mut segments = recover_write_guard(&self.segments);
            if let Some(old) = segments.get(name) {
                let old_size = old.size.load(Ordering::Relaxed);
                self.current_memory.fetch_sub(old_size, Ordering::Relaxed);
            }

            segments.insert(name.to_string(), info);
            self.current_memory.fetch_add(size, Ordering::Relaxed);
        }

        self.update_stats();
    }

    pub fn unregister_segment(&self, name: &str) {
        {
            let mut segments = recover_write_guard(&self.segments);
            if let Some(info) = segments.remove(name) {
                let size = info.size.load(Ordering::Relaxed);
                self.current_memory.fetch_sub(size, Ordering::Relaxed);

                let path = recover_read_guard(&info.spill_path);
                if let Some(p) = path.as_ref() {
                    let _ = fs::remove_file(p);
                }
            }
        }

        recover_write_guard(&self.spilled_segments).remove(name);

        self.update_stats();
    }

    pub fn update_size(&self, name: &str, new_size: usize) {
        {
            let segments = recover_read_guard(&self.segments);
            if let Some(info) = segments.get(name) {
                let old_size = info.size.swap(new_size, Ordering::Relaxed);
                if new_size > old_size {
                    self.current_memory
                        .fetch_add(new_size - old_size, Ordering::Relaxed);
                } else {
                    self.current_memory
                        .fetch_sub(old_size - new_size, Ordering::Relaxed);
                }
            }
        }
        self.update_stats();
    }

    pub fn access(&self, name: &str) {
        let segments = recover_read_guard(&self.segments);
        if let Some(info) = segments.get(name) {
            info.touch();
        }

        let mut history = recover_write_guard(&self.access_history);
        history.push_back(name.to_string());
        while history.len() > 10000 {
            history.pop_front();
        }
    }

    pub fn needs_spill(&self) -> Option<Vec<String>> {
        let current = self.current_memory.load(Ordering::Relaxed);
        let threshold = (self.config.max_memory as f64 * self.config.spill_threshold) as usize;

        if current < threshold {
            return None;
        }

        self.decay_all_scores();

        let target = (self.config.max_memory as f64 * self.config.target_after_spill) as usize;
        let to_free = current.saturating_sub(target);

        if to_free == 0 {
            return None;
        }

        let mut candidates: Vec<(String, u64, usize)> = Vec::new();

        let segments = recover_read_guard(&self.segments);
        for (name, info) in segments.iter() {
            if *recover_read_guard(&info.is_spilled) {
                continue;
            }

            let size = info.size.load(Ordering::Relaxed);
            if size < self.config.min_spill_size {
                continue;
            }

            let coldness = info.coldness_score();
            candidates.push((name.clone(), coldness, size));
        }

        candidates.sort_by_key(|b| std::cmp::Reverse(b.1));

        let mut freed = 0usize;
        let mut to_spill = Vec::new();

        for (name, _, size) in candidates {
            if freed >= to_free {
                break;
            }
            to_spill.push(name);
            freed += size;
        }

        if to_spill.is_empty() {
            None
        } else {
            Some(to_spill)
        }
    }

    pub fn spill(&self, name: &str, data: &[u8]) -> Result<PathBuf, SpillError> {
        self.ensure_spill_dir()?;

        let segments = read_guard_or_err(&self.segments, "spill manager segments")?;

        let info = segments
            .get(name)
            .ok_or_else(|| SpillError::SegmentNotFound(name.to_string()))?;

        if *read_guard_or_err(&info.is_spilled, "spill manager segment flag")? {
            return Err(SpillError::AlreadySpilled(name.to_string()));
        }

        sanitize_spill_name(name)?;

        let filename = reddb_file::spill_file_name(name, reddb_file::host::instance_id());
        let path = self.config.spill_dir.join(&filename);

        if !path.starts_with(&self.config.spill_dir) {
            return Err(SpillError::InvalidName(name.to_string()));
        }

        fs::write(&path, reddb_file::encode_spill_file_frame(data))?;

        drop(segments);

        let segments = read_guard_or_err(&self.segments, "spill manager segments")?;
        if let Some(info) = segments.get(name) {
            *write_guard_or_err(&info.is_spilled, "spill manager segment flag")? = true;
            *write_guard_or_err(&info.spill_path, "spill manager segment spill path")? =
                Some(path.clone());
        }

        self.current_memory.fetch_sub(data.len(), Ordering::Relaxed);

        write_guard_or_err(&self.spilled_segments, "spill manager spilled set")?
            .insert(name.to_string());

        let mut stats = write_guard_or_err(&self.stats, "spill manager stats")?;
        stats.spill_operations += 1;
        stats.bytes_spilled += data.len() as u64;
        stats.spilled_count += 1;
        stats.disk_usage += data.len() as u64;
        drop(stats);

        self.update_stats();

        Ok(path)
    }

    pub fn reload(&self, name: &str) -> Result<Option<Vec<u8>>, SpillError> {
        let segments = read_guard_or_err(&self.segments, "spill manager segments")?;

        let info = segments
            .get(name)
            .ok_or_else(|| SpillError::SegmentNotFound(name.to_string()))?;

        if !*read_guard_or_err(&info.is_spilled, "spill manager segment flag")? {
            return Ok(None);
        }

        let path = info
            .spill_path
            .read()
            .map_err(|_| spill_lock_error("spill manager segment spill path"))?
            .clone()
            .ok_or_else(|| SpillError::NotSpilled(name.to_string()))?;

        let raw = fs::read(&path)?;
        let data =
            reddb_file::decode_spill_file_frame(&raw).map_err(|_| SpillError::ChecksumMismatch)?;

        drop(segments);

        let segments = read_guard_or_err(&self.segments, "spill manager segments")?;
        if let Some(info) = segments.get(name) {
            *write_guard_or_err(&info.is_spilled, "spill manager segment flag")? = false;
            *write_guard_or_err(&info.spill_path, "spill manager segment spill path")? = None;
        }

        self.current_memory.fetch_add(data.len(), Ordering::Relaxed);

        write_guard_or_err(&self.spilled_segments, "spill manager spilled set")?.remove(name);

        let _ = fs::remove_file(&path);

        let mut stats = write_guard_or_err(&self.stats, "spill manager stats")?;
        stats.reload_operations += 1;
        stats.bytes_reloaded += data.len() as u64;
        stats.spilled_count = stats.spilled_count.saturating_sub(1);
        stats.disk_usage = stats.disk_usage.saturating_sub(data.len() as u64);
        drop(stats);

        self.update_stats();

        Ok(Some(data))
    }

    pub fn is_spilled(&self, name: &str) -> bool {
        recover_read_guard(&self.spilled_segments).contains(name)
    }

    pub fn stats(&self) -> SpillStats {
        recover_read_guard(&self.stats).clone()
    }

    pub fn memory_usage(&self) -> usize {
        self.current_memory.load(Ordering::Relaxed)
    }

    pub fn utilization(&self) -> f64 {
        let current = self.current_memory.load(Ordering::Relaxed);
        if self.config.max_memory == 0 {
            0.0
        } else {
            current as f64 / self.config.max_memory as f64
        }
    }

    pub fn list_segments(&self) -> Vec<(String, usize, bool)> {
        let segments = recover_read_guard(&self.segments);
        segments
            .iter()
            .map(|(name, info)| {
                (
                    name.clone(),
                    info.size.load(Ordering::Relaxed),
                    *recover_read_guard(&info.is_spilled),
                )
            })
            .collect()
    }

    pub fn cleanup(&self) -> io::Result<()> {
        if self.config.spill_dir.exists() {
            for entry in fs::read_dir(&self.config.spill_dir)? {
                let entry = entry?;
                let path = entry.path();
                if reddb_file::is_spill_file_path(&path) {
                    let _ = fs::remove_file(path);
                }
            }
        }

        let segments = recover_read_guard(&self.segments);
        for info in segments.values() {
            *recover_write_guard(&info.is_spilled) = false;
            *recover_write_guard(&info.spill_path) = None;
        }

        recover_write_guard(&self.spilled_segments).clear();

        Ok(())
    }

    fn decay_all_scores(&self) {
        let segments = recover_read_guard(&self.segments);
        for info in segments.values() {
            info.decay_score(self.config.access_decay);
        }
    }

    fn update_stats(&self) {
        let mut stats = recover_write_guard(&self.stats);
        stats.current_memory = self.current_memory.load(Ordering::Relaxed);

        let segments = recover_read_guard(&self.segments);
        stats.segment_count = segments.len();
        drop(segments);

        let spilled = recover_read_guard(&self.spilled_segments);
        stats.spilled_count = spilled.len();
    }
}

impl Default for SpillManager {
    fn default() -> Self {
        Self::new(SpillConfig::default())
    }
}

impl Drop for SpillManager {
    fn drop(&mut self) {
        let _ = self.cleanup();
    }
}

pub struct SpillableGraph<G> {
    pub graph: G,
    pub spill_manager: SpillManager,
    segment_name: String,
}

impl<G> SpillableGraph<G> {
    pub fn new(graph: G, segment_name: &str, config: SpillConfig) -> Self {
        Self {
            graph,
            spill_manager: SpillManager::new(config),
            segment_name: segment_name.to_string(),
        }
    }

    pub fn segment_name(&self) -> &str {
        &self.segment_name
    }

    pub fn check_memory(&mut self, current_size: usize) -> bool {
        self.spill_manager
            .update_size(&self.segment_name, current_size);
        self.spill_manager.needs_spill().is_some()
    }

    pub fn stats(&self) -> SpillStats {
        self.spill_manager.stats()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_manager() -> (tempfile::TempDir, SpillManager) {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = tempfile::Builder::new()
            .prefix(&format!("reddb-spill-test-{}-{id}-", std::process::id()))
            .tempdir()
            .unwrap();
        let config = SpillConfig::new()
            .max_memory(1024 * 1024)
            .spill_threshold(0.5)
            .target_after_spill(0.3)
            .min_spill_size(100)
            .spill_dir(dir.path());
        (dir, SpillManager::new(config))
    }

    #[test]
    fn test_register_segment() {
        let (_dir, manager) = test_manager();

        manager.register_segment("seg1", 100_000);
        manager.register_segment("seg2", 200_000);

        assert_eq!(manager.memory_usage(), 300_000);

        let stats = manager.stats();
        assert_eq!(stats.segment_count, 2);
    }

    #[test]
    fn test_update_size() {
        let (_dir, manager) = test_manager();

        manager.register_segment("seg1", 100_000);
        assert_eq!(manager.memory_usage(), 100_000);

        manager.update_size("seg1", 150_000);
        assert_eq!(manager.memory_usage(), 150_000);

        manager.update_size("seg1", 50_000);
        assert_eq!(manager.memory_usage(), 50_000);
    }

    #[test]
    fn test_needs_spill() {
        let (_dir, manager) = test_manager();

        manager.register_segment("seg1", 400_000);
        assert!(manager.needs_spill().is_none());

        manager.register_segment("seg2", 200_000);

        for _ in 0..100 {
            manager.access("seg1");
        }

        let to_spill = manager.needs_spill();
        assert!(to_spill.is_some());
        let segments = to_spill.unwrap();
        assert!(segments.contains(&"seg2".to_string()));
    }

    #[test]
    fn test_spill_and_reload() {
        let (_dir, manager) = test_manager();

        manager.register_segment("test_seg", 1000);

        let data = vec![1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let path = manager.spill("test_seg", &data).unwrap();

        assert!(path.exists());
        assert!(manager.is_spilled("test_seg"));

        let reloaded = manager.reload("test_seg").unwrap();
        assert!(reloaded.is_some());
        assert_eq!(reloaded.unwrap(), data);
        assert!(!manager.is_spilled("test_seg"));
    }

    #[test]
    fn test_checksum_validation() {
        let (_dir, manager) = test_manager();

        manager.register_segment("checksum_test_seg", 100);

        let data = b"test data for checksum validation";
        manager.spill("checksum_test_seg", data).unwrap();

        let reloaded = manager.reload("checksum_test_seg").unwrap();
        assert!(reloaded.is_some());
        assert_eq!(&reloaded.unwrap()[..], data);
    }

    #[test]
    fn test_list_segments() {
        let (_dir, manager) = test_manager();

        manager.register_segment("alpha", 1000);
        manager.register_segment("beta", 2000);
        manager.register_segment("gamma", 3000);

        let segments = manager.list_segments();
        assert_eq!(segments.len(), 3);

        let names: Vec<_> = segments.iter().map(|(n, _, _)| n.as_str()).collect();
        assert!(names.contains(&"alpha"));
        assert!(names.contains(&"beta"));
        assert!(names.contains(&"gamma"));
    }

    #[test]
    fn test_unregister_segment() {
        let (_dir, manager) = test_manager();

        manager.register_segment("seg1", 100_000);
        manager.register_segment("seg2", 200_000);

        assert_eq!(manager.memory_usage(), 300_000);

        manager.unregister_segment("seg1");

        assert_eq!(manager.memory_usage(), 200_000);
        assert_eq!(manager.stats().segment_count, 1);
    }

    #[test]
    fn test_cleanup() {
        let (_dir, manager) = test_manager();

        manager.register_segment("seg1", 100);
        manager.spill("seg1", b"test data").unwrap();

        assert!(manager.is_spilled("seg1"));

        manager.cleanup().unwrap();

        assert!(!manager.is_spilled("seg1"));
    }

    #[test]
    fn test_utilization() {
        let config = SpillConfig::new().max_memory(1000);
        let manager = SpillManager::new(config);

        manager.register_segment("seg", 500);

        let util = manager.utilization();
        assert!((util - 0.5).abs() < 0.001);
    }

    #[test]
    fn test_v2_round_trip() {
        let (_dir, manager) = test_manager();
        manager.register_segment("rt_seg", 100);
        let data: Vec<u8> = (0u8..=127).collect();
        manager.spill("rt_seg", &data).unwrap();
        let out = manager.reload("rt_seg").unwrap().unwrap();
        assert_eq!(out, data);
    }

    #[test]
    fn test_single_byte_mutation_detected() {
        let (_dir, manager) = test_manager();
        manager.register_segment("mut_seg", 100);
        let data = b"hello world mutation test data!!";
        let path = manager.spill("mut_seg", data).unwrap();

        let mut raw = std::fs::read(&path).unwrap();
        raw[reddb_file::SPILL_FILE_HEADER_LEN] ^= 0xFF;
        std::fs::write(&path, &raw).unwrap();

        let result = manager.reload("mut_seg");
        assert!(
            matches!(result, Err(SpillError::ChecksumMismatch)),
            "expected ChecksumMismatch, got {:?}",
            result
        );
    }

    #[test]
    fn test_byte_permutation_detected() {
        let (_dir, manager) = test_manager();
        manager.register_segment("perm_seg", 100);
        let data = b"abcdefghij";
        let path = manager.spill("perm_seg", data).unwrap();

        let mut raw = std::fs::read(&path).unwrap();
        raw.swap(
            reddb_file::SPILL_FILE_HEADER_LEN,
            reddb_file::SPILL_FILE_HEADER_LEN + 1,
        );
        std::fs::write(&path, &raw).unwrap();

        let result = manager.reload("perm_seg");
        assert!(
            matches!(result, Err(SpillError::ChecksumMismatch)),
            "expected ChecksumMismatch, got {:?}",
            result
        );
    }

    #[test]
    fn test_path_traversal_rejected() {
        let (_dir, manager) = test_manager();
        for bad_name in &["../foo", "/etc/passwd", "a/b"] {
            manager.register_segment(bad_name, 100);
            let result = manager.spill(bad_name, b"data");
            assert!(
                matches!(result, Err(SpillError::InvalidName(_))),
                "expected InvalidName for {:?}, got {:?}",
                bad_name,
                result
            );
        }
    }
}
