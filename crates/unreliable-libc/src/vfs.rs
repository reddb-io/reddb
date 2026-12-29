use crate::prng::SplitMix64;
use reddb_file::dst::{self, FaultClass, FaultDecision, FaultRecord};
use reddb_file::{OpenMode, Vfs, VfsDirEntry, VfsFile};
use std::collections::HashMap;
use std::io::{self, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const TURBO_CRASH_INJECT_ENV: &str = "REDDB_TURBO_CRASH_AT";
const PPM_DENOMINATOR: u64 = 1_000_000;

#[derive(Debug, Clone, Copy)]
pub struct SimFaultConfig {
    pub enospc_ppm: u64,
    pub drop_fsync_ppm: u64,
    pub reorder_fsync_ppm: u64,
    pub revert_rename_ppm: u64,
    pub torn_rename_ppm: u64,
    pub torn_write_ppm: u64,
    pub torn_write_crashes: bool,
    pub misdirected_write_ppm: u64,
    pub bit_rot_ppm: u64,
    pub lost_write_ppm: u64,
    pub power_cut_after: Option<u64>,
}

impl SimFaultConfig {
    pub fn none() -> Self {
        Self {
            enospc_ppm: 0,
            drop_fsync_ppm: 0,
            reorder_fsync_ppm: 0,
            revert_rename_ppm: 0,
            torn_rename_ppm: 0,
            torn_write_ppm: 0,
            torn_write_crashes: false,
            misdirected_write_ppm: 0,
            bit_rot_ppm: 0,
            lost_write_ppm: 0,
            power_cut_after: None,
        }
    }

    #[must_use]
    pub fn with_fault_class(mut self, class: FaultClass, ppm: u64) -> Self {
        match class {
            FaultClass::TornWrite => self.torn_write_ppm = ppm,
            FaultClass::MisdirectedWrite => self.misdirected_write_ppm = ppm,
            FaultClass::BitRot => self.bit_rot_ppm = ppm,
            FaultClass::LostWrite => self.lost_write_ppm = ppm,
        }
        self
    }

    pub fn fault_ppm(&self, class: FaultClass) -> u64 {
        match class {
            FaultClass::TornWrite => self.torn_write_ppm,
            FaultClass::MisdirectedWrite => self.misdirected_write_ppm,
            FaultClass::BitRot => self.bit_rot_ppm,
            FaultClass::LostWrite => self.lost_write_ppm,
        }
    }
}

pub const POWER_CUT_MESSAGE: &str = "simulated power-cut: device gone";

#[derive(Debug, Clone, Default)]
struct SimFile {
    durable: Vec<u8>,
    live: Vec<u8>,
    dirty: Vec<(usize, Vec<u8>)>,
}

#[derive(Debug)]
struct SimState {
    files: HashMap<PathBuf, SimFile>,
    rng: SplitMix64,
    cfg: SimFaultConfig,
    syscalls: u64,
    crashed: bool,
    fault_log: Vec<FaultRecord>,
}

impl SimState {
    fn fires(&mut self, point: &str, ppm: u64) -> bool {
        if dst::is_active() {
            return dst::buggify_at(TURBO_CRASH_INJECT_ENV, point, ppm);
        }
        ppm != 0 && self.rng.below(PPM_DENOMINATOR) < ppm
    }

    fn roll(&mut self, class: FaultClass, offset: u64, length: u64) -> Option<FaultDecision> {
        if length == 0 {
            return None;
        }
        if dst::is_active() {
            return dst::roll_fault(class, offset, length);
        }
        let ppm = self.cfg.fault_ppm(class);
        if ppm == 0 || self.rng.below(PPM_DENOMINATOR) >= ppm {
            return None;
        }
        let rng = &mut self.rng;
        Some(dst::derive_fault(class, offset, length, &mut || {
            rng.next_u64()
        }))
    }

    fn record(&mut self, path: &Path, offset: u64, length: u64, decision: FaultDecision) {
        let record = FaultRecord::new(path.display().to_string(), offset, length, decision);
        dst::record_fault(record.clone());
        self.fault_log.push(record);
    }

    fn charge(&mut self) -> io::Result<()> {
        if self.crashed {
            return Err(power_cut_error());
        }
        self.syscalls += 1;
        if let Some(budget) = self.cfg.power_cut_after {
            if self.syscalls >= budget {
                self.trip_power_cut();
                return Err(power_cut_error());
            }
        }
        Ok(())
    }

    fn trip_power_cut(&mut self) {
        let mut paths: Vec<PathBuf> = self.files.keys().cloned().collect();
        paths.sort();
        for path in paths {
            let Self { files, rng, .. } = self;
            let Some(file) = files.get_mut(&path) else {
                continue;
            };
            let image = crash_image(file, rng);
            file.durable = image.clone();
            file.live = image;
            file.dirty.clear();
        }
        self.crashed = true;
    }
}

fn crash_image(file: &SimFile, rng: &mut SplitMix64) -> Vec<u8> {
    let mut image = file.durable.clone();
    let total = file.dirty.len() as u64;
    let survived = as_usize(rng.below(total + 1));
    for (offset, bytes) in file.dirty.iter().take(survived) {
        apply_write(&mut image, *offset, bytes);
    }
    if let Some((offset, bytes)) = file.dirty.get(survived) {
        let keep = as_usize(rng.below(bytes.len() as u64 + 1));
        apply_write(&mut image, *offset, &bytes[..keep]);
    }
    image
}

fn as_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn apply_write(image: &mut Vec<u8>, offset: usize, bytes: &[u8]) {
    let end = offset + bytes.len();
    if image.len() < end {
        image.resize(end, 0);
    }
    image[offset..end].copy_from_slice(bytes);
}

fn rot_bits(state: &mut SimState, path: &Path, base: u64, bytes: &mut [u8]) {
    if bytes.is_empty() {
        return;
    }
    let length = bytes.len() as u64;
    let Some(decision @ FaultDecision::BitRot { byte_offset, bit }) =
        state.roll(FaultClass::BitRot, base, length)
    else {
        return;
    };
    let index = as_usize(byte_offset.saturating_sub(base));
    let Some(byte) = bytes.get_mut(index) else {
        return;
    };
    *byte ^= 1u8 << bit;
    state.record(path, base, length, decision);
}

fn power_cut_error() -> io::Error {
    io::Error::other(POWER_CUT_MESSAGE)
}

fn enospc_error() -> io::Error {
    io::Error::from_raw_os_error(28)
}

fn fsync_failed_error() -> io::Error {
    io::Error::from_raw_os_error(5)
}

#[derive(Debug, Clone)]
pub struct SimVfs {
    state: Arc<Mutex<SimState>>,
}

impl SimVfs {
    pub fn new(seed: u64, cfg: SimFaultConfig) -> Self {
        Self {
            state: Arc::new(Mutex::new(SimState {
                files: HashMap::new(),
                rng: SplitMix64::new(seed ^ 0x5346_5F46_4C54_5354),
                cfg,
                syscalls: 0,
                crashed: false,
                fault_log: Vec::new(),
            })),
        }
    }

    pub fn fault_log(&self) -> Vec<FaultRecord> {
        self.lock().fault_log.clone()
    }

    pub fn fault_log_lines(&self) -> String {
        self.fault_log()
            .iter()
            .map(|record| format!("{record}\n"))
            .collect()
    }

    pub fn power_cut(&self) {
        let mut state = self.lock();
        if !state.crashed {
            state.trip_power_cut();
        }
    }

    pub fn is_crashed(&self) -> bool {
        self.lock().crashed
    }

    pub fn syscalls(&self) -> u64 {
        self.lock().syscalls
    }

    pub fn crash_image(&self) -> HashMap<PathBuf, Vec<u8>> {
        let mut state = self.lock();
        let crashed = state.crashed;
        let mut paths: Vec<PathBuf> = state.files.keys().cloned().collect();
        paths.sort();

        let mut images: Vec<(PathBuf, Vec<u8>)> = Vec::with_capacity(paths.len());
        for path in paths {
            let image = if crashed {
                state.files.get(&path).map(|f| f.durable.clone())
            } else {
                let SimState { files, rng, .. } = &mut *state;
                files.get(&path).map(|file| crash_image(file, rng))
            };
            if let Some(image) = image {
                images.push((path, image));
            }
        }

        for (path, bytes) in &mut images {
            rot_bits(&mut state, path, 0, bytes);
        }
        images.into_iter().collect()
    }

    pub fn materialize(&self, dir: &Path) -> io::Result<()> {
        for (path, bytes) in self.crash_image() {
            let name = path
                .file_name()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "file has no name"))?;
            std::fs::write(dir.join(name), bytes)?;
        }
        Ok(())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SimState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[derive(Debug)]
pub struct SimFileHandle {
    state: Arc<Mutex<SimState>>,
    path: PathBuf,
    pos: u64,
}

impl SimFileHandle {
    fn lock(&self) -> std::sync::MutexGuard<'_, SimState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl VfsFile for SimFileHandle {
    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            state: Arc::clone(&self.state),
            path: self.path.clone(),
            pos: self.pos,
        })
    }

    fn file_len(&self) -> io::Result<u64> {
        let state = self.lock();
        state
            .files
            .get(&self.path)
            .map(|file| file.live.len() as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file not open"))
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let len = usize::try_from(len)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "file length too large"))?;
        let mut state = self.lock();
        let file = state
            .files
            .get_mut(&self.path)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file not open"))?;
        file.live.resize(len, 0);
        file.dirty.clear();
        Ok(())
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        let mut state = self.lock();
        state.charge()?;
        let enospc_ppm = state.cfg.enospc_ppm;
        if state.fires("simvfs_enospc", enospc_ppm) {
            return Err(enospc_error());
        }
        if !state.files.contains_key(&self.path) {
            return Err(io::Error::new(io::ErrorKind::NotFound, "file not open"));
        }

        let offset = self.pos;
        let length = buf.len() as u64;
        let lost = state.roll(FaultClass::LostWrite, offset, length);
        let misdirected = state.roll(FaultClass::MisdirectedWrite, offset, length);
        let torn = state.roll(FaultClass::TornWrite, offset, length);

        let (target, persisted, decision) = match (lost, misdirected, torn) {
            (Some(decision), _, _) => (offset, 0, Some(decision)),
            (_, Some(decision @ FaultDecision::MisdirectedWrite { actual_offset }), _) => {
                (actual_offset, buf.len(), Some(decision))
            }
            (_, _, Some(decision @ FaultDecision::TornWrite { persisted })) => {
                (offset, as_usize(persisted).min(buf.len()), Some(decision))
            }
            _ => (offset, buf.len(), None),
        };

        if persisted > 0 {
            let at = as_usize(target);
            if let Some(file) = state.files.get_mut(&self.path) {
                apply_write(&mut file.live, at, &buf[..persisted]);
                file.dirty.push((at, buf[..persisted].to_vec()));
            }
        }
        if let Some(decision) = decision {
            state.record(&self.path, offset, length, decision);
        }

        let crashing_tear = state.cfg.torn_write_crashes
            && matches!(decision, Some(FaultDecision::TornWrite { .. }));
        if crashing_tear {
            state.trip_power_cut();
            return Err(power_cut_error());
        }

        drop(state);
        self.pos += length;
        Ok(())
    }

    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut state = self.lock();
        let file = state
            .files
            .get(&self.path)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file not open"))?;
        let start = usize::try_from(self.pos)
            .unwrap_or(usize::MAX)
            .min(file.live.len());
        let end = (start + buf.len()).min(file.live.len());
        let n = end - start;
        buf[..n].copy_from_slice(&file.live[start..end]);
        rot_bits(&mut state, &self.path, start as u64, &mut buf[..n]);
        drop(state);
        self.pos += n as u64;
        Ok(n)
    }

    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let len = {
            let state = self.lock();
            state
                .files
                .get(&self.path)
                .map_or(0, |f| f.live.len() as u64)
        };
        let next = match pos {
            SeekFrom::Start(n) => n,
            SeekFrom::End(delta) => len.saturating_add_signed(delta),
            SeekFrom::Current(delta) => self.pos.saturating_add_signed(delta),
        };
        self.pos = next;
        Ok(next)
    }

    fn sync_all(&self) -> io::Result<()> {
        let mut state = self.lock();
        state.charge()?;
        let (drop_ppm, reorder_ppm) = (state.cfg.drop_fsync_ppm, state.cfg.reorder_fsync_ppm);
        let dropped = state.fires("simvfs_drop_fsync", drop_ppm);
        let reordered = state.fires("simvfs_reorder_fsync", reorder_ppm);
        if dropped || reordered {
            return Err(fsync_failed_error());
        }
        if let Some(file) = state.files.get_mut(&self.path) {
            file.durable = file.live.clone();
            file.dirty.clear();
        }
        Ok(())
    }
}

impl Vfs for SimVfs {
    type File = SimFileHandle;

    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<SimFileHandle> {
        let mut state = self.lock();
        if state.crashed {
            return Err(power_cut_error());
        }
        let exists = state.files.contains_key(path);
        if mode.create_new && exists {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "file already exists",
            ));
        }
        if !exists && !mode.create && !mode.create_new {
            return Err(io::Error::new(io::ErrorKind::NotFound, "no such file"));
        }
        let entry = state.files.entry(path.to_path_buf()).or_default();
        if mode.truncate {
            entry.live.clear();
            entry.durable.clear();
            entry.dirty.clear();
        }
        Ok(SimFileHandle {
            state: Arc::clone(&self.state),
            path: path.to_path_buf(),
            pos: 0,
        })
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut state = self.lock();
        state.charge()?;
        let source = state
            .files
            .remove(from)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "rename source missing"))?;
        let (revert_ppm, torn_ppm) = (state.cfg.revert_rename_ppm, state.cfg.torn_rename_ppm);
        let revert = state.fires("simvfs_revert_rename", revert_ppm);
        let torn = !revert && state.fires("simvfs_torn_rename", torn_ppm);
        let mut dest = source.clone();
        dest.live = source.live.clone();
        if revert {
            let old = state
                .files
                .get(to)
                .map(|f| f.durable.clone())
                .unwrap_or_default();
            dest.durable = old;
        } else if torn {
            let keep = as_usize(state.rng.below(source.live.len() as u64 + 1));
            dest.durable = source.live[..keep].to_vec();
        } else {
            dest.durable = source.durable.clone();
        }
        dest.dirty.clear();
        state.files.insert(to.to_path_buf(), dest);
        Ok(())
    }

    fn sync_dir(&self, _dir: &Path) -> io::Result<()> {
        let mut state = self.lock();
        state.charge()?;
        for file in state.files.values_mut() {
            file.durable = file.live.clone();
            file.dirty.clear();
        }
        Ok(())
    }

    fn create_dir_all(&self, _dir: &Path) -> io::Result<()> {
        Ok(())
    }

    fn read_dir(&self, dir: &Path) -> io::Result<Vec<VfsDirEntry>> {
        let state = self.lock();
        let mut entries = Vec::new();
        for path in state.files.keys() {
            let Ok(relative) = path.strip_prefix(dir) else {
                continue;
            };
            let Some(component) = relative.components().next() else {
                continue;
            };
            let child = dir.join(component);
            if entries
                .iter()
                .any(|entry: &VfsDirEntry| entry.path == child)
            {
                continue;
            }
            let is_file = path == &child;
            entries.push(VfsDirEntry {
                file_name: child
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                path: child,
                is_file,
                is_dir: !is_file,
            });
        }
        entries.sort_by(|left, right| left.path.cmp(&right.path));
        Ok(entries)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let mut state = self.lock();
        state
            .files
            .remove(path)
            .map(|_| ())
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file not found"))
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        let mut state = self.lock();
        state
            .files
            .retain(|candidate, _| !candidate.starts_with(path));
        Ok(())
    }

    fn exists(&self, path: &Path) -> bool {
        let state = self.lock();
        state.files.contains_key(path)
            || state
                .files
                .keys()
                .any(|candidate| candidate.starts_with(path))
    }

    fn is_file(&self, path: &Path) -> bool {
        self.lock().files.contains_key(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_back<V: Vfs>(vfs: &V, path: &Path) -> Vec<u8> {
        let mut f = vfs.open(path, OpenMode::create_keep()).unwrap();
        let mut out = Vec::new();
        let mut buf = [0u8; 64];
        loop {
            let n = f.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
        }
        out
    }

    #[test]
    fn sim_vfs_no_faults_mirrors_std() {
        let vfs = SimVfs::new(7, SimFaultConfig::none());
        let path = Path::new("a.bin");
        let mut f = vfs.open(path, OpenMode::create_truncate()).unwrap();
        f.write_all(b"durable").unwrap();
        f.sync_all().unwrap();
        let image = vfs.crash_image();
        assert_eq!(image.get(path).unwrap().as_slice(), b"durable");
    }

    #[test]
    fn unsynced_write_is_torn_or_lost_on_crash() {
        let vfs = SimVfs::new(3, SimFaultConfig::none());
        let path = Path::new("w.bin");
        let mut f = vfs.open(path, OpenMode::create_truncate()).unwrap();
        f.write_all(b"committed").unwrap();
        f.sync_all().unwrap();
        f.write_all(b"-volatile").unwrap();
        vfs.power_cut();
        let image = vfs.crash_image();
        let bytes = image.get(path).unwrap();
        assert!(bytes.starts_with(b"committed"));
        assert!(bytes.len() <= b"committed-volatile".len());
    }

    #[test]
    fn enospc_is_seed_controlled_and_reproducible() {
        let cfg = SimFaultConfig {
            enospc_ppm: 1_000_000,
            ..SimFaultConfig::none()
        };
        let vfs = SimVfs::new(11, cfg);
        let mut f = vfs
            .open(Path::new("e.bin"), OpenMode::create_truncate())
            .unwrap();
        let err = f.write_all(b"x").unwrap_err();
        assert_eq!(err.raw_os_error(), Some(28));
    }

    #[test]
    fn dropped_fsync_fails_loudly_and_keeps_nothing_durable() {
        let cfg = SimFaultConfig {
            drop_fsync_ppm: 1_000_000,
            ..SimFaultConfig::none()
        };
        let vfs = SimVfs::new(5, cfg);
        let path = Path::new("d.bin");
        let mut f = vfs.open(path, OpenMode::create_truncate()).unwrap();
        f.write_all(b"data").unwrap();
        let err = f.sync_all().unwrap_err();
        assert_eq!(err.raw_os_error(), Some(5));
        vfs.power_cut();
        let bytes = vfs.crash_image().get(path).unwrap().clone();
        assert!(bytes.len() <= b"data".len());
        assert!(b"data".starts_with(bytes.as_slice()));
    }

    #[test]
    fn power_cut_after_budget_stops_io() {
        let cfg = SimFaultConfig {
            power_cut_after: Some(2),
            ..SimFaultConfig::none()
        };
        let vfs = SimVfs::new(1, cfg);
        let mut f = vfs
            .open(Path::new("p.bin"), OpenMode::create_truncate())
            .unwrap();
        f.write_all(b"one").unwrap();
        let err = f.write_all(b"two").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(vfs.is_crashed());
        assert!(f.write_all(b"three").is_err());
    }

    #[test]
    fn revert_rename_keeps_old_target() {
        let cfg = SimFaultConfig {
            revert_rename_ppm: 1_000_000,
            ..SimFaultConfig::none()
        };
        let vfs = SimVfs::new(2, cfg);
        let mut old = vfs
            .open(Path::new("dst"), OpenMode::create_truncate())
            .unwrap();
        old.write_all(b"OLD").unwrap();
        old.sync_all().unwrap();
        let mut tmp = vfs
            .open(Path::new("tmp"), OpenMode::create_truncate())
            .unwrap();
        tmp.write_all(b"NEWVALUE").unwrap();
        tmp.sync_all().unwrap();
        vfs.rename(Path::new("tmp"), Path::new("dst")).unwrap();
        vfs.power_cut();
        assert_eq!(
            vfs.crash_image().get(Path::new("dst")).unwrap().as_slice(),
            b"OLD"
        );
    }

    #[test]
    fn synced_rename_survives_crash() {
        let vfs = SimVfs::new(2, SimFaultConfig::none());
        let mut tmp = vfs
            .open(Path::new("tmp"), OpenMode::create_truncate())
            .unwrap();
        tmp.write_all(b"NEWVALUE").unwrap();
        tmp.sync_all().unwrap();
        vfs.rename(Path::new("tmp"), Path::new("dst")).unwrap();
        vfs.sync_dir(Path::new(".")).unwrap();
        vfs.power_cut();
        assert_eq!(
            vfs.crash_image().get(Path::new("dst")).unwrap().as_slice(),
            b"NEWVALUE"
        );
    }

    fn armed(seed: u64, class: FaultClass) -> SimVfs {
        SimVfs::new(
            seed,
            SimFaultConfig::none().with_fault_class(class, 1_000_000),
        )
    }

    #[test]
    fn no_named_fault_class_fires_by_default() {
        let vfs = SimVfs::new(17, SimFaultConfig::none());
        let path = Path::new("clean.bin");
        let mut f = vfs.open(path, OpenMode::create_truncate()).unwrap();
        f.write_all(b"untouched").unwrap();
        f.sync_all().unwrap();
        assert_eq!(read_back(&vfs, path), b"untouched");
        assert!(vfs.fault_log().is_empty(), "classes must be off by default");
    }

    #[test]
    fn lost_write_reports_success_and_persists_nothing() {
        let vfs = armed(31, FaultClass::LostWrite);
        let path = Path::new("lost.bin");
        let mut f = vfs.open(path, OpenMode::create_truncate()).unwrap();
        f.write_all(b"acknowledged").unwrap();
        f.sync_all().unwrap();
        assert!(vfs.crash_image().get(path).unwrap().is_empty());

        let log = vfs.fault_log();
        assert_eq!(log.len(), 1);
        assert_eq!(log[0].class, FaultClass::LostWrite);
        assert_eq!(log[0].file, "lost.bin");
        assert_eq!(log[0].offset, 0);
        assert_eq!(log[0].length, b"acknowledged".len() as u64);
    }

    #[test]
    fn torn_write_persists_only_a_prefix_but_reports_the_full_length() {
        let vfs = armed(37, FaultClass::TornWrite);
        let path = Path::new("torn.bin");
        let mut f = vfs.open(path, OpenMode::create_truncate()).unwrap();
        let payload = [0xABu8; 64];
        f.write_all(&payload).unwrap();
        f.sync_all().unwrap();

        let durable = vfs.crash_image().get(path).unwrap().clone();
        assert!(durable.len() < payload.len(), "the tear must lose bytes");
        assert!(payload.starts_with(&durable), "what landed is a prefix");
        let log = vfs.fault_log();
        assert_eq!(log[0].class, FaultClass::TornWrite);
        assert_eq!(
            log[0].decision,
            FaultDecision::TornWrite {
                persisted: durable.len() as u64
            }
        );
    }

    #[test]
    fn torn_write_can_take_the_power_with_it() {
        let cfg = SimFaultConfig {
            torn_write_crashes: true,
            ..SimFaultConfig::none().with_fault_class(FaultClass::TornWrite, 1_000_000)
        };
        let vfs = SimVfs::new(41, cfg);
        let mut f = vfs
            .open(Path::new("crash.bin"), OpenMode::create_truncate())
            .unwrap();
        let err = f.write_all(&[7u8; 32]).unwrap_err();
        assert!(err.to_string().contains(POWER_CUT_MESSAGE));
        assert!(vfs.is_crashed());
    }

    #[test]
    fn misdirected_write_lands_the_right_bytes_at_the_wrong_offset() {
        let vfs = armed(43, FaultClass::MisdirectedWrite);
        let path = Path::new("misdirected.bin");
        let mut f = vfs.open(path, OpenMode::create_keep()).unwrap();
        f.seek(SeekFrom::Start(4_096)).unwrap();
        f.write_all(b"PAYLOAD").unwrap();
        f.sync_all().unwrap();

        let log = vfs.fault_log();
        assert_eq!(log[0].class, FaultClass::MisdirectedWrite);
        let FaultDecision::MisdirectedWrite { actual_offset } = log[0].decision else {
            panic!("expected a misdirected write")
        };
        assert_ne!(actual_offset, 4_096);

        let durable = vfs.crash_image().get(path).unwrap().clone();
        let at = as_usize(actual_offset);
        assert_eq!(&durable[at..at + 7], b"PAYLOAD", "right bytes, wrong place");
        assert_ne!(durable.get(4_096..4_103), Some(&b"PAYLOAD"[..]));
    }

    #[test]
    fn bit_rot_flips_a_bit_on_read_without_touching_the_write_path() {
        let vfs = armed(47, FaultClass::BitRot);
        let path = Path::new("rot.bin");
        let mut f = vfs.open(path, OpenMode::create_truncate()).unwrap();
        let payload = [0u8; 32];
        f.write_all(&payload).unwrap();
        f.sync_all().unwrap();
        assert!(vfs.fault_log().is_empty());

        let served = read_back(&vfs, path);
        assert_eq!(served.len(), payload.len());
        let flipped: Vec<usize> = (0..payload.len()).filter(|&i| served[i] != 0).collect();
        assert_eq!(flipped.len(), 1, "exactly one byte rots per read");
        assert_eq!(served[flipped[0]].count_ones(), 1, "exactly one bit flips");

        let log = vfs.fault_log();
        assert_eq!(log[0].class, FaultClass::BitRot);
        assert_eq!(log[0].file, "rot.bin");
    }

    #[test]
    fn a_fired_class_is_the_only_one_logged_for_that_write() {
        let mut cfg = SimFaultConfig::none();
        for class in FaultClass::ALL {
            cfg = cfg.with_fault_class(class, 1_000_000);
        }
        let vfs = SimVfs::new(53, cfg);
        let mut f = vfs
            .open(Path::new("all.bin"), OpenMode::create_truncate())
            .unwrap();
        f.write_all(b"gone").unwrap();
        let log = vfs.fault_log();
        assert_eq!(log.len(), 1, "one applied injection, one record");
        assert_eq!(log[0].class, FaultClass::LostWrite);
    }

    #[test]
    fn same_seed_produces_an_identical_fault_log() {
        let mut cfg = SimFaultConfig {
            power_cut_after: Some(24),
            ..SimFaultConfig::none()
        };
        for class in FaultClass::ALL {
            cfg = cfg.with_fault_class(class, 120_000);
        }
        let run = || {
            let vfs = SimVfs::new(0xC0FFEE, cfg);
            for i in 0..16u8 {
                let Ok(mut f) = vfs.open(Path::new("s.bin"), OpenMode::create_keep()) else {
                    break;
                };
                let _ = f.write_all(&[i; 40]);
                let _ = f.sync_all();
            }
            let _ = vfs.crash_image();
            vfs.fault_log_lines()
        };
        let first = run();
        assert!(!first.is_empty(), "the sweep must inject something");
        assert_eq!(first, run(), "same seed → identical fault schedule");
    }

    #[test]
    fn same_seed_same_fault_decisions() {
        let cfg = SimFaultConfig {
            drop_fsync_ppm: 500_000,
            enospc_ppm: 200_000,
            ..SimFaultConfig::none()
        };
        let run = |seed: u64| {
            let vfs = SimVfs::new(seed, cfg);
            let mut errs = Vec::new();
            for i in 0..20u8 {
                let mut f = vfs
                    .open(Path::new("s.bin"), OpenMode::create_keep())
                    .unwrap();
                errs.push(f.write_all(&[i]).is_err());
                errs.push(f.sync_all().is_err());
            }
            errs
        };
        assert_eq!(run(99), run(99), "same seed must replay identically");
    }
}
