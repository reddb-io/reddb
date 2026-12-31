use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};

use parking_lot::RwLock;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Phase {
    Starting = 0,
    Ready = 1,
    Draining = 2,
    ShuttingDown = 3,
    Stopped = 4,
}

impl Phase {
    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Phase::Starting,
            1 => Phase::Ready,
            2 => Phase::Draining,
            3 => Phase::ShuttingDown,
            4 => Phase::Stopped,
            _ => Phase::Stopped,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Starting => "starting",
            Phase::Ready => "ready",
            Phase::Draining => "draining",
            Phase::ShuttingDown => "shutting_down",
            Phase::Stopped => "stopped",
        }
    }
    pub fn accepts_writes(self) -> bool {
        matches!(self, Phase::Ready)
    }
    pub fn accepts_queries(self) -> bool {
        matches!(self, Phase::Ready | Phase::Draining)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShutdownReport {
    pub flushed_wal: bool,
    pub final_checkpoint: bool,
    pub backup_uploaded: bool,
    pub duration_ms: u64,
    pub started_at_ms: u64,
    pub completed_at_ms: u64,
}

pub struct Lifecycle {
    phase: AtomicU8,
    started_at_ms: u64,
    ready_at_ms: AtomicU64,
    restore_started_at_ms: AtomicU64,
    restore_ready_at_ms: AtomicU64,
    wal_replay_started_at_ms: AtomicU64,
    wal_replay_ready_at_ms: AtomicU64,
    index_warmup_started_at_ms: AtomicU64,
    index_warmup_ready_at_ms: AtomicU64,
    report: RwLock<LifecycleReport>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ColdStartPhases {
    pub started_at_ms: u64,
    pub restore_started_at_ms: u64,
    pub restore_ready_at_ms: u64,
    pub wal_replay_started_at_ms: u64,
    pub wal_replay_ready_at_ms: u64,
    pub index_warmup_started_at_ms: u64,
    pub index_warmup_ready_at_ms: u64,
    pub ready_at_ms: u64,
}

impl ColdStartPhases {
    pub fn durations_ms(&self) -> Vec<(&'static str, u64)> {
        let mut out = Vec::with_capacity(4);
        if self.restore_ready_at_ms >= self.restore_started_at_ms
            && self.restore_started_at_ms > 0
            && self.restore_ready_at_ms > 0
        {
            out.push((
                "restore",
                self.restore_ready_at_ms - self.restore_started_at_ms,
            ));
        }
        if self.wal_replay_ready_at_ms >= self.wal_replay_started_at_ms
            && self.wal_replay_started_at_ms > 0
            && self.wal_replay_ready_at_ms > 0
        {
            out.push((
                "wal_replay",
                self.wal_replay_ready_at_ms - self.wal_replay_started_at_ms,
            ));
        }
        if self.index_warmup_ready_at_ms >= self.index_warmup_started_at_ms
            && self.index_warmup_started_at_ms > 0
            && self.index_warmup_ready_at_ms > 0
        {
            out.push((
                "index_warmup",
                self.index_warmup_ready_at_ms - self.index_warmup_started_at_ms,
            ));
        }
        if self.ready_at_ms >= self.started_at_ms && self.ready_at_ms > 0 {
            out.push(("total", self.ready_at_ms - self.started_at_ms));
        }
        out
    }
}

#[derive(Debug, Default, Clone)]
struct LifecycleReport {
    not_ready_reason: Option<String>,
    shutdown: Option<ShutdownReport>,
}

impl Lifecycle {
    pub fn new() -> Self {
        Self {
            phase: AtomicU8::new(Phase::Starting as u8),
            started_at_ms: now_ms(),
            ready_at_ms: AtomicU64::new(0),
            restore_started_at_ms: AtomicU64::new(0),
            restore_ready_at_ms: AtomicU64::new(0),
            wal_replay_started_at_ms: AtomicU64::new(0),
            wal_replay_ready_at_ms: AtomicU64::new(0),
            index_warmup_started_at_ms: AtomicU64::new(0),
            index_warmup_ready_at_ms: AtomicU64::new(0),
            report: RwLock::new(LifecycleReport::default()),
        }
    }
    pub fn mark_restore_started(&self) {
        let _ = self.restore_started_at_ms.compare_exchange(
            0,
            now_ms(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn mark_restore_ready(&self) {
        let _ = self.restore_ready_at_ms.compare_exchange(
            0,
            now_ms(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn mark_wal_replay_started(&self) {
        let _ = self.wal_replay_started_at_ms.compare_exchange(
            0,
            now_ms(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn mark_wal_replay_ready(&self) {
        let _ = self.wal_replay_ready_at_ms.compare_exchange(
            0,
            now_ms(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn mark_index_warmup_started(&self) {
        let _ = self.index_warmup_started_at_ms.compare_exchange(
            0,
            now_ms(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn mark_index_warmup_ready(&self) {
        let _ = self.index_warmup_ready_at_ms.compare_exchange(
            0,
            now_ms(),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn set_restore_started_at_ms(&self, ms: u64) {
        let _ =
            self.restore_started_at_ms
                .compare_exchange(0, ms, Ordering::AcqRel, Ordering::Acquire);
    }
    pub fn set_restore_ready_at_ms(&self, ms: u64) {
        let _ =
            self.restore_ready_at_ms
                .compare_exchange(0, ms, Ordering::AcqRel, Ordering::Acquire);
    }
    pub fn set_wal_replay_started_at_ms(&self, ms: u64) {
        let _ = self.wal_replay_started_at_ms.compare_exchange(
            0,
            ms,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn set_wal_replay_ready_at_ms(&self, ms: u64) {
        let _ = self.wal_replay_ready_at_ms.compare_exchange(
            0,
            ms,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn cold_start_phases(&self) -> ColdStartPhases {
        ColdStartPhases {
            started_at_ms: self.started_at_ms,
            restore_started_at_ms: self.restore_started_at_ms.load(Ordering::Acquire),
            restore_ready_at_ms: self.restore_ready_at_ms.load(Ordering::Acquire),
            wal_replay_started_at_ms: self.wal_replay_started_at_ms.load(Ordering::Acquire),
            wal_replay_ready_at_ms: self.wal_replay_ready_at_ms.load(Ordering::Acquire),
            index_warmup_started_at_ms: self.index_warmup_started_at_ms.load(Ordering::Acquire),
            index_warmup_ready_at_ms: self.index_warmup_ready_at_ms.load(Ordering::Acquire),
            ready_at_ms: self.ready_at_ms.load(Ordering::Acquire),
        }
    }
    pub fn phase(&self) -> Phase {
        Phase::from_u8(self.phase.load(Ordering::Acquire))
    }
    pub fn started_at_ms(&self) -> u64 {
        self.started_at_ms
    }
    pub fn ready_at_ms(&self) -> Option<u64> {
        match self.ready_at_ms.load(Ordering::Acquire) {
            0 => None,
            v => Some(v),
        }
    }
    pub fn not_ready_reason(&self) -> Option<String> {
        self.report.read().not_ready_reason.clone()
    }
    pub fn shutdown_report(&self) -> Option<ShutdownReport> {
        self.report.read().shutdown.clone()
    }
    pub fn set_starting_reason(&self, reason: impl Into<String>) {
        self.report.write().not_ready_reason = Some(reason.into());
    }
    pub fn mark_ready(&self) -> bool {
        let prev = self
            .phase
            .compare_exchange(
                Phase::Starting as u8,
                Phase::Ready as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        if prev {
            self.ready_at_ms.store(now_ms(), Ordering::Release);
            self.report.write().not_ready_reason = None;
        }
        prev
    }
    pub fn mark_draining(&self) {
        let _ = self.phase.compare_exchange(
            Phase::Ready as u8,
            Phase::Draining as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    pub fn begin_shutdown(&self) -> bool {
        loop {
            let current = self.phase.load(Ordering::Acquire);
            let p = Phase::from_u8(current);
            match p {
                Phase::Starting | Phase::Ready | Phase::Draining => {
                    if self
                        .phase
                        .compare_exchange(
                            current,
                            Phase::ShuttingDown as u8,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        return true;
                    }
                }
                Phase::ShuttingDown | Phase::Stopped => return false,
            }
        }
    }
    pub fn finish_shutdown(&self, report: ShutdownReport) {
        self.report.write().shutdown = Some(report);
        self.phase.store(Phase::Stopped as u8, Ordering::Release);
    }
}

fn now_ms() -> u64 {
    crate::utils::now_unix_millis()
}

#[cfg(test)]
mod tests {
    use crate::api::RedDBOptions;
    use crate::runtime::RedDBRuntime;

    #[test]
    fn cold_start_omits_recovery_for_memory_only() {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::memory_only().with_background_work(false))
                .expect("open memory-only runtime");
        let phases = runtime.lifecycle().cold_start_phases();
        let durations = phases.durations_ms();
        assert!(durations.iter().any(|(name, _)| *name == "total"));
        assert!(!durations
            .iter()
            .any(|(name, _)| matches!(*name, "restore" | "wal_replay")));
    }

    #[test]
    fn cold_start_includes_nonoverlapping_restore_and_replay_on_reopen() {
        for paged in [false, true] {
            let directory = tempfile::tempdir().expect("temporary directory");
            let options = RedDBOptions::persistent(directory.path().join("phases.rdb"))
                .with_bounded_disk_residency(paged)
                .with_background_work(false);
            {
                let runtime = RedDBRuntime::with_options(options.clone()).expect("create database");
                runtime.checkpoint().expect("save database");
            }
            for read_only in [true, false] {
                let runtime = RedDBRuntime::with_options(options.clone().with_read_only(read_only))
                    .expect("reopen database");
                let phases = runtime.lifecycle().cold_start_phases();
                assert!(phases.started_at_ms > 0);
                assert!(phases.started_at_ms <= phases.restore_started_at_ms);
                assert!(phases.restore_started_at_ms <= phases.restore_ready_at_ms);
                assert!(phases.restore_ready_at_ms <= phases.wal_replay_started_at_ms);
                assert!(phases.wal_replay_started_at_ms <= phases.wal_replay_ready_at_ms);
                assert!(phases.wal_replay_ready_at_ms <= phases.ready_at_ms);
            }
        }
    }
}
