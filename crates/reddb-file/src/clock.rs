use std::sync::atomic::{AtomicU64, Ordering};

pub trait Clock: Send + Sync {
    fn now_unix_millis(&self) -> u64;
}

pub struct SystemClock;

impl Clock for SystemClock {
    #[inline]
    fn now_unix_millis(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

pub struct SimClock {
    now_ms: AtomicU64,
}

impl SimClock {
    pub fn from_seed(seed_ms: u64) -> Self {
        Self {
            now_ms: AtomicU64::new(seed_ms),
        }
    }

    pub fn advance_ms(&self, delta_ms: u64) {
        self.now_ms.fetch_add(delta_ms, Ordering::Relaxed);
    }

    pub fn set_ms(&self, ms: u64) {
        self.now_ms.store(ms, Ordering::Relaxed);
    }
}

impl Clock for SimClock {
    #[inline]
    fn now_unix_millis(&self) -> u64 {
        self.now_ms.load(Ordering::Relaxed)
    }
}
