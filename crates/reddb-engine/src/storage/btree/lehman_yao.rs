use std::sync::atomic::{AtomicBool, Ordering};

static LEHMAN_YAO_ENABLED: AtomicBool = AtomicBool::new(true);

pub fn is_enabled() -> bool {
    LEHMAN_YAO_ENABLED.load(Ordering::Relaxed)
}

pub fn set_enabled(on: bool) {
    LEHMAN_YAO_ENABLED.store(on, Ordering::Relaxed);
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HighKey {
    pub bytes: Vec<u8>,
}

impl HighKey {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            bytes: bytes.into(),
        }
    }

    pub fn is_unbounded(&self) -> bool {
        self.bytes.is_empty()
    }

    pub fn should_follow_right_link(&self, key: &[u8]) -> bool {
        if self.bytes.is_empty() {
            return false;
        }
        key > self.bytes.as_slice()
    }
}
