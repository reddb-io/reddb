use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::config::{EcFieldConfig, EcRegistry};
use super::consolidation;
use crate::storage::unified::store::UnifiedStore;

pub struct EcWorker {
    running: Arc<AtomicBool>,
    handle: parking_lot::Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl EcWorker {
    pub fn new() -> Self {
        Self {
            running: Arc::new(AtomicBool::new(false)),
            handle: parking_lot::Mutex::new(None),
        }
    }

    pub fn start(&self, registry: Arc<EcRegistry>, store: Arc<UnifiedStore>) {
        self.start_when(
            registry,
            || true,
            move |config| consolidation::consolidate(&store, config, None),
        );
    }

    pub(crate) fn start_when(
        &self,
        registry: Arc<EcRegistry>,
        can_write: impl Fn() -> bool + Send + 'static,
        consolidate: impl Fn(&EcFieldConfig) -> Result<consolidation::ConsolidationResult, String>
            + Send
            + 'static,
    ) {
        if self.running.swap(true, Ordering::SeqCst) {
            return;
        }

        let running = Arc::clone(&self.running);

        let spawned = std::thread::Builder::new()
            .name("reddb-ec-worker".into())
            .spawn(move || {
                while running.load(Ordering::SeqCst) {
                    let configs = registry.async_configs();
                    if configs.is_empty() {
                        std::thread::park_timeout(Duration::from_secs(10));
                        continue;
                    }

                    let min_interval = configs
                        .iter()
                        .map(|c| c.consolidation_interval_secs)
                        .min()
                        .unwrap_or(60);

                    std::thread::park_timeout(Duration::from_secs(min_interval));

                    if !running.load(Ordering::SeqCst) {
                        break;
                    }

                    for config in registry.async_configs() {
                        if !running.load(Ordering::SeqCst) || !can_write() {
                            break;
                        }
                        let error = match consolidate(&config) {
                            Ok(result) => result.error,
                            Err(error) => Some(error),
                        };
                        if let Some(error) = error {
                            tracing::warn!(error, "counter amounts are still pending");
                        }
                    }
                }
            })
            .ok();
        if let Some(handle) = spawned {
            *self.handle.lock() = Some(handle);
        } else {
            self.running.store(false, Ordering::SeqCst);
        }
    }

    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
        if let Some(handle) = self.handle.lock().take() {
            if handle.thread().id() != std::thread::current().id() {
                handle.thread().unpark();
                let _ = handle.join();
            }
        }
    }

    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn wake_for_test(&self) {
        self.handle
            .lock()
            .as_ref()
            .expect("worker")
            .thread()
            .unpark();
    }
}

impl Drop for EcWorker {
    fn drop(&mut self) {
        self.stop();
    }
}
