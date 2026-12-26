use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::config::EcRegistry;
use super::consolidation;
use crate::storage::unified::store::UnifiedStore;

pub struct EcWorker {
    running: Arc<AtomicBool>,
    handle: parking_lot::Mutex<Option<std::thread::JoinHandle<()>>>,
    #[cfg(test)]
    bound_store: parking_lot::Mutex<std::sync::Weak<UnifiedStore>>,
}

impl EcWorker {
    pub fn new() -> Self {
        Self {
            running: Arc::new(AtomicBool::new(false)),
            handle: parking_lot::Mutex::new(None),
            #[cfg(test)]
            bound_store: parking_lot::Mutex::new(std::sync::Weak::new()),
        }
    }

    pub fn start(&self, registry: Arc<EcRegistry>, store: Arc<UnifiedStore>) {
        if self.running.swap(true, Ordering::SeqCst) {
            return;
        }

        let running = Arc::clone(&self.running);
        #[cfg(test)]
        let binding = Arc::downgrade(&store);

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

                    for config in &configs {
                        let error = match consolidation::consolidate(&store, config, None) {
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
            #[cfg(test)]
            {
                *self.bound_store.lock() = binding;
            }
        } else {
            self.running.store(false, Ordering::SeqCst);
        }
    }

    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
        if let Some(handle) = self.handle.lock().take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
    }

    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn running_on(&self, store: &Arc<UnifiedStore>) -> bool {
        self.is_running() && self.bound_store.lock().ptr_eq(&Arc::downgrade(store))
    }
}
