#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InjectionPoint {
    BeforeIndexCommit,
    MidCheckpoint,
}

#[cfg(any(test, feature = "turbo-crash-inject"))]
pub trait TurboCrashInjector: Send + Sync {
    fn before(&self, point: InjectionPoint);
}

#[cfg(any(test, feature = "turbo-crash-inject"))]
mod test_only {
    use super::*;
    use std::sync::Arc;
    use std::sync::RwLock;

    static INJECTOR: RwLock<Option<Arc<dyn TurboCrashInjector>>> = RwLock::new(None);

    pub fn install(
        injector: Option<Arc<dyn TurboCrashInjector>>,
    ) -> Option<Arc<dyn TurboCrashInjector>> {
        let mut guard = INJECTOR.write().expect("turbo injector lock");
        std::mem::replace(&mut *guard, injector)
    }

    pub(crate) fn current() -> Option<Arc<dyn TurboCrashInjector>> {
        INJECTOR.read().ok().and_then(|g| g.clone())
    }
}

#[cfg(any(test, feature = "turbo-crash-inject"))]
pub use test_only::install;

#[inline]
pub fn fire(point: InjectionPoint) {
    #[cfg(any(test, feature = "turbo-crash-inject"))]
    {
        if let Some(injector) = test_only::current() {
            injector.before(point);
        }
    }
    #[cfg(not(any(test, feature = "turbo-crash-inject")))]
    {
        let _ = point;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    struct Counter {
        hits: AtomicUsize,
        target: InjectionPoint,
    }

    impl TurboCrashInjector for Counter {
        fn before(&self, point: InjectionPoint) {
            if point == self.target {
                self.hits.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn injector_test_lock() -> &'static Mutex<()> {
        static LOCK: std::sync::OnceLock<Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    #[test]
    fn fire_invokes_installed_injector_at_named_point() {
        let _guard = injector_test_lock().lock().unwrap();
        let counter = Arc::new(Counter {
            hits: AtomicUsize::new(0),
            target: InjectionPoint::BeforeIndexCommit,
        });
        let prev = install(Some(counter.clone()));
        fire(InjectionPoint::BeforeIndexCommit);
        fire(InjectionPoint::BeforeIndexCommit);
        fire(InjectionPoint::MidCheckpoint);
        assert_eq!(counter.hits.load(Ordering::Relaxed), 2);
        let _ = install(prev);
    }

    #[test]
    fn fire_without_installed_injector_is_a_no_op() {
        let _guard = injector_test_lock().lock().unwrap();
        let prev = install(None);
        fire(InjectionPoint::BeforeIndexCommit);
        fire(InjectionPoint::MidCheckpoint);
        let _ = install(prev);
    }
}
