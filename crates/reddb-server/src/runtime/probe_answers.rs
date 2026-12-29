use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::RedDBRuntime;
use crate::application::native::RuntimeReadiness;
use crate::health::{HealthReport, HealthState};
use crate::storage::unified::devx::PhysicalAuthorityStatus;

const HEALTH_WAIT: Duration = if cfg!(debug_assertions) {
    Duration::from_secs(20)
} else {
    Duration::from_millis(50)
};
pub(crate) const METRICS_WAIT: Duration = if cfg!(debug_assertions) {
    Duration::from_secs(20)
} else {
    Duration::from_millis(500)
};

const BLOCKED_AFTER: Duration = Duration::from_secs(5 * 60);
const DISK_FULL_BELOW: u64 = 64 << 20;
pub(crate) const DISK_FULL: &str = "disk_full";

type Make<T> = Box<dyn FnOnce() -> T + Send>;

struct State<T> {
    last: Option<Arc<T>>,
    last_attempt: u64,
    begun: u64,
    running: bool,
    next: Option<Make<T>>,
    waiting_since: Option<Instant>,
}

pub(crate) struct Answer<T> {
    pub(crate) last: Option<Arc<T>>,
    pub(crate) waiting: Duration,
}

impl<T> State<T> {
    fn answer(&self) -> Answer<T> {
        Answer {
            last: self.last.clone(),
            waiting: self.waiting_since.map_or(Duration::ZERO, |t| t.elapsed()),
        }
    }
}

pub(crate) struct Kept<T> {
    state: Mutex<State<T>>,
    changed: Condvar,
}

impl<T> Default for Kept<T> {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                last: None,
                last_attempt: 0,
                begun: 0,
                running: false,
                next: None,
                waiting_since: None,
            }),
            changed: Condvar::new(),
        }
    }
}

impl<T: Send + Sync + 'static> Kept<T> {
    pub(crate) fn get(
        self: &Arc<Self>,
        wait: Duration,
        make: impl FnOnce() -> T + Send + 'static,
    ) -> Answer<T> {
        let until = Instant::now() + wait;
        let mut state = self.state.lock();
        let wanted = state.begun + 1;
        state.waiting_since.get_or_insert_with(Instant::now);
        if state.running {
            state.next = Some(Box::new(make));
        } else {
            state.running = true;
            let kept = Arc::clone(self);
            let started = std::thread::Builder::new()
                .name("red-probe".into())
                .spawn(move || kept.run(Box::new(make)));
            if let Err(error) = started {
                tracing::warn!(%error, "no thread for a health report; the last one is used");
                state.running = false;
                return state.answer();
            }
        }
        while state.last_attempt < wanted && state.running {
            if self.changed.wait_until(&mut state, until).timed_out() {
                break;
            }
        }
        state.answer()
    }

    fn run(&self, first: Make<T>) {
        struct Ended<'a, T>(&'a Kept<T>);
        impl<T> Drop for Ended<'_, T> {
            fn drop(&mut self) {
                let mut state = self.0.state.lock();
                state.running = false;
                state.next = None;
                self.0.changed.notify_all();
            }
        }
        let mut make = first;
        loop {
            let attempt = {
                let mut state = self.state.lock();
                state.begun += 1;
                state.begun
            };
            let ended = Ended(self);
            let answer = Arc::new(make());
            std::mem::forget(ended);
            let mut state = self.state.lock();
            state.last = Some(answer);
            state.last_attempt = attempt;
            self.changed.notify_all();
            match state.next.take() {
                Some(next) => {
                    state.waiting_since = Some(Instant::now());
                    make = next;
                }
                None => {
                    state.waiting_since = None;
                    state.running = false;
                    return;
                }
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct ProbeStatus {
    pub(crate) health: HealthReport,
    pub(crate) readiness: RuntimeReadiness,
    pub(crate) authority: Option<PhysicalAuthorityStatus>,
}

#[derive(Default)]
pub(crate) struct ProbeAnswers {
    status: Arc<Kept<ProbeStatus>>,
}

enum Trouble {
    Blocked(Duration),
    WriteFailed(String),
    DiskFull(String),
    NoRoom(String),
}

impl RedDBRuntime {
    pub(crate) fn probe_status(&self) -> ProbeStatus {
        self.probe_status_within(HEALTH_WAIT)
    }

    pub(crate) fn probe_status_within(&self, wait: Duration) -> ProbeStatus {
        let runtime = self.clone();
        let answer = self.inner.probe_answers.status.get(wait, move || {
            use crate::application::ports::RuntimeNativePort;
            let health = runtime.whole_health();
            ProbeStatus {
                readiness: runtime.readiness_from_health(&health),
                authority: Some(runtime.physical_authority_status()),
                health,
            }
        });
        let mut status = match &answer.last {
            Some(kept) => ProbeStatus::clone(kept),
            None => ProbeStatus {
                health: HealthReport::healthy().with_diagnostic("report", "not ready yet"),
                readiness: RuntimeReadiness::default(),
                authority: None,
            },
        };
        self.leave_out_names(&mut status.health);
        if answer.waiting >= BLOCKED_AFTER {
            status.add(Trouble::Blocked(answer.waiting));
        }
        if let Some(error) = self.db().store().write_failure() {
            let available = self.local_volume_bytes().map(|(_, available)| available);
            status.add(Trouble::of_failed_write(error, available));
        } else if let Some(no_room) = self.no_room_on_disk() {
            status.add(Trouble::NoRoom(no_room.to_string()));
        }
        status
    }
}

impl Trouble {
    fn of_failed_write(error: String, available: Option<u64>) -> Self {
        if available.is_some_and(|bytes| bytes < DISK_FULL_BELOW) {
            Self::DiskFull(error)
        } else {
            Self::WriteFailed(error)
        }
    }
}

impl ProbeStatus {
    pub(crate) fn is_ready(&self) -> bool {
        self.health.allows_serving_traffic()
            && !self
                .health
                .issues
                .iter()
                .any(|issue| issue.component == DISK_FULL)
    }

    fn add(&mut self, trouble: Trouble) {
        let health = &mut self.health;
        let was_unhealthy = health.state == HealthState::Unhealthy;
        let reads_work = match trouble {
            Trouble::Blocked(waited) => {
                health.issue(
                    "blocked",
                    format!(
                        "the server has been blocked for {} seconds: no health report could be \
                         made since then",
                        waited.as_secs()
                    ),
                );
                false
            }
            Trouble::WriteFailed(error) => {
                health.issue(
                    "storage",
                    format!(
                        "a write to the disk failed: {error}. Writes are refused until the \
                         server is started again"
                    ),
                );
                false
            }
            Trouble::DiskFull(error) => {
                health.issue(
                    DISK_FULL,
                    format!(
                        "the disk is full: {error}. Reads work, writes are refused. Free some \
                         space, then start the server again"
                    ),
                );
                true
            }
            Trouble::NoRoom(why) => {
                health.issue(DISK_FULL, why);
                true
            }
        };
        let ready = &mut self.readiness;
        (ready.write, ready.write_serverless) = (false, false);
        (ready.repair, ready.repair_serverless) = (false, false);
        let mut shown = vec!["readiness_for_write", "readiness_for_repair"];
        if !reads_work || was_unhealthy {
            health.state = HealthState::Unhealthy;
        }
        if !reads_work {
            (ready.query, ready.query_serverless) = (false, false);
            shown.push("readiness_for_query");
        }
        for key in shown {
            health.diagnostics.insert(key.into(), "false".into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use std::sync::mpsc;

    const SOON: Duration = Duration::from_millis(100);
    const LONG: Duration = Duration::from_secs(60);

    #[test]
    fn an_answer_that_is_late_gives_the_last_one_and_goes_on() {
        let kept = Arc::new(Kept::default());
        let (open, gate) = mpsc::channel::<()>();
        let (begun, began) = mpsc::channel();
        assert_eq!(kept.get(LONG, || 1).last.as_deref(), Some(&1));
        let held = kept.get(Duration::ZERO, move || {
            begun.send(()).expect("test waits");
            gate.recv().expect("opened");
            2
        });
        assert_eq!(held.last.as_deref(), Some(&1));
        began.recv_timeout(LONG).expect("the second attempt runs");
        for n in 0..20 {
            assert_eq!(
                kept.get(Duration::ZERO, move || 10 + n).last.as_deref(),
                Some(&1)
            );
        }
        assert!(kept.state.lock().running);
        assert_eq!(kept.state.lock().begun, 2);
        open.send(()).expect("held attempt");
        assert_eq!(kept.get(LONG, || 99).last.as_deref(), Some(&99));
        assert!(kept.state.lock().last_attempt >= 3);
    }

    #[test]
    fn there_is_no_answer_before_the_first_one() {
        let kept = Arc::new(Kept::<u8>::default());
        let (open, gate) = mpsc::channel::<()>();
        let first = kept.get(SOON, move || {
            gate.recv().expect("opened");
            7
        });
        assert!(first.last.is_none());
        open.send(()).expect("held attempt");
        assert_eq!(kept.get(LONG, || 8).last.as_deref(), Some(&8));
    }

    #[test]
    fn a_failed_attempt_does_not_stop_the_next_one() {
        let kept = Arc::new(Kept::default());
        assert_eq!(kept.get(LONG, || 1).last.as_deref(), Some(&1));
        assert_eq!(
            kept.get(LONG, || panic!("on purpose")).last.as_deref(),
            Some(&1)
        );
        assert_eq!(kept.get(LONG, || 3).last.as_deref(), Some(&3));
    }

    fn on_disk() -> (tempfile::TempDir, RedDBRuntime) {
        let folder = tempfile::tempdir().expect("folder");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(folder.path().join("data.rdb")))
                .expect("runtime");
        runtime
            .execute_query("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .expect("table");
        (folder, runtime)
    }

    fn issue<'a>(status: &'a ProbeStatus, component: &str) -> Option<&'a str> {
        let mut issues = status.health.issues.iter();
        let found = issues.find(|issue| issue.component == component)?;
        Some(&found.message)
    }

    #[test]
    fn health_answers_while_the_lock_of_the_store_is_held() {
        const SHORT: Duration = Duration::from_millis(50);
        let (_folder, runtime) = on_disk();
        assert!(runtime.probe_status_within(LONG).is_ready());
        let store = runtime.db().store();
        let held = store.vault_publication_lock.lock();
        let whole = std::thread::spawn({
            let runtime = runtime.clone();
            move || drop(runtime.whole_health())
        });
        for _ in 0..5 {
            let asked = Instant::now();
            let status = runtime.probe_status_within(SHORT);
            assert!(asked.elapsed() < Duration::from_secs(2));
            assert!(status.is_ready(), "{:?}", status.health.issues);
            assert!(status.readiness.query && status.readiness.write);
        }
        assert!(
            !whole.is_finished(),
            "this test needs the lock that the whole report waits for"
        );

        let kept = &runtime.inner.probe_answers.status;
        let earlier = |minutes: u64| Instant::now().checked_sub(Duration::from_secs(minutes * 60));
        kept.state.lock().waiting_since = earlier(4);
        assert!(runtime.probe_status_within(SHORT).is_ready());
        kept.state.lock().waiting_since = earlier(6);
        let status = runtime.probe_status_within(SHORT);
        assert!(!status.health.allows_serving_traffic() && !status.is_ready());
        assert!(!status.readiness.query && !status.readiness.write);
        assert!(issue(&status, "blocked").is_some_and(|text| text.contains("360 seconds")));
        drop(held);
        whole.join().expect("whole report");
        let status = runtime.probe_status_within(LONG);
        assert!(status.is_ready(), "{:?}", status.health.issues);

        let held = store.vault_publication_lock.lock();
        store.fail_writes_for_test("bad sector, on purpose");
        let status = runtime.probe_status_within(SHORT);
        assert!(!status.readiness.write && !status.is_ready());
        let text = issue(&status, "storage").or(issue(&status, DISK_FULL));
        assert!(text.is_some_and(|text| text.contains("bad sector, on purpose")));
        drop(held);
        assert!(!runtime.probe_status_within(LONG).readiness.write);
    }

    #[test]
    fn health_refuses_traffic_while_the_header_is_behind() {
        let (_folder, mut runtime) = on_disk();
        runtime.stop_background_tasks_for_test();
        runtime.checkpoint().expect("checkpoint");
        assert!(runtime.probe_status_within(LONG).is_ready());
        let store = runtime.db().store();
        let current = store.physical_file_header().expect("header");
        let mut stale = current;
        stale.sequence -= 1;
        store
            .update_physical_file_header(stale)
            .expect("stale header");
        let status = runtime.probe_status_within(LONG);
        assert!(
            issue(&status, "native_header").is_some(),
            "{:?}",
            status.health.issues
        );
        assert!(!status.health.allows_serving_traffic());
        assert!(!status.readiness.query && !status.readiness.query_serverless);
        store
            .update_physical_file_header(current)
            .expect("restore header");
        assert!(runtime.probe_status_within(LONG).is_ready());
    }

    #[test]
    fn health_stays_good_while_tables_are_created_and_dropped() {
        const TABLES: usize = 200;
        let (_folder, runtime) = on_disk();
        let writer = std::thread::spawn({
            let runtime = runtime.clone();
            move || {
                for n in 0..TABLES {
                    for sql in [
                        format!("CREATE TABLE t{n} (id INTEGER PRIMARY KEY, name TEXT)"),
                        format!("INSERT INTO t{n} (id, name) VALUES (1, 'a')"),
                        format!("DROP TABLE t{n}"),
                    ] {
                        runtime
                            .execute_query(&sql)
                            .unwrap_or_else(|error| panic!("{sql}: {error}"));
                    }
                }
            }
        });
        let mut answers = 0;
        let mut wrong = 0;
        let mut first = None;
        while !writer.is_finished() {
            let status = runtime.probe_status_within(LONG);
            answers += 1;
            if !status.health.allows_serving_traffic()
                || !status.readiness.query
                || !status.readiness.query_serverless
            {
                wrong += 1;
                first.get_or_insert_with(|| status.health.issues.clone());
            }
        }
        writer.join().expect("tables");
        println!("{answers} answers, {wrong} wrong");
        assert!(answers > 0, "the probe never ran");
        assert_eq!(wrong, 0, "{wrong} of {answers}: {first:?}");
    }

    #[test]
    fn a_pause_between_two_probes_is_no_block() {
        let kept = Arc::new(Kept::default());
        assert_eq!(kept.get(LONG, || 1).waiting, Duration::ZERO);
        assert!(kept.state.lock().waiting_since.is_none());
    }

    #[test]
    fn only_a_failed_write_that_a_restart_can_repair_is_unhealthy() {
        let good = || ProbeStatus {
            health: HealthReport::healthy(),
            readiness: RuntimeReadiness {
                query: true,
                query_serverless: true,
                write: true,
                write_serverless: true,
                repair: true,
                repair_serverless: true,
            },
            authority: None,
        };
        let failed = |available| {
            let mut status = good();
            status.add(Trouble::of_failed_write("no space left".into(), available));
            status
        };
        assert!(good().is_ready());
        for status in [failed(None), failed(Some(DISK_FULL_BELOW))] {
            assert_eq!(status.health.state, HealthState::Unhealthy);
            assert!(!status.health.allows_serving_traffic() && !status.is_ready());
            assert_eq!(status.readiness, RuntimeReadiness::default());
        }
        let full = failed(Some(DISK_FULL_BELOW - 1));
        assert_eq!(full.health.state, HealthState::Degraded);
        assert!(
            full.health.allows_serving_traffic(),
            "a restart doesn't help"
        );
        assert!(!full.is_ready());
        assert!(full.readiness.query && full.readiness.query_serverless);
        assert!(!full.readiness.write && !full.readiness.write_serverless);
        assert!(issue(&full, DISK_FULL).is_some_and(|text| text.contains("no space left")));
    }

    #[test]
    fn a_probe_without_a_login_sees_no_names_in_a_kept_report() {
        let (_folder, runtime) = on_disk();
        let named = |health: &HealthReport| {
            health
                .diagnostics
                .keys()
                .any(|key| key.starts_with("catalog.collection."))
        };
        runtime
            .inner
            .probe_answers
            .status
            .get(LONG, {
                let runtime = runtime.clone();
                move || {
                    use crate::application::ports::RuntimeNativePort;
                    let health = runtime.whole_health().with_diagnostic(
                        "catalog.collection.secret_name.resources_in_sync",
                        "true",
                    );
                    ProbeStatus {
                        readiness: runtime.readiness_from_health(&health),
                        authority: Some(runtime.physical_authority_status()),
                        health,
                    }
                }
            })
            .last
            .expect("report");
        let store = runtime.db().store();
        let _held = store.vault_publication_lock.lock();
        assert!(named(&runtime.probe_status_within(Duration::ZERO).health));
        let before = crate::runtime::execution_context::set_anonymous_request(true);
        let health = runtime.probe_status_within(Duration::ZERO).health;
        crate::runtime::execution_context::set_anonymous_request(before);
        assert!(!named(&health));
    }
}
