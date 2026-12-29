use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

const PHASE_MASK: u64 = 0b11;
const SPAN_SHIFT: u32 = 2;
const RUNNING: u64 = 0;
const TIMED_OUT: u64 = 1;
const COMPLETED: u64 = 2;
const PARKED: u64 = 3;

const MIN_PARKED_POLL: Duration = Duration::from_millis(10);
const OVERDUE_REPORT_INTERVAL: Duration = Duration::from_secs(60);
const OVERDUE_LABEL_BYTES_MAX: usize = 400;
const OVERDUE_LISTED_MAX: usize = 8;

thread_local! {
    static CURRENT_TICKET: RefCell<Option<Arc<ExecutionTicket>>> = const { RefCell::new(None) };
    static LABEL_TICKET: RefCell<Option<Arc<ExecutionTicket>>> = const { RefCell::new(None) };
}

fn monotonic_ms_now() -> u64 {
    static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let origin = EPOCH.get_or_init(Instant::now);
    origin
        .elapsed()
        .as_millis()
        .min(u128::from(u64::MAX - 1))
        .max(1) as u64
}

#[repr(align(128))]
#[derive(Debug)]
pub(crate) struct FastWatchdogSlot {
    deadline_ms: AtomicU64,
    started_ms: AtomicU64,
    origin: &'static str,
}

impl FastWatchdogSlot {
    pub(crate) fn arm(&self, timeout: Duration) -> FastWatchdogGuard<'_> {
        let now = monotonic_ms_now();
        let timeout_ms = timeout.as_millis().min(u128::from(u64::MAX / 2)).max(1) as u64;
        self.started_ms.store(now, Ordering::Relaxed);
        self.deadline_ms
            .store(now.saturating_add(timeout_ms), Ordering::Release);
        FastWatchdogGuard { slot: self }
    }

    fn overdue_secs(&self, now_ms: u64) -> Option<u64> {
        let deadline = self.deadline_ms.load(Ordering::Acquire);
        if deadline == 0 || now_ms < deadline {
            return None;
        }
        let started = self.started_ms.load(Ordering::Relaxed);
        Some(now_ms.saturating_sub(started) / 1000)
    }
}

pub(crate) struct FastWatchdogGuard<'a> {
    slot: &'a FastWatchdogSlot,
}

impl Drop for FastWatchdogGuard<'_> {
    fn drop(&mut self) {
        self.slot.deadline_ms.store(0, Ordering::Release);
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ExecutionWatchdog {
    timed_out_inflight: Arc<AtomicUsize>,
    overdue: Arc<Mutex<Vec<Weak<ExecutionTicket>>>>,
    fast_slots: Arc<parking_lot::Mutex<Vec<Weak<FastWatchdogSlot>>>>,
    #[cfg(test)]
    parked_checks: Arc<AtomicUsize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OverdueExecution {
    pub(crate) origin: Option<String>,
    pub(crate) running_secs: u64,
}

impl ExecutionWatchdog {
    pub(crate) fn start(&self) -> Arc<ExecutionTicket> {
        Arc::new_cyclic(|this| ExecutionTicket {
            state: AtomicU64::new(RUNNING),
            origin: Instant::now(),
            #[cfg(test)]
            frozen_elapsed: std::sync::OnceLock::new(),
            timed_out_inflight: Arc::clone(&self.timed_out_inflight),
            label: std::sync::Mutex::new(None),
            origin_label: std::sync::Mutex::new(None),
            this: this.clone(),
            overdue: Arc::clone(&self.overdue),
            #[cfg(test)]
            parked_checks: Arc::clone(&self.parked_checks),
        })
    }

    #[cfg(test)]
    pub(crate) fn parked_checks(&self) -> usize {
        self.parked_checks.load(Ordering::Acquire)
    }

    pub(crate) fn register_fast_slot(&self, origin: &'static str) -> Arc<FastWatchdogSlot> {
        let slot = Arc::new(FastWatchdogSlot {
            deadline_ms: AtomicU64::new(0),
            started_ms: AtomicU64::new(0),
            origin,
        });
        let mut slots = self.fast_slots.lock();
        slots.retain(|existing| existing.strong_count() > 0);
        slots.push(Arc::downgrade(&slot));
        slot
    }

    fn has_overdue_fast_slot(&self) -> bool {
        let slots = self.fast_slots.lock();
        if slots.is_empty() {
            return false;
        }
        let now = monotonic_ms_now();
        slots.iter().any(|weak| {
            weak.upgrade()
                .is_some_and(|slot| slot.overdue_secs(now).is_some())
        })
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.timed_out_inflight.load(Ordering::Acquire) == 0 && !self.has_overdue_fast_slot()
    }

    pub(crate) fn overdue_executions(&self) -> (usize, Vec<OverdueExecution>) {
        let mut listed = Vec::new();
        let mut total = 0usize;
        if let Ok(mut overdue) = self.overdue.lock() {
            let mut live: Vec<Arc<ExecutionTicket>> = Vec::new();
            overdue.retain(|ticket| match ticket.upgrade() {
                Some(ticket) if ticket.is_overdue() => {
                    live.push(ticket);
                    true
                }
                _ => false,
            });
            drop(overdue);
            live.sort_by_key(|ticket| ticket.origin);
            total += live.len();
            listed.extend(live.iter().take(OVERDUE_LISTED_MAX).map(|ticket| {
                OverdueExecution {
                    origin: ticket
                        .origin_label
                        .lock()
                        .ok()
                        .and_then(|label| label.clone()),
                    running_secs: ticket.origin.elapsed().as_secs(),
                }
            }));
        }
        let now = monotonic_ms_now();
        let mut fast_slots = self.fast_slots.lock();
        fast_slots.retain(|weak| match weak.upgrade() {
            Some(slot) => {
                if let Some(running_secs) = slot.overdue_secs(now) {
                    total += 1;
                    if listed.len() < OVERDUE_LISTED_MAX {
                        listed.push(OverdueExecution {
                            origin: Some(slot.origin.to_string()),
                            running_secs,
                        });
                    }
                }
                true
            }
            None => false,
        });
        (total, listed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeadlineCheck {
    TimedOut,
    Settled,
    Parked,
    Pending(Duration),
}

#[derive(Debug)]
pub(crate) struct ExecutionTicket {
    state: AtomicU64,
    origin: Instant,
    #[cfg(test)]
    frozen_elapsed: std::sync::OnceLock<Duration>,
    timed_out_inflight: Arc<AtomicUsize>,
    label: std::sync::Mutex<Option<String>>,
    origin_label: std::sync::Mutex<Option<String>>,
    this: Weak<ExecutionTicket>,
    overdue: Arc<Mutex<Vec<Weak<ExecutionTicket>>>>,
    #[cfg(test)]
    parked_checks: Arc<AtomicUsize>,
}

fn phase(word: u64) -> u64 {
    word & PHASE_MASK
}

fn with_phase(word: u64, phase: u64) -> u64 {
    (word & !PHASE_MASK) | phase
}

impl ExecutionTicket {
    fn describe(&self) -> String {
        let read = |slot: &std::sync::Mutex<Option<String>>| {
            slot.lock().ok().and_then(|label| label.clone())
        };
        match (read(&self.origin_label), read(&self.label)) {
            (Some(origin), Some(statement)) => format!("{origin} :: {statement}"),
            (Some(only), None) | (None, Some(only)) => only,
            (None, None) => "<unlabelled execution>".to_string(),
        }
    }

    pub(crate) fn set_origin(&self, origin: String) {
        if let Ok(mut slot) = self.origin_label.lock() {
            *slot = Some(bounded_label(origin));
        }
    }

    pub(crate) fn label_scope(self: &Arc<Self>) -> ExecutionLabelScope {
        let previous = LABEL_TICKET.with(|slot| slot.borrow_mut().replace(Arc::clone(self)));
        ExecutionLabelScope {
            previous,
            _thread: PhantomData,
        }
    }

    pub(crate) fn report_until_settled(self: &Arc<Self>) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(report_while_overdue(Arc::clone(self)));
        }
    }

    fn report_overdue(&self) {
        tracing::warn!(
            target: "reddb::watchdog",
            statement = %self.describe(),
            running_secs = self.origin.elapsed().as_secs(),
            "execution exceeded its deadline and is still running; it occupies one place for statements until it finishes"
        );
    }

    fn publish_overdue(&self) {
        if let Ok(mut overdue) = self.overdue.lock() {
            overdue.retain(|ticket| ticket.upgrade().is_some_and(|ticket| ticket.is_overdue()));
            overdue.push(self.this.clone());
        }
    }

    fn is_overdue(&self) -> bool {
        phase(self.state.load(Ordering::Acquire)) == TIMED_OUT
    }

    pub(crate) fn completion(self: &Arc<Self>) -> ExecutionCompletion {
        ExecutionCompletion(Arc::clone(self))
    }

    pub(crate) fn install(self: &Arc<Self>) -> ExecutionTicketScope {
        let previous = CURRENT_TICKET.with(|slot| slot.borrow_mut().replace(Arc::clone(self)));
        ExecutionTicketScope {
            previous,
            _thread: PhantomData,
        }
    }

    pub(crate) fn mark_timed_out(&self) -> bool {
        self.timed_out_inflight.fetch_add(1, Ordering::AcqRel);
        let mut word = self.state.load(Ordering::Acquire);
        loop {
            if phase(word) != RUNNING {
                self.timed_out_inflight.fetch_sub(1, Ordering::AcqRel);
                return false;
            }
            match self.state.compare_exchange_weak(
                word,
                with_phase(word, TIMED_OUT),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.publish_overdue();
                    self.report_overdue();
                    return true;
                }
                Err(current) => word = current,
            }
        }
    }

    fn span_clock(&self) -> Duration {
        #[cfg(test)]
        if let Some(elapsed) = self.frozen_elapsed.get() {
            return *elapsed;
        }
        self.origin.elapsed()
    }

    pub(crate) fn mark_timed_out_if_overdue(&self, deadline: Duration) -> DeadlineCheck {
        loop {
            let word = self.state.load(Ordering::Acquire);
            match phase(word) {
                TIMED_OUT | COMPLETED => return DeadlineCheck::Settled,
                PARKED => {
                    #[cfg(test)]
                    self.parked_checks.fetch_add(1, Ordering::Release);
                    return DeadlineCheck::Parked;
                }
                _ => {}
            }
            let span_start = Duration::from_micros(word >> SPAN_SHIFT);
            let running_for = self.span_clock().saturating_sub(span_start);
            if running_for < deadline {
                return DeadlineCheck::Pending(deadline - running_for);
            }
            self.timed_out_inflight.fetch_add(1, Ordering::AcqRel);
            if self
                .state
                .compare_exchange(
                    word,
                    with_phase(word, TIMED_OUT),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                self.publish_overdue();
                return DeadlineCheck::TimedOut;
            }
            self.timed_out_inflight.fetch_sub(1, Ordering::AcqRel);
        }
    }

    fn park(&self) -> bool {
        let mut word = self.state.load(Ordering::Acquire);
        loop {
            if phase(word) != RUNNING {
                return false;
            }
            match self.state.compare_exchange_weak(
                word,
                with_phase(word, PARKED),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(current) => word = current,
            }
        }
    }

    fn resume(&self) {
        let now_us = u64::try_from(self.span_clock().as_micros()).unwrap_or(u64::MAX >> 2);
        let resumed = (now_us << SPAN_SHIFT) | RUNNING;
        let mut word = self.state.load(Ordering::Acquire);
        while phase(word) == PARKED {
            match self.state.compare_exchange_weak(
                word,
                resumed,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(current) => word = current,
            }
        }
    }

    fn mark_completed(&self) {
        let previous = self.state.swap(COMPLETED, Ordering::AcqRel);
        if phase(previous) == TIMED_OUT {
            let previous = self.timed_out_inflight.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(previous > 0, "timed-out execution accounting underflow");
            tracing::warn!(
                target: "reddb::watchdog",
                statement = %self.describe(),
                ran_secs = self.origin.elapsed().as_secs(),
                "overdue execution finished"
            );
        }
    }
}

pub(crate) async fn enforce_deadline(ticket: Arc<ExecutionTicket>, deadline: Duration) {
    loop {
        match ticket.mark_timed_out_if_overdue(deadline) {
            DeadlineCheck::TimedOut => {
                ticket.report_overdue();
                tokio::spawn(report_while_overdue(ticket));
                return;
            }
            DeadlineCheck::Settled => return,
            DeadlineCheck::Pending(remaining) => tokio::time::sleep(remaining).await,
            DeadlineCheck::Parked => tokio::time::sleep(deadline.max(MIN_PARKED_POLL)).await,
        }
    }
}

async fn report_while_overdue(ticket: Arc<ExecutionTicket>) {
    loop {
        tokio::time::sleep(OVERDUE_REPORT_INTERVAL).await;
        if !ticket.is_overdue() {
            return;
        }
        ticket.report_overdue();
    }
}

pub(crate) fn label_current_execution(describe: impl FnOnce() -> String) {
    let ticket = CURRENT_TICKET
        .with(|slot| slot.borrow().clone())
        .or_else(|| LABEL_TICKET.with(|slot| slot.borrow().clone()));
    if let Some(ticket) = ticket {
        if let Ok(mut label) = ticket.label.lock() {
            *label = Some(bounded_label(describe()));
        }
    }
}

fn bounded_label(mut text: String) -> String {
    if text.len() > OVERDUE_LABEL_BYTES_MAX {
        let mut end = OVERDUE_LABEL_BYTES_MAX;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

pub(crate) struct ExecutionLabelScope {
    previous: Option<Arc<ExecutionTicket>>,
    _thread: PhantomData<*const ()>,
}

impl Drop for ExecutionLabelScope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        LABEL_TICKET.with(|slot| *slot.borrow_mut() = previous);
    }
}

pub(crate) fn park_current_execution() -> ParkedExecution {
    let ticket = CURRENT_TICKET
        .with(|slot| slot.borrow().clone())
        .filter(|ticket| ticket.park());
    ParkedExecution {
        ticket,
        _thread: PhantomData,
    }
}

pub(crate) struct ParkedExecution {
    ticket: Option<Arc<ExecutionTicket>>,
    _thread: PhantomData<*const ()>,
}

impl Drop for ParkedExecution {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            ticket.resume();
        }
    }
}

pub(crate) struct ExecutionTicketScope {
    previous: Option<Arc<ExecutionTicket>>,
    _thread: PhantomData<*const ()>,
}

impl Drop for ExecutionTicketScope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CURRENT_TICKET.with(|slot| *slot.borrow_mut() = previous);
    }
}

pub(crate) struct ExecutionCompletion(Arc<ExecutionTicket>);

impl Drop for ExecutionCompletion {
    fn drop(&mut self) {
        self.0.mark_completed();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overdue_execution_is_named_by_its_statement() {
        let watchdog = ExecutionWatchdog::default();
        let ticket = watchdog.start();
        assert_eq!(ticket.describe(), "<unlabelled execution>");
        label_current_execution(|| unreachable!("no ticket installed"));
        {
            let _scope = ticket.install();
            label_current_execution(|| "UPDATE t SET v = 1 WHERE id = 7".to_string());
            label_current_execution(|| "é".repeat(OVERDUE_LABEL_BYTES_MAX));
        }
        let label = ticket.describe();
        assert!(label.len() <= OVERDUE_LABEL_BYTES_MAX && label.starts_with('é'));

        let http = watchdog.start();
        http.set_origin("HTTP POST /query".to_string());
        assert_eq!(http.describe(), "HTTP POST /query");
        {
            let _scope = http.label_scope();
            label_current_execution(|| "SELECT 1".to_string());
            assert!(park_current_execution().ticket.is_none());
        }
        assert_eq!(http.describe(), "HTTP POST /query :: SELECT 1");
        label_current_execution(|| unreachable!("label scope ended"));
        assert!(!ticket.is_overdue());
        let _completion = ticket.completion();
        ticket.mark_timed_out();
        assert!(ticket.is_overdue());
    }

    #[test]
    fn readiness_names_the_overdue_executions_until_they_finish() {
        let watchdog = ExecutionWatchdog::default();
        assert_eq!(watchdog.overdue_executions(), (0, Vec::new()));

        let within_deadline = watchdog.start();
        let from_http = watchdog.start();
        from_http.set_origin("HTTP POST /query".to_string());
        let from_wire = watchdog.start();
        assert!(from_http.mark_timed_out());
        assert_eq!(
            from_wire.mark_timed_out_if_overdue(Duration::ZERO),
            DeadlineCheck::TimedOut
        );

        let (count, listed) = watchdog.overdue_executions();
        assert_eq!(count, 2);
        assert_eq!(
            listed
                .iter()
                .map(|execution| execution.origin.as_deref())
                .collect::<Vec<_>>(),
            vec![Some("HTTP POST /query"), None]
        );

        drop(from_http.completion());
        assert_eq!(watchdog.overdue_executions().0, 1);
        drop(from_wire.completion());
        assert_eq!(watchdog.overdue_executions(), (0, Vec::new()));
        assert!(watchdog.is_ready());
        drop(within_deadline);
    }

    #[test]
    fn overdue_listing_is_bounded_but_the_count_is_exact() {
        let watchdog = ExecutionWatchdog::default();
        let tickets: Vec<_> = (0..OVERDUE_LISTED_MAX + 3)
            .map(|_| {
                let ticket = watchdog.start();
                assert!(ticket.mark_timed_out());
                ticket
            })
            .collect();
        let (count, listed) = watchdog.overdue_executions();
        assert_eq!(count, tickets.len());
        assert_eq!(listed.len(), OVERDUE_LISTED_MAX);
    }

    #[test]
    fn timeout_degrades_until_that_worker_completes() {
        let watchdog = ExecutionWatchdog::default();
        let ticket = watchdog.start();
        let completion = ticket.completion();

        ticket.mark_timed_out();
        assert!(!watchdog.is_ready());

        drop(completion);
        assert!(watchdog.is_ready());
    }

    #[test]
    fn completion_wins_a_race_with_a_late_timeout() {
        let watchdog = ExecutionWatchdog::default();
        let ticket = watchdog.start();
        drop(ticket.completion());

        ticket.mark_timed_out();
        assert!(watchdog.is_ready());
    }

    #[test]
    fn every_timed_out_worker_must_finish_before_readiness_recovers() {
        let watchdog = ExecutionWatchdog::default();
        let first = watchdog.start();
        let second = watchdog.start();
        let first_completion = first.completion();
        let second_completion = second.completion();
        first.mark_timed_out();
        second.mark_timed_out();

        drop(first_completion);
        assert!(!watchdog.is_ready());
        drop(second_completion);
        assert!(watchdog.is_ready());
    }

    #[test]
    fn running_span_past_the_deadline_is_marked() {
        let watchdog = ExecutionWatchdog::default();
        let ticket = watchdog.start();
        let _completion = ticket.completion();

        assert!(matches!(
            ticket.mark_timed_out_if_overdue(Duration::from_secs(60)),
            DeadlineCheck::Pending(_)
        ));
        assert!(watchdog.is_ready());

        assert_eq!(
            ticket.mark_timed_out_if_overdue(Duration::ZERO),
            DeadlineCheck::TimedOut
        );
        assert!(!watchdog.is_ready());
        assert_eq!(
            ticket.mark_timed_out_if_overdue(Duration::ZERO),
            DeadlineCheck::Settled
        );
    }

    #[test]
    fn parked_execution_is_never_marked() {
        let watchdog = ExecutionWatchdog::default();
        let ticket = watchdog.start();
        let _completion = ticket.completion();
        let _scope = ticket.install();

        let parked = park_current_execution();
        assert_eq!(
            ticket.mark_timed_out_if_overdue(Duration::ZERO),
            DeadlineCheck::Parked
        );
        assert!(!ticket.mark_timed_out(), "parked worker is not wedged");
        assert!(watchdog.is_ready());
        drop(parked);

        assert_eq!(
            ticket.mark_timed_out_if_overdue(Duration::ZERO),
            DeadlineCheck::TimedOut,
            "a resumed worker is watched again"
        );
        assert!(!watchdog.is_ready());
    }

    #[test]
    fn resume_restarts_the_deadline() {
        let watchdog = ExecutionWatchdog::default();
        let ticket = watchdog.start();
        let _completion = ticket.completion();
        let _scope = ticket.install();
        let deadline = Duration::from_millis(40);

        let parked = park_current_execution();
        let timed = std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some();
        if timed {
            std::thread::sleep(deadline * 2);
        } else {
            ticket.frozen_elapsed.set(deadline * 2).unwrap();
        }
        assert!(matches!(
            ticket.mark_timed_out_if_overdue(deadline),
            DeadlineCheck::Parked
        ));
        drop(parked);

        match ticket.mark_timed_out_if_overdue(deadline) {
            DeadlineCheck::Pending(remaining) if !timed => assert_eq!(remaining, deadline),
            DeadlineCheck::Pending(remaining) => assert!(
                remaining > deadline / 2,
                "parked time must not count toward the deadline: {remaining:?}"
            ),
            other => panic!("resumed span must start fresh, got {other:?}"),
        }
        assert!(watchdog.is_ready());
    }

    #[test]
    fn parking_does_not_clear_a_timeout() {
        let watchdog = ExecutionWatchdog::default();
        let ticket = watchdog.start();
        let completion = ticket.completion();
        let _scope = ticket.install();
        assert!(ticket.mark_timed_out());

        drop(park_current_execution());
        assert!(!watchdog.is_ready(), "only completion recovers readiness");
        drop(completion);
        assert!(watchdog.is_ready());
    }

    #[test]
    fn park_without_installed_ticket_is_a_noop() {
        let parked = park_current_execution();
        assert!(parked.ticket.is_none());
    }

    #[test]
    fn ticket_scope_restores_the_enclosing_ticket() {
        let watchdog = ExecutionWatchdog::default();
        let outer = watchdog.start();
        let inner = watchdog.start();
        let _outer_scope = outer.install();
        drop(inner.install());

        let parked = park_current_execution();
        assert_eq!(
            outer.mark_timed_out_if_overdue(Duration::ZERO),
            DeadlineCheck::Parked
        );
        drop(parked);
    }

    #[tokio::test]
    async fn marker_skips_parked_spans_and_trips_on_a_stuck_resume() {
        let watchdog = ExecutionWatchdog::default();
        let ticket = watchdog.start();
        let _completion = ticket.completion();
        let deadline = Duration::from_millis(50);
        assert!(ticket.park());
        let marker = tokio::spawn(enforce_deadline(Arc::clone(&ticket), deadline));

        tokio::time::sleep(deadline * 4).await;
        assert!(watchdog.is_ready(), "a parked long-poll is not wedged");
        assert!(!marker.is_finished());

        ticket.resume();
        tokio::time::timeout(deadline * 20, marker)
            .await
            .expect("marker trips a stuck resumed span")
            .expect("marker task");
        assert!(!watchdog.is_ready(), "a stuck resumed worker still trips");
    }

    #[test]
    fn fast_watchdog_slot_tracks_overdue_and_recovers_on_drop() {
        let watchdog = ExecutionWatchdog::default();
        let slot = watchdog.register_fast_slot("RedWire");
        assert!(watchdog.is_ready());
        assert_eq!(watchdog.overdue_executions().0, 0);

        let guard = slot.arm(Duration::from_millis(5));
        std::thread::sleep(Duration::from_millis(20));

        assert!(
            !watchdog.is_ready(),
            "overdue fast slot must degrade readiness"
        );
        let (total, listed) = watchdog.overdue_executions();
        assert_eq!(total, 1);
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].origin.as_deref(), Some("RedWire"));

        drop(guard);
        assert!(watchdog.is_ready(), "dropping guard must restore readiness");
        assert_eq!(watchdog.overdue_executions().0, 0);
        assert_eq!(std::mem::align_of::<FastWatchdogSlot>(), 128);
    }
}
