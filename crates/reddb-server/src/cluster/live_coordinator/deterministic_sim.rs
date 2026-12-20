//! Crate-private deterministic failure-simulation & interleaving controller
//! (`M-18` Slice 1).
//!
//! Strictly compiled under `#[cfg(test)]` with **zero production overhead**,
//! **zero process-global active hooks**, **zero live sleeps**, and **zero
//! unbounded barriers**:
//! - Every test creates its own isolated [`SimController`] instance.
//! - Hooks invoked inside a held lock use [`SimController::arrive_inline`]
//!   (pure observation or synchronous fault injection; never parks waiting on
//!   another worker that might need that lock).
//! - Hooks at lock-free actor boundaries use [`SimController::arrive_controlled`]
//!   over bounded per-actor channels so the controller dictates every
//!   scheduling decision deterministically.
//! - Failures and hang deadlines dump a reproducible [`SimTrace`] containing
//!   `actual_steps`, `seed`, `config`, `build_revision`, `minimal_input`, and
//!   `outcome`. [`ReplaySchedule`] replays recorded steps authoritatively and
//!   rejects any divergence.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// Controlled cut-points across RedDB storage, replication, and cluster paths
/// (`IMPLEMENTATION.md` §M-18).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub(crate) enum Point {
    MirrorAdmitted,
    MirrorStaged,
    BeforeSync,
    SyncedBeforePublish,
    ProofReady,
    BeforeRemember,
    BeforeCutover,
    PendingInstalled,
    CandidateReady,
    ResidentMiss,
    BeforeBackingRetry,
    FrameReady,
    BeforeVisibility,
    StageDurable,
    BeforeApply,
    BeforeReclaim,
}

/// One concrete arrival at a controlled cut-point.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) struct Step {
    pub(crate) actor: u8,
    pub(crate) point: Point,
    pub(crate) occurrence: u16,
}

impl Step {
    pub(crate) const fn new(actor: u8, point: Point, occurrence: u16) -> Self {
        Self {
            actor,
            point,
            occurrence,
        }
    }
}

/// Action instructed by a [`Schedule`] at a specific [`Step`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Decision {
    Continue,
    FailIo,
    StopBeforeNextStage,
}

/// Core scheduling & fault-injection interface shared by scripted schedules,
/// authoritative replays, and seeded interleaving explorers.
pub(crate) trait Schedule: Send + Sync {
    fn arrive(&self, step: Step) -> Decision;
}

/// Metadata captured on every deterministic simulation run for failure triage
/// and exact replay.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SimConfig {
    pub(crate) name: String,
    pub(crate) seed: u64,
    pub(crate) build_revision: String,
    pub(crate) minimal_input: String,
    pub(crate) deadline: Duration,
}

impl SimConfig {
    pub(crate) fn new(
        name: impl Into<String>,
        seed: u64,
        minimal_input: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            seed,
            build_revision: option_env!("CARGO_PKG_VERSION")
                .unwrap_or("dev")
                .to_string(),
            minimal_input: minimal_input.into(),
            deadline: Duration::from_secs(5),
        }
    }

    pub(crate) fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }
}

/// Recorded execution history from a deterministic simulation run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SimTrace {
    pub(crate) config: SimConfig,
    pub(crate) actual_steps: Vec<Step>,
    pub(crate) decisions: Vec<(Step, Decision)>,
    pub(crate) outcome: String,
}

impl fmt::Display for SimTrace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "=== M-18 Deterministic SimTrace [{}] ===",
            self.config.name
        )?;
        writeln!(
            f,
            "seed={} build_revision={} minimal_input={}",
            self.config.seed, self.config.build_revision, self.config.minimal_input
        )?;
        writeln!(f, "outcome={}", self.outcome)?;
        writeln!(f, "actual_steps ({}):", self.decisions.len())?;
        for (idx, (step, decision)) in self.decisions.iter().enumerate() {
            writeln!(
                f,
                "  [{idx:02}] actor={} point={:?} occ={} => {:?}",
                step.actor, step.point, step.occurrence, decision
            )?;
        }
        Ok(())
    }
}

/// Inline scripted schedule matching exact `(actor, point, occurrence)` rules
/// (or wildcard rules via [`ScriptedSchedule::on_step`]) and recording the
/// actual ordered steps observed during execution.
pub(crate) struct ScriptedSchedule {
    config: SimConfig,
    rules: HashMap<Step, Decision>,
    recorded: Mutex<Vec<(Step, Decision)>>,
    occurrences: Mutex<HashMap<(u8, Point), u16>>,
}

impl ScriptedSchedule {
    pub(crate) fn new(config: SimConfig) -> Self {
        Self {
            config,
            rules: HashMap::new(),
            recorded: Mutex::new(Vec::new()),
            occurrences: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn on_step(mut self, step: Step, decision: Decision) -> Self {
        self.rules.insert(step, decision);
        self
    }

    pub(crate) fn next_occurrence(&self, actor: u8, point: Point) -> u16 {
        let mut map = self.occurrences.lock();
        let entry = map.entry((actor, point)).or_insert(0);
        let current = *entry;
        *entry = entry.saturating_add(1);
        current
    }

    pub(crate) fn trace(&self, outcome: impl Into<String>) -> SimTrace {
        let decisions = self.recorded.lock().clone();
        let actual_steps = decisions.iter().map(|(s, _)| *s).collect();
        SimTrace {
            config: self.config.clone(),
            actual_steps,
            decisions,
            outcome: outcome.into(),
        }
    }
}

impl Schedule for ScriptedSchedule {
    fn arrive(&self, step: Step) -> Decision {
        let decision = self.rules.get(&step).copied().unwrap_or(Decision::Continue);
        self.recorded.lock().push((step, decision));
        decision
    }
}

/// Authoritative replay schedule that takes a recorded `Vec<(Step, Decision)>`
/// and rejects any step divergence or missing/extra arrival.
pub(crate) struct ReplaySchedule {
    config: SimConfig,
    expected: Vec<(Step, Decision)>,
    state: Mutex<ReplayState>,
}

struct ReplayState {
    cursor: usize,
    actual: Vec<(Step, Decision)>,
    divergence: Option<String>,
}

impl ReplaySchedule {
    pub(crate) fn from_trace(trace: &SimTrace) -> Self {
        Self {
            config: trace.config.clone(),
            expected: trace.decisions.clone(),
            state: Mutex::new(ReplayState {
                cursor: 0,
                actual: Vec::with_capacity(trace.decisions.len()),
                divergence: None,
            }),
        }
    }

    pub(crate) fn verify_complete(&self) -> Result<(), String> {
        let guard = self.state.lock();
        if let Some(err) = &guard.divergence {
            let trace = SimTrace {
                config: self.config.clone(),
                actual_steps: guard.actual.iter().map(|(s, _)| *s).collect(),
                decisions: guard.actual.clone(),
                outcome: format!("replay divergence: {err}"),
            };
            return Err(format!("{err}\n{trace}"));
        }
        if guard.cursor != self.expected.len() {
            return Err(format!(
                "replay incomplete: consumed {} of {} recorded steps",
                guard.cursor,
                self.expected.len()
            ));
        }
        Ok(())
    }
}

impl Schedule for ReplaySchedule {
    fn arrive(&self, step: Step) -> Decision {
        let mut guard = self.state.lock();
        let idx = guard.cursor;
        match self.expected.get(idx).copied() {
            Some((expected_step, decision)) if expected_step == step => {
                guard.cursor += 1;
                guard.actual.push((step, decision));
                decision
            }
            Some((expected_step, _)) => {
                guard.divergence = Some(format!(
                    "step[{idx}] diverged: expected {expected_step:?}, observed {step:?}"
                ));
                guard.actual.push((step, Decision::StopBeforeNextStage));
                Decision::StopBeforeNextStage
            }
            None => {
                guard.divergence = Some(format!(
                    "unexpected extra step[{idx}]: {step:?} (recorded len={})",
                    self.expected.len()
                ));
                guard.actual.push((step, Decision::StopBeforeNextStage));
                Decision::StopBeforeNextStage
            }
        }
    }
}

/// Per-coordinator `#[cfg(test)]` hook installed on a single
/// [`super::LiveClusterCoordinator`] instance (never process-global!).
pub(crate) struct CoordinatorSimHook {
    actor: u8,
    schedule: Arc<dyn Schedule>,
    occurrences: Mutex<HashMap<Point, u16>>,
    recorded: Mutex<Vec<(Step, Decision)>>,
}

impl CoordinatorSimHook {
    pub(crate) fn new(actor: u8, schedule: Arc<dyn Schedule>) -> Arc<Self> {
        Arc::new(Self {
            actor,
            schedule,
            occurrences: Mutex::new(HashMap::new()),
            recorded: Mutex::new(Vec::new()),
        })
    }

    /// Observe or inject an error inline (safe inside held locks: never blocks
    /// on another worker!).
    pub(crate) fn arrive_inline(&self, point: Point) -> Decision {
        let occurrence = {
            let mut map = self.occurrences.lock();
            let count = map.entry(point).or_insert(0);
            let occ = *count;
            *count = count.saturating_add(1);
            occ
        };
        let step = Step::new(self.actor, point, occurrence);
        let decision = self.schedule.arrive(step);
        self.recorded.lock().push((step, decision));
        decision
    }

    pub(crate) fn recorded_decisions(&self) -> Vec<(Step, Decision)> {
        self.recorded.lock().clone()
    }
}

/// Arrival message sent by a controlled worker to [`ChannelSimController`].
struct WorkerArrival {
    step: Step,
    reply: mpsc::SyncSender<Decision>,
}

/// Handle passed to one named actor running under [`ChannelSimController`].
/// Never sleeps and never uses process-global state; coordinates strictly over
/// bounded channels and releases cleanly when [`ChannelSimController::release_all`]
/// runs.
#[derive(Clone)]
pub(crate) struct ActorHandle {
    actor: u8,
    events_tx: mpsc::SyncSender<WorkerArrival>,
    aborted: Arc<AtomicBool>,
    deadline: Duration,
    occurrences: Arc<Mutex<HashMap<Point, u16>>>,
}

impl ActorHandle {
    pub(crate) fn actor_id(&self) -> u8 {
        self.actor
    }

    /// Arrive at a lock-free controlled boundary and wait for the controller's
    /// scheduling decision.
    ///
    /// **Rule (`IMPLEMENTATION.md`):** Never call this while holding a mutex
    /// that another controlled actor requires.
    pub(crate) fn arrive(&self, point: Point) -> Result<Decision, String> {
        if self.aborted.load(Ordering::Acquire) {
            return Ok(Decision::StopBeforeNextStage);
        }
        let occurrence = {
            let mut map = self.occurrences.lock();
            let count = map.entry(point).or_insert(0);
            let occ = *count;
            *count = count.saturating_add(1);
            occ
        };
        let step = Step::new(self.actor, point, occurrence);
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.events_tx
            .send(WorkerArrival {
                step,
                reply: reply_tx,
            })
            .map_err(|_| format!("sim controller dropped before {step:?}"))?;
        match reply_rx.recv_timeout(self.deadline) {
            Ok(decision) => Ok(decision),
            Err(_) if self.aborted.load(Ordering::Acquire) => Ok(Decision::StopBeforeNextStage),
            Err(err) => Err(format!(
                "sim actor {} timed out waiting at {step:?} after {:?}: {err}",
                self.actor, self.deadline
            )),
        }
    }
}

/// Multi-actor channel-controlled deterministic scheduler supporting both
/// exact scripted interleavings and reproducible seeded exploration.
pub(crate) struct ChannelSimController {
    config: SimConfig,
    events_tx: mpsc::SyncSender<WorkerArrival>,
    events_rx: mpsc::Receiver<WorkerArrival>,
    parked: BTreeMap<u8, (Step, mpsc::SyncSender<Decision>)>,
    recorded: Vec<(Step, Decision)>,
    aborted: Arc<AtomicBool>,
    rng_state: u64,
}

impl ChannelSimController {
    pub(crate) fn new(config: SimConfig) -> Self {
        let (events_tx, events_rx) = mpsc::sync_channel(64);
        let seed = if config.seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            config.seed
        };
        Self {
            config,
            events_tx,
            events_rx,
            parked: BTreeMap::new(),
            recorded: Vec::new(),
            aborted: Arc::new(AtomicBool::new(false)),
            rng_state: seed,
        }
    }

    pub(crate) fn actor(&self, actor: u8) -> ActorHandle {
        ActorHandle {
            actor,
            events_tx: self.events_tx.clone(),
            aborted: Arc::clone(&self.aborted),
            deadline: self.config.deadline,
            occurrences: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Wait until `expected` is parked at its controlled boundary WITHOUT
    /// releasing it yet (used by scripted schedules to guarantee a prior
    /// actor's action completed before scheduling the next actor).
    pub(crate) fn wait_for_parked(&mut self, expected: Step) -> Result<(), String> {
        let start = Instant::now();
        loop {
            if let Some((step, _)) = self.parked.get(&expected.actor) {
                if *step == expected {
                    return Ok(());
                }
                let actual = *step;
                self.release_all();
                return Err(format!(
                    "actor {} parked at unexpected step {:?} while waiting for {:?}\n{}",
                    expected.actor,
                    actual,
                    expected,
                    self.trace("wait_for_parked mismatch")
                ));
            }
            let Some(remaining) = self.config.deadline.checked_sub(start.elapsed()) else {
                let parked_steps: Vec<Step> = self.parked.values().map(|(s, _)| *s).collect();
                self.release_all();
                return Err(format!(
                    "sim deadline {:?} expired waiting for parked {expected:?}; parked={parked_steps:?}\n{}",
                    self.config.deadline,
                    self.trace("wait_for_parked deadline expired")
                ));
            };
            match self.events_rx.recv_timeout(remaining) {
                Ok(arrival) => {
                    self.parked
                        .insert(arrival.step.actor, (arrival.step, arrival.reply));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let parked_steps: Vec<Step> = self.parked.values().map(|(s, _)| *s).collect();
                    self.release_all();
                    return Err(format!(
                        "sim deadline {:?} expired waiting for parked {expected:?}; parked={parked_steps:?}\n{}",
                        self.config.deadline,
                        self.trace("wait_for_parked deadline expired")
                    ));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.release_all();
                    return Err(format!(
                        "all actors exited before parked {expected:?}\n{}",
                        self.trace("wait_for_parked disconnected")
                    ));
                }
            }
        }
    }

    /// Wait until `expected` arrives (parking any other arriving actors along
    /// the way without letting them advance) and deliver `decision` to it.
    pub(crate) fn expect_and_decide(
        &mut self,
        expected: Step,
        decision: Decision,
    ) -> Result<(), String> {
        let start = Instant::now();
        loop {
            if let Some((step, _)) = self.parked.get(&expected.actor) {
                if *step == expected {
                    let (step, reply) = self.parked.remove(&expected.actor).expect("checked");
                    self.recorded.push((step, decision));
                    let _ = reply.send(decision);
                    return Ok(());
                }
                let actual = *step;
                self.release_all();
                return Err(format!(
                    "actor {} parked at unexpected step {:?} (expected {:?})\n{}",
                    expected.actor,
                    actual,
                    expected,
                    self.trace("scripted step mismatch")
                ));
            }
            let Some(remaining) = self.config.deadline.checked_sub(start.elapsed()) else {
                let parked_steps: Vec<Step> = self.parked.values().map(|(s, _)| *s).collect();
                self.release_all();
                return Err(format!(
                    "sim deadline {:?} expired waiting for {expected:?}; parked={parked_steps:?}\n{}",
                    self.config.deadline,
                    self.trace("deadline expired")
                ));
            };
            match self.events_rx.recv_timeout(remaining) {
                Ok(arrival) => {
                    self.parked
                        .insert(arrival.step.actor, (arrival.step, arrival.reply));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let parked_steps: Vec<Step> = self.parked.values().map(|(s, _)| *s).collect();
                    self.release_all();
                    return Err(format!(
                        "sim deadline {:?} expired waiting for {expected:?}; parked={parked_steps:?}\n{}",
                        self.config.deadline,
                        self.trace("deadline expired")
                    ));
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.release_all();
                    return Err(format!(
                        "all actors exited before {expected:?}\n{}",
                        self.trace("disconnected")
                    ));
                }
            }
        }
    }

    /// Wait until at least `min_parked` actors are parked at controlled
    /// boundaries, then deterministically pick one runnable actor from the
    /// stable ordered `BTreeMap` using the configured PRNG `seed`.
    pub(crate) fn step_seeded(
        &mut self,
        min_parked: usize,
        fault_rules: &HashMap<Step, Decision>,
    ) -> Result<Step, String> {
        let start = Instant::now();
        while self.parked.len() < min_parked {
            let Some(remaining) = self.config.deadline.checked_sub(start.elapsed()) else {
                let parked_steps: Vec<Step> = self.parked.values().map(|(s, _)| *s).collect();
                self.release_all();
                return Err(format!(
                    "seeded sim deadline {:?} waiting for {min_parked} actors; parked={parked_steps:?}\n{}",
                    self.config.deadline,
                    self.trace("seeded deadline expired")
                ));
            };
            match self.events_rx.recv_timeout(remaining) {
                Ok(arrival) => {
                    self.parked
                        .insert(arrival.step.actor, (arrival.step, arrival.reply));
                }
                Err(err) => {
                    self.release_all();
                    return Err(format!(
                        "seeded sim recv failed ({err:?})\n{}",
                        self.trace("seeded recv failed")
                    ));
                }
            }
        }
        // Drain any already-queued arrivals non-blockingly so the runnable set
        // is deterministic before selection.
        while let Ok(arrival) = self.events_rx.try_recv() {
            self.parked
                .insert(arrival.step.actor, (arrival.step, arrival.reply));
        }
        let runnable_actors: Vec<u8> = self.parked.keys().copied().collect();
        let choice_idx = (self.next_u64() as usize) % runnable_actors.len();
        let chosen_actor = runnable_actors[choice_idx];
        let (step, reply) = self.parked.remove(&chosen_actor).expect("checked");
        let decision = fault_rules
            .get(&step)
            .copied()
            .unwrap_or(Decision::Continue);
        self.recorded.push((step, decision));
        let _ = reply.send(decision);
        Ok(step)
    }

    /// Replay a previously recorded `Vec<(Step, Decision)>` step-by-step on
    /// live controlled actors, rejecting any divergence.
    pub(crate) fn replay_recorded(&mut self, recorded: &[(Step, Decision)]) -> Result<(), String> {
        let mut queue: VecDeque<(Step, Decision)> = recorded.iter().copied().collect();
        while let Some((step, decision)) = queue.pop_front() {
            self.expect_and_decide(step, decision)?;
            if queue
                .front()
                .is_some_and(|(next, _)| next.actor != step.actor)
            {
                if let Some((next_same_actor, _)) =
                    queue.iter().find(|(s, _)| s.actor == step.actor).copied()
                {
                    self.wait_for_parked(next_same_actor)?;
                }
            }
        }
        Ok(())
    }

    /// Release every parked worker cleanly so join never hangs on test failure.
    pub(crate) fn release_all(&mut self) {
        self.aborted.store(true, Ordering::Release);
        for (_, (_, reply)) in std::mem::take(&mut self.parked) {
            let _ = reply.send(Decision::StopBeforeNextStage);
        }
        while let Ok(arrival) = self.events_rx.try_recv() {
            let _ = arrival.reply.send(Decision::StopBeforeNextStage);
        }
    }

    pub(crate) fn trace(&self, outcome: impl Into<String>) -> SimTrace {
        SimTrace {
            config: self.config.clone(),
            actual_steps: self.recorded.iter().map(|(s, _)| *s).collect(),
            decisions: self.recorded.clone(),
            outcome: outcome.into(),
        }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.rng_state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng_state = x;
        x
    }
}

impl Drop for ChannelSimController {
    fn drop(&mut self) {
        self.release_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scripted_replay_and_divergence_rejection_cover_all_points() {
        let all_points = [
            Point::MirrorAdmitted,
            Point::MirrorStaged,
            Point::BeforeSync,
            Point::SyncedBeforePublish,
            Point::ProofReady,
            Point::BeforeRemember,
            Point::BeforeCutover,
            Point::PendingInstalled,
            Point::CandidateReady,
            Point::ResidentMiss,
            Point::BeforeBackingRetry,
            Point::FrameReady,
            Point::BeforeVisibility,
            Point::StageDurable,
            Point::BeforeApply,
            Point::BeforeReclaim,
        ];
        let cfg = SimConfig::new("point_smoke", 42, "all-16-points");
        let schedule = ScriptedSchedule::new(cfg)
            .on_step(Step::new(0, Point::BeforeSync, 0), Decision::FailIo)
            .on_step(
                Step::new(0, Point::SyncedBeforePublish, 0),
                Decision::StopBeforeNextStage,
            );

        for point in all_points {
            let occ = schedule.next_occurrence(0, point);
            let step = Step::new(0, point, occ);
            let decision = schedule.arrive(step);
            match point {
                Point::BeforeSync => assert_eq!(decision, Decision::FailIo),
                Point::SyncedBeforePublish => assert_eq!(decision, Decision::StopBeforeNextStage),
                _ => assert_eq!(decision, Decision::Continue),
            }
        }
        let trace = schedule.trace("ok");
        assert_eq!(trace.actual_steps.len(), all_points.len());
        assert!(trace.to_string().contains("seed=42"));

        // Exact replay succeeds.
        let replay_ok = ReplaySchedule::from_trace(&trace);
        for (idx, &point) in all_points.iter().enumerate() {
            let got = replay_ok.arrive(Step::new(0, point, 0));
            assert_eq!(got, trace.decisions[idx].1);
        }
        replay_ok.verify_complete().expect("exact replay must pass");

        // Mutated arrival MUST be rejected as divergence.
        let replay_bad = ReplaySchedule::from_trace(&trace);
        let _ = replay_bad.arrive(Step::new(0, Point::MirrorStaged, 0));
        let err = replay_bad
            .verify_complete()
            .expect_err("divergent replay must fail");
        assert!(err.contains("diverged"), "unexpected error: {err}");
    }

    #[test]
    fn channel_controller_enforces_scripted_order_and_dumps_trace_on_deadline() {
        let cfg =
            SimConfig::new("two_actor_script", 7, "a0+a1").with_deadline(Duration::from_secs(2));
        let mut ctrl = ChannelSimController::new(cfg);
        let a0 = ctrl.actor(0);
        let a1 = ctrl.actor(1);
        let order = Arc::new(Mutex::new(Vec::new()));

        let o0 = Arc::clone(&order);
        let t0 = std::thread::spawn(move || {
            assert_eq!(a0.arrive(Point::BeforeCutover).unwrap(), Decision::Continue);
            o0.lock().push("a0-after-cutover");
            assert_eq!(
                a0.arrive(Point::PendingInstalled).unwrap(),
                Decision::Continue
            );
            o0.lock().push("a0-done");
        });

        let o1 = Arc::clone(&order);
        let t1 = std::thread::spawn(move || {
            assert_eq!(a1.arrive(Point::ProofReady).unwrap(), Decision::Continue);
            o1.lock().push("a1-advanced");
            assert_eq!(
                a1.arrive(Point::BeforeVisibility).unwrap(),
                Decision::Continue
            );
        });

        // Force Actor 1 to advance and reach its completion barrier BEFORE
        // Actor 0 passes BeforeCutover!
        ctrl.expect_and_decide(Step::new(1, Point::ProofReady, 0), Decision::Continue)
            .expect("step a1");
        ctrl.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))
            .expect("wait a1 finished");
        ctrl.expect_and_decide(Step::new(0, Point::BeforeCutover, 0), Decision::Continue)
            .expect("step a0 cutover");
        ctrl.expect_and_decide(Step::new(0, Point::PendingInstalled, 0), Decision::Continue)
            .expect("step a0 pending");
        ctrl.expect_and_decide(Step::new(1, Point::BeforeVisibility, 0), Decision::Continue)
            .expect("release a1");
        t0.join().unwrap();
        t1.join().unwrap();

        let observed = order.lock().clone();
        assert_eq!(observed, vec!["a1-advanced", "a0-after-cutover", "a0-done"]);

        // Hang-deadline detection dumps a structured trace instead of hanging.
        let mut hang_ctrl = ChannelSimController::new(
            SimConfig::new("hang_dump", 99, "no-workers").with_deadline(Duration::from_millis(25)),
        );
        let err = hang_ctrl
            .expect_and_decide(Step::new(0, Point::BeforeSync, 0), Decision::Continue)
            .expect_err("missing actor must trigger deadline trace dump");
        assert!(err.contains("SimTrace [hang_dump]"), "missing trace: {err}");
        assert!(err.contains("seed=99"), "missing seed: {err}");
    }
}
