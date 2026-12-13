//! Coordinated zero-RPO failover (issue #833, PRD #819).
//!
//! Drives a *planned* primary handover so that no acknowledged write is
//! lost. The flow is the classic coordinated switchover:
//!
//! 1. **Freeze writes** on the current primary and capture its frontier
//!    LSN at the instant writes stopped. No new LSN is minted after the
//!    freeze, so the frontier is a *fixed* catch-up target.
//! 2. **Wait the target replica to the frontier** — poll the target's
//!    acknowledged (durable) frontier until it covers the frozen LSN.
//! 3. **Hand over the term** — mint `current_term + 1` and stamp it on
//!    the target, promoting it to primary.
//! 4. **Demote the old primary** to a replica that streams from the new
//!    primary under the new term.
//!
//! ## Two modes
//!
//! * [`FailoverMode::Coordinated`] is the zero-RPO path. If the target
//!   cannot reach the frontier before `catch_up_deadline`, the handover
//!   **aborts**: writes resume on the old primary and nothing is
//!   committed on the target, so the cluster keeps serving and no
//!   acknowledged write is lost (issue #833 criterion 1).
//! * [`FailoverMode::Force`] is the emergency path. It still tries to
//!   reach the frontier, but on `timeout` it completes the handover
//!   anyway, surfacing the *skipped catch-up* — the un-replicated LSN
//!   gap between the frozen frontier and the target's reached frontier
//!   (issue #833 criterion 2).
//!
//! ## Module shape
//!
//! [`FailoverCoordinator::run`] is a pure state machine. The clock and
//! the cluster mutations (freeze, resume, poll, commit) are injected
//! behind [`FailoverTransport`], so the whole flow is exercised
//! deterministically with a scripted fake — no clock, no network, no
//! engine dependency. The post-handover roles are returned in the
//! outcome ([`RoleAssignment`]) so a caller can assert that the new
//! primary advertises the new term and the old primary streams as a
//! replica (issue #833 criterion 3). Wiring the transport to the real
//! WAL frontier and the gRPC role-swap is left to the transport layer.

use std::time::Duration;

/// The replication role a node plays after a failover step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeRole {
    /// Accepts writes under `term`, streams WAL to replicas.
    Primary { term: u64 },
    /// Read-only, streams WAL from `primary_addr` under `term`.
    Replica { primary_addr: String, term: u64 },
}

/// A node participating in a failover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverNode {
    /// Stable node identifier (matches the replica registry id).
    pub id: String,
    /// Dial address other nodes use to reach this node.
    pub addr: String,
    /// Region/fault-domain identifier.
    pub region: String,
}

impl FailoverNode {
    pub fn new(id: impl Into<String>, addr: impl Into<String>, region: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            addr: addr.into(),
            region: region.into(),
        }
    }
}

/// How a failover should be executed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailoverMode {
    /// Zero-RPO coordinated handover. The target MUST reach the frozen
    /// frontier within `catch_up_deadline`; otherwise the handover
    /// aborts and writes resume on the old primary. No acknowledged
    /// write is ever lost.
    Coordinated { catch_up_deadline: Duration },
    /// Emergency handover. Tries to reach the frontier but completes
    /// within `timeout` regardless, surfacing the skipped catch-up.
    Force { timeout: Duration },
}

impl FailoverMode {
    /// Upper bound on how long the catch-up wait may run before the
    /// mode's terminal behaviour (abort vs. force) kicks in.
    fn deadline(self) -> Duration {
        match self {
            FailoverMode::Coordinated { catch_up_deadline } => catch_up_deadline,
            FailoverMode::Force { timeout } => timeout,
        }
    }

    fn is_force(self) -> bool {
        matches!(self, FailoverMode::Force { .. })
    }
}

/// A request to hand the primary role from `old_primary` to `target`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverRequest {
    /// The node currently serving as primary.
    pub old_primary: FailoverNode,
    /// The replica being promoted.
    pub target: FailoverNode,
    /// The replication term the cluster is serving *now*. The handover
    /// mints `current_term + 1`.
    pub current_term: u64,
    /// Last known acknowledged frontier of the target (from the replica
    /// registry). Lets the coordinator take a no-wait fast path when the
    /// target is already caught up at freeze time.
    pub target_frontier_hint: u64,
    /// Current primary-replica timeline ancestry. A successful handover
    /// forks this history at the target's reached LSN and returns the new
    /// history in [`FailoverOutcome::timeline_history`].
    pub timeline_history: reddb_file::TimelineHistory,
    /// Coordinated vs. forced execution.
    pub mode: FailoverMode,
}

impl FailoverRequest {
    /// The term the cluster serves *after* a successful handover.
    pub fn new_term(&self) -> u64 {
        self.current_term + 1
    }
}

/// Post-handover roles of the two nodes, used to assert that the new
/// primary advertises the new term and the old primary streams as a
/// replica (issue #833 criterion 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleAssignment {
    /// The promoted target — now primary under the new term.
    pub new_primary: NodeRole,
    /// The demoted old primary — now a replica of the new primary.
    pub old_primary: NodeRole,
}

impl RoleAssignment {
    fn swap(req: &FailoverRequest) -> Self {
        let new_term = req.new_term();
        Self {
            new_primary: NodeRole::Primary { term: new_term },
            old_primary: NodeRole::Replica {
                primary_addr: req.target.addr.clone(),
                term: new_term,
            },
        }
    }
}

/// The result of a completed handover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverOutcome {
    /// The term the new primary now serves.
    pub new_term: u64,
    /// The primary frontier frozen at the moment writes were paused —
    /// the catch-up target.
    pub frontier_lsn: u64,
    /// The target's acknowledged frontier at the moment the term was
    /// handed over. Equals `frontier_lsn` for a clean handover; may be
    /// below it for a forced one.
    pub reached_lsn: u64,
    /// `frontier_lsn - reached_lsn` — acknowledged-but-not-yet-replicated
    /// LSNs skipped by a forced handover. Always `0` for a clean one.
    pub skipped_lsn: u64,
    /// Whether the handover had to be forced past an un-caught-up target.
    pub forced: bool,
    /// How long the catch-up wait ran before the term was handed over.
    pub waited: Duration,
    /// Post-handover roles of the two nodes.
    pub roles: RoleAssignment,
    /// Timeline ancestry after the promoted target became primary.
    pub timeline_history: reddb_file::TimelineHistory,
}

impl FailoverOutcome {
    /// True when the target reached the full frontier — a true zero-RPO
    /// handover with nothing skipped.
    pub fn is_zero_rpo(&self) -> bool {
        self.skipped_lsn == 0
    }
}

/// Why a coordinated failover could not complete without losing writes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FailoverError {
    /// A coordinated handover aborted because the target could not reach
    /// the frozen frontier before the deadline. Writes have been resumed
    /// on the old primary; no acknowledged write was lost. Use
    /// [`FailoverMode::Force`] to hand over anyway.
    #[error(
        "coordinated failover aborted: target reached LSN {reached_lsn} of {frontier_lsn} \
                 after {waited:?}; writes resumed on the old primary, no write lost"
    )]
    CatchUpTimedOut {
        frontier_lsn: u64,
        reached_lsn: u64,
        waited: Duration,
    },
    /// The term/role swap was otherwise ready, but the timeline fork could
    /// not be represented safely. No handover is committed in this case.
    #[error("failover timeline history error: {0}")]
    TimelineHistory(String),
}

/// Cluster mutations and the clock the coordinator drives, injected so
/// the state machine stays pure and deterministically testable.
///
/// Implementors back these onto the real WAL frontier, the replica
/// registry, and the gRPC role-swap in production; tests back them onto
/// a scripted fake.
pub trait FailoverTransport {
    /// Pause writes on the current primary and return the frontier LSN
    /// (`current_lsn`) frozen at the instant writes stopped. After this
    /// returns, no new LSN is minted, so the returned value is a fixed
    /// catch-up target.
    fn freeze_primary(&mut self) -> u64;

    /// Resume writes on the old primary. Called only when a coordinated
    /// handover aborts, so the cluster keeps serving with no lost write.
    fn resume_primary(&mut self);

    /// Time elapsed since the failover began, so the coordinator can
    /// enforce the deadline without owning a clock.
    fn elapsed(&self) -> Duration;

    /// Block for one poll interval (clamped by the caller's remaining
    /// deadline in spirit), then return the target replica's current
    /// acknowledged (durable) frontier LSN.
    fn poll_target_frontier(&mut self) -> u64;

    /// Commit the role swap: stamp `new_term` on the target (promoting
    /// it to primary) and reconfigure the old primary to stream as a
    /// replica of the new primary under `new_term`.
    fn commit_handover(&mut self, new_term: u64);
}

/// The coordinated zero-RPO failover state machine.
pub struct FailoverCoordinator;

impl FailoverCoordinator {
    /// Execute the handover described by `req`, driving the cluster
    /// through `tx`.
    ///
    /// Returns `Ok(FailoverOutcome)` once the term has been handed over
    /// (cleanly, or forced past a lagging target). Returns
    /// `Err(FailoverError::CatchUpTimedOut)` only for a *coordinated*
    /// handover whose target never caught up — in which case writes have
    /// already been resumed on the old primary and nothing was committed
    /// on the target.
    pub fn run(
        req: &FailoverRequest,
        tx: &mut dyn FailoverTransport,
    ) -> Result<FailoverOutcome, FailoverError> {
        let frontier = tx.freeze_primary();
        if req.target_frontier_hint >= frontier {
            return Self::finish_handover(req, tx, frontier, frontier, false, Duration::ZERO);
        }

        let deadline = req.mode.deadline();
        let mut reached = req.target_frontier_hint;
        while tx.elapsed() < deadline {
            reached = tx.poll_target_frontier();
            if reached >= frontier {
                let waited = tx.elapsed();
                return Self::finish_handover(req, tx, frontier, reached, false, waited);
            }
        }

        let waited = tx.elapsed();
        if req.mode.is_force() {
            Self::finish_handover(req, tx, frontier, reached, true, waited)
        } else {
            tx.resume_primary();
            Err(FailoverError::CatchUpTimedOut {
                frontier_lsn: frontier,
                reached_lsn: reached,
                waited,
            })
        }
    }

    fn finish_handover(
        req: &FailoverRequest,
        tx: &mut dyn FailoverTransport,
        frontier_lsn: u64,
        reached_lsn: u64,
        forced: bool,
        waited: Duration,
    ) -> Result<FailoverOutcome, FailoverError> {
        let new_term = req.new_term();
        let timeline_history = Self::promoted_timeline_history(req, reached_lsn)?;
        tx.commit_handover(new_term);
        Ok(FailoverOutcome {
            new_term,
            frontier_lsn,
            reached_lsn,
            skipped_lsn: if forced {
                frontier_lsn.saturating_sub(reached_lsn)
            } else {
                0
            },
            forced,
            waited,
            roles: RoleAssignment::swap(req),
            timeline_history,
        })
    }

    fn promoted_timeline_history(
        req: &FailoverRequest,
        reached_lsn: u64,
    ) -> Result<reddb_file::TimelineHistory, FailoverError> {
        let parent = req
            .timeline_history
            .current()
            .unwrap_or_else(reddb_file::TimelineId::initial);
        let candidate = reddb_file::PromotionCandidate {
            replica_id: req.target.id.clone(),
            timeline: parent,
            received_lsn: reached_lsn,
            flushed_lsn: reached_lsn,
            applied_lsn: reached_lsn,
        };
        req.timeline_history
            .promotion_history(&candidate, parent.next(), crate::utils::now_unix_millis())
            .map_err(|err| FailoverError::TimelineHistory(err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FakeTransport {
        frontier: u64,
        readings: std::collections::VecDeque<u64>,
        stuck_at: u64,
        elapsed: Duration,
        tick: Duration,
        froze: bool,
        resumed: bool,
        committed_term: Option<u64>,
    }

    impl FakeTransport {
        fn new(frontier: u64, readings: &[u64]) -> Self {
            Self {
                frontier,
                stuck_at: readings.last().copied().unwrap_or(0),
                readings: readings.iter().copied().collect(),
                elapsed: Duration::ZERO,
                tick: Duration::from_millis(10),
                froze: false,
                resumed: false,
                committed_term: None,
            }
        }
    }

    impl FailoverTransport for FakeTransport {
        fn freeze_primary(&mut self) -> u64 {
            self.froze = true;
            self.frontier
        }
        fn resume_primary(&mut self) {
            self.resumed = true;
        }
        fn elapsed(&self) -> Duration {
            self.elapsed
        }
        fn poll_target_frontier(&mut self) -> u64 {
            self.elapsed += self.tick;
            self.readings.pop_front().unwrap_or(self.stuck_at)
        }
        fn commit_handover(&mut self, new_term: u64) {
            self.committed_term = Some(new_term);
        }
    }

    fn request(mode: FailoverMode, hint: u64) -> FailoverRequest {
        FailoverRequest {
            old_primary: FailoverNode::new("n1", "http://n1:55055", "us-east"),
            target: FailoverNode::new("n2", "http://n2:55055", "us-west"),
            current_term: 4,
            target_frontier_hint: hint,
            timeline_history: reddb_file::TimelineHistory::new(10),
            mode,
        }
    }

    #[test]
    fn fast_path_and_coordinated_catchup_handover_zero_rpo() {
        let mut tx = FakeTransport::new(100, &[]);
        let req = request(
            FailoverMode::Coordinated {
                catch_up_deadline: Duration::from_secs(5),
            },
            100,
        );
        let outcome = FailoverCoordinator::run(&req, &mut tx).expect("fast path");
        assert!(tx.froze && !tx.resumed && outcome.is_zero_rpo());
        assert_eq!(
            (tx.committed_term, outcome.waited, outcome.skipped_lsn),
            (Some(5), Duration::ZERO, 0)
        );
        assert_eq!(
            outcome.timeline_history.current(),
            Some(reddb_file::TimelineId(2))
        );
        assert_eq!(
            outcome
                .timeline_history
                .ancestor_lsn(reddb_file::TimelineId(2)),
            Some(100)
        );

        // Poll 60 -> 80 -> 100 completes on poll 3 (30ms).
        let mut tx = FakeTransport::new(100, &[60, 80, 100]);
        let req = request(
            FailoverMode::Coordinated {
                catch_up_deadline: Duration::from_secs(5),
            },
            50,
        );
        let outcome = FailoverCoordinator::run(&req, &mut tx).expect("catchup");
        assert!(!tx.resumed && outcome.is_zero_rpo());
        assert_eq!(
            (
                tx.committed_term,
                outcome.new_term,
                outcome.frontier_lsn,
                outcome.reached_lsn,
                outcome.waited
            ),
            (Some(5), 5, 100, 100, Duration::from_millis(30))
        );
        assert_eq!(outcome.roles.new_primary, NodeRole::Primary { term: 5 });
        assert_eq!(
            outcome.roles.old_primary,
            NodeRole::Replica {
                primary_addr: "http://n2:55055".to_string(),
                term: 5
            }
        );
    }

    #[test]
    fn coordinated_handover_appends_second_timeline_promotion() {
        let mut tx = FakeTransport::new(200, &[]);
        let mut req = request(
            FailoverMode::Coordinated {
                catch_up_deadline: Duration::from_secs(5),
            },
            200,
        );
        req.current_term = 5;
        req.timeline_history
            .fork(
                reddb_file::TimelineId(2),
                reddb_file::TimelineId(1),
                100,
                20,
                "promote replica-a",
            )
            .expect("seed previous promotion");

        let outcome = FailoverCoordinator::run(&req, &mut tx).expect("second handover");
        assert_eq!(outcome.new_term, 6);
        assert_eq!(
            outcome.timeline_history.current(),
            Some(reddb_file::TimelineId(3))
        );
        assert_eq!(
            outcome
                .timeline_history
                .ancestor_lsn(reddb_file::TimelineId(2)),
            Some(100)
        );
        assert_eq!(
            outcome
                .timeline_history
                .ancestor_lsn(reddb_file::TimelineId(3)),
            Some(200)
        );
        let chain = outcome
            .timeline_history
            .descendant_chain_from(reddb_file::TimelineId(1))
            .expect("chain");
        assert_eq!(
            chain.iter().map(|e| e.timeline).collect::<Vec<_>>(),
            vec![reddb_file::TimelineId(2), reddb_file::TimelineId(3)]
        );
    }

    #[test]
    fn coordinated_aborts_and_force_modes_surface_or_skip_gap() {
        // Coordinated stalls at 70 -> aborts and resumes old primary.
        let mut tx = FakeTransport::new(100, &[60, 65, 70]);
        let err = FailoverCoordinator::run(
            &request(
                FailoverMode::Coordinated {
                    catch_up_deadline: Duration::from_millis(50),
                },
                50,
            ),
            &mut tx,
        )
        .expect_err("must abort");
        assert!(tx.resumed && tx.committed_term.is_none());
        assert!(matches!(
            err,
            FailoverError::CatchUpTimedOut {
                frontier_lsn: 100,
                reached_lsn: 70,
                ..
            }
        ));

        // Force stalls at 70 -> hands over with skipped_lsn = 30.
        let mut tx = FakeTransport::new(100, &[60, 65, 70]);
        let outcome = FailoverCoordinator::run(
            &request(
                FailoverMode::Force {
                    timeout: Duration::from_millis(50),
                },
                50,
            ),
            &mut tx,
        )
        .expect("forced handover");
        assert!(!tx.resumed && outcome.forced && !outcome.is_zero_rpo());
        assert_eq!(
            (
                tx.committed_term,
                outcome.frontier_lsn,
                outcome.reached_lsn,
                outcome.skipped_lsn
            ),
            (Some(5), 100, 70, 30)
        );
        assert_eq!(
            outcome
                .timeline_history
                .ancestor_lsn(reddb_file::TimelineId(2)),
            Some(70)
        );
        assert!(outcome.waited <= Duration::from_millis(60));
        assert_eq!(outcome.roles.new_primary, NodeRole::Primary { term: 5 });

        // Force fast-path and force catch-up both skip nothing and are not marked forced.
        for (readings, timeout, hint) in [
            (&[][..], Duration::from_millis(50), 120),
            (&[90, 100][..], Duration::from_secs(5), 50),
        ] {
            let mut tx = FakeTransport::new(100, readings);
            let outcome =
                FailoverCoordinator::run(&request(FailoverMode::Force { timeout }, hint), &mut tx)
                    .expect("clean force handover");
            assert!(!outcome.forced && outcome.skipped_lsn == 0 && outcome.is_zero_rpo());
        }
    }
}
