//! Unit tests for the election consensus core (issue #834).

use super::*;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

struct TempDirGuard(std::path::PathBuf);

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        Self(std::env::temp_dir().join(format!(
            "reddb-lastvote-{tag}-{}-{}",
            std::process::id(),
            crate::utils::now_unix_nanos()
        )))
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn voters(ids: &[&str]) -> Vec<Member> {
    ids.iter().map(|id| Member::data_voting(*id)).collect()
}

// ===============================================================
// Voter-side vote rule & durable last-vote
// ===============================================================

#[test]
fn voter_watermark_term_double_vote_and_probe_rules() {
    // Watermark uncovered refused; covered granted; watermark checked before newer term.
    let v = Voter::new("v", MemoryLastVoteStore::new());
    assert_eq!(
        v.consider(&VoteRequest::real("cand", 5, 90), 100).unwrap(),
        VoteDecision::Refused(RefusalReason::WatermarkNotCovered {
            candidate_lsn: 90,
            watermark: 100,
        })
    );
    assert_eq!(
        v.consider(&VoteRequest::real("cand", 5, 120), 100).unwrap(),
        VoteDecision::Granted
    );
    assert!(matches!(
        Voter::new("v", MemoryLastVoteStore::new())
            .consider(&VoteRequest::real("cand", 9999, 10), 100)
            .unwrap(),
        VoteDecision::Refused(RefusalReason::WatermarkNotCovered { .. })
    ));

    // Same-term: idempotent re-ask granted, competing candidate refused, higher term clears vote.
    let v = Voter::new("v", MemoryLastVoteStore::new());
    assert_eq!(
        v.consider(&VoteRequest::real("a", 7, 200), 100).unwrap(),
        VoteDecision::Granted
    );
    assert!(v
        .consider(&VoteRequest::real("a", 7, 200), 100)
        .unwrap()
        .is_granted());
    assert_eq!(
        v.consider(&VoteRequest::real("b", 7, 200), 100).unwrap(),
        VoteDecision::Refused(RefusalReason::AlreadyVoted {
            term: 7,
            voted_for: "a".to_string(),
        })
    );
    assert!(v
        .consider(&VoteRequest::real("b", 8, 200), 100)
        .unwrap()
        .is_granted());
    assert_eq!(v.current_term().unwrap(), 8);

    // Stale term refused.
    let seeded = Voter::new(
        "v",
        MemoryLastVoteStore::seeded(LastVote {
            term: 10,
            voted_for: Some("x".to_string()),
        }),
    );
    assert_eq!(
        seeded
            .consider(&VoteRequest::real("old", 6, 200), 100)
            .unwrap(),
        VoteDecision::Refused(RefusalReason::StaleTerm {
            candidate_term: 6,
            voter_term: 10,
        })
    );

    // Dry-run probe does not persist or advance term, leaving term 7 open to another candidate.
    let probe_v = Voter::new("v", MemoryLastVoteStore::new());
    assert!(probe_v
        .consider(&VoteRequest::probe("a", 7, 200), 100)
        .unwrap()
        .is_granted());
    assert_eq!(probe_v.current_term().unwrap(), 0);
    assert!(probe_v
        .consider(&VoteRequest::real("b", 7, 200), 100)
        .unwrap()
        .is_granted());
}

#[test]
fn file_store_round_trips_and_prevents_double_vote_across_restart() {
    let dir = TempDirGuard::new("roundtrip");
    let path = dir.0.join("node.lastvote.json");
    let store = FileLastVoteStore::new(&path);
    assert_eq!(store.load().unwrap(), LastVote::default());

    let expected = LastVote {
        term: 12,
        voted_for: Some("cand-7".to_string()),
    };
    store.persist(&expected).unwrap();
    assert_eq!(FileLastVoteStore::new(&path).load().unwrap(), expected);

    // Restarted voter must still refuse a second candidate in the persisted term.
    let restart_dir = TempDirGuard::new("restart");
    let restart_path = restart_dir.0.join("node.lastvote.json");
    assert!(Voter::new("v", FileLastVoteStore::new(&restart_path))
        .consider(&VoteRequest::real("a", 7, 200), 100)
        .unwrap()
        .is_granted());
    assert_eq!(
        Voter::new("v", FileLastVoteStore::new(&restart_path))
            .consider(&VoteRequest::real("b", 7, 200), 100)
            .unwrap(),
        VoteDecision::Refused(RefusalReason::AlreadyVoted {
            term: 7,
            voted_for: "a".to_string(),
        })
    );
}

// ===============================================================
// Membership / quorum threshold / randomized timeout
// ===============================================================

#[test]
fn quorum_threshold_electability_and_randomized_timeout() {
    assert_eq!(quorum_threshold(&voters(&["a", "b", "c"])), 2);
    assert_eq!(
        quorum_threshold(&[
            Member::data_voting("a"),
            Member::data_voting("b"),
            Member::witness("w"),
        ]),
        2
    );
    assert_eq!(
        quorum_threshold(&[
            Member::data_voting("a"),
            Member::data_voting("b"),
            Member::data_voting("c"),
            Member::data_catching_up("d"),
        ]),
        2,
        "3 voters, not 4"
    );

    assert!(Member::data_voting("a").is_electable());
    assert!(
        !Member::witness("w").is_electable(),
        "witness holds no data"
    );
    assert!(
        !Member::data_catching_up("d").is_electable(),
        "catch-up replica is not healthy"
    );

    let (base, jitter) = (Duration::from_millis(150), Duration::from_millis(150));
    for seed in 0..1000u64 {
        let t = randomized_election_timeout(base, jitter, seed);
        assert!(t >= base && t < base + jitter);
    }
    assert_ne!(
        randomized_election_timeout(base, jitter, 10),
        randomized_election_timeout(base, jitter, 11)
    );
    assert_eq!(randomized_election_timeout(base, Duration::ZERO, 999), base);
}

// ===============================================================
// Cluster harness for the candidate-side coordinator
// ===============================================================

struct PeerState {
    store: Rc<MemoryLastVoteStore>,
    watermark: u64,
    reachable: bool,
}

struct RcStore(Rc<MemoryLastVoteStore>);

impl LastVoteStore for RcStore {
    fn load(&self) -> Result<LastVote, LastVoteError> {
        self.0.load()
    }
    fn persist(&self, vote: &LastVote) -> Result<(), LastVoteError> {
        self.0.persist(vote)
    }
}

struct ClusterTransport {
    members: Vec<Member>,
    peers: HashMap<String, PeerState>,
    elapsed_steps: Rc<RefCell<Duration>>,
    tick: Duration,
    bumped_term: Option<u64>,
    promoted_term: Option<u64>,
}

impl ClusterTransport {
    fn new(members: Vec<Member>, watermark: u64) -> Self {
        let peers = members
            .iter()
            .map(|m| {
                (
                    m.id.clone(),
                    PeerState {
                        store: Rc::new(MemoryLastVoteStore::new()),
                        watermark,
                        reachable: true,
                    },
                )
            })
            .collect();
        Self {
            members,
            peers,
            elapsed_steps: Rc::new(RefCell::new(Duration::ZERO)),
            tick: Duration::from_millis(10),
            bumped_term: None,
            promoted_term: None,
        }
    }

    fn partition_many(&mut self, peer_ids: &[&str]) {
        for peer_id in peer_ids {
            if let Some(p) = self.peers.get_mut(*peer_id) {
                p.reachable = false;
            }
        }
    }

    fn share_stores(&mut self, stores: &HashMap<&str, Rc<MemoryLastVoteStore>>) {
        for (peer_id, store) in stores {
            if let Some(p) = self.peers.get_mut(*peer_id) {
                p.store = Rc::clone(store);
            }
        }
    }
}

impl ElectionTransport for ClusterTransport {
    fn members(&self) -> Vec<Member> {
        self.members.clone()
    }

    fn request_vote(&mut self, peer_id: &str, req: &VoteRequest) -> VoteDecision {
        let p = self.peers.get(peer_id).expect("known peer");
        if !p.reachable {
            return VoteDecision::Refused(RefusalReason::StaleTerm {
                candidate_term: req.term,
                voter_term: u64::MAX,
            });
        }
        Voter::new("peer", RcStore(Rc::clone(&p.store)))
            .consider(req, p.watermark)
            .expect("memory store infallible")
    }

    fn elapsed(&self) -> Duration {
        let mut e = self.elapsed_steps.borrow_mut();
        let now = *e;
        *e += self.tick;
        now
    }

    fn bump_term(&mut self, new_term: u64) {
        self.bumped_term = Some(new_term);
    }

    fn promote(&mut self, new_term: u64) {
        self.promoted_term = Some(new_term);
    }
}

fn candidate_request(id: &str, current_term: u64, lsn: u64, watermark: u64) -> ElectionRequest {
    ElectionRequest {
        candidate: Member::data_voting(id),
        current_term,
        last_log_lsn: lsn,
        commit_watermark: watermark,
    }
}

const LONG: Duration = Duration::from_secs(60);

fn run_election(
    members: Vec<Member>,
    voter_watermark: u64,
    partitioned: &[&str],
    req: &ElectionRequest,
    timeout: Duration,
) -> (ElectionOutcome, ClusterTransport) {
    let mut tx = ClusterTransport::new(members, voter_watermark);
    tx.partition_many(partitioned);
    let outcome = ElectionCoordinator::run(req, &mut tx, timeout);
    (outcome, tx)
}

// ===============================================================
// Candidate-side coordinator
// ===============================================================

#[test]
fn coordinator_outcomes_cover_majority_watermark_witness_catchup_and_probe() {
    // 1. Covering candidate elected by majority; term bumped and promoted.
    let (outcome, tx) = run_election(
        voters(&["a", "b", "c"]),
        100,
        &[],
        &candidate_request("a", 4, 150, 100),
        LONG,
    );
    assert_eq!(
        outcome,
        ElectionOutcome::Elected {
            term: 5,
            votes: 2,
            needed: 2
        }
    );
    assert_eq!((tx.bumped_term, tx.promoted_term), (Some(5), Some(5)));

    // 2. Candidate below its own watermark is not electable; no term bump.
    let (outcome, tx) = run_election(
        voters(&["a", "b", "c"]),
        100,
        &[],
        &candidate_request("a", 4, 80, 100),
        LONG,
    );
    assert_eq!(outcome, ElectionOutcome::NotElectable);
    assert_eq!((tx.bumped_term, tx.promoted_term), (None, None));

    // 3. Voters holding a higher watermark refuse lagging candidate; probe fails without bump.
    let (outcome, tx) = run_election(
        voters(&["a", "b", "c"]),
        500,
        &[],
        &candidate_request("a", 4, 120, 100),
        LONG,
    );
    assert_eq!(
        outcome,
        ElectionOutcome::ProbeFailed {
            votes: 1,
            needed: 2
        }
    );
    assert_eq!(tx.bumped_term, None);

    // 4. Failed dry-run probe on minority side of 5-node partition does not bump term or promote.
    let (outcome, tx) = run_election(
        voters(&["a", "b", "c", "d", "e"]),
        100,
        &["c", "d", "e"],
        &candidate_request("a", 4, 150, 100),
        LONG,
    );
    assert_eq!(
        outcome,
        ElectionOutcome::ProbeFailed {
            votes: 2,
            needed: 3
        }
    );
    assert_eq!((tx.bumped_term, tx.promoted_term), (None, None));

    // 5. Witness vote counts toward majority when the other data peer is partitioned away.
    let (outcome, _) = run_election(
        vec![
            Member::data_voting("a"),
            Member::data_voting("b"),
            Member::witness("w"),
        ],
        100,
        &["b"],
        &candidate_request("a", 4, 150, 100),
        LONG,
    );
    assert_eq!(
        outcome,
        ElectionOutcome::Elected {
            term: 5,
            votes: 2,
            needed: 2
        }
    );

    // 6. Catching-up replica neither votes nor enlarges quorum.
    let (outcome, _) = run_election(
        vec![
            Member::data_voting("a"),
            Member::data_voting("b"),
            Member::data_catching_up("c"),
        ],
        100,
        &[],
        &candidate_request("a", 4, 150, 100),
        LONG,
    );
    assert_eq!(
        outcome,
        ElectionOutcome::Elected {
            term: 5,
            votes: 2,
            needed: 2
        }
    );

    // 7. Tiny timeout trips mid-collection without bumping term.
    let (outcome, tx) = run_election(
        voters(&["a", "b", "c"]),
        100,
        &["b", "c"],
        &candidate_request("a", 4, 150, 100),
        Duration::from_millis(5),
    );
    assert!(matches!(
        outcome,
        ElectionOutcome::TimedOut { needed: 2, .. }
    ));
    assert_eq!(tx.bumped_term, None);
}

// ===============================================================
// No two primaries in a term — partition proof
// ===============================================================

#[test]
fn partition_majority_candidate_wins_and_minority_cannot_take_same_term() {
    let ids = ["a", "b", "c", "d", "e"];
    let members = voters(&ids);
    let stores: HashMap<&str, Rc<MemoryLastVoteStore>> = ids
        .iter()
        .map(|id| (*id, Rc::new(MemoryLastVoteStore::new())))
        .collect();

    // Majority side: c reaches {c, d, e} and wins term 5.
    let mut majority = ClusterTransport::new(members.clone(), 100);
    majority.share_stores(&stores);
    majority.partition_many(&["a", "b"]);
    assert_eq!(
        ElectionCoordinator::run(&candidate_request("c", 4, 150, 100), &mut majority, LONG),
        ElectionOutcome::Elected {
            term: 5,
            votes: 3,
            needed: 3
        }
    );
    assert_eq!(majority.promoted_term, Some(5));

    // Minority side: a reaches only {a, b} for the same term and cannot win.
    let mut minority = ClusterTransport::new(members, 100);
    minority.share_stores(&stores);
    minority.partition_many(&["c", "d", "e"]);
    let a_outcome =
        ElectionCoordinator::run(&candidate_request("a", 4, 150, 100), &mut minority, LONG);
    assert!(!a_outcome.is_elected(), "got {a_outcome:?}");
    assert_eq!(minority.promoted_term, None);

    // Durable barrier: voter d already persisted term-5 vote for c and refuses a.
    let shared_voter = Voter::new("d", RcStore(Rc::clone(&stores["d"])));
    assert_eq!(
        shared_voter
            .consider(&VoteRequest::real("a", 5, 150), 100)
            .unwrap(),
        VoteDecision::Refused(RefusalReason::AlreadyVoted {
            term: 5,
            voted_for: "c".to_string(),
        })
    );
}
