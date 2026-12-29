use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reddb_server::replication::{
    randomized_election_timeout, ElectionCoordinator, ElectionOutcome, ElectionRequest,
    ElectionTransport, FileLastVoteStore, Member, RefusalReason, VoteDecision, VoteRequest, Voter,
};

const LONG: Duration = Duration::from_secs(60);

fn temp_cluster_dir(tag: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("reddb-test-election-e2e-{tag}-"))
        .tempdir()
        .expect("temp dir")
}

struct PeerState {
    path: std::path::PathBuf,
    watermark: u64,
    reachable: bool,
}

struct Cluster {
    #[allow(dead_code)]
    dir: std::path::PathBuf,
    members: Vec<Member>,
    peers: HashMap<String, PeerState>,
    elapsed: Arc<Mutex<Duration>>,
    tick: Duration,
    bumped: Vec<u64>,
    promoted: Option<u64>,
}

impl Cluster {
    fn new(dir: std::path::PathBuf, members: Vec<Member>, watermark: u64) -> Self {
        let peers = members
            .iter()
            .map(|m| {
                (
                    m.id.clone(),
                    PeerState {
                        path: dir.join(format!("{}.lastvote.json", m.id)),
                        watermark,
                        reachable: true,
                    },
                )
            })
            .collect();
        Self {
            dir,
            members,
            peers,
            elapsed: Arc::new(Mutex::new(Duration::ZERO)),
            tick: Duration::from_millis(10),
            bumped: Vec::new(),
            promoted: None,
        }
    }

    fn partition_away(&mut self, id: &str) {
        self.peers.get_mut(id).unwrap().reachable = false;
    }
}

impl ElectionTransport for Cluster {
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
        let voter = Voter::new(peer_id, FileLastVoteStore::new(&p.path));
        voter.consider(req, p.watermark).expect("durable store")
    }

    fn elapsed(&self) -> Duration {
        let mut e = self.elapsed.lock().unwrap();
        let now = *e;
        *e += self.tick;
        now
    }

    fn bump_term(&mut self, new_term: u64) {
        self.bumped.push(new_term);
    }

    fn promote(&mut self, new_term: u64) {
        self.promoted = Some(new_term);
    }
}

fn candidate(id: &str, current_term: u64, lsn: u64, watermark: u64) -> ElectionRequest {
    ElectionRequest {
        candidate: Member::data_voting(id),
        current_term,
        last_log_lsn: lsn,
        commit_watermark: watermark,
    }
}

#[test]
fn covering_replica_is_elected_by_majority_within_timeout() {
    let dir = temp_cluster_dir("elect");
    let members = vec![
        Member::data_voting("r1"),
        Member::data_voting("r2"),
        Member::data_voting("r3"),
    ];
    let mut cluster = Cluster::new(dir.path().to_path_buf(), members, 100);
    let req = candidate("r1", 4, 150, 100);

    let timeout =
        randomized_election_timeout(Duration::from_millis(150), Duration::from_millis(150), 7);
    let outcome = ElectionCoordinator::run(&req, &mut cluster, timeout);

    assert!(
        matches!(outcome, ElectionOutcome::Elected { term: 5, .. }),
        "got {outcome:?}",
    );
    assert_eq!(cluster.promoted, Some(5));
}

#[test]
fn candidate_below_watermark_cannot_win() {
    let dir = temp_cluster_dir("below");
    let members = vec![
        Member::data_voting("r1"),
        Member::data_voting("r2"),
        Member::data_voting("r3"),
    ];
    let mut cluster = Cluster::new(dir.path().to_path_buf(), members, 100);
    let req = candidate("r1", 4, 90, 100);

    let outcome = ElectionCoordinator::run(&req, &mut cluster, LONG);

    assert_eq!(outcome, ElectionOutcome::NotElectable);
    assert!(cluster.bumped.is_empty(), "no term burned");
    assert_eq!(cluster.promoted, None);
}

#[test]
fn restarted_voter_does_not_double_vote() {
    let dir = temp_cluster_dir("restart");
    let path = dir.path().join("r2.lastvote.json");

    {
        let voter = Voter::new("r2", FileLastVoteStore::new(&path));
        assert!(voter
            .consider(&VoteRequest::real("alpha", 5, 200), 100)
            .unwrap()
            .is_granted());
    }
    {
        let voter = Voter::new("r2", FileLastVoteStore::new(&path));
        assert_eq!(
            voter
                .consider(&VoteRequest::real("beta", 5, 200), 100)
                .unwrap(),
            VoteDecision::Refused(RefusalReason::AlreadyVoted {
                term: 5,
                voted_for: "alpha".to_string(),
            }),
        );
    }
}

#[test]
fn failed_probe_does_not_bump_term() {
    let dir = temp_cluster_dir("probe");
    let members = vec![
        Member::data_voting("r1"),
        Member::data_voting("r2"),
        Member::data_voting("r3"),
    ];
    let mut cluster = Cluster::new(dir.path().to_path_buf(), members, 100);
    cluster.partition_away("r2");
    cluster.partition_away("r3");
    let req = candidate("r1", 4, 150, 100);

    let outcome = ElectionCoordinator::run(&req, &mut cluster, LONG);

    assert!(
        matches!(outcome, ElectionOutcome::ProbeFailed { .. }),
        "got {outcome:?}"
    );
    assert!(
        cluster.bumped.is_empty(),
        "dry-run probe must not bump the term"
    );
}

#[test]
fn witness_completes_the_quorum() {
    let dir = temp_cluster_dir("witness");
    let members = vec![
        Member::data_voting("r1"),
        Member::data_voting("r2"),
        Member::witness("w1"),
    ];
    let mut cluster = Cluster::new(dir.path().to_path_buf(), members, 100);
    cluster.partition_away("r2");
    let req = candidate("r1", 4, 150, 100);

    let outcome = ElectionCoordinator::run(&req, &mut cluster, LONG);

    assert!(
        matches!(
            outcome,
            ElectionOutcome::Elected {
                term: 5,
                votes: 2,
                needed: 2
            }
        ),
        "witness vote should complete the majority, got {outcome:?}",
    );
}

#[test]
fn catching_up_replica_is_non_voting() {
    let dir = temp_cluster_dir("catchup");
    let members = vec![
        Member::data_voting("r1"),
        Member::data_voting("r2"),
        Member::data_catching_up("r3"),
    ];
    let mut cluster = Cluster::new(dir.path().to_path_buf(), members, 100);
    let req = candidate("r1", 4, 150, 100);

    let outcome = ElectionCoordinator::run(&req, &mut cluster, LONG);

    assert!(
        matches!(
            outcome,
            ElectionOutcome::Elected {
                term: 5,
                needed: 2,
                ..
            }
        ),
        "got {outcome:?}",
    );
}

#[test]
fn no_two_primaries_in_a_term_under_partition() {
    let dir = temp_cluster_dir("partition");
    let ids = ["a", "b", "c", "d", "e"];
    let members: Vec<Member> = ids.iter().map(|id| Member::data_voting(*id)).collect();

    let mut majority = Cluster::new(dir.path().to_path_buf(), members.clone(), 100);
    majority.partition_away("a");
    majority.partition_away("b");
    let c_outcome = ElectionCoordinator::run(&candidate("c", 4, 150, 100), &mut majority, LONG);
    assert!(
        matches!(
            c_outcome,
            ElectionOutcome::Elected {
                term: 5,
                votes: 3,
                needed: 3
            }
        ),
        "majority side elects c for term 5, got {c_outcome:?}",
    );
    assert_eq!(majority.promoted, Some(5));

    let mut minority = Cluster::new(dir.path().to_path_buf(), members, 100);
    minority.partition_away("c");
    minority.partition_away("d");
    minority.partition_away("e");
    let a_outcome = ElectionCoordinator::run(&candidate("a", 4, 150, 100), &mut minority, LONG);
    assert!(
        !matches!(a_outcome, ElectionOutcome::Elected { .. }),
        "minority side must not also elect a primary for term 5, got {a_outcome:?}",
    );
    assert_eq!(minority.promoted, None, "no second primary in term 5");

    let d_path = dir.path().join("d.lastvote.json");
    let d = Voter::new("d", FileLastVoteStore::new(&d_path));
    assert_eq!(
        d.consider(&VoteRequest::real("a", 5, 150), 100).unwrap(),
        VoteDecision::Refused(RefusalReason::AlreadyVoted {
            term: 5,
            voted_for: "c".to_string(),
        }),
    );
}
