use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reddb_server::cluster::NodeIdentity;
use reddb_server::replication::election::MemoryLastVoteStore;
use reddb_server::replication::{
    randomized_election_timeout, ElectionCoordinator, ElectionOutcome, ElectionRequest,
    ElectionTransport, FileLastVoteStore, Member, RefusalReason, RuntimeProfile, VoteDecision,
    VoteRequest, Voter, WitnessSupervisor,
};

const LONG: Duration = Duration::from_secs(60);

const DATA_A: &str = "CN=data-a,O=reddb";
const DATA_B: &str = "CN=data-b,O=reddb";
const WITNESS: &str = "CN=witness-1,O=reddb";

fn identity(subject: &str) -> NodeIdentity {
    NodeIdentity::from_certificate_subject(subject).expect("non-empty subject")
}

fn temp_dir(tag: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("reddb-test-witness-e2e-{tag}-"))
        .tempdir()
        .expect("temp dir")
}

struct WitnessCluster {
    #[allow(dead_code)]
    dir: std::path::PathBuf,
    members: Vec<Member>,
    data: HashMap<String, (std::path::PathBuf, bool)>,
    witness: WitnessSupervisor<MemoryLastVoteStore>,
    witness_reachable: bool,
    watermark: u64,
    elapsed: Arc<Mutex<Duration>>,
    tick: Duration,
    bumped: Vec<u64>,
    promoted: Option<u64>,
}

impl WitnessCluster {
    fn new(dir: std::path::PathBuf, watermark: u64) -> Self {
        let members = vec![
            Member::data_voting(DATA_A),
            Member::data_voting(DATA_B),
            Member::witness(WITNESS),
        ];
        let mut data = HashMap::new();
        for id in [DATA_A, DATA_B] {
            data.insert(
                id.to_string(),
                (dir.join(format!("{id}.lastvote.json")), true),
            );
        }
        let witness = WitnessSupervisor::new(identity(WITNESS), MemoryLastVoteStore::new());
        Self {
            dir,
            members,
            data,
            witness,
            witness_reachable: true,
            watermark,
            elapsed: Arc::new(Mutex::new(Duration::ZERO)),
            tick: Duration::from_millis(10),
            bumped: Vec::new(),
            promoted: None,
        }
    }

    fn kill(&mut self, id: &str) {
        if id == WITNESS {
            self.witness_reachable = false;
        } else if let Some(entry) = self.data.get_mut(id) {
            entry.1 = false;
        }
    }
}

impl ElectionTransport for WitnessCluster {
    fn members(&self) -> Vec<Member> {
        self.members.clone()
    }

    fn request_vote(&mut self, peer_id: &str, req: &VoteRequest) -> VoteDecision {
        if peer_id == self.witness.member().id {
            if !self.witness_reachable {
                return unreachable_refusal(req);
            }
            return self
                .witness
                .consider_vote(req, self.watermark)
                .expect("memory store infallible");
        }
        let (path, reachable) = self.data.get(peer_id).expect("known data peer");
        if !reachable {
            return unreachable_refusal(req);
        }
        let voter = Voter::new(peer_id, FileLastVoteStore::new(path));
        voter.consider(req, self.watermark).expect("durable store")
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

fn unreachable_refusal(req: &VoteRequest) -> VoteDecision {
    VoteDecision::Refused(RefusalReason::StaleTerm {
        candidate_term: req.term,
        voter_term: u64::MAX,
    })
}

fn surviving_candidate(id: &str, current_term: u64, lsn: u64, watermark: u64) -> ElectionRequest {
    ElectionRequest {
        candidate: Member::data_voting(id),
        current_term,
        last_log_lsn: lsn,
        commit_watermark: watermark,
    }
}

#[test]
fn two_data_plus_witness_elects_surviving_node_on_primary_loss() {
    let dir = temp_dir("failover");
    let mut cluster = WitnessCluster::new(dir.path().to_path_buf(), 100);

    cluster.kill(DATA_A);
    let req = surviving_candidate(DATA_B, 4, 150, 100);

    let timeout =
        randomized_election_timeout(Duration::from_millis(150), Duration::from_millis(150), 3);
    let outcome = ElectionCoordinator::run(&req, &mut cluster, timeout);

    assert_eq!(
        outcome,
        ElectionOutcome::Elected {
            term: 5,
            votes: 2,
            needed: 2,
        },
        "the witness vote completes the majority after primary loss",
    );
    assert_eq!(
        cluster.promoted,
        Some(5),
        "the surviving data node is promoted"
    );
    assert_eq!(
        cluster.bumped,
        vec![5],
        "the real election bumped exactly one term"
    );
}

#[test]
fn witness_holds_no_data_and_is_never_electable() {
    let witness = WitnessSupervisor::new(identity(WITNESS), MemoryLastVoteStore::new());
    assert_eq!(witness.profile(), RuntimeProfile::Witness);
    assert!(!witness.boots_data_plane(), "a witness boots no data plane");
    assert!(
        !witness.member().is_electable(),
        "a witness can never be promoted to primary",
    );
    assert!(witness.member().is_voter());
    assert_eq!(witness.identity(), &identity(WITNESS));
}

#[test]
fn two_data_alone_cannot_elect_when_the_witness_is_also_down() {
    let dir = temp_dir("no-witness");
    let mut cluster = WitnessCluster::new(dir.path().to_path_buf(), 100);

    cluster.kill(DATA_A);
    cluster.kill(WITNESS);
    let req = surviving_candidate(DATA_B, 4, 150, 100);

    let outcome = ElectionCoordinator::run(&req, &mut cluster, LONG);

    assert!(
        matches!(
            outcome,
            ElectionOutcome::ProbeFailed {
                votes: 1,
                needed: 2
            }
        ),
        "no majority without the witness, got {outcome:?}",
    );
    assert!(cluster.bumped.is_empty(), "a failed probe burns no term");
    assert_eq!(cluster.promoted, None, "no minority primary");
}

#[test]
fn witness_vote_is_durable_across_restart() {
    let dir = temp_dir("durable");
    let path = dir.path().join("witness.lastvote.json");
    let id = identity(WITNESS);

    {
        let witness = WitnessSupervisor::with_durable_store(id.clone(), &path);
        assert!(witness
            .consider_vote(&VoteRequest::real(DATA_B, 5, 150), 100)
            .unwrap()
            .is_granted());
    }
    {
        let witness = WitnessSupervisor::with_durable_store(id, &path);
        assert_eq!(
            witness
                .consider_vote(&VoteRequest::real(DATA_A, 5, 150), 100)
                .unwrap(),
            VoteDecision::Refused(RefusalReason::AlreadyVoted {
                term: 5,
                voted_for: DATA_B.to_string(),
            }),
        );
    }
}
