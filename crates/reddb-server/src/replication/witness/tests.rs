//! Unit tests for the witness runtime profile (issue #836).

use super::*;
use crate::replication::election::{
    quorum_threshold, LastVote, MemoryLastVoteStore, RefusalReason, VotingState,
};

fn identity(subject: &str) -> NodeIdentity {
    NodeIdentity::from_certificate_subject(subject).expect("non-empty subject")
}

fn witness(subject: &str) -> WitnessSupervisor<MemoryLastVoteStore> {
    WitnessSupervisor::new(identity(subject), MemoryLastVoteStore::new())
}

#[test]
fn runtime_profile_and_witness_member_properties() {
    assert!(RuntimeProfile::Data.boots_data_plane() && !RuntimeProfile::Witness.boots_data_plane());
    assert!(RuntimeProfile::Data.boots_supervisor() && RuntimeProfile::Witness.boots_supervisor());
    assert_eq!(
        (
            RuntimeProfile::Data.member_kind(),
            RuntimeProfile::Witness.member_kind()
        ),
        (MemberKind::Data, MemberKind::Witness)
    );

    let id = identity("CN=node-7,O=reddb");
    let w = WitnessSupervisor::new(id.clone(), MemoryLastVoteStore::new());
    assert_eq!(
        (w.profile(), w.boots_data_plane(), w.identity()),
        (RuntimeProfile::Witness, false, &id)
    );
    let m = w.member();
    assert_eq!(
        (m.id.as_str(), m.kind, m.state),
        (
            "CN=node-7,O=reddb",
            MemberKind::Witness,
            VotingState::Voting
        )
    );
    assert!(m.is_voter() && !m.is_electable());

    let members = vec![
        Member::data_voting("CN=data-a"),
        Member::data_voting("CN=data-b"),
        m,
    ];
    assert_eq!(quorum_threshold(&members), 2);
}

#[test]
fn witness_applies_watermark_no_double_vote_probe_and_seeded_store_rules() {
    let w = witness("CN=witness-1");
    assert_eq!(
        w.consider_vote(&VoteRequest::real("CN=data-a", 5, 150), 100)
            .unwrap(),
        VoteDecision::Granted
    );
    assert_eq!(w.current_term().unwrap(), 5);

    let w = witness("CN=witness-1");
    assert_eq!(
        w.consider_vote(&VoteRequest::real("CN=data-a", 5, 90), 100)
            .unwrap(),
        VoteDecision::Refused(RefusalReason::WatermarkNotCovered {
            candidate_lsn: 90,
            watermark: 100
        })
    );

    let w = witness("CN=witness-1");
    assert!(w
        .consider_vote(&VoteRequest::real("CN=data-a", 7, 200), 100)
        .unwrap()
        .is_granted());
    assert_eq!(
        w.consider_vote(&VoteRequest::real("CN=data-b", 7, 200), 100)
            .unwrap(),
        VoteDecision::Refused(RefusalReason::AlreadyVoted {
            term: 7,
            voted_for: "CN=data-a".into()
        })
    );

    let w = witness("CN=witness-1");
    assert!(w
        .consider_vote(&VoteRequest::probe("CN=data-a", 9, 200), 100)
        .unwrap()
        .is_granted());
    assert_eq!(w.current_term().unwrap(), 0);

    let seeded = WitnessSupervisor::new(
        identity("CN=witness-1"),
        MemoryLastVoteStore::seeded(LastVote {
            term: 4,
            voted_for: Some("CN=data-a".into()),
        }),
    );
    assert_eq!(seeded.current_term().unwrap(), 4);
}

#[test]
fn durable_witness_does_not_double_vote_across_restart() {
    let dir = std::env::temp_dir().join(format!(
        "reddb-witness-{}-{}",
        std::process::id(),
        crate::utils::now_unix_nanos()
    ));
    let path = dir.join("witness.lastvote.json");
    let id = identity("CN=witness-1");
    assert!(WitnessSupervisor::with_durable_store(id.clone(), &path)
        .consider_vote(&VoteRequest::real("CN=data-a", 7, 200), 100)
        .unwrap()
        .is_granted());
    assert_eq!(
        WitnessSupervisor::with_durable_store(id, &path)
            .consider_vote(&VoteRequest::real("CN=data-b", 7, 200), 100)
            .unwrap(),
        VoteDecision::Refused(RefusalReason::AlreadyVoted {
            term: 7,
            voted_for: "CN=data-a".into()
        })
    );
    let _ = std::fs::remove_dir_all(&dir);
}
