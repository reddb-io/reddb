use crate::common::*;

#[test]
fn context_declares_file_and_protocol_authority_boundary() {
    assert_contains_all(
        &read_rel(".red/context/persistence.md"),
        &[
            "File/protocol ownership boundary",
            "ADR 0046",
            "`reddb-file` is the authority for file contracts",
            "names, paths, sidecars, manifests, superblocks, WAL artifacts, checkpoint artifacts, and recovery metadata",
            "`reddb-wire` is the authority for communication contracts",
            "frames, codecs, payloads, topology, connection strings, sanitizers, and replication wire messages",
            "`reddb-server` orchestrates runtime, SQL, auth, storage engine policy",
            "must not introduce new persistent file formats or protocol payload formats directly",
        ],
        "persistence context must declare ownership boundary",
    );
}

#[test]
fn replication_slot_contract_lives_only_in_reddb_file() {
    assert_contains_all(
        &read_rel("crates/reddb-file/src/primary_replica/slots.rs"),
        &["pub struct ReplicationSlot"],
        "reddb-file should own ReplicationSlot",
    );
    let forbidden = [
        "pub struct ReplicationSlot",
        "struct ReplicationSlot",
        "pub enum ReplicationSlot",
        "enum ReplicationSlot",
        "type ReplicationSlot",
    ];
    for path in rust_files_under(&repo_root().join("crates/reddb-server/src")) {
        assert_forbids_all(
            &read(&path),
            &forbidden,
            &format!("{} must use reddb_file::ReplicationSlot", path.display()),
        );
    }
}
