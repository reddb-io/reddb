//! Layout-authority assertions for the native-artifact payload codecs relocated
//! from `reddb-server` into `reddb-file` under PRD #1050 / ADR 0046:
//! `HNSW`, `IVF1`, `RDGA`, `RDFT`, `RDDP`, and `RTBL`.

use crate::common::*;

#[test]
fn reddb_file_owns_native_artifact_codecs() {
    for (rel, required) in [
        (
            "crates/reddb-file/src/vector_hnsw_index.rs",
            &[
                "pub const HNSW_INDEX_MAGIC",
                "pub const HNSW_INDEX_VERSION_V1",
                "pub struct HnswIndexFrame",
                "pub struct HnswNodeFrame",
                "pub fn encode_hnsw_index_frame",
                "pub fn decode_hnsw_index_frame",
                "b\"HNSW\"",
            ][..],
        ),
        (
            "crates/reddb-file/src/vector_ivf_index.rs",
            &[
                "pub const IVF_INDEX_MAGIC",
                "pub struct IvfIndexFrame",
                "pub struct IvfListFrame",
                "pub fn encode_ivf_index_frame",
                "pub fn decode_ivf_index_frame",
                "b\"IVF1\"",
            ][..],
        ),
        (
            "crates/reddb-file/src/native_index_artifact.rs",
            &[
                "pub const NATIVE_GRAPH_ADJACENCY_MAGIC",
                "pub const NATIVE_FULLTEXT_MAGIC",
                "pub const NATIVE_DOC_PATHVALUE_MAGIC",
                "pub fn encode_native_graph_adjacency_frame",
                "pub fn decode_native_graph_adjacency_frame",
                "pub fn encode_native_fulltext_frame",
                "pub fn decode_native_fulltext_frame",
                "pub fn encode_native_doc_pathvalue_frame",
                "pub fn decode_native_doc_pathvalue_frame",
                "b\"RDGA\"",
                "b\"RDFT\"",
                "b\"RDDP\"",
                "pub entity_id: u64",
            ][..],
        ),
        (
            "crates/reddb-file/src/table_def.rs",
            &[
                "pub const TABLE_DEF_MAGIC",
                "pub fn encode_table_def",
                "pub fn decode_table_def",
                "b\"RTBL\"",
            ][..],
        ),
    ] {
        assert_contains_all(&read_rel(rel), required, rel);
    }

    let table = read_rel("crates/reddb-file/src/table_def.rs");
    for logical_name in ["TableDef", "ColumnDef", "IndexDef", "Constraint"] {
        let forbidden = format!("pub struct {logical_name}Frame");
        assert!(
            !table.contains(&forbidden),
            "reddb-file must codec the keystone {logical_name} directly"
        );
    }
}

#[test]
fn server_does_not_redeclare_native_artifact_payload_formats() {
    let hnsw = read_non_test("crates/reddb-server/src/storage/engine/hnsw.rs");
    let ivf = read_non_test("crates/reddb-server/src/storage/engine/ivf.rs");
    let impl_access =
        read_non_test("crates/reddb-server/src/storage/unified/devx/reddb/impl_access.rs");
    let table = read_non_test("crates/reddb-types/src/table.rs");
    let catalog = read_rel("crates/reddb-engine/src/catalog/codec.rs");

    assert_forbids_all(
        &hnsw,
        &["extend_from_slice(b\"HNSW\")", "&bytes[0..4] != b\"HNSW\""],
        "hnsw.rs",
    );
    assert_forbids_all(
        &ivf,
        &["extend_from_slice(b\"IVF1\")", "&bytes[0..4] != b\"IVF1\""],
        "ivf.rs",
    );
    assert_forbids_all(
        &impl_access,
        &[
            "extend_from_slice(b\"RDGA\")",
            "extend_from_slice(b\"RDFT\")",
            "extend_from_slice(b\"RDDP\")",
            "!= b\"RDGA\"",
            "!= b\"RDFT\"",
            "!= b\"RDDP\"",
        ],
        "impl_access.rs",
    );
    assert_forbids_all(
        &table,
        &["extend_from_slice(b\"RTBL\")", "!= b\"RTBL\""],
        "reddb-types table.rs",
    );

    assert_contains_all(
        &hnsw,
        &[
            "reddb_file::encode_hnsw_index_frame",
            "reddb_file::decode_hnsw_index_frame",
        ],
        "hnsw.rs",
    );
    assert_contains_all(
        &ivf,
        &[
            "reddb_file::encode_ivf_index_frame",
            "reddb_file::decode_ivf_index_frame",
        ],
        "ivf.rs",
    );
    assert_contains_all(
        &impl_access,
        &[
            "reddb_file::encode_native_graph_adjacency_frame",
            "reddb_file::decode_native_graph_adjacency_frame",
            "reddb_file::encode_native_fulltext_frame",
            "reddb_file::decode_native_fulltext_frame",
            "reddb_file::encode_native_doc_pathvalue_frame",
            "reddb_file::decode_native_doc_pathvalue_frame",
        ],
        "impl_access.rs",
    );
    assert_not_exists(
        "crates/reddb-server/src/storage/schema/table.rs",
        "the retired storage/schema/table.rs shim must not come back",
    );
    assert_contains_all(
        &catalog,
        &[
            "reddb_file::encode_table_def",
            "reddb_file::decode_table_def",
        ],
        "catalog/codec.rs",
    );
}
