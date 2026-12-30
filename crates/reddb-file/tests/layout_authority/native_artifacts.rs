use crate::common::*;

#[test]
fn reddb_file_owns_native_artifact_codecs() {
    let root = repo_root();

    let hnsw = read(root.join("crates/reddb-file/src/vector_hnsw_index.rs"));
    for required in [
        "pub const HNSW_INDEX_MAGIC",
        "pub const HNSW_INDEX_VERSION_V1",
        "pub struct HnswIndexFrame",
        "pub struct HnswNodeFrame",
        "pub fn encode_hnsw_index_frame",
        "pub fn decode_hnsw_index_frame",
        "b\"HNSW\"",
    ] {
        assert!(hnsw.contains(required));
    }

    let ivf = read(root.join("crates/reddb-file/src/vector_ivf_index.rs"));
    for required in [
        "pub const IVF_INDEX_MAGIC",
        "pub struct IvfIndexFrame",
        "pub struct IvfListFrame",
        "pub fn encode_ivf_index_frame",
        "pub fn decode_ivf_index_frame",
        "b\"IVF1\"",
    ] {
        assert!(ivf.contains(required));
    }

    let native = read(root.join("crates/reddb-file/src/native_index_artifact.rs"));
    for required in [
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
    ] {
        assert!(native.contains(required));
    }

    let table = read(root.join("crates/reddb-file/src/table_def.rs"));
    for required in [
        "pub const TABLE_DEF_MAGIC",
        "pub fn encode_table_def",
        "pub fn decode_table_def",
        "b\"RTBL\"",
    ] {
        assert!(table.contains(required));
    }
    for logical_name in ["TableDef", "ColumnDef", "IndexDef", "Constraint"] {
        let forbidden = format!("pub struct {logical_name}{}", "Frame");
        assert!(!table.contains(&forbidden));
    }
}

#[test]
fn server_does_not_redeclare_native_artifact_payload_formats() {
    let root = repo_root();

    let hnsw = read(root.join("crates/reddb-server/src/storage/engine/hnsw.rs"));
    let ivf = read(root.join("crates/reddb-server/src/storage/engine/ivf.rs"));
    let impl_access =
        read(root.join("crates/reddb-server/src/storage/unified/devx/reddb/impl_access.rs"));
    let table = read(root.join("crates/reddb-types/src/table.rs"));
    let catalog = read(root.join("crates/reddb-engine/src/catalog/codec.rs"));

    let hnsw_src = non_test_source(&hnsw);
    let ivf_src = non_test_source(&ivf);
    let impl_access_src = non_test_source(&impl_access);
    let table_src = non_test_source(&table);

    for (label, src, forbidden) in [
        ("hnsw.rs", hnsw_src, "extend_from_slice(b\"HNSW\")"),
        ("hnsw.rs", hnsw_src, "&bytes[0..4] != b\"HNSW\""),
        ("ivf.rs", ivf_src, "extend_from_slice(b\"IVF1\")"),
        ("ivf.rs", ivf_src, "&bytes[0..4] != b\"IVF1\""),
        (
            "impl_access.rs",
            impl_access_src,
            "extend_from_slice(b\"RDGA\")",
        ),
        (
            "impl_access.rs",
            impl_access_src,
            "extend_from_slice(b\"RDFT\")",
        ),
        (
            "impl_access.rs",
            impl_access_src,
            "extend_from_slice(b\"RDDP\")",
        ),
        ("impl_access.rs", impl_access_src, "!= b\"RDGA\""),
        ("impl_access.rs", impl_access_src, "!= b\"RDFT\""),
        ("impl_access.rs", impl_access_src, "!= b\"RDDP\""),
        (
            "reddb-types table.rs",
            table_src,
            "extend_from_slice(b\"RTBL\")",
        ),
        ("reddb-types table.rs", table_src, "!= b\"RTBL\""),
    ] {
        assert!(!src.contains(forbidden));
    }
    assert!(
        hnsw_src.contains("reddb_file::encode_hnsw_index_frame")
            && hnsw_src.contains("reddb_file::decode_hnsw_index_frame")
    );
    assert!(
        ivf_src.contains("reddb_file::encode_ivf_index_frame")
            && ivf_src.contains("reddb_file::decode_ivf_index_frame")
    );
    assert!(
        impl_access_src.contains("reddb_file::encode_native_graph_adjacency_frame")
            && impl_access_src.contains("reddb_file::decode_native_graph_adjacency_frame")
            && impl_access_src.contains("reddb_file::encode_native_fulltext_frame")
            && impl_access_src.contains("reddb_file::decode_native_fulltext_frame")
            && impl_access_src.contains("reddb_file::encode_native_doc_pathvalue_frame")
            && impl_access_src.contains("reddb_file::decode_native_doc_pathvalue_frame")
    );
    assert!(!root
        .join("crates/reddb-server/src/storage/schema/table.rs")
        .exists());
    assert!(
        catalog.contains("reddb_file::encode_table_def")
            && catalog.contains("reddb_file::decode_table_def")
    );
}
