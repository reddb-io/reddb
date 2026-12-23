//! Layout-authority assertions for the native-artifact payload codecs relocated
//! from `reddb-server` into `reddb-file` under PRD #1050 / ADR 0046:
//! `HNSW`, `IVF1`, and `RTBL`.
//!
//! `reddb-file` must own each codec's encode/decode, and the server must no
//! longer *define* the on-disk framing (magic emission / byte walking) — only
//! consume the codec.

use crate::common::*;

/// `reddb-file` declares the canonical codec surface for each relocated format.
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
        assert!(
            hnsw.contains(required),
            "reddb-file should own the HNSW index codec: {required}"
        );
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
        assert!(
            ivf.contains(required),
            "reddb-file should own the IVF index codec: {required}"
        );
    }

    let table = read(root.join("crates/reddb-file/src/table_def.rs"));
    for required in [
        "pub const TABLE_DEF_MAGIC",
        "pub fn encode_table_def",
        "pub fn decode_table_def",
        "b\"RTBL\"",
    ] {
        assert!(
            table.contains(required),
            "reddb-file should own the RTBL table-def codec: {required}"
        );
    }
    for logical_name in ["TableDef", "ColumnDef", "IndexDef", "Constraint"] {
        let forbidden = format!("pub struct {logical_name}{}", "Frame");
        assert!(
            !table.contains(&forbidden),
            "reddb-file must codec the keystone {logical_name} directly"
        );
    }
}

/// The server must consume the codecs, never re-define the framing. We assert
/// the magic-emitting / magic-matching definitions no longer live in the
/// server engine sources.
#[test]
fn server_does_not_redeclare_native_artifact_payload_formats() {
    let root = repo_root();

    let hnsw = read(root.join("crates/reddb-server/src/storage/engine/hnsw.rs"));
    let ivf = read(root.join("crates/reddb-server/src/storage/engine/ivf.rs"));
    let table = read(root.join("crates/reddb-types/src/table.rs"));
    let catalog = read(root.join("crates/reddb-engine/src/catalog/codec.rs"));

    let hnsw_src = non_test_source(&hnsw);
    let ivf_src = non_test_source(&ivf);
    let table_src = non_test_source(&table);

    for (label, src, forbidden) in [
        ("hnsw.rs", hnsw_src, "extend_from_slice(b\"HNSW\")"),
        ("hnsw.rs", hnsw_src, "&bytes[0..4] != b\"HNSW\""),
        ("ivf.rs", ivf_src, "extend_from_slice(b\"IVF1\")"),
        ("ivf.rs", ivf_src, "&bytes[0..4] != b\"IVF1\""),
        (
            "reddb-types table.rs",
            table_src,
            "extend_from_slice(b\"RTBL\")",
        ),
        ("reddb-types table.rs", table_src, "!= b\"RTBL\""),
    ] {
        assert!(
            !src.contains(forbidden),
            "{label} must consume the reddb-file codec, not redeclare {forbidden:?}"
        );
    }

    // Positive: the server now calls into the codec.
    assert!(
        hnsw_src.contains("reddb_file::encode_hnsw_index_frame")
            && hnsw_src.contains("reddb_file::decode_hnsw_index_frame"),
        "hnsw.rs must call the reddb-file HNSW codec"
    );
    assert!(
        ivf_src.contains("reddb_file::encode_ivf_index_frame")
            && ivf_src.contains("reddb_file::decode_ivf_index_frame"),
        "ivf.rs must call the reddb-file IVF codec"
    );
    // The server's `storage/schema/table.rs` shim was retired in #2164; the
    // keystone owns the table vocabulary outright and must not carry the RTBL
    // framing, which belongs to reddb-file's `table_def` codec.
    assert!(
        !root
            .join("crates/reddb-server/src/storage/schema/table.rs")
            .exists(),
        "the retired storage/schema/table.rs shim must not come back"
    );
    assert!(
        catalog.contains("reddb_file::encode_table_def")
            && catalog.contains("reddb_file::decode_table_def"),
        "shared catalog persistence must call the reddb-file RTBL codec"
    );
}
