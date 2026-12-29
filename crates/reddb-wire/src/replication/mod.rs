//! Replication protocol payload contracts.
//!
//! These structs describe the transport-agnostic payloads used by
//! primary/replica exchange. Applying WAL, creating base backups,
//! staging rebootstrap, and failover policy stay in `reddb-server`
//! and `reddb-file`.

mod util;

pub mod basebackup;
pub mod bookmark;
pub mod catchup;
pub mod change_record;
pub mod range_bookmark;
pub mod range_stream;
pub mod timeline;
pub mod wal_stream;

pub use basebackup::{
    BaseBackupChunk, BaseBackupChunkPart, BaseBackupManifestChunk, BaseBackupRequest,
    BASEBACKUP_CHUNK_HEX_FIELD, BASEBACKUP_CHUNK_ORDINAL_FIELD, BASEBACKUP_CHUNK_PAIR_FIELD,
    BASEBACKUP_MANIFEST_HEX_FIELD,
};
pub use bookmark::{BookmarkDecodeError, CausalBookmark};
pub use catchup::{CatchupMode, CatchupModeReply};
pub use change_record::{
    change_record_json_value_to_string, decode_change_batch_binary, encode_change_batch_binary,
    encode_change_record_fragments, frame_change_record_fragments, parse_change_record_json_value,
    public_item_kind, ChangeOperation, ChangeRecord, ChangeRecordJsonValue, RangeAdmitError,
    RangeAuthority, CHANGE_BATCH_CODEC_RAW, CHANGE_BATCH_CODEC_ZSTD, CHANGE_BATCH_MAGIC,
    CHANGE_BATCH_VERSION, DEFAULT_CHANGE_BATCH_COMPRESS_THRESHOLD, DEFAULT_REPLICATION_TERM,
};
pub use range_bookmark::{
    collection_bookmark_hash, RangeBookmarkEntry, RangeBookmarkError, RangeCausalBookmark,
    RANGE_BOOKMARK_BINARY_MAGIC, RANGE_BOOKMARK_BINARY_VERSION, RANGE_BOOKMARK_ENTRIES_MAX,
    RANGE_BOOKMARK_PREFIX,
};
pub use range_stream::{
    classify_range_record, plan_range_catchup, RangeCatchupPlan, RangeProgressTracker,
    RangeStreamDecision, RangeStreamPosition, RangeStreamProgress, RangeStreamReject,
};
pub use timeline::{
    FailoverPromotionReply, FailoverPromotionRequest, RejoinPlanNotice, RejoinRewindConfirmation,
    RejoinRewindConfirmationReply, TimelineForkNotice,
};
pub use util::ReplicationPayloadError;
pub use wal_stream::{
    WalStreamAck, WalStreamAckReply, WalStreamChunk, WalStreamOpen, WalStreamRecord,
};
