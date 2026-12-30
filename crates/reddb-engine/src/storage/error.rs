use super::entity::EntityId;
#[cfg(feature = "full")]
use super::segment::SegmentError;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageIntegrityError {
    pub zone: String,
    pub id: String,
    pub collection: Option<String>,
    pub detail: String,
}

impl StorageIntegrityError {
    pub fn new(
        zone: impl Into<String>,
        id: impl Into<String>,
        collection: Option<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            zone: zone.into(),
            id: id.into(),
            collection,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for StorageIntegrityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "storage integrity failure: zone={} id={}",
            self.zone, self.id
        )?;
        if let Some(collection) = &self.collection {
            write!(f, " collection={collection}")?;
        }
        write!(
            f,
            ": {}. RedDB refused to serve unverified bytes. Preserve the database and its recovery files; restore from a verified backup or consult the recovery documentation for this storage format.",
            self.detail
        )
    }
}

#[derive(Debug)]
pub enum StoreError {
    CollectionExists(String),
    CollectionNotFound(String),
    EntityNotFound(EntityId),
    TooManyRefs(EntityId),
    #[cfg(feature = "full")]
    Segment(SegmentError),
    Io(std::io::Error),
    StorageIntegrity(StorageIntegrityError),
    Serialization(String),
    ReadLimitExceeded {
        required_bytes: usize,
        limit_bytes: usize,
    },
    TooLargeToReplicate {
        entity_bytes: usize,
        limit_bytes: usize,
    },
    Internal(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CollectionExists(name) => write!(f, "Collection already exists: {}", name),
            Self::CollectionNotFound(name) => write!(f, "Collection not found: {}", name),
            Self::EntityNotFound(id) => write!(f, "Entity not found: {}", id),
            Self::TooManyRefs(id) => write!(f, "Too many cross-references for entity: {}", id),
            #[cfg(feature = "full")]
            Self::Segment(e) => write!(f, "Segment error: {:?}", e),
            Self::Io(e) => write!(f, "I/O error: {}", e),
            Self::StorageIntegrity(e) => write!(f, "{e}"),
            Self::Serialization(msg) => write!(f, "Serialization error: {}", msg),
            Self::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            } => write!(
                f,
                "read needs {required_bytes} bytes over read memory limit {limit_bytes}"
            ),
            Self::TooLargeToReplicate {
                entity_bytes,
                limit_bytes,
            } => write!(
                f,
                "this item needs {entity_bytes} bytes, but this primary can send replicas at most {limit_bytes} bytes per item; to allow more, raise REDDB_GRPC_MAX_MESSAGE_BYTES on the primary and its replicas"
            ),
            Self::Internal(msg) => write!(f, "Internal error: {}", msg),
        }
    }
}

impl std::error::Error for StoreError {}

#[cfg(feature = "full")]
impl From<SegmentError> for StoreError {
    fn from(e: SegmentError) -> Self {
        Self::Segment(e)
    }
}

impl From<std::io::Error> for StoreError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
