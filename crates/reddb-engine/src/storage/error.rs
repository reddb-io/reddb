//! Canonical storage errors shared by native and browser hosts.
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

/// Errors from UnifiedStore operations
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// Collection already exists
    #[error("Collection already exists: {0}")]
    CollectionExists(String),
    /// Collection not found
    #[error("Collection not found: {0}")]
    CollectionNotFound(String),
    /// Entity not found
    #[error("Entity not found: {0}")]
    EntityNotFound(EntityId),
    /// Too many cross-references
    #[error("Too many cross-references for entity: {0}")]
    TooManyRefs(EntityId),
    /// Segment error
    #[cfg(feature = "full")]
    #[error("Segment error: {0:?}")]
    Segment(SegmentError),
    /// I/O error
    #[error("I/O error: {0}")]
    Io(std::io::Error),
    /// Checksummed storage bytes failed validation.
    #[error("{0}")]
    StorageIntegrity(StorageIntegrityError),
    /// Serialization error
    #[error("Serialization error: {0}")]
    Serialization(String),
    /// A read must be rejected before allocating beyond its allowance.
    #[error("read needs {required_bytes} bytes over read memory limit {limit_bytes}")]
    ReadLimitExceeded {
        required_bytes: usize,
        limit_bytes: usize,
    },
    /// Internal error (lock poisoning, invariant violation)
    #[error("Internal error: {0}")]
    Internal(String),
}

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
