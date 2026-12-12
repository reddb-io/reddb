//! DevX Error Types
//!
//! Error handling for DevX operations.


/// Error type for DevX operations
#[derive(Debug, thiserror::Error)]
pub enum DevXError {
    #[error("Validation error: {0}")]
    Validation(String),
    #[error("Storage error: {0}")]
    Storage(String),
    #[error("Not found: {0}")]
    NotFound(String),
}
