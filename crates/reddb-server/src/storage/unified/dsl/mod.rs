//! Unified search DSL types, filters, and text-search builder.

mod builders;
mod execution;
mod filters;
mod helpers;
mod types;

#[cfg(test)]
mod tests;

pub use builders::TextSearchBuilder;
pub use filters::{Filter, FilterOp, FilterValue};
pub use helpers::{apply_filters, cosine_similarity};
pub(crate) use helpers::{calculate_entity_similarity, extract_searchable_text};
pub use types::{MatchComponents, QueryResult, ScoredMatch};
