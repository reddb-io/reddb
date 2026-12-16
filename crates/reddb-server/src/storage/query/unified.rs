//! Unified Query Executor
//!
//! Executes parsed RQL queries against both table and graph storage,
//! returning unified results that can contain rows, nodes, edges, and paths.
//!
//! # Architecture
//!
//! The executor is a tree of specialized executors:
//! - `UnifiedExecutor`: Entry point, dispatches to sub-executors
//! - `TableExecutor`: Scans tables, applies filters, sorts
//! - `GraphExecutor`: Matches graph patterns, traverses edges
//! - `JoinExecutor`: Merges table and graph results via GraphTableIndex
//! - `PathExecutor`: Runs graph traversals (BFS/DFS)
//!
//! # Example
//!
//! ```rust
//! use reddb_server::storage::{
//!     engine::{GraphStore, GraphTableIndex},
//!     query::unified::UnifiedExecutor,
//! };
//! use std::sync::Arc;
//!
//! let graph = Arc::new(GraphStore::new());
//! let index = Arc::new(GraphTableIndex::new());
//! let executor = UnifiedExecutor::new(graph, index);
//! let query = reddb_rql::parse("MATCH (h:Host)-[:HAS_SERVICE]->(s) RETURN h.ip, s.port").unwrap();
//! let result = executor.execute(&query.query).unwrap();
//! assert!(result.records.is_empty());
//! ```

mod executor;
mod types;

pub use executor::*;
pub use types::*;

#[cfg(test)]
mod tests;
