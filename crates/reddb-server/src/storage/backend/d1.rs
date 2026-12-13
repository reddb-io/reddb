//! Cloudflare D1 Storage Backend
//!
//! Stores RedDB database snapshots as base64-encoded BLOBs in a Cloudflare D1
//! database via the REST API.
//!
//! # Schema
//!
//! The backend automatically creates a table (default `reddb_snapshots`) with:
//!
//! ```sql
//! CREATE TABLE IF NOT EXISTS reddb_snapshots (
//!     key        TEXT PRIMARY KEY,
//!     data       BLOB,
//!     size       INTEGER,
//!     updated_at INTEGER
//! )
//! ```
//!
//! # Transport
//!
//! Uses `curl` via `std::process::Command` for HTTP transport, consistent with
//! the S3 backend approach. No TLS library dependency required.
//!
//! # API Reference
//!
//! Cloudflare D1 REST API:
//! `POST https://api.cloudflare.com/client/v4/accounts/{account_id}/d1/database/{database_id}/query`
//!
//! # Example
//! ```ignore
//! use reddb::storage::backend::d1::{D1Backend, D1Config};
//!
//! let backend = D1Backend::new(D1Config::new(
//!     "account-id-here",
//!     "database-id-here",
//!     "cf-api-token-here",
//! ));
//! ```

use super::{
    post_json_bearer, read_snapshot_for_upload, snapshot_table_ddl, write_base64_snapshot,
    BackendError, RemoteBackend,
};
use std::path::Path;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Configuration for Cloudflare D1 HTTP backend.
#[derive(Debug, Clone)]
pub struct D1Config {
    /// Cloudflare account ID.
    pub account_id: String,
    /// D1 database ID.
    pub database_id: String,
    /// Cloudflare API token (Bearer token).
    pub api_token: String,
    /// Table name for storing database snapshots (default: `"reddb_snapshots"`).
    pub table_name: String,
}

impl D1Config {
    /// Create a new D1 config with default table name.
    pub fn new(
        account_id: impl Into<String>,
        database_id: impl Into<String>,
        api_token: impl Into<String>,
    ) -> Self {
        Self {
            account_id: account_id.into(),
            database_id: database_id.into(),
            api_token: api_token.into(),
            table_name: "reddb_snapshots".into(),
        }
    }

    /// Override the table name used for snapshot storage.
    pub fn with_table(mut self, table: impl Into<String>) -> Self {
        self.table_name = table.into();
        self
    }
}

// ---------------------------------------------------------------------------
// Backend
// ---------------------------------------------------------------------------

/// Cloudflare D1 storage backend.
///
/// Stores database snapshots as BLOBs in a Cloudflare D1 SQLite database
/// via the REST API. Uses `curl(1)` for HTTP transport.
pub struct D1Backend {
    config: D1Config,
}

impl D1Backend {
    /// Create a new D1 backend with the given configuration.
    pub fn new(config: D1Config) -> Self {
        Self { config }
    }

    /// D1 query API endpoint URL.
    fn query_url(&self) -> String {
        format!(
            "https://api.cloudflare.com/client/v4/accounts/{}/d1/database/{}/query",
            self.config.account_id, self.config.database_id
        )
    }

    /// Execute a D1 query via curl. Returns the raw JSON response body.
    fn exec_query(&self, json_body: &str) -> Result<String, BackendError> {
        let url = self.query_url();
        post_json_bearer("d1", "query", &url, &self.config.api_token, json_body)
    }

    /// Ensure the snapshot table exists.
    fn ensure_table(&self) -> Result<(), BackendError> {
        let sql = snapshot_table_ddl(&self.config.table_name);
        self.exec_query(&Self::build_query(&sql, &[]))?;
        Ok(())
    }

    /// Build a D1 query request body with parameters.
    fn build_query(sql: &str, params: &[&str]) -> String {
        if params.is_empty() {
            format!(r#"{{"sql":"{sql}"}}"#)
        } else {
            format!(r#"{{"sql":"{sql}","params":[{}]}}"#, params.join(","))
        }
    }

    /// Extract a string value from the first row, first column of a D1
    /// query response. Returns `None` if there are no rows.
    ///
    /// The D1 response shape (simplified):
    /// ```json
    /// {
    ///   "result": [{
    ///     "results": [{ "data": "<base64>" }],
    ///     "success": true
    ///   }],
    ///   "success": true
    /// }
    /// ```
    ///
    /// We use a minimal JSON scanner rather than pulling in serde.
    fn extract_first_value(response: &str, field: &str) -> Result<Option<String>, BackendError> {
        // D1 wraps results in "result":[{"results":[...]}]
        // Look for the inner "results" array.
        let results_key = "\"results\"";
        let results_start = match response.find(results_key) {
            Some(pos) => pos,
            None => {
                return Err(BackendError::Internal(
                    "d1 response missing \"results\" field".into(),
                ))
            }
        };

        let after_results = &response[results_start + results_key.len()..];

        // Find the opening bracket of results array.
        let arr_start = match after_results.find('[') {
            Some(pos) => pos,
            None => {
                return Err(BackendError::Internal(
                    "d1 response: malformed results array".into(),
                ))
            }
        };

        let arr_content = &after_results[arr_start + 1..].trim_start();

        // Empty results array?
        if arr_content.starts_with(']') {
            return Ok(None);
        }

        // Look for the field name in the first result object.
        let field_key = format!("\"{}\"", field);
        let field_start = match arr_content.find(&field_key) {
            Some(pos) => pos,
            None => return Ok(None), // Field not present in results
        };

        let after_field = &arr_content[field_start + field_key.len()..];

        // Skip past : and whitespace to find the value.
        let after_colon = match after_field.find(':') {
            Some(pos) => &after_field[pos + 1..],
            None => return Ok(None),
        };

        let trimmed = after_colon.trim_start();

        // Value could be a string (quoted) or null.
        if trimmed.starts_with('"') {
            let value_start = 1;
            let rest = &trimmed[value_start..];
            // Find the closing quote, handling escaped quotes.
            let mut end = 0;
            let bytes = rest.as_bytes();
            while end < bytes.len() {
                if bytes[end] == b'"' && (end == 0 || bytes[end - 1] != b'\\') {
                    break;
                }
                end += 1;
            }
            if end < bytes.len() {
                return Ok(Some(rest[..end].to_string()));
            }
            Ok(None)
        } else if trimmed.starts_with("null") {
            Ok(None)
        } else {
            // Numeric or boolean -- read until comma/bracket/brace.
            let end = trimmed.find([',', '}', ']']).unwrap_or(trimmed.len());
            let val = trimmed[..end].trim();
            if val.is_empty() || val == "null" {
                Ok(None)
            } else {
                Ok(Some(val.to_string()))
            }
        }
    }

    /// Check if the D1 response contains any result rows.
    fn has_results(response: &str) -> bool {
        // D1 returns `"results":[]` when no rows match.
        let results_key = "\"results\"";
        if let Some(pos) = response.find(results_key) {
            let after = &response[pos + results_key.len()..];
            if let Some(arr_start) = after.find('[') {
                let content = after[arr_start + 1..].trim_start();
                return !content.starts_with(']');
            }
        }
        false
    }

    fn extract_string_values(response: &str, field: &str) -> Vec<String> {
        let field_key = format!("\"{}\"", field);
        let mut values = Vec::new();
        let mut rest = response;
        while let Some(field_start) = rest.find(&field_key) {
            let after_field = &rest[field_start + field_key.len()..];
            let Some(colon) = after_field.find(':') else {
                break;
            };
            let trimmed = after_field[colon + 1..].trim_start();
            if !trimmed.starts_with('"') {
                rest = trimmed;
                continue;
            }
            let value_start = 1;
            let value_rest = &trimmed[value_start..];
            let mut end = 0;
            let bytes = value_rest.as_bytes();
            while end < bytes.len() {
                if bytes[end] == b'"' && (end == 0 || bytes[end - 1] != b'\\') {
                    break;
                }
                end += 1;
            }
            if end >= bytes.len() {
                break;
            }
            values.push(value_rest[..end].to_string());
            rest = &value_rest[end + 1..];
        }
        values
    }
}

// ---------------------------------------------------------------------------
// RemoteBackend implementation
// ---------------------------------------------------------------------------

impl RemoteBackend for D1Backend {
    fn name(&self) -> &str {
        "d1"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        self.ensure_table()?;

        let sql = format!("SELECT data FROM {} WHERE key = ?1", self.config.table_name);
        let body = Self::build_query(&sql, &[&format!("\"{}\"", remote_key)]);

        let response = self.exec_query(&body)?;

        match Self::extract_first_value(&response, "data")? {
            Some(b64_data) => {
                write_base64_snapshot(local_path, &b64_data)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        self.ensure_table()?;
        let (b64_data, size, now) = read_snapshot_for_upload(local_path)?;

        let sql = format!(
            "INSERT OR REPLACE INTO {} (key, data, size, updated_at) VALUES (?1, ?2, ?3, ?4)",
            self.config.table_name
        );
        let body = Self::build_query(
            &sql,
            &[
                &format!("\"{remote_key}\""),
                &format!("\"{b64_data}\""),
                &size.to_string(),
                &now.to_string(),
            ],
        );

        self.exec_query(&body)?;
        Ok(())
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        self.ensure_table()?;

        let sql = format!("SELECT 1 FROM {} WHERE key = ?1", self.config.table_name);
        let body = Self::build_query(&sql, &[&format!("\"{}\"", remote_key)]);

        let response = self.exec_query(&body)?;
        Ok(Self::has_results(&response))
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        self.ensure_table()?;

        let sql = format!("DELETE FROM {} WHERE key = ?1", self.config.table_name);
        let body = Self::build_query(&sql, &[&format!("\"{}\"", remote_key)]);

        self.exec_query(&body)?;
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        self.ensure_table()?;

        let sql = format!(
            "SELECT key FROM {} WHERE key LIKE ?1 ORDER BY key",
            self.config.table_name
        );
        let body = Self::build_query(&sql, &[&format!("\"{}%\"", prefix)]);
        let response = self.exec_query(&body)?;
        Ok(Self::extract_string_values(&response, "key"))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_d1_config_url_and_name() {
        let config = D1Config::new("acc123", "db456", "tok789");
        assert_eq!(config.account_id, "acc123");
        assert_eq!(config.database_id, "db456");
        assert_eq!(config.api_token, "tok789");
        assert_eq!(config.table_name, "reddb_snapshots");
        assert_eq!(
            D1Config::new("acc", "db", "tok")
                .with_table("my_snapshots")
                .table_name,
            "my_snapshots"
        );
        let backend = D1Backend::new(D1Config::new("acc123", "db456", "tok"));
        assert_eq!(
            backend.query_url(),
            "https://api.cloudflare.com/client/v4/accounts/acc123/d1/database/db456/query"
        );
        assert_eq!(backend.name(), "d1");
    }

    #[test]
    fn test_build_query_variants() {
        assert_eq!(
            D1Backend::build_query("SELECT 1", &[]),
            r#"{"sql":"SELECT 1"}"#
        );
        let q = D1Backend::build_query("SELECT data FROM t WHERE key = ?1", &[r#""mykey""#]);
        assert!(q.contains(r#""sql":"SELECT data FROM t WHERE key = ?1""#));
        assert!(q.contains(r#""params":["mykey"]"#));
    }

    #[test]
    fn test_extract_first_value_and_has_results() {
        for (resp, col, expected) in [
            (
                r#"{"result":[{"results":[{"data":"SGVsbG8="}],"success":true,"meta":{}}],"success":true}"#,
                "data",
                Some("SGVsbG8="),
            ),
            (
                r#"{"result":[{"results":[],"success":true,"meta":{}}],"success":true}"#,
                "data",
                None,
            ),
            (
                r#"{"result":[{"results":[{"size":12345}],"success":true}],"success":true}"#,
                "size",
                Some("12345"),
            ),
            (
                r#"{"result":[{"results":[{"data":null}],"success":true}],"success":true}"#,
                "data",
                None,
            ),
        ] {
            assert_eq!(
                D1Backend::extract_first_value(resp, col).unwrap(),
                expected.map(str::to_string)
            );
        }
        assert!(D1Backend::has_results(
            r#"{"result":[{"results":[{"1":1}],"success":true}],"success":true}"#
        ));
        assert!(!D1Backend::has_results(
            r#"{"result":[{"results":[],"success":true}],"success":true}"#
        ));
    }
}
