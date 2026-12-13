//! Turso/libSQL Storage Backend
//!
//! Stores RedDB database snapshots as base64-encoded BLOBs in a Turso/libSQL
//! database via the HTTP Pipeline API (`/v2/pipeline`).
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
//! # Example
//! ```ignore
//! use reddb::storage::backend::turso::{TursoBackend, TursoConfig};
//!
//! let backend = TursoBackend::new(TursoConfig::new(
//!     "https://mydb-myorg.turso.io",
//!     "eyJhbGciOi...",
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

/// Configuration for Turso/libSQL HTTP backend.
#[derive(Debug, Clone)]
pub struct TursoConfig {
    /// Database URL (e.g., `"https://mydb-myorg.turso.io"`).
    pub url: String,
    /// Auth token for the Turso database.
    pub auth_token: String,
    /// Table name for storing database snapshots (default: `"reddb_snapshots"`).
    pub table_name: String,
}

impl TursoConfig {
    /// Create a new Turso config with default table name.
    pub fn new(url: impl Into<String>, auth_token: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            auth_token: auth_token.into(),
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

/// Turso/libSQL storage backend.
///
/// Stores database snapshots as BLOBs in a Turso-hosted SQLite database
/// via the HTTP Pipeline API. Uses `curl(1)` for HTTP transport.
pub struct TursoBackend {
    config: TursoConfig,
}

impl TursoBackend {
    /// Create a new Turso backend with the given configuration.
    pub fn new(config: TursoConfig) -> Self {
        Self { config }
    }

    /// Pipeline API endpoint URL.
    fn pipeline_url(&self) -> String {
        let base = self.config.url.trim_end_matches('/');
        format!("{base}/v2/pipeline")
    }

    /// Execute a pipeline request via curl. Returns the raw JSON response body.
    fn exec_pipeline(&self, json_body: &str) -> Result<String, BackendError> {
        let url = self.pipeline_url();
        post_json_bearer(
            "turso",
            "pipeline",
            &url,
            &self.config.auth_token,
            json_body,
        )
    }

    /// Ensure the snapshot table exists.
    fn ensure_table(&self) -> Result<(), BackendError> {
        let sql = snapshot_table_ddl(&self.config.table_name);
        let body = format!(r#"{{"requests":[{{"type":"execute","stmt":{{"sql":"{sql}"}}}}]}}"#);
        self.exec_pipeline(&body)?;
        Ok(())
    }

    /// Build a pipeline request body with a parameterised statement.
    fn build_stmt(sql: &str, args: &[&str]) -> String {
        format!(
            r#"{{"requests":[{{"type":"execute","stmt":{{"sql":"{sql}","args":[{}]}}}}]}}"#,
            args.join(",")
        )
    }

    /// Extract a string value from the first row, first column of a Turso
    /// pipeline response. Returns `None` if there are no rows.
    ///
    /// The Turso response shape (simplified):
    /// ```json
    /// {
    ///   "results": [{
    ///     "type": "ok",
    ///     "response": {
    ///       "type": "execute",
    ///       "result": {
    ///         "rows": [[ { "type": "blob", "base64": "..." } ]]
    ///       }
    ///     }
    ///   }]
    /// }
    /// ```
    ///
    /// We use a minimal JSON scanner rather than pulling in serde.
    fn extract_first_blob(response: &str) -> Result<Option<String>, BackendError> {
        // Look for "rows":[[...]] -- if empty, return None.
        let rows_start = match response.find("\"rows\"") {
            Some(pos) => pos,
            None => {
                return Err(BackendError::Internal(
                    "turso response missing \"rows\" field".into(),
                ))
            }
        };

        // Find the opening of rows array.
        let after_rows = &response[rows_start..];
        let arr_start = match after_rows.find("[[") {
            Some(pos) => pos,
            None => return Ok(None), // "rows": [] -- empty result set
        };

        // Check for empty rows: `"rows":[]`
        if let Some(bracket_pos) = after_rows.find('[') {
            let after_bracket = after_rows[bracket_pos + 1..].trim_start();
            if after_bracket.starts_with(']') {
                return Ok(None);
            }
        }

        // Find "base64" value in the first row element.
        let row_data = &after_rows[arr_start..];
        if let Some(b64_key) = row_data.find("\"base64\"") {
            let after_key = &row_data[b64_key + 8..]; // skip `"base64"`
                                                      // Find the opening quote of the value.
            if let Some(quote_start) = after_key.find('"') {
                let value_start = quote_start + 1;
                let rest = &after_key[value_start..];
                if let Some(quote_end) = rest.find('"') {
                    return Ok(Some(rest[..quote_end].to_string()));
                }
            }
        }

        // Might be a text value instead of blob.
        if let Some(val_key) = row_data.find("\"value\"") {
            let after_key = &row_data[val_key + 7..]; // skip `"value"`
            if let Some(quote_start) = after_key.find('"') {
                let value_start = quote_start + 1;
                let rest = &after_key[value_start..];
                if let Some(quote_end) = rest.find('"') {
                    return Ok(Some(rest[..quote_end].to_string()));
                }
            }
        }

        Ok(None)
    }

    /// Extract an integer value from the first row, first column.
    /// Returns `None` if there are no rows.
    fn extract_first_integer(response: &str) -> Result<Option<i64>, BackendError> {
        match Self::extract_first_blob(response)? {
            Some(val) => val
                .parse::<i64>()
                .map(Some)
                .map_err(|e| BackendError::Internal(format!("turso integer parse error: {e}"))),
            None => Ok(None),
        }
    }

    fn extract_text_values(response: &str) -> Vec<String> {
        let mut values = Vec::new();
        let mut rest = response;
        while let Some(value_key) = rest.find("\"value\"") {
            let after_key = &rest[value_key + 7..];
            let Some(quote_start) = after_key.find('"') else {
                break;
            };
            let value_rest = &after_key[quote_start + 1..];
            let Some(quote_end) = value_rest.find('"') else {
                break;
            };
            values.push(value_rest[..quote_end].to_string());
            rest = &value_rest[quote_end + 1..];
        }
        values
    }
}

// ---------------------------------------------------------------------------
// RemoteBackend implementation
// ---------------------------------------------------------------------------

impl RemoteBackend for TursoBackend {
    fn name(&self) -> &str {
        "turso"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        self.ensure_table()?;

        let sql = format!("SELECT data FROM {} WHERE key = ?", self.config.table_name);
        let body = Self::build_stmt(
            &sql,
            &[&format!(r#"{{"type":"text","value":"{}"}}"#, remote_key)],
        );

        let response = self.exec_pipeline(&body)?;

        match Self::extract_first_blob(&response)? {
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
            "INSERT OR REPLACE INTO {} (key, data, size, updated_at) VALUES (?, ?, ?, ?)",
            self.config.table_name
        );
        let body = Self::build_stmt(
            &sql,
            &[
                &format!(r#"{{"type":"text","value":"{remote_key}"}}"#),
                &format!(r#"{{"type":"blob","base64":"{b64_data}"}}"#),
                &format!(r#"{{"type":"integer","value":"{size}"}}"#),
                &format!(r#"{{"type":"integer","value":"{now}"}}"#),
            ],
        );

        self.exec_pipeline(&body)?;
        Ok(())
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        self.ensure_table()?;

        let sql = format!("SELECT 1 FROM {} WHERE key = ?", self.config.table_name);
        let body = Self::build_stmt(
            &sql,
            &[&format!(r#"{{"type":"text","value":"{}"}}"#, remote_key)],
        );

        let response = self.exec_pipeline(&body)?;

        match Self::extract_first_integer(&response)? {
            Some(_) => Ok(true),
            None => Ok(false),
        }
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        self.ensure_table()?;

        let sql = format!("DELETE FROM {} WHERE key = ?", self.config.table_name);
        let body = Self::build_stmt(
            &sql,
            &[&format!(r#"{{"type":"text","value":"{}"}}"#, remote_key)],
        );

        self.exec_pipeline(&body)?;
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        self.ensure_table()?;

        let sql = format!(
            "SELECT key FROM {} WHERE key LIKE ? ORDER BY key",
            self.config.table_name
        );
        let body = Self::build_stmt(
            &sql,
            &[&format!(r#"{{"type":"text","value":"{}%"}}"#, prefix)],
        );

        let response = self.exec_pipeline(&body)?;
        Ok(Self::extract_text_values(&response))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_turso_config_urls_and_name() {
        let config = TursoConfig::new("https://mydb.turso.io", "tok123");
        assert_eq!(config.url, "https://mydb.turso.io");
        assert_eq!(config.auth_token, "tok123");
        assert_eq!(config.table_name, "reddb_snapshots");
        assert_eq!(
            TursoConfig::new("https://mydb.turso.io", "tok123")
                .with_table("custom_snapshots")
                .table_name,
            "custom_snapshots"
        );
        for url in [
            "https://mydb-myorg.turso.io",
            "https://mydb-myorg.turso.io/",
        ] {
            let backend = TursoBackend::new(TursoConfig::new(url, "tok"));
            assert_eq!(
                backend.pipeline_url(),
                "https://mydb-myorg.turso.io/v2/pipeline"
            );
            assert_eq!(backend.name(), "turso");
        }
    }

    #[test]
    fn test_extract_blob_and_integer() {
        let row_resp = |col: &str, rows: &str| {
            format!(
                r#"{{"results":[{{"type":"ok","response":{{"type":"execute","result":{{"cols":[{{"name":"{col}"}}],"rows":[{rows}],"affected_row_count":0}}}}}}]}}"#
            )
        };
        assert_eq!(
            TursoBackend::extract_first_blob(&row_resp(
                "data",
                r#"[{"type":"blob","base64":"SGVsbG8="}]"#
            ))
            .unwrap(),
            Some("SGVsbG8=".into())
        );
        assert_eq!(
            TursoBackend::extract_first_blob(&row_resp("data", "")).unwrap(),
            None
        );
        assert_eq!(
            TursoBackend::extract_first_integer(&row_resp(
                "1",
                r#"[{"type":"integer","value":"1"}]"#
            ))
            .unwrap(),
            Some(1)
        );
        assert_eq!(
            TursoBackend::extract_first_integer(&row_resp("1", "")).unwrap(),
            None
        );
    }

    #[test]
    fn test_build_stmt_variants() {
        let no_args = TursoBackend::build_stmt("SELECT 1", &[]);
        assert!(no_args.contains("\"sql\":\"SELECT 1\""));
        assert!(no_args.contains("\"args\":[]"));
        let with_args = TursoBackend::build_stmt(
            "SELECT data FROM t WHERE key = ?",
            &[r#"{"type":"text","value":"mykey"}"#],
        );
        assert!(with_args.contains("\"sql\":\"SELECT data FROM t WHERE key = ?\""));
        assert!(with_args.contains(r#"{"type":"text","value":"mykey"}"#));
    }
}
