//! CSV foreign-data wrapper (Phase 3.2 PG parity).
//!
//! Exposes a CSV file on local disk as a read-only foreign table. The
//! wrapper re-uses the RFC 4180 parser + type coercion from
//! `storage::import::csv` so behaviour matches `COPY FROM 'path'`.
//!
//! # Options (table-level)
//!
//! | Option            | Required | Default | Description                   |
//! |-------------------|:--------:|---------|-------------------------------|
//! | `path`            | yes      | —       | File, relative to `base_path` |
//! | `delimiter`       | no       | `,`     | Single byte field separator   |
//! | `header`          | no       | `true`  | Whether first row is names    |
//! | `quote`           | no       | `"`     | Quote character               |
//! | `treat_empty_as_null` | no   | `true`  | Empty field → Value::Null     |
//!
//! The server-level `base_path` option is required. It is the directory the
//! administrator opens to everyone who may create a foreign table, so a table
//! never reads a file outside it: `path` cannot be absolute or contain `..`,
//! and a link that leads outside is refused.

use std::path::{Component, Path, PathBuf};

use super::{FdwError, FdwOptions, ForeignDataWrapper, WrapperState};
use crate::storage::import::csv::{guess_value, CsvRecords};
use crate::storage::query::unified::UnifiedRecord;
use reddb_types::Value;

/// The CSV wrapper registers under the kind `"csv"`:
/// `CREATE SERVER srv FOREIGN DATA WRAPPER csv OPTIONS (base_path '/data/csv')`.
pub struct CsvForeignWrapper;

/// Server-level cached state. Only `base_path` lives here today;
/// encoding / quote are per-table so they stay on the scan options.
struct CsvServerState {
    base_path: PathBuf,
}

/// The server's directory and the table's path below it. Checks the names
/// only, not the file system.
fn table_location<'a>(
    server_state: Option<&'a std::sync::Arc<dyn WrapperState>>,
    table_options: &'a FdwOptions,
) -> Result<(&'a Path, &'a Path), FdwError> {
    let base = server_state
        .and_then(|state| state.as_any().downcast_ref::<CsvServerState>())
        .map(|state| state.base_path.as_path())
        .ok_or_else(|| FdwError::MissingOption("base_path".to_string()))?;
    let path = Path::new(table_options.require("path")?);
    // A root or a drive prefix would replace `base` when joined.
    if path
        .components()
        .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
    {
        return Err(outside_base_path(path));
    }
    Ok((base, path))
}

/// The file behind a foreign table, with every link resolved. Errors name the
/// path as the table declares it and never the server's directory.
fn resolve_table_file(base: &Path, path: &Path) -> Result<PathBuf, FdwError> {
    let base = std::fs::canonicalize(base)
        .map_err(|error| FdwError::Io(format!("open the server's base_path: {error}")))?;
    let file = std::fs::canonicalize(base.join(path))
        .map_err(|error| FdwError::Io(format!("read '{}': {error}", path.display())))?;
    if !file.starts_with(&base) {
        return Err(outside_base_path(path));
    }
    if !file.is_file() {
        return Err(FdwError::Custom(format!(
            "'{}' is not a regular file",
            path.display()
        )));
    }
    Ok(file)
}

fn outside_base_path(path: &Path) -> FdwError {
    FdwError::Custom(format!(
        "path '{}' is outside the server's base_path",
        path.display()
    ))
}

impl WrapperState for CsvServerState {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl ForeignDataWrapper for CsvForeignWrapper {
    fn kind(&self) -> &'static str {
        "csv"
    }

    fn build_server_state(
        &self,
        options: &FdwOptions,
    ) -> Result<Option<std::sync::Arc<dyn WrapperState>>, FdwError> {
        let base_path = options.require("base_path")?;
        if base_path.trim().is_empty() {
            return Err(FdwError::MissingOption("base_path".to_string()));
        }
        Ok(Some(std::sync::Arc::new(CsvServerState {
            base_path: PathBuf::from(base_path),
        })))
    }

    fn validate_table(
        &self,
        server_state: Option<&std::sync::Arc<dyn WrapperState>>,
        table_options: &FdwOptions,
    ) -> Result<(), FdwError> {
        let (base, path) = table_location(server_state, table_options)?;
        match resolve_table_file(base, path) {
            // The file may be delivered after the table is declared.
            Err(FdwError::Io(_)) | Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn scan(
        &self,
        server_state: Option<&std::sync::Arc<dyn WrapperState>>,
        table_options: &FdwOptions,
    ) -> Result<Vec<UnifiedRecord>, FdwError> {
        let (base, path) = table_location(server_state, table_options)?;
        let file = resolve_table_file(base, path)?;

        // Translate FDW options → CsvConfig.
        let delimiter = table_options
            .get("delimiter")
            .and_then(|s| s.as_bytes().first().copied())
            .unwrap_or(b',');
        let quote = table_options
            .get("quote")
            .and_then(|s| s.as_bytes().first().copied())
            .unwrap_or(b'"');
        let has_header = table_options
            .get("header")
            .map(|s| !matches!(s.to_ascii_lowercase().as_str(), "false" | "0" | "no"))
            .unwrap_or(true);
        let treat_empty_as_null = table_options
            .get("treat_empty_as_null")
            .map(|s| !matches!(s.to_ascii_lowercase().as_str(), "false" | "0" | "no"))
            .unwrap_or(true);

        let text = std::fs::read_to_string(&file)
            .map_err(|e| FdwError::Io(format!("read '{}': {e}", path.display())))?;
        let records = CsvRecords::new(&text, char::from(delimiter), char::from(quote))
            .collect::<Result<Vec<_>, _>>()
            .map_err(FdwError::Io)?;

        let mut iter = records.into_iter();
        let headers: Vec<String> = if has_header {
            match iter.next() {
                Some(row) => row
                    .into_iter()
                    .map(|field| field.text.into_owned())
                    .collect(),
                None => return Ok(Vec::new()),
            }
        } else {
            Vec::new()
        };

        let mut out: Vec<UnifiedRecord> = Vec::new();
        for row in iter {
            let names: Vec<String> = if headers.is_empty() {
                (0..row.len()).map(|i| format!("c{i}")).collect()
            } else {
                headers.clone()
            };
            let mut record = UnifiedRecord::with_capacity(row.len());
            for (i, field) in row.iter().enumerate() {
                let name = names.get(i).cloned().unwrap_or_else(|| format!("c{i}"));
                let value = guess_value(field, treat_empty_as_null);
                record.set(&name, value);
            }
            out.push(record);
        }
        Ok(out)
    }

    fn estimated_row_count(
        &self,
        server_state: Option<&std::sync::Arc<dyn WrapperState>>,
        table_options: &FdwOptions,
    ) -> Option<usize> {
        // Cheap estimate: file bytes / average row length (128 bytes).
        // Doesn't open the file twice — `scan` re-reads on demand.
        let (base, path) = table_location(server_state, table_options).ok()?;
        std::fs::metadata(resolve_table_file(base, path).ok()?)
            .ok()
            .map(|m| (m.len() / 128).max(1) as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::fdw::FdwOptions;

    /// A directory with `data.csv` in it, and a server on that directory.
    fn served(contents: &str) -> (tempfile::TempDir, Option<std::sync::Arc<dyn WrapperState>>) {
        let dir = tempfile::tempdir().expect("directory");
        std::fs::write(dir.path().join("data.csv"), contents).expect("write csv");
        let state = CsvForeignWrapper
            .build_server_state(&base_path(dir.path()))
            .expect("server");
        (dir, state)
    }

    fn base_path(dir: &Path) -> FdwOptions {
        FdwOptions::new().with("base_path", &dir.display().to_string())
    }

    #[test]
    fn scans_csv_with_header() {
        let (_dir, state) = served("id,name,age\n1,Alice,30\n2,Bob,25\n");
        let rows = CsvForeignWrapper
            .scan(state.as_ref(), &FdwOptions::new().with("path", "data.csv"))
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(rows[0].get("name"), Some(&Value::text("Alice".to_string())));
    }

    #[test]
    fn custom_delimiter_and_quote() {
        let (_dir, state) = served("id;note\n1;hello\n2;world\n");
        let options = FdwOptions::new()
            .with("path", "data.csv")
            .with("delimiter", ";");
        let rows = CsvForeignWrapper.scan(state.as_ref(), &options).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].get("note"), Some(&Value::text("world".to_string())));
    }

    #[test]
    fn missing_path_option_errors() {
        let (_dir, state) = served("a\n1\n");
        let err = CsvForeignWrapper
            .scan(state.as_ref(), &FdwOptions::new())
            .unwrap_err();
        assert!(matches!(err, FdwError::MissingOption(_)));
    }

    #[test]
    fn b204_a_table_reads_only_files_below_the_base_path() {
        let root = tempfile::tempdir().expect("directory");
        let base = root.path().join("allowed");
        std::fs::create_dir_all(base.join("sub")).expect("base");
        // Shares the name prefix of `allowed`.
        std::fs::create_dir(root.path().join("allowed-not")).expect("sibling");
        for (file, value) in [
            ("allowed/inside.csv", "INSIDE"),
            ("allowed/sub/deep.csv", "INSIDE"),
            ("outside.csv", "OUTSIDE"),
            ("allowed-not/outside.csv", "OUTSIDE"),
        ] {
            std::fs::write(root.path().join(file), format!("note\n{value}\n")).expect("csv");
        }
        let wrapper = CsvForeignWrapper;
        let state = wrapper.build_server_state(&base_path(&base)).unwrap();
        let options = |path: &str| FdwOptions::new().with("path", path);

        for path in ["inside.csv", "./inside.csv", "sub/deep.csv"] {
            wrapper
                .validate_table(state.as_ref(), &options(path))
                .expect(path);
            let rows = wrapper.scan(state.as_ref(), &options(path)).expect(path);
            assert_eq!(rows[0].get("note"), Some(&Value::text("INSIDE")), "{path}");
            assert!(wrapper
                .estimated_row_count(state.as_ref(), &options(path))
                .is_some());
        }
        let absolute = |file: &str| root.path().join(file).display().to_string();
        for path in [
            absolute("outside.csv"),
            // Even a file inside is only reachable by its relative path.
            absolute("allowed/inside.csv"),
            "../outside.csv".to_string(),
            "sub/../../outside.csv".to_string(),
            "../allowed-not/outside.csv".to_string(),
            "sub/../inside.csv".to_string(),
            "..".to_string(),
        ] {
            let options = options(&path);
            for error in [
                wrapper.validate_table(state.as_ref(), &options).err(),
                wrapper.scan(state.as_ref(), &options).err(),
            ] {
                let error = error.expect(&path).to_string();
                assert!(error.contains("outside the server's base_path"), "{error}");
            }
            assert_eq!(wrapper.estimated_row_count(state.as_ref(), &options), None);
        }
        // Not a file, and not there (yet).
        assert!(wrapper.scan(state.as_ref(), &options("sub")).is_err());
        wrapper
            .validate_table(state.as_ref(), &options("later.csv"))
            .expect("declared before the file arrives");
        let error = wrapper
            .scan(state.as_ref(), &options("later.csv"))
            .unwrap_err()
            .to_string();
        assert!(!error.contains("allowed"), "{error}");
    }

    #[cfg(unix)]
    #[test]
    fn b204_a_link_never_leads_out_of_the_base_path() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().expect("directory");
        let base = root.path().join("allowed");
        std::fs::create_dir(&base).expect("base");
        std::fs::write(base.join("inside.csv"), "note\nINSIDE\n").expect("csv");
        std::fs::write(root.path().join("outside.csv"), "note\nOUTSIDE\n").expect("csv");
        let wrapper = CsvForeignWrapper;
        let state = wrapper.build_server_state(&base_path(&base)).unwrap();
        let options = |path: &str| FdwOptions::new().with("path", path);

        symlink(root.path().join("outside.csv"), base.join("file.csv")).expect("link");
        symlink(root.path(), base.join("dir")).expect("link");
        for path in ["file.csv", "dir/outside.csv"] {
            assert!(wrapper
                .validate_table(state.as_ref(), &options(path))
                .is_err());
            assert!(wrapper.scan(state.as_ref(), &options(path)).is_err());
        }
        // Declared while it was harmless, replaced afterwards.
        wrapper
            .validate_table(state.as_ref(), &options("inside.csv"))
            .expect("inside");
        std::fs::remove_file(base.join("inside.csv")).expect("remove");
        symlink(root.path().join("outside.csv"), base.join("inside.csv")).expect("link");
        assert!(wrapper
            .scan(state.as_ref(), &options("inside.csv"))
            .is_err());

        // A link that stays inside works, and so does a linked base path.
        std::fs::write(base.join("real.csv"), "note\nINSIDE\n").expect("csv");
        symlink("real.csv", base.join("alias.csv")).expect("link");
        symlink(&base, root.path().join("linked")).expect("link");
        let linked = wrapper
            .build_server_state(&base_path(&root.path().join("linked")))
            .unwrap();
        for state in [&state, &linked] {
            assert_eq!(
                wrapper
                    .scan(state.as_ref(), &options("alias.csv"))
                    .expect("inside")
                    .len(),
                1
            );
        }
    }

    #[test]
    fn b204_a_server_needs_a_base_path() {
        for options in [FdwOptions::new(), FdwOptions::new().with("base_path", " ")] {
            assert!(matches!(
                CsvForeignWrapper.build_server_state(&options),
                Err(FdwError::MissingOption(_))
            ));
        }
        let error = CsvForeignWrapper
            .scan(None, &FdwOptions::new().with("path", "data.csv"))
            .unwrap_err();
        assert!(matches!(error, FdwError::MissingOption(_)));
    }
}
