use std::fs;
use std::path::{Path, PathBuf};

pub(crate) fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("crates/reddb-file has workspace root two levels up")
        .to_path_buf()
}

pub(crate) fn read(path: impl AsRef<Path>) -> String {
    fs::read_to_string(path.as_ref())
        .unwrap_or_else(|err| panic!("read {}: {err}", path.as_ref().display()))
}

pub(crate) fn read_rel(rel: &str) -> String {
    read(repo_root().join(rel))
}

pub(crate) fn read_non_test(rel: &str) -> String {
    let text = read_rel(rel);
    non_test_source(&text).to_string()
}

pub(crate) fn read_dir_rs(rel: &str) -> String {
    let mut entries: Vec<_> = fs::read_dir(repo_root().join(rel))
        .unwrap_or_else(|err| panic!("read_dir {rel}: {err}"))
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("rs"))
        .collect();
    entries.sort();
    let mut acc = String::new();
    for path in entries {
        acc.push_str(&read(path));
        acc.push('\n');
    }
    acc
}

pub(crate) fn non_test_source(text: &str) -> &str {
    text.split("#[cfg(test)]").next().unwrap_or(text)
}

pub(crate) fn rust_files_under(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(path) = stack.pop() {
        let entries =
            fs::read_dir(&path).unwrap_or_else(|err| panic!("read_dir {}: {err}", path.display()));
        for entry in entries {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                out.push(path);
            }
        }
    }
    out
}

pub(crate) fn assert_contains_all(text: &str, items: &[&str], context: &str) {
    for item in items {
        assert!(text.contains(item), "{context}: missing {item:?}");
    }
}

pub(crate) fn assert_forbids_all(text: &str, items: &[&str], context: &str) {
    for item in items {
        assert!(!text.contains(item), "{context}: found forbidden {item:?}");
    }
}

pub(crate) fn assert_files_forbid(files: &[&str], items: &[&str], context: &str) {
    for file in files {
        assert_forbids_all(&read_rel(file), items, &format!("{file}: {context}"));
    }
}

pub(crate) fn assert_files_require(files: &[&str], items: &[&str], context: &str) {
    for file in files {
        assert_contains_all(&read_rel(file), items, &format!("{file}: {context}"));
    }
}

pub(crate) fn assert_not_exists(rel: &str, context: &str) {
    assert!(!repo_root().join(rel).exists(), "{context}: {rel}");
}
