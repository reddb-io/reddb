---
"@reddb-io/cli": patch
---

Replace the global pager file mutex on cold page reads with `RwLock<F>` and lock-free positional disk I/O (`pread` on Unix via `FileExt::read_exact_at`, `seek_read` loop on Windows via `FileExt::seek_read`) through an optional `VfsFile::read_exact_at` path, falling back seamlessly to exclusive `seek` + `read_exact` for non-positional/WASM/in-memory backends.
