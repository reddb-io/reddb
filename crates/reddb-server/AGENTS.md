# reddb-server Agent Notes

## Parser coverage

Run `make coverage-parser` from the repository root to write the LCOV report
to `target/parser.lcov`. Coverage of the parser and lexer is advisory. The
target is 90% per file.

For a terminal report run `cargo llvm-cov --lib -p reddb-io-server -- storage::query`.
