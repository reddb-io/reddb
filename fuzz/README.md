# Parser Fuzzing

Run `sql_parser`, `migration_parser`, `conn_string_parser` and
`query_with_params` from the repository root with nightly Rust and protoc.

```bash
cargo +nightly install cargo-fuzz --locked
make fuzz-parsers FUZZ_SECONDS=60
```

The default time budget is 2700 seconds per target. The full CI workflow
also runs a 30-second smoke check per target when requested.

## Reproduce a Crash

Use the reproducer in `fuzz/artifacts/<target>/`.

```bash
cargo +nightly fuzz run <target> fuzz/artifacts/<target>/<artifact>
cargo +nightly fuzz tmin <target> fuzz/artifacts/<target>/<artifact> -- -max_total_time=60
```

If the minimized input becomes a regression test, add it to the matching parser
test or to `crates/reddb-server/tests/conformance/negative/`.

## Corpus

The Make target seeds `fuzz/corpus/sql_parser` from parser conformance TOMLs.
The evolved corpus stays in the local, git-ignored `fuzz/corpus/` directory.
