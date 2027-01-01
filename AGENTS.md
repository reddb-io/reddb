# Repository Guidelines

Behavioral guidelines to reduce common LLM coding mistakes. Merge these with explicit user instructions and repository-specific constraints.

Tradeoff: these guidelines bias toward caution over speed. For trivial tasks, use judgment.

## 1. Think Before Coding

Do not assume. Do not hide confusion. Surface tradeoffs before implementing.

- State assumptions explicitly.
- If multiple interpretations exist, present them instead of choosing silently.
- If a simpler approach exists, say so and push back when warranted.
- If something is unclear, stop, name the ambiguity, and ask.

For RedDB, be especially careful with transaction semantics, WAL behavior, locking, persistence ordering, tenancy, RLS, and wire compatibility. This is a database engine; correctness is more important than convenience.

## 2. Simplicity First

Write the minimum code that solves the problem. Nothing speculative.

- No features beyond what was requested.
- No abstractions for single-use code.
- No extra flexibility or configurability unless asked for.
- No error handling for impossible scenarios.
- If 200 lines can be 50, rewrite it.

Ask: would a senior engineer call this overcomplicated? If yes, simplify. Prefer explicit, boring code in storage and query paths over clever compactness.

## 3. Surgical Changes

Touch only what you must. Clean up only your own mess.

When editing existing code:

- Do not improve adjacent code, comments, or formatting without a task-driven reason.
- Do not refactor code that is not part of the request.
- Match the local style, even if you would choose differently.
- If you notice unrelated dead code, mention it; do not delete it.

When your change creates orphans:

- Remove imports, variables, and functions made unused by your edit.
- Do not remove pre-existing dead code unless asked.

Test every diff line against the request: each changed line should trace directly to the task.

## 4. Goal-Driven Execution

Define success criteria and loop until verified.

- "Add validation" -> add tests for invalid inputs, then make them pass.
- "Fix the bug" -> reproduce it with a test, then make it pass.
- "Refactor X" -> verify behavior before and after.

For multi-step work, state a short plan with verification points:

1. Step -> verify with a concrete check.
2. Step -> verify with a concrete check.
3. Step -> verify with a concrete check.

Strong success criteria enable independent execution. Weak requests like "make it work" require clarification.

## Project structure and checks

### Repository layout

| Path | Role |
| --- | --- |
| `src/` | Umbrella `reddb` library re-export and `red` CLI binary entry point. |
| `crates/` | Rust workspace crates (see table below). |
| `tests/` | Repository-wide Rust grouped suites (`tests/grouped/`), Node contracts, Python tooling tests, Compose/PGWire/system/chaos suites, and cross-driver fixtures. |
| `drivers/` | Language drivers (`js`, `js-client`, `node`, `bun`, `python`, `python-asyncio`, `go`, `dotnet`, `java`, `kotlin`, `php`, `dart`, `cpp`, `zig`). |
| `packages/` | JS/TS workspace packages (`browser`, `browser-example`, `docs-site`, `mcp`, `internal-asset-fetcher`, `internal-bin-resolver`). |
| `docs/` | Published docs site pages (`docs/pages/`), archived references/quickstarts/contract matrices (`docs/legacy/`), and release notes (`docs/release/`). |
| `charts/`, `docker/` | Production Helm chart (`charts/reddb/`) and container image configuration. |
| `scripts/`, `bench/` | CI/release/docs/benchmark scripts and regression benchmarks. |

### Workspace crates

| Crate | Responsibility |
| --- | --- |
| `crates/reddb-types` | Logical type vocabulary (`Value`, `DataType`, `Row`, `SqlTypeName`); depends on no other workspace crate. |
| `crates/reddb-crypto` | Per-page encryption-at-rest envelope (AES-256-GCM) and key parsing. |
| `crates/reddb-rql` | RQL/SQL front-end lexer, DoS limits, and SQLite-corpus conformance authority. |
| `crates/reddb-wire` | Wire protocol vocabulary: connection strings, RedWire frames, codecs, PG wire codecs, replication messages. |
| `crates/reddb-grpc-proto` | Generated gRPC protobuf types and Tonic client/server stubs. |
| `crates/reddb-file` | Single-file `.rdb` artifact layout, WAL, snapshots, checkpoints, locks, and recovery. |
| `crates/reddb-engine` | Shared query execution and storage primitives for native and WebAssembly runtimes. |
| `crates/reddb-topology` | Pure, zero-IO cluster topology, membership, ownership, partitioning, routing, and placement domain authority. |
| `crates/reddb-server` | Server engine: storage, runtime, cluster coordinator, replication, auth/vault, MCP, AI, and HTTP/gRPC/RedWire/PGWire servers (see `crates/reddb-server/AGENTS.md`). |
| `crates/reddb-client` | Official Rust client (embedded, gRPC, HTTP, RedWire) plus REPL/`red_client` connector. |
| `crates/reddb-client-connector` | Deprecated compatibility shim superseded by `crates/reddb-grpc-proto`. |
| `crates/reddb-ffi` | Stable C ABI (`include/reddb.h`) for embedding the single-file engine. |
| `crates/reddb-wasm` | WebAssembly browser bindings for local `.rdb` artifacts, SQL, and transactions. |
| `crates/reddb-mcu` | Experimental bounded embedded storage host package. |
| `crates/reddb-cluster-sim` | Single-threaded deterministic simulation testing (DST) crate for distributed primitives (`publish = false`). |
| `crates/unreliable-libc` | `LD_PRELOAD` libc fault-injection shim and WAL recovery-invariant oracle for DST (`publish = false`). |

### Crate naming and publishing rules

- **Published crates** (anything on the runtime dependency chain of `reddb-io` or `reddb-io-client`): must use `name = "reddb-io"` or `name = "reddb-io-<suffix>"` on crates.io, with `[lib] name = "reddb_<suffix>"` for internal Rust imports. Enforced by `scripts/release/check-registry-names.mjs`.
- **Internal-only crates** (test/DST helpers, FFI/Wasm bindings, shims not published to crates.io): must set `publish = false` so release tooling skips them.

### Test layout and placement rules

**Search before creating a new test file.** For server or SQL behavior, check existing tests in `tests/grouped/<domain>/`, `crates/reddb-server/tests/grouped/<domain>/`, `crates/<crate>/tests/`, and `crates/<crate>/src/` first, and extend the matching test module instead of creating a parallel suite in a different directory.

| What you are testing | Where it belongs | How to run it |
| --- | --- | --- |
| Private module internals | `#[cfg(test)] mod tests` inside the owning file in `crates/<crate>/src/` or `src/` | `cargo test --locked -p <pkg> --lib <filter>` |
| Public API of one focused crate (`types`, `crypto`, `rql`, `wire`, `file`, `engine`, `client`, `mcu`, `unreliable-libc`) | `crates/<crate>/tests/` | `cargo test --locked -p <pkg> --test <target>` |
| Cross-crate, SQL, runtime, CLI, auth, replication, HTTP/gRPC/RedWire, persistence, or chaos integration | `tests/grouped/<domain>/` registered via `#[path = "..."] mod ...;` in its `tests/grouped/<harness>.rs` (reuse `tests/support/` and `tests/common/`) | `cargo test --locked --test grouped_<harness> <mod>::` |
| Server integration needing `reddb-server`-only dev-dependencies (`insta`, `proptest`, `tokio-tungstenite`) or `crates/reddb-server/tests/support/` | `crates/reddb-server/tests/grouped/<domain>/` registered in its `grouped/<domain>.rs` harness (`server_<domain>`). Standalone targets in `crates/reddb-server/tests/` are reserved for `insta` snapshots, `tracked_alloc` (`#[global_allocator]`), and feature-gated suites. | `cargo test --locked -p reddb-io-server --test server_<domain> <mod>::` |
| CI, docs, release, or script contracts | `tests/contracts/*.test.mjs` (Node) or `tests/tooling/test_*.py` (Python) | `node --test tests/contracts/<file>` or `python3 -m unittest discover -s tests/tooling` |
| Language drivers, JS/TS packages, Docker/Compose, PGWire, or shared fixtures | `drivers/<lang>/`, `packages/<pkg>/`, `tests/compose/`, `tests/pgwire_clients/`, `tests/system/`, `tests/cluster-chaos/` (share inputs via `tests/fixtures/conformance/`) | Native runner per directory (see [test guide](tests/README.md)) |

- **Never leave loose `.rs` files under `tests/` or `crates/reddb-server/tests/`.** Both manifests set `autotests = false`, and `tests/contracts/ci-contract.test.mjs` fails if any Rust test file in either directory is not owned by a declared harness.
- See the [test guide](tests/README.md) for the complete list of grouped harnesses, shared helpers, and manual/Docker suites.

Run `cargo check` after non-trivial changes. Prefer `make test-fast` for the default Rust checks and run the suite that covers your change. Use `make fmt` and `make lint` for formatting and Clippy. See [development checks](.github/workflows/README.md) for CI and release policy.

## Style, Commits, and PRs

Rust uses edition 2021 and `rustfmt.toml` sets `max_width = 100`. Use `snake_case` for files, modules, and functions; `PascalCase` for types and traits; and `SCREAMING_SNAKE_CASE` for constants.

See [`STYLE.md`](STYLE.md) for the house engineering style (error handling, assertions, function shape, naming, off-by-one, performance, bounded untrusted input) — a TigerStyle-derived subset.

Recent commits follow Conventional Commit style such as `feat(views): ...`, `fix(timeseries): ...`, `docs: ...`, and `chore: ...`. Keep commit subjects imperative and scoped when useful. PRs should describe the behavioral change, note storage or compatibility risks, link the issue when available, and list the verification commands that were run.

## Security & Configuration

Never commit provider secrets or local credentials. Use environment variables such as `REDDB_AI_PROVIDER` and `REDDB_{PROVIDER}_API_KEY`. Avoid editing generated or runtime artifacts like `target/`, `wal/`, and ad hoc local database files unless the task explicitly requires it.

## Repository tools

Track issues and proposals in [GitHub Issues](https://github.com/reddb-io/reddb/issues) using the `gh` CLI.

### MCP config

Recommended checked-in `.mcp.json`:

```json
{
  "mcpServers": {
    "reddb": {
      "command": "npx",
      "args": ["-y", "@reddb-io/mcp"],
      "env": {
        "REDDB_MCP_URI": "${REDDB_MCP_URI:-memory://}"
      }
    }
  }
}
```

Set `REDDB_MCP_URI` in the host environment for file-backed or remote targets; do not commit credentials into `.mcp.json`.

### LLM reference

Use `docs/legacy/llms.txt` for the generated agent-facing RedDB reference. The docs site publishes the same file at `/llms.txt`, and MCP knowledge resources serve the same generated source sections.

## Development workflow

Work in an isolated worktree and leave the primary checkout on its existing branch. Push the task branch, open or reuse a pull request, and follow the required checks and reviews through merge. Report any remaining blockers.
