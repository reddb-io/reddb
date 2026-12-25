# Parser DoS Limits

The RedDB query parser ships with hard limits on input size,
recursion depth, identifier length, and consumed token count. The limits exist to keep
adversarial query strings — a small payload that triggers
unbounded recursion or memory growth — bounded by structured
errors instead of process panics or OOM.

## Defaults

| Limit                  | Default | Configured by               |
|------------------------|---------|-----------------------------|
| `max_depth`            | 16      | `ParserLimits::max_depth`   |
| `max_input_bytes`      | 1 MiB   | `ParserLimits::max_input_bytes` |
| `max_identifier_chars` | 256     | `ParserLimits::max_identifier_chars` |
| `max_tokens`           | 8192    | `ParserLimits::max_tokens`  |
| `max_values_cells`     | 65536   | not configurable            |
| `max_extra_in_tokens`  | 32768   | not configurable            |
| `max_chained_joins`    | 256     | not configurable            |

Source: `crates/reddb-rql/src/limits.rs`.

## Rationale

- **`max_depth = 16`**. Hand-written queries top out around
  10–12 levels (CTE → subquery → expression). 16 leaves focused
  headroom for generated queries while keeping nested
  SELECT/function-call payloads below the default test/fuzz
  thread stack, including the stack-sensitive fuzz seed from
  issue #1479.
- **`max_input_bytes = 1 MiB`**. Queries that exceed 1 MiB are
  almost always tooling regressions — even bulk INSERT statements
  belong on the binary `INSERT … VALUES (?, ?, ?)` path, not as a
  multi-megabyte SQL string. Refusing oversized input here keeps
  the lexer's `Chars` iterator bounded.
- **`max_identifier_chars = 256`**. Identifier-keyed HashMaps
  exist on every code path that walks an AST; capping identifier
  length keeps that pressure predictable. 256 chars covers
  legitimate UUID-tagged column names with room to spare.
- **`max_tokens = 8192`**. Flat adversarial inputs can stay under
  byte, identifier, and recursion-depth limits while still forcing
  long token streams and large expression/projection trees. Capping
  consumed tokens keeps parser work bounded for those cases. The
  parser counts each row of `VALUES` and each item of an `IN` list
  on its own, so long lists don't use up this limit.
- **`max_values_cells = 65536`** and **`max_extra_in_tokens = 32768`**
  bound those lists over the whole statement. An `IN` list of
  numbers can have about 16,000 values.

- **`max_chained_joins = 256`**. Each join makes every step that
  walks a query one call deeper. The limit counts the joins that
  lie on one path: those of a `SELECT` and of its subqueries, with
  `UNION`, `INTERSECT` and `EXCEPT` as two each. The operands of a
  set operation and the parts of a `WITH` are counted separately.
  The server applies the same limit after it fills in views and
  `WITH` parts.

## Expression Tree Invariants

Expression parsing must not duplicate an accumulated left-hand subtree
when it attaches another operator node. Infix and postfix forms consume
the existing left expression into the new parent, so chains such as
`x IN () IN ()` grow linearly with the number of parsed operators instead
of cloning prior tree state on every suffix.

## Error surface

Limit violations return a `ParseError` whose `kind` field is one
of:

- `ParseErrorKind::DepthLimit { limit_name, value }`
- `ParseErrorKind::InputTooLarge { limit_name, value }`
- `ParseErrorKind::IdentifierTooLong { limit_name, value }`
- `ParseErrorKind::TokenLimit { limit_name, value }`

Callers that want to differentiate DoS refusals from grammar
errors pattern-match on `kind`. The harness (issue #87) and the
snapshot test suite both rely on this — see
`crates/reddb-server/tests/parser_snapshots.rs` for the pinned
wording.

## Overriding limits

Construct a `Parser` with explicit limits when the default is
wrong for a workload:

```rust
use reddb_server::storage::query::parser::{Parser, ParserLimits};

let limits = ParserLimits {
    max_input_bytes: 4 * 1024 * 1024,
    ..ParserLimits::default()
};
let mut p = Parser::with_limits(input, limits)?;
let query = p.parse()?;
```

Production callers should leave the defaults alone unless they
have a measured need; replication apply and admin migration paths
that legitimately need bigger envelopes are the documented
exceptions.

## Fuzz harness

`fuzz/fuzz_targets/sql_parser.rs` (added in issue #87) feeds
arbitrary bytes into `parser::parse` and asserts no panic ever
occurs. The DoS limits described above are the ceiling that lets
the fuzzer terminate quickly — without them, libFuzzer would find
unbounded recursion and time out before reporting useful coverage.

### Local smoke run

```bash
cargo +nightly fuzz run sql_parser -- -max_total_time=10
```

### Smoke and extended runs

Manual full CI runs the four parser targets with `--dev` for 30 seconds each.
For an hour per target run `make fuzz-parsers FUZZ_SECONDS=3600` from the root.
The generated corpus stays under `fuzz/corpus/`.

### Reproducing a crash

libFuzzer writes failing inputs to `fuzz/artifacts/<target>/`.
Replay with:

```bash
cargo +nightly fuzz run sql_parser fuzz/artifacts/sql_parser/<id>
```

The harness is parser-agnostic; subsequent slices (#88, #89, #90)
plug their own parsers into the same scaffolding. See
`crates/reddb-server/tests/support/parser_hardening/README.md`
for the consumer guide.
