# Zig driver

Native Zig client for RedDB. Speaks the RedWire binary TCP protocol directly and ships an HTTP fallback that mirrors the JS driver's REST surface.

- **Source:** [`drivers/zig/`](https://github.com/reddb-io/reddb/tree/main/drivers/zig) (build via `zig build`; not yet on a registry)
- **Status:** Preview
- **Zig:** 0.14.1

## Build

```bash
cd drivers/zig
zig build              # static library at zig-out/lib/libreddb.a
zig build test         # all suites
zig build -Dzstd=true  # force-enable zstd (default: auto-detect via pkg-config)
zig build -Dzstd=false # disable zstd; compressed frames surface error.CompressedButNoZstd
zig build -Dreddb-ffi-dir=/path/to/reddb-ffi # enable embedded mode
```

## Quickstart

```zig
const std = @import("std");
const reddb = @import("reddb");

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer _ = gpa.deinit();
    const a = gpa.allocator();

    const conn = try reddb.connect(a, "red://localhost:5050", null);
    defer {
        conn.deinit();
        a.destroy(conn);
    }

    const result = try conn.query(
        "SELECT * FROM users WHERE age > $1 AND name = $2",
        .{ @as(i64, 18), "alice" },
    );
    defer a.free(result);
    std.debug.print("server said: {s}\n", .{result});
}
```

Every operation that returns `[]const u8` allocates through the supplied allocator. Free with the **same** allocator after you're done.

## Safe parameter binding

`query(sql, params)` binds positional `$N` placeholders from either native Zig
tuple values or explicit `[]const reddb.redwire.Value` values. Use it for user
input and vector values instead of interpolating values into SQL strings. The
parameterized-query design is tracked in
[ADR #352](https://github.com/reddb-io/reddb/issues/352).

```zig
const rows = try conn.query(
    "SELECT id, name FROM users WHERE id = $1 AND tenant = $2 AND deleted_at IS NULL",
    .{ @as(i64, 42), "acme" },
);
defer a.free(rows);

const embedding = [_]f32{ 0.1, 0.2, 0.3 };
const vector_params = [_]reddb.redwire.Value{.{ .vector = &embedding }};
const hits = try conn.query(
    "SEARCH SIMILAR $1 COLLECTION embeddings LIMIT 5",
    &vector_params,
);
defer a.free(hits);
```

Native Zig parameter mapping:

| Zig value | Engine value |
|-----------|--------------|
| tuple `null` / `.{ .@"null" = {} }` | Null |
| tuple `bool` / `.{ .@"bool" = bool }` | Bool |
| tuple integer / `.{ .int = i64 }` | Int |
| tuple float / `.{ .float = f64 }` | Float |
| tuple string / `.{ .text = []const u8 }` | Text |
| `.{ .bytes = []const u8 }` | Bytes |
| `.{ .vector = []const f32 }` | Vector |
| `.{ .json = []const u8 }` | Json |
| `.{ .timestamp = i64 }` | Timestamp seconds |
| `.{ .uuid = [16]u8 }` / `Value.uuidFromString(...)` | Uuid |

`query(sql, .{})` stays on the legacy single-query path. RedWire parameterized
queries require the server to advertise `FEATURE_PARAMS`; older servers raise
`ParamsUnsupported` instead of silently dropping params. HTTP sends typed params
through `/query` for non-empty param slices. Parameter slices and nested text,
bytes, vector, and JSON slices are borrowed for the duration of the call.

## Connection URIs

| URI                                            | Transport     |
|------------------------------------------------|---------------|
| `red://host:5050`                              | RedWire (TCP) |
| `reds://host:5050`                             | RedWire + TLS |
| `red://host?proto=https`                       | HTTPS REST    |
| `red:///abs/path/data.rdb`, `file:///path`     | Embedded single-file |
| `memory://`                                    | Embedded in-memory |
| `grpc(s)://host`                               | Legacy aliases |

Default port for `red://` / `reds://` is **5050** (see [ADR 0001](../../../../.red/adr/0001-redwire-tcp-protocol.md)).

Embedded mode uses the versioned shared ABI shipped with RedDB releases. Extract
the ABI bundle so the directory passed to `-Dreddb-ffi-dir` contains
`include/reddb.h` plus `lib/libreddb_ffi.so`, `lib/libreddb_ffi.dylib`, or the
Windows DLL and import library under `lib/`. Put that `lib/` directory on the
platform runtime loader path. The same `reddb.connect` API then
opens memory or file databases. Durable state, WAL, and metadata remain in the
one requested `.rdb` file, and a concurrent second writer is rejected. If the
driver is built without the ABI, embedded URIs return `EmbeddedUnavailable`.

## Auth

Sync API; one connection = one socket. SCRAM, anonymous, and bearer auth supported via `ConnectOptions` passed to `reddb.connect`.

## Limitations

- **TLS / ALPN.** `std.crypto.tls.Client` in Zig 0.14.1 doesn't expose ALPN configuration. The driver still wraps the socket in TLS but doesn't advertise `redwire/1`. If your reverse proxy is strict about ALPN, use the [Rust driver](./rust.md) until Zig's stdlib catches up.
- **gRPC / Postgres wire.** Not implemented. Use HTTPS or RedWire instead.

## Production checklist

- Use `reds://` outside localhost.
- Run the server with the [encrypted vault](../../security/vault.md).
- See [Transport TLS](../../security/transport-tls.md) for mTLS / OAuth posture.
- Track credentials in [Secret Inventory](../../operations/secrets.md).

## Driver source

[`drivers/zig/README.md`](https://github.com/reddb-io/reddb/blob/main/drivers/zig/README.md) — layout, build flags, allocator notes.
