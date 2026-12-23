const std = @import("std");
const reddb = @import("reddb");

const t = std.testing;

test "live red server parameterized query smoke" {
    var env = try std.process.getEnvMap(t.allocator);
    defer env.deinit();
    if (env.get("RED_SMOKE") == null or !std.mem.eql(u8, env.get("RED_SMOKE").?, "1")) return;
    const red_bin = env.get("RED_BIN") orelse return;

    const port: u16 = 5597;
    const tmp_path = try std.fmt.allocPrint(t.allocator, "/tmp/reddb-zig-smoke-{d}", .{std.time.nanoTimestamp()});
    defer t.allocator.free(tmp_path);
    try std.fs.makeDirAbsolute(tmp_path);
    defer std.fs.deleteTreeAbsolute(tmp_path) catch {};
    const data_path = try std.fmt.allocPrint(t.allocator, "{s}/zig-smoke.db", .{tmp_path});
    defer t.allocator.free(data_path);

    var child = std.process.Child.init(&.{
        red_bin,
        "server",
        "--path",
        data_path,
        "--bind",
        "127.0.0.1:5597",
    }, t.allocator);
    child.stdin_behavior = .Ignore;
    child.stdout_behavior = .Ignore;
    child.stderr_behavior = .Ignore;
    try child.spawn();
    defer {
        _ = child.kill() catch {};
        _ = child.wait() catch {};
    }

    var conn = try waitForConnect(t.allocator, port);
    defer {
        conn.close();
        conn.deinit();
        t.allocator.destroy(conn);
    }

    try conn.ping();
    const select_one = try conn.query("SELECT 1", .{});
    defer t.allocator.free(select_one);
    try t.expect(std.mem.indexOf(u8, select_one, "\"ok\":true") != null);

    const create = try conn.query("CREATE TABLE zig_params (id INT, name TEXT)", .{});
    defer t.allocator.free(create);

    const inserted = try conn.query(
        "INSERT INTO zig_params (id, name) VALUES ($1, $2)",
        .{ @as(i64, 42), "alice" },
    );
    defer t.allocator.free(inserted);

    const selected = try conn.query(
        "SELECT name FROM zig_params WHERE id = $1 AND name = $2",
        .{ @as(i64, 42), "alice" },
    );
    defer t.allocator.free(selected);
    try t.expect(std.mem.indexOf(u8, selected, "alice") != null);

    // insert, bulkInsert, get and delete store and remove rows over HTTP.
    // The RedWire connection of this driver has only `query`.
    var http = try reddb.http.Client.init(t.allocator, "http://127.0.0.1:5597", null);
    defer http.deinit();
    t.allocator.free(try http.getHealth());
    t.allocator.free(try http.query("CREATE TABLE calls_http (id INT, name TEXT)"));
    t.allocator.free(try http.insert("calls_http", "{\"id\":1,\"name\":\"ann\"}"));
    t.allocator.free(try http.bulkInsert("calls_http", "[{\"id\":2,\"name\":\"bob\"},{\"id\":3,\"name\":\"cid\"}]"));
    const names = "SELECT name FROM calls_http ORDER BY id";
    const stored = try http.query(names);
    defer t.allocator.free(stored);
    for ([_][]const u8{ "\"ann\"", "\"bob\"", "\"cid\"" }) |name| {
        try t.expect(std.mem.indexOf(u8, stored, name) != null);
    }

    const row = try http.query("SELECT rid FROM calls_http WHERE id = 1");
    defer t.allocator.free(row);
    const start = (std.mem.indexOf(u8, row, "\"rid\":") orelse return error.NoRid) + 6;
    const end = std.mem.indexOfNonePos(u8, row, start, "0123456789") orelse row.len;
    const got = try http.get("calls_http", row[start..end]);
    defer t.allocator.free(got);
    try t.expect(std.mem.indexOf(u8, got, "\"ann\"") != null);
    t.allocator.free(try http.delete("calls_http", row[start..end]));
    const left = try http.query(names);
    defer t.allocator.free(left);
    try t.expect(std.mem.indexOf(u8, left, "\"ann\"") == null);
    try t.expect(std.mem.indexOf(u8, left, "\"bob\"") != null);
    // `zig build test` names no tests, and CI must see that this one ran.
    std.debug.print("Zig client calls ran\n", .{});
}

fn waitForConnect(allocator: std.mem.Allocator, port: u16) !*reddb.Conn {
    const deadline = std.time.milliTimestamp() + 60_000;
    var uri_buf: [64]u8 = undefined;
    const uri = try std.fmt.bufPrint(&uri_buf, "red://127.0.0.1:{d}", .{port});
    while (std.time.milliTimestamp() < deadline) {
        const conn = reddb.connect(allocator, uri, null) catch {
            std.time.sleep(50 * std.time.ns_per_ms);
            continue;
        };
        conn.ping() catch {
            conn.close();
            conn.deinit();
            allocator.destroy(conn);
            std.time.sleep(50 * std.time.ns_per_ms);
            continue;
        };
        return conn;
    }
    return error.ServerDidNotAcceptConnections;
}
