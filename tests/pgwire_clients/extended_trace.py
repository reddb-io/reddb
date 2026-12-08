"""Record extended-query replies for the matrix in protocol version 3.0.

Scenarios follow pgrust's extended_query_session_matches_live_pg_trace.
"""

import json
import socket
import struct


def cstring(value):
    return value.encode("utf-8") + bytes(1)


def frame(tag, payload=b""):
    return tag + struct.pack("!I", len(payload) + 4) + payload


def parse(name="", sql="SELECT $1", oids=(23,)):
    return frame(b"P", cstring(name) + cstring(sql) + struct.pack("!H", len(oids))
                 + b"".join(struct.pack("!I", oid) for oid in oids))


def bind(statement="", data=(b"42",), *, portal="", binary=False):
    formats = struct.pack("!HH", 1, 1) if binary else bytes(2)
    values = b"".join(
        struct.pack("!i", -1) if value is None else struct.pack("!I", len(value)) + value
        for value in data
    )
    return frame(b"B", cstring(portal) + cstring(statement) + formats
                 + struct.pack("!H", len(data)) + values + formats)


def execute(limit=0, portal=""):
    return frame(b"E", cstring(portal) + struct.pack("!I", limit))


def target(tag, kind, name=""):
    return frame(tag, kind + cstring(name))


def read_exact(stream, size):
    data = stream.read(size)
    if len(data) != size:
        raise EOFError("server disconnected before completing the reply")
    return data


def receive_batch(stream):
    responses = []
    while True:
        tag, length = struct.unpack("!cI", read_exact(stream, 5))
        if not 4 <= length <= 1024 * 1024:
            raise ValueError(f"unexpected reply length {length}")
        payload = read_exact(stream, length - 4)
        if tag == b"E":
            # Error source locations differ between implementations and releases.
            fields = {}
            for field in payload.split(bytes(1)):
                if field[:1] in (b"S", b"C", b"M"):
                    fields[field[:1].decode()] = field[1:].decode("utf-8")
            responses.append(["E", fields])
        else:
            responses.append([tag.decode(), payload.hex()])
        if tag == b"Z":
            return responses


def scenarios():
    return {
        "unnamed_parameter": parse() + bind() + execute(),
        "describe_statement": parse("s1") + target(b"D", b"S", "s1"),
        "first_named_bind": bind("s1") + execute(),
        "second_named_bind": bind("s1", (b"7",)) + execute(),
        "empty_query": parse(sql="", oids=()) + bind(data=()) + execute(),
        "exact_row_limit": parse() + bind() + execute(1) + execute(1),
        "describe_portal": parse() + bind() + target(b"D", b"P") + execute(),
        "missing_statement": bind("missing") + execute(),
        "binary_parameter_and_result": parse() + bind(data=(struct.pack("!i", 42),), binary=True) + execute(),
        "nullable_pagination_parameters":
            parse(sql="SELECT $3 AS answer LIMIT $1 OFFSET $2", oids=(20, 20, 23))
            + bind(data=(None, None, b"42")) + target(b"D", b"P") + execute(),
        "multiple_commands_in_parse": parse(sql="SELECT 1; SELECT 2", oids=()),
        "duplicate_statement": parse("s1", "SELECT $1 AS renamed"),
        "original_statement_after_error": bind("s1") + execute(),
        "duplicate_portal": bind("s1", portal="p1") + bind("s1", portal="p1") + execute(portal="p1"),
        "close_and_rename_statement": target(b"C", b"S", "s1") + parse("s1", "SELECT $1 AS renamed"),
        "aliased_parameter": bind("s1") + target(b"D", b"P") + execute(),
        "close_statement_with_bound_portal": bind("s1", portal="p1") + target(b"C", b"S", "s1")
        + execute(portal="p1"),
    }


def main():
    result = {}
    with socket.create_connection(("127.0.0.1", 15432), timeout=5) as sock:
        with sock.makefile("rb") as stream:
            startup = struct.pack("!I", 196608) + cstring("user") + cstring("reddb")
            startup += cstring("database") + cstring("reddb") + bytes(1)
            sock.sendall(frame(b"", startup))
            greeting = receive_batch(stream)
            if ["R", "00000000"] not in greeting:
                raise ValueError("server did not complete startup authentication")
            for name, request in scenarios().items():
                sock.sendall(request + frame(b"S"))
                result[name] = receive_batch(stream)
            sock.sendall(frame(b"X"))
    print(json.dumps(result))


if __name__ == "__main__":
    main()
