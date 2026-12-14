#!/usr/bin/env python3
"""Compare normalized production Rust lines in two Git trees without a checkout.

Requires rustfmt, tree-sitter==0.26.1 and tree-sitter-rust==0.24.2.
Counts source before macro expansion, excluding recognized tests and comments.
"""
from __future__ import annotations

import argparse
import io
import json
import re
import subprocess
import tempfile
from pathlib import Path, PurePosixPath

import tree_sitter as ts
import tree_sitter_rust

LANGUAGE = ts.Language(tree_sitter_rust.language())
QUERY = ts.Query(LANGUAGE, "(attribute_item) @attribute (block_comment) @comment")
TEST_ATTRIBUTES = {
    "cfg(test)", "test", "tokio::test", "async_std::test", "rstest", "bench", "wasm_bindgen_test",
}
SKIP_DIRS = {"tests", "benches", "examples", "fuzz", "bench"}
DECORATORS = {"attribute_item", "line_comment", "block_comment"}


def sources(ref):
    tree = subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", ref + "^{tree}"]
    ).decode().strip()
    listing = subprocess.check_output(["git", "ls-tree", "-rz", "--full-tree", tree])
    files = {}
    for row in listing.split(b"\0"):
        if not row.endswith(b".rs"):
            continue
        meta, name = row.split(b"\t", 1)
        mode, _, oid = meta.split()
        path = PurePosixPath(name.decode("utf8", "surrogateescape"))
        if not mode.startswith(b"100") or SKIP_DIRS.intersection(path.parts[:-1]):
            continue
        if path.name == "tests.rs" or path.name.endswith(("_test.rs", "_tests.rs")):
            continue
        files[path] = oid
    return files


def analyze(source, parser):
    lines = source.split(b"\n")
    keep = {
        i for i, line in enumerate(lines) if line.strip() and not line.lstrip().startswith(b"//")
    }
    # rustfmt validates every blob. Parse only when exclusions need syntax,
    # since tree-sitter need not understand FFI extensions like wasm_bindgen.
    if b"test" not in source and b"bench" not in source and b"/*" not in source:
        return len(keep), set()
    root = parser.parse(source.replace(b"\0", b" ")).root_node
    if root.has_error:
        raise ValueError("cannot parse normalized Rust")
    matches = ts.QueryCursor(QUERY).captures(root)
    for node in matches.get("comment", []):
        start, end = node.start_point, node.end_point
        if not lines[start.row][:start.column].strip() and not lines[end.row][end.column:].strip():
            keep.difference_update(range(start.row, end.row + 1))

    external = set()
    for attr in matches.get("attribute", []):
        name = re.sub(r"\s+", "", attr.text.decode())[2:-1]
        if name not in TEST_ATTRIBUTES and not name.startswith(
            ("tokio::test(", "rstest(", "cfg(all(test,")
        ):
            continue
        item = attr.next_named_sibling
        while item and item.type in DECORATORS:
            item = item.next_named_sibling
        if not item:
            continue
        first = attr
        while first.prev_named_sibling and first.prev_named_sibling.type in DECORATORS:
            first = first.prev_named_sibling
        keep.difference_update(range(first.start_point.row, item.end_point.row + 1))
        if item.type == "mod_item" and item.child_by_field_name("body") is None:
            external.add(item.child_by_field_name("name").text.decode())
    return len(keep), external


def normalized(blobs):
    """Read and format each distinct blob once, in bounded batches of safe filenames."""
    parser = ts.Parser(LANGUAGE)
    counts = {}
    with tempfile.TemporaryDirectory() as tmp:
        config = "max_width=100,skip_children=true,newline_style=Unix"
        for offset in range(0, len(blobs), 100):
            batch = blobs[offset:offset + 100]
            stream = io.BytesIO(subprocess.check_output(
                ["git", "cat-file", "--batch"], input=b"\n".join(batch) + b"\n"
            ))
            paths = []
            for oid in batch:
                actual, kind, size = stream.readline().split()
                if actual != oid or kind != b"blob":
                    raise ValueError(f"expected Rust blob {oid!r}")
                path = Path(tmp) / (oid.decode() + ".rs")
                path.write_bytes(stream.read(int(size)))
                if stream.read(1) != b"\n":
                    raise ValueError(f"incomplete Rust blob {oid!r}")
                paths.append(path)
            subprocess.run(["rustfmt", "--edition", "2021", "--config", config, *paths], check=True)
            for oid, path in zip(batch, paths):
                try:
                    counts[oid] = analyze(path.read_bytes(), parser)
                except ValueError as error:
                    raise ValueError(f"{oid.decode()}: {error}") from error
    return counts


def total(files, counts):
    # A production file can become test-only even when its own blob never changes.
    external = set()
    for path, oid in files.items():
        parent = path.parent if path.stem in {"lib", "main", "mod"} else path.with_suffix("")
        for module in counts[oid][1]:
            external.add(parent / module)
    return sum(
        counts[oid][0] for path, oid in files.items()
        if path.with_suffix("") not in external and external.isdisjoint(path.parents)
    )


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("base")
    args.add_argument("candidate")
    refs = args.parse_args()
    before, after = sources(refs.base), sources(refs.candidate)
    counts = normalized(sorted(set(before.values()) | set(after.values())))
    base, candidate = total(before, counts), total(after, counts)
    if not base or not candidate:
        args.error("both trees must contain production Rust")
    removed = base - candidate
    print(json.dumps(dict(base=base, candidate=candidate, removed=removed,
                          reduction_pct=round(100 * removed / base, 4))))


if __name__ == "__main__":
    main()
