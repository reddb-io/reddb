#!/usr/bin/env python3
"""Refuse a Rust test that no workflow compiles.

A test behind `#[cfg(feature = "x")]`, or in a target with `required-features`,
is left out without a word when no test command switches `x` on, and the run is
green without it. This check reads the test commands of the workflows and asks
for each such test whether one of them compiles it.
"""

import pathlib
import re
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent

# Files that no workflow compiles on purpose, each with its reason.
ON_PURPOSE = {
    "crates/reddb-server/tests/s3_conditional_writes_live.rs": "needs a real S3 account",
}

# The flags of `cargo test` and `cargo nextest run` with a value of their own.
WITH_VALUE = {
    *("-p", "--package", "-F", "--features", "--test", "--bin", "--partition", "--profile"),
    *("-E", "--filter-expr", "--target", "--manifest-path", "-j", "--jobs", "--retries"),
}

CFG = re.compile(r"#(!?)\[cfg\((.*?)\)\]", re.S)
TEST = re.compile(r"#\[(?:tokio::)?test\b|proptest!")


def holds(condition, features):
    """The value of a `cfg` condition. What isn't a feature counts as true."""
    tokens = re.findall(r'[\w-]+\s*=\s*"[^"]*"|\w+|[(),]', condition)
    at = 0

    def one():
        nonlocal at
        word = tokens[at]
        at += 1
        if at < len(tokens) and tokens[at] == "(":
            at += 1
            values = []
            while tokens[at] != ")":
                if tokens[at] == ",":
                    at += 1
                else:
                    values.append(one())
            at += 1
            # None stands for "not a feature", so that `not(unix)` holds too.
            known = [value for value in values if value is not None]
            if not known:
                return None
            if word == "any" and len(known) < len(values):
                return True
            return {"all": all, "any": any, "not": lambda v: not v[0]}[word](known)
        return word.split('"')[1] in features if word.startswith("feature") else None

    return one() is not False


def packages():
    """Name, folder and manifest of each package of the workspace."""
    folders = [ROOT, *(manifest.parent for manifest in sorted(ROOT.glob("crates/*/Cargo.toml")))]
    for folder in folders:
        manifest = tomllib.loads((folder / "Cargo.toml").read_text(encoding="utf-8"))
        yield manifest["package"]["name"], folder, manifest


def with_implied(features, manifest):
    table, todo, done = manifest.get("features", {}), list(features), set()
    while todo:
        feature = todo.pop()
        if feature not in done:
            done.add(feature)
            todo += [name for name in table.get(feature, []) if name in table]
    return done


def commands():
    """The test commands of the workflows and of the scripts they call."""
    for source in [*ROOT.glob(".github/**/*.yml"), *ROOT.glob("scripts/nextest-*.sh")]:
        text = re.sub(r"\\\n\s*", " ", source.read_text(encoding="utf-8"))
        for call in re.findall(r"cargo (?:\+\S+ )?(?:test|nextest run) [^;&|#\n]*", text):
            words = call.replace('"', " ").replace("=", " ").split()
            if "--doc" in words or "--manifest-path" in words:
                continue

            def after(*flags):
                return [words[n + 1] for n, word in enumerate(words[:-1]) if word in flags]

            yield {
                "packages": after("-p", "--package"),
                "workspace": "--workspace" in words or "--all" in words,
                "features": {
                    name for value in after("--features", "-F") for name in value.split(",")
                },
                "all features": "--all-features" in words,
                "default": "--no-default-features" not in words,
                "targets": after("--test"),
                "no targets": "--lib" in words or "--bins" in words,
                "names": names_in(words),
            }


def names_in(words):
    """The names that a command asks for. Without any it runs every test."""
    start = next(n for n, word in enumerate(words) if word in ("test", "run")) + 1
    return [
        word
        for before, word in zip(words[start - 1 :], words[start:])
        if re.fullmatch(r"[\w:]+", word) and before not in WITH_VALUE
    ]


def asks_for(run, names):
    """Whether a command with names of tests means one with these parts of a path."""
    return not run["names"] or any(
        all(any(part in name for name in names) for part in wanted.split("::") if part)
        for wanted in run["names"]
    )


def switched_on_by_others(name, every):
    """The features of `name` that other packages of the workspace ask for."""
    shared, on = every[0][2]["workspace"]["dependencies"], set()
    for _, _, manifest in every:
        for table in ("dependencies", "dev-dependencies"):
            for dependency, options in manifest.get(table, {}).items():
                if isinstance(options, dict):
                    common = shared.get(dependency) if options.get("workspace") else options
                    common = common if isinstance(common, dict) else {}
                    if common.get("package", dependency) == name:
                        on.update(common.get("features", []), options.get("features", []))
    return on


def tests_behind_features(folder, manifest):
    """File, line, target, condition and the parts of the path of each test.

    The target is None in `src`.
    """
    for target in manifest.get("test", []):
        if target.get("required-features"):
            needed = ", ".join(f'feature = "{name}"' for name in target["required-features"])
            path = folder / target.get("path", f"tests/{target['name']}.rs")
            names = re.findall(r"\b(?:mod|fn) (\w+)", path.read_text(encoding="utf-8"))
            yield path, 1, target["name"], f"all({needed})", names

    # The files that a target takes in with `#[path = "…"]`.
    tops = {top: top.stem for top in folder.glob("tests/*.rs")}
    for target in manifest.get("test", []):
        tops[folder / target.get("path", f"tests/{target['name']}.rs")] = target["name"]
    target_of = {}
    for top, name_of_top in tops.items():
        todo = [top.resolve()]
        while todo:
            file = todo.pop()
            target_of.setdefault(file, set()).add(name_of_top)
            for name in re.findall(r'#\[path = "([^"]+)"\]', file.read_text(encoding="utf-8")):
                child = (file.parent / name).resolve()
                if child.exists() and name_of_top not in target_of.get(child, set()):
                    todo.append(child)

    for file in [*folder.glob("tests/**/*.rs"), *folder.glob("src/**/*.rs")]:
        text = file.read_text(encoding="utf-8")
        in_src = file.is_relative_to(folder / "src")
        targets = [None] if in_src else sorted(target_of.get(file.resolve(), []))
        above = [*file.relative_to(folder).with_suffix("").parts[1:]]
        above += re.findall(r"^mod (\w+)", text, re.M)
        for found in CFG.finditer(text):
            if "feature" not in found[2]:
                continue
            rest = text[found.end() :]
            module = None
            if found[1]:
                here = text
            else:
                # The item below: further attributes, comments and its first line.
                here = re.match(r"(?:\s*(?:#\[[^\n]*\]|//[^\n]*))*\s*[^\n]*", rest)[0]
                module = re.search(r"\bmod (\w+)\s*([;{])", here)
                if module and module[2] == "{":
                    here = rest.split("\n}", 1)[0]
                elif module:
                    top = file.stem in ("lib", "main", "mod")
                    base = file.parent if top else file.with_suffix("")
                    files = [base / f"{module[1]}.rs", *(base / module[1]).glob("**/*.rs")]
                    here = "".join(f.read_text(encoding="utf-8") for f in files if f.exists())
            # `#[test]` may also stand above the condition.
            above_it = re.search(r"(?:^[ \t]*(?:#\[|//)[^\n]*\n)*[ \t]*\Z", text[: found.start()], re.M)
            if TEST.search(here) or (not found[1] and TEST.search(above_it[0])):
                line = text.count("\n", 0, found.start()) + 1
                names = above + re.findall(r"\b(?:mod|fn) (\w+)", here)
                names += [module[1]] if module else []
                for target in targets:
                    yield file, line, target, found[2], names


def compiles(run, name, root, target, condition, names, manifest, others):
    if not (run["workspace"] or name in run["packages"] or (root and not run["packages"])):
        return False
    if not asks_for(run, names):
        return False
    if target is None and run["targets"]:
        return False
    if target is not None and target not in run["targets"]:
        if run["targets"] or run["no targets"]:
            return False
    features = set(manifest.get("features", {})) if run["all features"] else set(run["features"])
    if run["default"]:
        features.add("default")
    if run["workspace"]:
        features |= others
    return holds(condition, with_implied(features, manifest))


def main():
    every, runs, faults = list(packages()), list(commands()), set()
    assert runs, "no test command found in the workflows"
    for name, folder, manifest in every:
        others = switched_on_by_others(name, every)
        for file, line, target, condition, names in tests_behind_features(folder, manifest):
            place = file.relative_to(ROOT).as_posix()
            if place not in ON_PURPOSE and not any(
                compiles(run, name, folder == ROOT, target, condition, names, manifest, others)
                for run in runs
            ):
                condition = " ".join(condition.split())
                faults.add(f"{place}:{line}: no workflow compiles this test: cfg({condition})")
    if faults:
        sys.exit("\n".join(sorted(faults)))
    print("A workflow compiles every test behind a feature.")


if __name__ == "__main__":
    main()
