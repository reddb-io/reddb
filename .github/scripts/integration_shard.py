"""Assign integration targets before Cargo links their test executables."""
import json
import subprocess
import sys


def shard_targets(metadata, index, total):
    if not 1 <= index <= total:
        raise ValueError("invalid integration shard")
    enabled = {node["id"]: set(node["features"]) for node in metadata["resolve"]["nodes"]}
    members = set(metadata["workspace_members"])
    names = set()
    for package in metadata["packages"]:
        if package["id"] not in members:
            continue
        for target in package["targets"]:
            if target["kind"] != ["test"] or not target["test"]:
                continue
            required = set(target.get("required-features", []))
            if not required <= package["features"].keys():
                raise ValueError(f"unsupported required features for {target['name']}: {required}")
            if required <= enabled[package["id"]]:
                names.add(target["name"])
    selected = sorted(names)[index - 1::total]
    if not selected:
        raise ValueError("empty integration shard")
    return selected


def main(index, total):
    metadata = json.loads(subprocess.check_output([
        "cargo", "metadata", "--locked", "--format-version", "1",
        "--filter-platform", "x86_64-unknown-linux-gnu",
    ]))
    names = shard_targets(metadata, index, total)
    print(f"Integration shard {index}/{total} selects {len(names)} target names", flush=True)
    args = [arg for name in names for arg in ("--test", name)]
    return subprocess.call([
        "cargo", "nextest", "run", "--workspace", "--locked", "--profile", "ci",
        "-E", "kind(test)", *args,
    ])


if __name__ == "__main__":
    sys.exit(main(int(sys.argv[1]), int(sys.argv[2])))
