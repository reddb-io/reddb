#!/usr/bin/env python3
"""Unified ADR 0089 qualification runner for RedDB cluster chaos scenarios."""
import argparse
import importlib
import json
import os
from pathlib import Path
import sys
_CHAOS_DIR = str(Path(__file__).resolve().parent)
if _CHAOS_DIR not in sys.path:
    sys.path.insert(0, _CHAOS_DIR)
from harness.runner import (
    DEFAULT_LOCK_FILE,
    discover_scenarios,
    run_scenarios,
    select_scenarios,
)
REGISTERED_CHAOS_MODULES = (
    "scenarios.step02_process_pause_fencing",
    "scenarios.step03_linearizability_partition",
    "scenarios.step04_mtls_rotation_and_rolling_upgrade",
)


def load_scenarios(scenarios_dir=None):
    """Discover qualification scenarios and ensure built-in chaos suites are registered."""
    discovered = list(discover_scenarios(scenarios_dir))
    if scenarios_dir is None:
        seen = {item.name for item in discovered}
        for module_name in REGISTERED_CHAOS_MODULES:
            module = importlib.import_module(module_name)
            for item in getattr(module, "SCENARIOS", ()):
                if item.name not in seen:
                    discovered.append(item)
                    seen.add(item.name)
    return discovered


def _annotate_skipped_results(summary, output):
    changed = False
    for entry in summary.get("scenarios", ()):
        evidence_path = entry.get("evidence")
        if not evidence_path:
            continue
        path = Path(evidence_path)
        if not path.is_file():
            continue
        payload = json.loads(path.read_text(encoding="utf-8"))
        metrics = payload.get("metrics") or {}
        if metrics.get("skipped"):
            entry["skipped"] = True
            entry["skip_reason"] = metrics.get("skip_reason")
            changed = True
            print(f"skipped {entry['scenario']}: {entry['skip_reason']}", flush=True)
    if changed:
        summary_path = Path(output).resolve() / "summary.json"
        if summary_path.is_file():
            summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary
def build_parser():
    parser = argparse.ArgumentParser(
        description="Run or list ADR 0089 RedDB cluster qualification scenarios."
    )
    parser.add_argument("binary", nargs="?", type=Path, help="Path to the red executable")
    parser.add_argument("output", nargs="?", type=Path, help="Directory for logs and evidence")
    parser.add_argument(
        "--binary",
        dest="binary_opt",
        type=Path,
        help="Path to the red executable (alternative to positional binary)",
    )
    parser.add_argument(
        "--output",
        dest="output_opt",
        type=Path,
        help="Directory for logs and evidence (alternative to positional output)",
    )
    parser.add_argument(
        "--suite",
        action="append",
        help="Qualification suite to run (e.g. step01, step02, step03, step04). Repeatable or comma-separated.",
    )
    parser.add_argument(
        "--scenario",
        "--case",
        dest="scenarios",
        action="append",
        help=(
            "Specific scenario name or case (e.g. step01.old, step02.pause_owner, "
            "step03.linearizability_partition, step04.mtls_rotation, step04.rolling_upgrade). Repeatable."
        ),
    )
    parser.add_argument(
        "--old-binary",
        dest="old_binary",
        type=Path,
        default=None,
        help=(
            "Optional starting red executable for rolling-upgrade scenarios "
            "(exported via REDDB_CHAOS_OLD_BINARY; defaults to --binary for N->N self-upgrade)."
        ),
    )
    parser.add_argument(
        "--ci",
        action="store_true",
        help="Select scenarios tagged for CI execution.",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List discovered scenarios and exit without running.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit machine-readable JSON for --list or run summary.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=0,
        help="Deterministic seed recorded in the ADR 0089 evidence bundle.",
    )
    parser.add_argument(
        "--commit",
        type=str,
        default=None,
        help="Commit SHA to record in the ADR 0089 evidence bundle.",
    )
    parser.add_argument(
        "--lock-file",
        type=Path,
        default=DEFAULT_LOCK_FILE,
        help=f"Cross-process lock file path (default: {DEFAULT_LOCK_FILE}).",
    )
    parser.add_argument(
        "--no-lock",
        action="store_true",
        help="Disable the cross-process chaos serialization lock.",
    )
    parser.add_argument(
        "--lock-timeout",
        type=float,
        default=None,
        help="Maximum seconds to wait for the chaos lock before failing.",
    )
    parser.add_argument(
        "--scenarios-dir",
        type=Path,
        default=None,
        help="Override scenarios directory for auto-discovery.",
    )
    return parser
def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    all_scenarios = load_scenarios(args.scenarios_dir)
    selected = select_scenarios(
        all_scenarios,
        suites=args.suite,
        names=args.scenarios,
        ci_only=args.ci,
    )
    if args.list:
        if args.json:
            print(json.dumps([s.to_metadata() for s in selected], indent=2))
        else:
            for s in selected:
                ci_tag = "yes" if s.ci else "no"
                print(f"{s.name}  [suite={s.suite}, ci={ci_tag}]  {s.description}")
        return 0
    binary = args.binary_opt or args.binary
    output = args.output_opt or args.output
    if binary is None or output is None:
        parser.error("running scenarios requires binary and output (or pass --list)")
    if not selected:
        parser.error("no scenarios matched the requested filters")
    previous_old_binary = os.environ.get("REDDB_CHAOS_OLD_BINARY")
    if args.old_binary is not None:
        os.environ["REDDB_CHAOS_OLD_BINARY"] = str(args.old_binary.resolve(strict=True))
    try:
        summary = run_scenarios(
            selected,
            binary,
            output,
            seed=args.seed,
            commit=args.commit,
            lock_file=args.lock_file,
            use_lock=not args.no_lock,
            lock_timeout=args.lock_timeout,
        )
    finally:
        if args.old_binary is not None:
            if previous_old_binary is None:
                os.environ.pop("REDDB_CHAOS_OLD_BINARY", None)
            else:
                os.environ["REDDB_CHAOS_OLD_BINARY"] = previous_old_binary
    summary = _annotate_skipped_results(summary, output)
    if args.json:
        print(json.dumps(summary, indent=2))
    return 0
if __name__ == "__main__":
    raise SystemExit(main())
