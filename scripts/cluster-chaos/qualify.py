#!/usr/bin/env python3
"""Unified ADR 0089 qualification runner for RedDB cluster chaos scenarios."""

import argparse
import json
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
        help="Qualification suite to run (e.g. step01). Repeatable or comma-separated.",
    )
    parser.add_argument(
        "--scenario",
        "--case",
        dest="scenarios",
        action="append",
        help="Specific scenario name or case (e.g. step01.old or old). Repeatable.",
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

    all_scenarios = discover_scenarios(args.scenarios_dir)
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
    if args.json:
        print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
