from dataclasses import dataclass
import importlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from typing import Any, Callable

if os.name == "nt":
    import msvcrt
else:
    import fcntl


DEFAULT_LOCK_FILE = Path(tempfile.gettempdir()) / "reddb-adr0089-chaos.lock"
SCENARIOS_DIR = Path(__file__).resolve().parent.parent / "scenarios"


class LockTimeoutError(TimeoutError):
    """Raised when the cross-process chaos lock cannot be acquired within timeout."""


class FileLock:
    """Cross-platform advisory file lock (Windows msvcrt / POSIX fcntl)."""

    def __init__(self, path=DEFAULT_LOCK_FILE, *, timeout=None, poll_interval=0.05):
        self.path = Path(path)
        self.timeout = timeout
        self.poll_interval = float(poll_interval)
        self._fd = None

    def _try_lock_fd(self, fd):
        if os.name == "nt":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock_fd(self, fd):
        if os.name == "nt":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)

    def acquire(self, *, blocking=True, timeout=None):
        if self._fd is not None:
            return True
        self.path.parent.mkdir(parents=True, exist_ok=True)
        effective_timeout = self.timeout if timeout is None else timeout
        deadline = (
            None
            if (not blocking or effective_timeout is None)
            else time.monotonic() + float(effective_timeout)
        )
        fd = os.open(str(self.path), os.O_CREAT | os.O_RDWR, 0o666)
        try:
            while True:
                try:
                    self._try_lock_fd(fd)
                    self._fd = fd
                    return True
                except OSError:
                    if not blocking:
                        os.close(fd)
                        return False
                    if deadline is not None and time.monotonic() >= deadline:
                        os.close(fd)
                        raise LockTimeoutError(
                            f"timed out waiting for chaos lock {self.path}"
                        )
                    time.sleep(self.poll_interval)
        except BaseException:
            if self._fd is None:
                try:
                    os.close(fd)
                except OSError:
                    pass
            raise

    def release(self):
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            self._unlock_fd(fd)
        finally:
            os.close(fd)

    def __enter__(self):
        acquired = self.acquire(blocking=self.timeout != 0, timeout=self.timeout)
        if not acquired:
            raise LockTimeoutError(f"chaos lock {self.path} is held by another process")
        return self

    def __exit__(self, exc_type, exc, tb):
        self.release()
        return False


@dataclass(frozen=True)
class Scenario:
    name: str
    suite: str
    case: str
    description: str
    fn: Callable[..., Any]
    ci: bool = True

    def to_metadata(self):
        return {
            "name": self.name,
            "suite": self.suite,
            "case": self.case,
            "ci": self.ci,
            "description": self.description,
        }


def _matching_scenario_files(directory):
    if not directory.is_dir():
        return []
    candidates = []
    for pattern in ("step*.py", "workload_*.py"):
        candidates.extend(directory.glob(pattern))
    seen = {}
    for file_path in candidates:
        if file_path.is_file() and not file_path.name.startswith("_"):
            seen[file_path.name] = file_path
    return [seen[name] for name in sorted(seen)]


def _load_scenario_module(file_path, default_dir):
    resolved_file = file_path.resolve()
    if resolved_file.parent == default_dir.resolve():
        chaos_root = str(default_dir.resolve().parent)
        if chaos_root not in sys.path:
            sys.path.insert(0, chaos_root)
        return importlib.import_module(f"scenarios.{resolved_file.stem}")

    module_name = f"_adr0089_discovered_{resolved_file.stem}_{abs(hash(str(resolved_file)))}"
    spec = importlib.util.spec_from_file_location(module_name, resolved_file)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load scenario module from {resolved_file}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def discover_scenarios(scenarios_dir=None):
    target_dir = Path(scenarios_dir) if scenarios_dir is not None else SCENARIOS_DIR
    discovered = []
    seen_names = set()
    for file_path in _matching_scenario_files(target_dir):
        module = _load_scenario_module(file_path, SCENARIOS_DIR)
        entries = getattr(module, "SCENARIOS", None)
        if entries is None:
            register_fn = getattr(module, "register_scenarios", None)
            entries = register_fn() if callable(register_fn) else ()
        for item in entries:
            if not isinstance(item, Scenario):
                raise TypeError(
                    f"expected Scenario in {file_path.name}, got {type(item).__name__}"
                )
            if item.name in seen_names:
                raise ValueError(f"duplicate scenario name {item.name!r} in {file_path.name}")
            seen_names.add(item.name)
            discovered.append(item)
    return discovered


def select_scenarios(scenarios, *, suites=None, names=None, ci_only=False):
    selected = list(scenarios)
    if ci_only:
        selected = [s for s in selected if s.ci]
    if suites:
        wanted_suites = set()
        for entry in suites:
            wanted_suites.update(part.strip() for part in entry.split(",") if part.strip())
        selected = [s for s in selected if s.suite in wanted_suites]
        found_suites = {s.suite for s in selected}
        missing = sorted(wanted_suites - found_suites)
        if missing:
            raise ValueError(f"unknown suite(s): {', '.join(missing)}")
    if names:
        wanted_names = set()
        for entry in names:
            wanted_names.update(part.strip() for part in entry.split(",") if part.strip())
        matched = [
            s for s in selected if s.name in wanted_names or s.case in wanted_names
        ]
        if not matched:
            raise ValueError(f"no scenario matched: {', '.join(sorted(wanted_names))}")
        selected = matched
    return selected


def run_scenarios(
    scenarios,
    binary,
    output,
    *,
    seed=None,
    commit=None,
    lock_file=DEFAULT_LOCK_FILE,
    use_lock=True,
    lock_timeout=None,
    dir_name_fn=None,
):
    binary_path = Path(binary).resolve(strict=True)
    output_path = Path(output)
    output_path.mkdir(parents=True, exist_ok=True)
    output_resolved = output_path.resolve()

    results = []

    def execute_all():
        for scenario in scenarios:
            folder_name = dir_name_fn(scenario) if dir_name_fn else scenario.name
            root = output_resolved / folder_name
            root.mkdir(parents=True, exist_ok=False)
            bundle = scenario.fn(binary_path, root, seed=seed, commit=commit)
            evidence_path = root / "evidence.json"
            if bundle is not None and not evidence_path.exists():
                bundle.write(evidence_path)
            results.append(
                {
                    "scenario": scenario.name,
                    "suite": scenario.suite,
                    "case": scenario.case,
                    "root": str(root),
                    "evidence": str(evidence_path) if evidence_path.exists() else None,
                    "passed": True,
                }
            )
            print("passed", root, flush=True)

    if use_lock and lock_file is not None:
        with FileLock(lock_file, timeout=lock_timeout):
            execute_all()
    else:
        execute_all()

    summary = {
        "binary": str(binary_path),
        "output": str(output_resolved),
        "passed": True,
        "scenarios": results,
    }
    (output_resolved / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    return summary
