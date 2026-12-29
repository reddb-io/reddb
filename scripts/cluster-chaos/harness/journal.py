from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import time


_ABSENT = object()
_VALID_OUTCOMES = ("ack", "rejected", "uncertain")
_VALID_KINDS = ("insert", "update", "delete", "upsert")

EVIDENCE_SCHEMA_VERSION = "adr0089-evidence-v1"
REQUIRED_EVIDENCE_FIELDS = (
    "schema_version",
    "scenario",
    "passed",
    "commit",
    "topology",
    "policy",
    "seed",
    "epochs",
    "recovery_ms",
    "latencies",
    "operations",
    "fault_timeline",
    "recorded_at_utc",
)


def compute_latency_percentiles(samples_ms):
    values = sorted(float(x) for x in samples_ms)
    count = len(values)
    if count == 0:
        return {
            "count": 0,
            "min_ms": None,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
        }

    def percentile(pct):
        rank = max(0, min(count - 1, math.ceil((pct / 100.0) * count) - 1))
        return round(values[rank], 3)

    return {
        "count": count,
        "min_ms": round(values[0], 3),
        "p50_ms": percentile(50),
        "p95_ms": percentile(95),
        "p99_ms": percentile(99),
        "max_ms": round(values[-1], 3),
    }


def _tamper_value(value):
    if isinstance(value, str):
        return f"{value}__tampered"
    if isinstance(value, bool):
        return not value
    if isinstance(value, int):
        return value + 1
    if isinstance(value, float):
        return value + 1.0
    return "__tampered__"


def _phantom_key(existing_keys):
    if existing_keys and all(isinstance(k, int) for k in existing_keys):
        candidate = max(existing_keys) + 1
        while candidate in existing_keys:
            candidate += 1
        return candidate
    candidate = "__phantom_key_0__"
    idx = 0
    while candidate in existing_keys:
        idx += 1
        candidate = f"__phantom_key_{idx}__"
    return candidate


class Journal:
    """Client-side operation journal with key+value CRUD oracle and negative controls."""

    def __init__(self, path):
        self.path = Path(path)
        self.operations = {}
        self.observed = {}
        self.history = []
        self.fault_timeline = []
        self.latencies_ms = []
        self._key_states = {}
        self._resolved = {}
        self._ack_count = 0
        self._rejected_rows = []

    def event(self, stage, **fields):
        entry = dict(time_ns=time.monotonic_ns(), stage=stage, **fields)
        with self.path.open("a", encoding="utf-8") as output:
            print(json.dumps(entry), file=output)
        if stage != "write":
            self.fault_timeline.append(entry)
        return entry

    def record_latency(self, latency_ms):
        if latency_ms is not None:
            self.latencies_ms.append(float(latency_ms))

    def record(
        self,
        key,
        value,
        outcome,
        *,
        op_id=None,
        kind="insert",
        latency_ms=None,
        **details,
    ):
        if outcome not in _VALID_OUTCOMES:
            raise ValueError(outcome)
        if kind not in _VALID_KINDS:
            raise ValueError(kind)

        if kind == "insert":
            previous = self.operations.get(key)
            if previous and previous != (value, "uncertain"):
                raise AssertionError(("unexpected replay", key, previous, value))

        op = op_id if op_id is not None else f"{kind}-{key}"
        event_fields = dict(op=op, key=key, value=value, outcome=outcome, **details)
        if kind != "insert":
            event_fields["kind"] = kind
        if latency_ms is not None:
            event_fields["latency_ms"] = round(float(latency_ms), 3)
            self.record_latency(latency_ms)

        entry = self.event("write", **event_fields)
        self.history.append(entry)

        current_allowed = set(self._key_states.get(key, {_ABSENT}))
        if kind in ("insert", "upsert"):
            if outcome == "ack":
                self._key_states[key] = {("present", value)}
                self._resolved.pop(key, None)
                self._ack_count += 1
                self.operations[key] = (value, outcome)
            elif outcome == "rejected":
                self._key_states.setdefault(key, current_allowed)
                self._rejected_rows.append((key, value))
                if key not in self.operations or kind == "insert":
                    self.operations[key] = (value, outcome)
            else:
                self._key_states[key] = current_allowed | {("present", value)}
                self._resolved.pop(key, None)
                self.operations[key] = (value, outcome)
        elif kind == "update":
            if outcome == "ack":
                self._key_states[key] = {("present", value)}
                self._resolved.pop(key, None)
                self._ack_count += 1
                self.operations[key] = (value, outcome)
            elif outcome == "rejected":
                self._key_states.setdefault(key, current_allowed)
                self._rejected_rows.append((key, value))
            else:
                self._key_states[key] = current_allowed | {("present", value)}
                self._resolved.pop(key, None)
                self.operations[key] = (value, outcome)
        elif kind == "delete":
            if outcome == "ack":
                self._key_states[key] = {_ABSENT}
                self._resolved.pop(key, None)
                self._ack_count += 1
                self.operations[key] = (None, outcome)
            elif outcome == "rejected":
                self._key_states.setdefault(key, current_allowed)
            else:
                self._key_states[key] = current_allowed | {_ABSENT}
                self._resolved.pop(key, None)
                self.operations[key] = (None, outcome)

    def check(self, rows, *, record_observed=True):
        if self._ack_count == 0:
            raise AssertionError("no acknowledged writes")

        by_key = {}
        duplicates = []
        for row in rows:
            key, value = row
            if key in by_key:
                duplicates.append(row)
            else:
                by_key[key] = value
        if duplicates:
            raise AssertionError(dict(duplicates=duplicates))

        unexpected = []
        for key, value in by_key.items():
            allowed = self._key_states.get(key)
            if allowed is None or ("present", value) not in allowed:
                unexpected.append((key, value))

        missing = []
        for key, allowed in self._key_states.items():
            if key not in by_key and _ABSENT not in allowed:
                expected_values = [item[1] for item in allowed if item is not _ABSENT]
                missing.append((key, expected_values[0] if len(expected_values) == 1 else expected_values))

        if missing or unexpected:
            raise AssertionError(dict(missing=missing, unexpected=unexpected))

        new_resolved = dict(self._resolved)
        new_observed = dict(self.observed)
        for key, allowed in self._key_states.items():
            if len(allowed) <= 1:
                continue
            state = ("present", by_key[key]) if key in by_key else _ABSENT
            prior = new_resolved.get(key)
            if prior is not None and prior != state:
                raise AssertionError(("copies disagree on uncertain write", key))
            new_resolved[key] = state
            if _ABSENT in allowed and len(allowed) == 2:
                new_observed[key] = state is not _ABSENT
            else:
                new_observed[key] = None if state is _ABSENT else state[1]

        if record_observed:
            self._resolved = new_resolved
            self.observed = new_observed
        return new_observed.copy()

    def verify_negative_controls(self, valid_rows):
        """Prove that check() rejects missing, altered, duplicate, phantom, and rejected rows."""
        baseline = list(valid_rows)
        self.check(baseline, record_observed=False)

        confirmed_index = None
        for idx, (key, _value) in enumerate(baseline):
            allowed = self._key_states.get(key)
            if allowed and _ABSENT not in allowed:
                confirmed_index = idx
                break
        if confirmed_index is None:
            raise AssertionError("negative controls require at least one confirmed present row")

        key, value = baseline[confirmed_index]
        controls = {
            "missing_row": baseline[:confirmed_index] + baseline[confirmed_index + 1:],
            "altered_value": (
                baseline[:confirmed_index]
                + [(key, _tamper_value(value))]
                + baseline[confirmed_index + 1:]
            ),
            "duplicate_row": baseline + [(key, value)],
            "phantom_row": baseline + [(_phantom_key(set(self._key_states)), "phantom-value")],
        }
        for rk, rv in self._rejected_rows:
            allowed = self._key_states.get(rk, {_ABSENT})
            if ("present", rv) not in allowed:
                mutated = [row for row in baseline if row[0] != rk]
                mutated.append((rk, rv))
                controls["rejected_resurrected"] = mutated
                break

        results = {}
        for name, corrupt_rows in controls.items():
            try:
                self.check(corrupt_rows, record_observed=False)
            except AssertionError:
                results[name] = True
            else:
                raise AssertionError(
                    f"negative control {name!r} failed: corrupt rows were accepted"
                )
        return results

    def operation_summary(self):
        counts = {"total": len(self.history), "ack": 0, "rejected": 0, "uncertain": 0}
        for entry in self.history:
            outcome = entry.get("outcome")
            if outcome in counts:
                counts[outcome] += 1
        counts["resolved_uncertain"] = {str(k): v for k, v in self.observed.items()}
        return counts

    def latency_summary(self):
        return compute_latency_percentiles(self.latencies_ms)


@dataclass
class EvidenceBundle:
    """ADR 0089 structured evidence bundle written alongside each qualification run."""

    scenario: str
    passed: bool
    topology: dict = field(default_factory=dict)
    policy: dict = field(default_factory=dict)
    commit: str = field(
        default_factory=lambda: (
            os.environ.get("REDDB_COMMIT") or os.environ.get("GITHUB_SHA") or "unknown"
        )
    )
    seed: int | None = None
    epochs: dict = field(default_factory=dict)
    recovery_ms: float | None = None
    latencies: dict = field(default_factory=lambda: compute_latency_percentiles([]))
    operations: dict = field(
        default_factory=lambda: {
            "total": 0,
            "ack": 0,
            "rejected": 0,
            "uncertain": 0,
            "resolved_uncertain": {},
        }
    )
    fault_timeline: list = field(default_factory=list)
    positions: dict = field(default_factory=dict)
    metrics: dict = field(default_factory=dict)
    journal_path: str | None = None
    error: str | None = None
    schema_version: str = EVIDENCE_SCHEMA_VERSION
    recorded_at_utc: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    @classmethod
    def from_journal(
        cls,
        scenario,
        journal,
        *,
        passed,
        topology=None,
        policy=None,
        commit=None,
        seed=None,
        epochs=None,
        recovery_ms=None,
        positions=None,
        metrics=None,
        error=None,
    ):
        resolved_commit = (
            commit
            if commit is not None
            else (os.environ.get("REDDB_COMMIT") or os.environ.get("GITHUB_SHA") or "unknown")
        )
        return cls(
            scenario=scenario,
            passed=bool(passed),
            topology=dict(topology or {}),
            policy=dict(policy or {}),
            commit=resolved_commit,
            seed=seed,
            epochs=dict(epochs or {}),
            recovery_ms=None if recovery_ms is None else round(float(recovery_ms), 3),
            latencies=journal.latency_summary() if journal is not None else compute_latency_percentiles([]),
            operations=journal.operation_summary() if journal is not None else {
                "total": 0,
                "ack": 0,
                "rejected": 0,
                "uncertain": 0,
                "resolved_uncertain": {},
            },
            fault_timeline=list(journal.fault_timeline) if journal is not None else [],
            positions=dict(positions or {}),
            metrics=dict(metrics or {}),
            journal_path=str(journal.path) if journal is not None else None,
            error=error,
        )

    def to_dict(self):
        return {
            "schema_version": self.schema_version,
            "scenario": self.scenario,
            "passed": self.passed,
            "commit": self.commit,
            "topology": self.topology,
            "policy": self.policy,
            "seed": self.seed,
            "epochs": self.epochs,
            "recovery_ms": self.recovery_ms,
            "latencies": self.latencies,
            "operations": self.operations,
            "fault_timeline": self.fault_timeline,
            "positions": self.positions,
            "metrics": self.metrics,
            "journal_path": self.journal_path,
            "error": self.error,
            "recorded_at_utc": self.recorded_at_utc,
        }

    def validate(self):
        payload = self.to_dict()
        missing = [key for key in REQUIRED_EVIDENCE_FIELDS if key not in payload]
        if missing:
            raise AssertionError(f"evidence bundle missing required fields: {missing}")
        if payload["schema_version"] != EVIDENCE_SCHEMA_VERSION:
            raise AssertionError(f"unexpected schema_version: {payload['schema_version']!r}")
        if not isinstance(payload["scenario"], str) or not payload["scenario"]:
            raise AssertionError("evidence bundle scenario must be a non-empty string")
        if not isinstance(payload["passed"], bool):
            raise AssertionError("evidence bundle passed must be a bool")
        for latency_key in ("count", "min_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms"):
            if latency_key not in payload["latencies"]:
                raise AssertionError(f"evidence bundle latencies missing {latency_key!r}")
        return payload

    def write(self, path):
        target = Path(path)
        payload = self.validate()
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(payload, indent=2, sort_keys=False) + "\n", encoding="utf-8")
        return target
