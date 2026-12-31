"""Exact Wing-Gong / Porcupine-style linearizability checker for per-key KV histories.

Zero third-party dependencies. Supports read, write, cas, and delete operations
with strict Jepsen semantics for uncertain outcomes:
  - ``ok`` operations MUST linearize within ``[invoke_ns, complete_ns]``.
  - ``err`` operations are guaranteed NOT to have taken effect.
  - ``uncertain`` mutating operations (write/cas/delete) MAY linearize at most
    once anywhere in ``[invoke_ns, +inf)``, OR never take effect at all.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import json
from pathlib import Path
import threading
import time
from typing import Any, Iterable

VALID_KINDS = frozenset({"read", "write", "cas", "delete"})
VALID_OUTCOMES = frozenset({"ok", "err", "uncertain"})
DEFAULT_MAX_STEPS_PER_KEY = 200_000


@dataclass(frozen=True)
class Op:
    """Single client operation recorded for linearizability verification."""

    op_id: int
    client_id: str
    key: Any
    kind: str
    value: Any = None
    expected: Any = None
    invoke_ns: int = 0
    complete_ns: int | None = None
    outcome: str = "uncertain"
    observed: Any = None
    node: str | None = None
    error: str | None = None

    def __post_init__(self) -> None:
        if self.kind not in VALID_KINDS:
            raise ValueError(f"invalid op kind {self.kind!r}; expected one of {sorted(VALID_KINDS)}")
        if self.outcome not in VALID_OUTCOMES:
            raise ValueError(
                f"invalid op outcome {self.outcome!r}; expected one of {sorted(VALID_OUTCOMES)}"
            )
        if self.invoke_ns < 0:
            raise ValueError(f"invoke_ns must be non-negative, got {self.invoke_ns}")
        if self.complete_ns is not None and self.complete_ns < self.invoke_ns:
            raise ValueError(
                f"op {self.op_id}: complete_ns ({self.complete_ns}) < invoke_ns ({self.invoke_ns})"
            )
        if self.outcome == "ok" and self.complete_ns is None:
            raise ValueError(f"op {self.op_id}: outcome='ok' requires a non-None complete_ns")

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "op_id": self.op_id,
            "client_id": self.client_id,
            "key": self.key,
            "kind": self.kind,
            "value": self.value,
            "expected": self.expected,
            "invoke_ns": self.invoke_ns,
            "complete_ns": self.complete_ns,
            "outcome": self.outcome,
            "observed": self.observed,
        }
        if self.node is not None:
            payload["node"] = self.node
        if self.error is not None:
            payload["error"] = self.error
        return payload

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Op:
        return cls(
            op_id=int(data["op_id"]),
            client_id=str(data["client_id"]),
            key=data["key"],
            kind=str(data["kind"]),
            value=data.get("value"),
            expected=data.get("expected"),
            invoke_ns=int(data["invoke_ns"]),
            complete_ns=None if data.get("complete_ns") is None else int(data["complete_ns"]),
            outcome=str(data["outcome"]),
            observed=data.get("observed"),
            node=data.get("node"),
            error=data.get("error"),
        )


@dataclass(frozen=True)
class LinearizabilityResult:
    """Result of an exact per-key linearizability check."""

    ok: bool
    violation: str | None
    checked_keys: int
    ops_checked: int
    witness_order: dict[str, list[int]] | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "violation": self.violation,
            "checked_keys": self.checked_keys,
            "ops_checked": self.ops_checked,
            "witness_order": (
                {k: list(v) for k, v in self.witness_order.items()}
                if self.witness_order is not None
                else None
            ),
        }


class HistoryRecorder:
    """Thread-safe operation history recorder with monotonic nanosecond timestamps."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._next_op_id = 1
        self._last_ns = 0
        self._ops: dict[int, Op] = {}
        self._completed: set[int] = set()

    def _next_timestamp_ns(self) -> int:
        now = time.perf_counter_ns()
        if now <= self._last_ns:
            now = self._last_ns + 1
        self._last_ns = now
        return now

    def invoke(
        self,
        client_id: str,
        key: Any,
        kind: str,
        value: Any = None,
        expected: Any = None,
        *,
        node: str | None = None,
    ) -> int:
        if kind not in VALID_KINDS:
            raise ValueError(f"invalid op kind {kind!r}; expected one of {sorted(VALID_KINDS)}")
        with self._lock:
            op_id = self._next_op_id
            self._next_op_id += 1
            invoke_ns = self._next_timestamp_ns()
            self._ops[op_id] = Op(
                op_id=op_id,
                client_id=str(client_id),
                key=key,
                kind=kind,
                value=value,
                expected=expected,
                invoke_ns=invoke_ns,
                complete_ns=None,
                outcome="uncertain",
                observed=None,
                node=node,
            )
            return op_id

    def complete(
        self,
        handle: int,
        outcome: str,
        observed: Any = None,
        *,
        error: str | None = None,
    ) -> Op:
        if outcome not in VALID_OUTCOMES:
            raise ValueError(
                f"invalid op outcome {outcome!r}; expected one of {sorted(VALID_OUTCOMES)}"
            )
        with self._lock:
            if handle not in self._ops:
                raise KeyError(f"unknown operation handle {handle!r}")
            if handle in self._completed:
                raise ValueError(f"operation handle {handle!r} already completed")
            pending = self._ops[handle]
            complete_ns = self._next_timestamp_ns()
            finished = Op(
                op_id=pending.op_id,
                client_id=pending.client_id,
                key=pending.key,
                kind=pending.kind,
                value=pending.value,
                expected=pending.expected,
                invoke_ns=pending.invoke_ns,
                complete_ns=complete_ns,
                outcome=outcome,
                observed=observed,
                node=pending.node,
                error=error,
            )
            self._ops[handle] = finished
            self._completed.add(handle)
            return finished

    def ops(self) -> list[Op]:
        with self._lock:
            return [self._ops[op_id] for op_id in sorted(self._ops)]

    def summary(self) -> dict[str, Any]:
        snapshot = self.ops()
        by_outcome: dict[str, int] = {"ok": 0, "err": 0, "uncertain": 0}
        by_kind: dict[str, int] = {"read": 0, "write": 0, "cas": 0, "delete": 0}
        keys_seen = set()
        for op in snapshot:
            by_outcome[op.outcome] += 1
            by_kind[op.kind] += 1
            keys_seen.add(op.key)
        return {
            "total_ops": len(snapshot),
            "keys": len(keys_seen),
            "by_outcome": by_outcome,
            "by_kind": by_kind,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "summary": self.summary(),
            "ops": [op.to_dict() for op in self.ops()],
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2) + "\n"

    def write_json(self, path: Path | str) -> Path:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(self.to_json(), encoding="utf-8")
        return target

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> list[Op]:
        return [Op.from_dict(item) for item in data.get("ops", ())]


def _freeze_state(value: Any) -> Any:
    """Convert arbitrary register values into hashable keys for memoization."""
    if value is None or isinstance(value, (bool, int, float, str, bytes)):
        return (type(value).__name__, value)
    if isinstance(value, tuple):
        return ("tuple", tuple(_freeze_state(item) for item in value))
    if isinstance(value, list):
        return ("list", tuple(_freeze_state(item) for item in value))
    if isinstance(value, dict):
        items = sorted(
            ((_freeze_state(k), _freeze_state(v)) for k, v in value.items()),
            key=lambda kv: repr(kv[0]),
        )
        return ("dict", tuple(items))
    if isinstance(value, (set, frozenset)):
        items = sorted((_freeze_state(item) for item in value), key=repr)
        return ("set", tuple(items))
    return ("repr", type(value).__name__, repr(value))


def _precedes(earlier: Op, later: Op) -> bool:
    """Return True iff completed ``earlier`` strictly precedes ``later`` in real time.

    Uncertain ops have effective completion time +inf and never precede any op.
    Half-open sequential boundaries ``[0, 10]`` followed by ``[10, 20]`` are
    strictly ordered while identical degenerate points ``[10, 10]`` and
    ``[10, 10]`` remain concurrent, preserving a strict partial order.
    """
    if earlier.outcome != "ok" or earlier.complete_ns is None:
        return False
    if earlier.complete_ns < later.invoke_ns:
        return True
    if earlier.complete_ns == later.invoke_ns:
        later_end = later.complete_ns if later.outcome == "ok" else None
        earlier_has_span = earlier.invoke_ns < earlier.complete_ns
        later_has_span = later_end is None or later.invoke_ns < later_end
        return earlier_has_span or later_has_span
    return False


def _is_read_only_observer(op: Op) -> bool:
    """Return True for ok operations that check state without mutating it."""
    if op.outcome != "ok":
        return False
    if op.kind == "read":
        return True
    if op.kind == "cas" and op.observed is False:
        return True
    return False


def _values_equal(left: Any, right: Any) -> bool:
    """Compare register values without Python's bool/int equality quirk (True == 1)."""
    if isinstance(left, bool) != isinstance(right, bool):
        return False
    return bool(left == right)


def _try_apply(op: Op, state: Any) -> tuple[bool, Any]:
    """Check whether ``op`` can linearize on ``state`` and return ``(ok, next_state)``."""
    if op.kind == "read":
        return (_values_equal(state, op.observed), state)
    if op.kind == "write":
        return (True, op.value)
    if op.kind == "delete":
        return (True, None)
    if op.kind == "cas":
        if op.outcome == "ok" and op.observed is False:
            return (not _values_equal(state, op.expected), state)
        if op.outcome == "ok" and not (
            op.observed is None
            or op.observed is True
            or _values_equal(op.observed, op.value)
        ):
            return (False, state)
        if _values_equal(state, op.expected):
            return (True, op.value)
        return (False, state)
    raise ValueError(f"unexpected op kind {op.kind!r}")


def _target_value(op: Op) -> Any:
    if op.kind == "delete":
        return None
    return op.value


def _prune_dead_uncertain_ops(req_ops: list[Op], unc_ops: list[Op]) -> list[Op]:
    """Drop uncertain writes whose output value can never affect any required op.

    Exact when no required failed-match CAS (``cas`` with ``observed is False``)
    exists on this key: any uncertain mutation setting a value never observed by
    any read and never expected by any CAS can be deleted from any valid
    linearization without changing the state seen by any other operation.
    """
    if not unc_ops:
        return []
    if any(op.kind == "cas" and op.observed is False for op in req_ops):
        return unc_ops
    needed = set()
    for op in req_ops:
        if op.kind == "read":
            needed.add(_freeze_state(op.observed))
        elif op.kind == "cas":
            needed.add(_freeze_state(op.expected))
    for op in unc_ops:
        if op.kind == "cas":
            needed.add(_freeze_state(op.expected))
    return [op for op in unc_ops if _freeze_state(_target_value(op)) in needed]


def _check_single_key(
    key: Any,
    key_ops: list[Op],
    *,
    initial_state: Any = None,
    max_steps: int = DEFAULT_MAX_STEPS_PER_KEY,
) -> tuple[bool, list[int] | None, str | None]:
    req_ops = sorted(
        (op for op in key_ops if op.outcome == "ok"),
        key=lambda op: (op.complete_ns, op.invoke_ns, op.op_id),
    )
    raw_unc_ops = sorted(
        (
            op
            for op in key_ops
            if op.outcome == "uncertain" and op.kind in ("write", "cas", "delete")
        ),
        key=lambda op: (op.invoke_ns, op.op_id),
    )
    if not req_ops:
        return (True, [], None)

    unc_ops = _prune_dead_uncertain_ops(req_ops, raw_unc_ops)
    active_ops = req_ops + unc_ops
    n_req = len(req_ops)
    n_total = len(active_ops)
    req_mask = (1 << n_req) - 1

    prereq_mask = [0] * n_total
    for i, later in enumerate(active_ops):
        bits = 0
        for j in range(n_req):
            if i != j and _precedes(active_ops[j], later):
                bits |= 1 << j
        prereq_mask[i] = bits

    read_only_indices = [i for i in range(n_req) if _is_read_only_observer(active_ops[i])]
    req_mut_indices = [i for i in range(n_req) if not _is_read_only_observer(active_ops[i])]
    unc_mut_indices = list(range(n_req, n_total))

    def drain_confluent_observers(mask: int, state: Any) -> tuple[int, list[int]]:
        """Greedily linearize eligible read-only observers matching ``state``.

        Safe (confluent) because read-only observers do not mutate state and
        placing an already-eligible observer earlier strictly relaxes real-time
        prerequisites for subsequent operations.
        """
        added: list[int] = []
        changed = True
        while changed:
            changed = False
            for idx in read_only_indices:
                bit = 1 << idx
                if mask & bit:
                    continue
                if (mask & prereq_mask[idx]) != prereq_mask[idx]:
                    continue
                ok, _ = _try_apply(active_ops[idx], state)
                if ok:
                    mask |= bit
                    added.append(active_ops[idx].op_id)
                    changed = True
        return mask, added

    def candidate_mutations(mask: int, state: Any) -> list[tuple[int, Any]]:
        """Return eligible mutating ops ordered earliest-deadline-first."""
        ready_req: list[tuple[int, Any]] = []
        for idx in req_mut_indices:
            bit = 1 << idx
            if mask & bit:
                continue
            if (mask & prereq_mask[idx]) != prereq_mask[idx]:
                continue
            ok, next_state = _try_apply(active_ops[idx], state)
            if ok:
                ready_req.append((idx, next_state))

        # Identify values currently awaited by eligible-soon reads/CASes so
        # relevant uncertain writes are tried ahead of speculative ones.
        awaited_values = set()
        for idx in range(n_req):
            bit = 1 << idx
            if mask & bit:
                continue
            if (mask & prereq_mask[idx]) != prereq_mask[idx]:
                continue
            op = active_ops[idx]
            if op.kind == "read":
                awaited_values.add(_freeze_state(op.observed))
            elif op.kind == "cas" and op.observed is not False:
                awaited_values.add(_freeze_state(op.expected))

        preferred_unc: list[tuple[int, Any]] = []
        other_unc: list[tuple[int, Any]] = []
        for idx in unc_mut_indices:
            bit = 1 << idx
            if mask & bit:
                continue
            if (mask & prereq_mask[idx]) != prereq_mask[idx]:
                continue
            ok, next_state = _try_apply(active_ops[idx], state)
            if ok:
                if _freeze_state(next_state) in awaited_values:
                    preferred_unc.append((idx, next_state))
                else:
                    other_unc.append((idx, next_state))

        return ready_req + preferred_unc + other_unc

    start_mask, start_observers = drain_confluent_observers(0, initial_state)
    if (start_mask & req_mask) == req_mask:
        return (True, start_observers, None)

    failed_states: set[tuple[int, Any]] = set()
    steps = 0
    best_progress = (start_mask & req_mask).bit_count()
    best_mask = start_mask
    best_state = initial_state

    # Iterative DFS frame:
    # [mask, state, frozen_state, candidates, next_cand_idx, frame_op_ids]
    start_frozen = _freeze_state(initial_state)
    stack: list[list[Any]] = [
        [
            start_mask,
            initial_state,
            start_frozen,
            candidate_mutations(start_mask, initial_state),
            0,
            list(start_observers),
        ]
    ]

    while stack:
        frame = stack[-1]
        mask, state, frozen_state, candidates, cand_idx, _ = frame
        if cand_idx >= len(candidates):
            failed_states.add((mask, frozen_state))
            stack.pop()
            continue

        idx, next_state = candidates[cand_idx]
        frame[4] = cand_idx + 1

        steps += 1
        if steps > max_steps:
            return (
                False,
                None,
                (
                    f"key={key!r}: linearizability search budget exhausted after "
                    f"{max_steps} steps ({best_progress}/{n_req} required ops linearized)"
                ),
            )

        next_mask = mask | (1 << idx)
        next_mask, obs_ids = drain_confluent_observers(next_mask, next_state)
        next_frozen = _freeze_state(next_state)

        req_done = (next_mask & req_mask).bit_count()
        if req_done > best_progress:
            best_progress = req_done
            best_mask = next_mask
            best_state = next_state

        step_op_ids = [active_ops[idx].op_id] + obs_ids
        if (next_mask & req_mask) == req_mask:
            witness: list[int] = []
            for ancestor in stack:
                witness.extend(ancestor[5])
            witness.extend(step_op_ids)
            return (True, witness, None)

        if (next_mask, next_frozen) in failed_states:
            continue

        next_candidates = candidate_mutations(next_mask, next_state)
        if not next_candidates:
            failed_states.add((next_mask, next_frozen))
            continue

        stack.append(
            [next_mask, next_state, next_frozen, next_candidates, 0, step_op_ids]
        )

    blocked = [
        active_ops[idx]
        for idx in range(n_req)
        if not (best_mask & (1 << idx))
        and (best_mask & prereq_mask[idx]) == prereq_mask[idx]
    ]
    blocked_desc = ", ".join(
        f"op#{op.op_id}({op.kind}, val={op.value!r}, exp={op.expected!r}, obs={op.observed!r})"
        for op in blocked[:5]
    )
    violation = (
        f"non-linearizable history for key={key!r}: linearized at most "
        f"{best_progress}/{n_req} required ops (furthest state={best_state!r}; "
        f"blocked ready ops: [{blocked_desc}])"
    )
    return (False, None, violation)


def check_linearizability(
    history: HistoryRecorder | Iterable[Op],
    *,
    initial_states: dict[Any, Any] | None = None,
    max_steps_per_key: int = DEFAULT_MAX_STEPS_PER_KEY,
) -> LinearizabilityResult:
    """Verify exact linearizability of a concurrent per-key KV history."""
    if max_steps_per_key <= 0:
        raise ValueError(f"max_steps_per_key must be positive, got {max_steps_per_key}")
    ops = history.ops() if isinstance(history, HistoryRecorder) else list(history)
    seen_ids: set[int] = set()
    by_key: dict[Any, list[Op]] = defaultdict(list)
    for op in ops:
        if not isinstance(op, Op):
            raise TypeError(f"expected Op, got {type(op).__name__}")
        if op.op_id in seen_ids:
            raise ValueError(f"duplicate op_id {op.op_id}")
        seen_ids.add(op.op_id)
        by_key[op.key].append(op)

    init_map = initial_states or {}
    witness_order: dict[str, list[int]] = {}
    checked_keys = 0
    for key in sorted(by_key, key=lambda k: (type(k).__name__, repr(k))):
        checked_keys += 1
        ok, order, violation = _check_single_key(
            key,
            by_key[key],
            initial_state=init_map.get(key, None),
            max_steps=max_steps_per_key,
        )
        if not ok:
            return LinearizabilityResult(
                ok=False,
                violation=violation,
                checked_keys=checked_keys,
                ops_checked=len(ops),
                witness_order=None,
            )
        witness_key = str(key)
        if witness_key in witness_order:
            witness_key = f"{type(key).__name__}:{key!r}"
        witness_order[witness_key] = order if order is not None else []

    return LinearizabilityResult(
        ok=True,
        violation=None,
        checked_keys=checked_keys,
        ops_checked=len(ops),
        witness_order=witness_order,
    )
