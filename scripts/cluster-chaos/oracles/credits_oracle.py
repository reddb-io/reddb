"""ADR 0089 bounded-counter AI credits escrow state machine and invariant oracle.

Implements the serialized per-(org_id, billing_window) allocation record,
fenced regional holder grants, atomic reserve/settle/return/expiry/reconcile
transitions, versioned account directory cache freshness enforcement, global
cap invariant verification, and negative self-test controls.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
import json
from typing import Any


GRANT_STATES = ("active", "returning", "expired_unreconciled", "closed")


class CreditsOracleError(RuntimeError):
    """Base error for rejected AI credits escrow transitions."""


class InvariantViolationError(AssertionError):
    """Raised when global cap or grant accounting invariants are violated."""


class InvalidAmountError(CreditsOracleError):
    """Raised when a credit amount or timestamp argument is invalid."""


class CapExceededError(CreditsOracleError):
    """Raised when issuing a grant would exceed the billing window cap."""


class StaleHolderError(CreditsOracleError):
    """Raised when a request presents a stale holder ID or fenced holder epoch."""


class GrantExpiredError(CreditsOracleError):
    """Raised when spending is attempted on an expired grant."""


class GrantConflictError(CreditsOracleError):
    """Raised when a grant_id is reused with conflicting parameters or account."""


class GrantNotFoundError(CreditsOracleError):
    """Raised when an operation references an unknown grant_id."""


class GrantStateError(CreditsOracleError):
    """Raised when a grant transition is illegal in the grant's current state."""


class InsufficientGrantBalanceError(CreditsOracleError):
    """Raised when a grant lacks sufficient unreserved remaining credits."""


class ReservationConflictError(CreditsOracleError):
    """Raised when a request_id is reserved with conflicting max_charge or already settled."""


class ReservationNotFoundError(CreditsOracleError):
    """Raised when settling a request_id that has no active reservation."""


class ConflictingSettlementError(CreditsOracleError):
    """Raised when a duplicate settle carries a different actual_charge."""


class StaleDirectoryError(CreditsOracleError):
    """Raised when authorizing a grant from a missing, expired, or outdated directory cache."""


class OptimisticCasError(CreditsOracleError):
    """Raised when an expected allocation record version does not match current state."""


def _require_int(value: Any, name: str, *, minimum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidAmountError(f"{name} must be an int, got {type(value).__name__}")
    if minimum is not None and value < minimum:
        raise InvalidAmountError(f"{name} must be >= {minimum}, got {value}")
    return value


def _require_non_empty_str(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise InvalidAmountError(f"{name} must be a non-empty str")
    return value


@dataclass(frozen=True)
class DirectoryEntry:
    """Cached account home routing entry from the versioned account directory."""

    org_id: str
    home_region: str
    directory_version: int
    fetched_at_ms: int


class VersionedAccountDirectory:
    """Models versioned account home routing with a strict cache freshness bound.

    ADR 0089: "Route through a versioned directory. A cached account read must
    obey a freshness bound, and a stale entitlement cannot authorize new grants."
    """

    def __init__(self, *, max_freshness_ms: int = 5_000):
        self.max_freshness_ms = _require_int(max_freshness_ms, "max_freshness_ms", minimum=0)
        self._authoritative: dict[str, tuple[str, int]] = {}
        self._cache: dict[str, DirectoryEntry] = {}

    def register_account(
        self,
        org_id: str,
        home_region: str,
        *,
        version: int = 1,
    ) -> tuple[str, int]:
        _require_non_empty_str(org_id, "org_id")
        _require_non_empty_str(home_region, "home_region")
        ver = _require_int(version, "version", minimum=1)
        existing = self._authoritative.get(org_id)
        if existing is not None and ver <= existing[1]:
            raise StaleDirectoryError(
                f"directory version for {org_id!r} must increase ({ver} <= {existing[1]})"
            )
        self._authoritative[org_id] = (home_region, ver)
        return self._authoritative[org_id]

    def update_home(self, org_id: str, new_home_region: str) -> tuple[str, int]:
        _require_non_empty_str(org_id, "org_id")
        _require_non_empty_str(new_home_region, "new_home_region")
        existing = self._authoritative.get(org_id)
        next_version = 1 if existing is None else existing[1] + 1
        self._authoritative[org_id] = (new_home_region, next_version)
        return self._authoritative[org_id]

    def authoritative(self, org_id: str) -> tuple[str, int]:
        if org_id not in self._authoritative:
            raise StaleDirectoryError(f"org_id {org_id!r} not found in authoritative directory")
        return self._authoritative[org_id]

    def fetch(self, org_id: str, *, now_ms: int) -> DirectoryEntry:
        ts = _require_int(now_ms, "now_ms", minimum=0)
        home_region, version = self.authoritative(org_id)
        entry = DirectoryEntry(
            org_id=org_id,
            home_region=home_region,
            directory_version=version,
            fetched_at_ms=ts,
        )
        self._cache[org_id] = entry
        return entry

    def put_cached(self, entry: DirectoryEntry) -> None:
        _require_non_empty_str(entry.org_id, "entry.org_id")
        _require_non_empty_str(entry.home_region, "entry.home_region")
        _require_int(entry.directory_version, "entry.directory_version", minimum=1)
        _require_int(entry.fetched_at_ms, "entry.fetched_at_ms", minimum=0)
        self._cache[entry.org_id] = entry

    def get_cached(self, org_id: str) -> DirectoryEntry | None:
        return self._cache.get(org_id)

    def authorize_grant(
        self,
        org_id: str,
        *,
        now_ms: int,
        expected_region: str | None = None,
        min_version: int | None = None,
    ) -> DirectoryEntry:
        ts = _require_int(now_ms, "now_ms", minimum=0)
        entry = self._cache.get(org_id)
        if entry is None:
            raise StaleDirectoryError(f"no cached directory entry for org {org_id!r}")

        age_ms = ts - entry.fetched_at_ms
        if age_ms < 0:
            raise StaleDirectoryError(
                f"cached directory entry for {org_id!r} has future timestamp "
                f"({entry.fetched_at_ms} > {ts})"
            )
        if age_ms > self.max_freshness_ms:
            raise StaleDirectoryError(
                f"stale directory cache for {org_id!r}: age {age_ms}ms exceeds "
                f"max_freshness_ms {self.max_freshness_ms}ms"
            )

        if org_id in self._authoritative:
            auth_region, auth_version = self._authoritative[org_id]
            if entry.directory_version < auth_version:
                raise StaleDirectoryError(
                    f"stale directory version for {org_id!r}: cached v{entry.directory_version} "
                    f"< authoritative v{auth_version}"
                )
            if entry.home_region != auth_region:
                raise StaleDirectoryError(
                    f"stale home_region for {org_id!r}: cached {entry.home_region!r} "
                    f"!= authoritative {auth_region!r}"
                )

        if min_version is not None and entry.directory_version < min_version:
            raise StaleDirectoryError(
                f"directory version v{entry.directory_version} below required v{min_version}"
            )
        if expected_region is not None and entry.home_region != expected_region:
            raise StaleDirectoryError(
                f"account {org_id!r} homed in {entry.home_region!r}, expected {expected_region!r}"
            )
        return entry


@dataclass
class GrantRecord:
    """Disjoint regional spending grant with fenced holder epoch."""

    grant_id: str
    org_id: str
    billing_window: str
    region: str
    holder_id: str
    holder_epoch: int
    allocated: int
    settled: int = 0
    reserved: dict[str, int] = field(default_factory=dict)
    settled_requests: dict[str, int] = field(default_factory=dict)
    pending_return: int = 0
    uncertain_amount: int = 0
    expires_at_ms: int = 0
    state: str = "active"
    initial_allocated: int | None = None
    reconciled_settled: int = 0

    def __post_init__(self) -> None:
        if self.initial_allocated is None:
            self.initial_allocated = self.allocated

    def reserved_total(self) -> int:
        return sum(self.reserved.values())

    def remaining_spendable(self) -> int:
        if self.state in ("expired_unreconciled", "closed"):
            return 0
        return (
            self.allocated
            - self.settled
            - self.reserved_total()
            - self.pending_return
            - self.uncertain_amount
        )

    def outstanding_rights(self) -> int:
        if self.state == "closed":
            return 0
        if self.state == "expired_unreconciled":
            return self.uncertain_amount
        return self.allocated - self.settled

    def to_dict(self) -> dict[str, Any]:
        return {
            "grant_id": self.grant_id,
            "org_id": self.org_id,
            "billing_window": self.billing_window,
            "region": self.region,
            "holder_id": self.holder_id,
            "holder_epoch": self.holder_epoch,
            "allocated": self.allocated,
            "initial_allocated": self.initial_allocated,
            "settled": self.settled,
            "reconciled_settled": self.reconciled_settled,
            "reserved": dict(sorted(self.reserved.items())),
            "settled_requests": dict(sorted(self.settled_requests.items())),
            "pending_return": self.pending_return,
            "uncertain_amount": self.uncertain_amount,
            "expires_at_ms": self.expires_at_ms,
            "state": self.state,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> GrantRecord:
        return cls(
            grant_id=str(data["grant_id"]),
            org_id=str(data["org_id"]),
            billing_window=str(data["billing_window"]),
            region=str(data["region"]),
            holder_id=str(data["holder_id"]),
            holder_epoch=int(data["holder_epoch"]),
            allocated=int(data["allocated"]),
            initial_allocated=(
                int(data["initial_allocated"])
                if data.get("initial_allocated") is not None
                else int(data["allocated"])
            ),
            settled=int(data["settled"]),
            reconciled_settled=int(data.get("reconciled_settled", 0)),
            reserved={str(k): int(v) for k, v in data.get("reserved", {}).items()},
            settled_requests={
                str(k): int(v) for k, v in data.get("settled_requests", {}).items()
            },
            pending_return=int(data["pending_return"]),
            uncertain_amount=int(data["uncertain_amount"]),
            expires_at_ms=int(data["expires_at_ms"]),
            state=str(data["state"]),
        )


@dataclass
class AllocationRecord:
    """Serialized allocation record per (org_id, billing_window)."""

    org_id: str
    billing_window: str
    cap: int
    settled_total: int = 0
    grants: dict[str, GrantRecord] = field(default_factory=dict)
    version: int = 0
    free_pool: int | None = None

    def __post_init__(self) -> None:
        if self.free_pool is None:
            self.free_pool = self.computed_free_pool()

    def outstanding_rights(self) -> int:
        return sum(grant.outstanding_rights() for grant in self.grants.values())

    def computed_free_pool(self) -> int:
        return self.cap - self.settled_total - self.outstanding_rights()

    def to_dict(self) -> dict[str, Any]:
        return {
            "org_id": self.org_id,
            "billing_window": self.billing_window,
            "cap": self.cap,
            "settled_total": self.settled_total,
            "free_pool": self.free_pool,
            "version": self.version,
            "grants": {
                gid: grant.to_dict() for gid, grant in sorted(self.grants.items())
            },
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AllocationRecord:
        grants = {
            str(gid): GrantRecord.from_dict(gdata)
            for gid, gdata in data.get("grants", {}).items()
        }
        return cls(
            org_id=str(data["org_id"]),
            billing_window=str(data["billing_window"]),
            cap=int(data["cap"]),
            settled_total=int(data["settled_total"]),
            grants=grants,
            version=int(data["version"]),
            free_pool=(
                int(data["free_pool"]) if data.get("free_pool") is not None else None
            ),
        )

    @classmethod
    def from_json(cls, payload: str) -> AllocationRecord:
        return cls.from_dict(json.loads(payload))


class CreditsEscrowOracle:
    """Bounded-counter AI credits escrow state machine & invariant checker."""

    def __init__(
        self,
        *,
        org_id: str | None = None,
        billing_window: str | None = None,
        cap: int | None = None,
        directory: VersionedAccountDirectory | None = None,
    ):
        self.accounts: dict[tuple[str, str], AllocationRecord] = {}
        self._grant_index: dict[str, tuple[str, str]] = {}
        self._min_holder_epochs: dict[str, int] = {}
        self._default_account_key: tuple[str, str] | None = None
        self.directory = directory

        if org_id is not None or billing_window is not None or cap is not None:
            if org_id is None or billing_window is None or cap is None:
                raise InvalidAmountError(
                    "org_id, billing_window, and cap must all be supplied together"
                )
            self.create_account(org_id, billing_window, cap)
            self._default_account_key = (org_id, billing_window)

    def clone(self) -> CreditsEscrowOracle:
        """Return a deep copy for speculative validation prior to durable commit."""
        return copy.deepcopy(self)

    def create_account(
        self,
        org_id: str,
        billing_window: str,
        cap: int,
    ) -> AllocationRecord:
        _require_non_empty_str(org_id, "org_id")
        _require_non_empty_str(billing_window, "billing_window")
        cap_val = _require_int(cap, "cap", minimum=0)
        key = (org_id, billing_window)
        if key in self.accounts:
            existing = self.accounts[key]
            if existing.cap != cap_val:
                raise GrantConflictError(
                    f"account {key} already exists with cap={existing.cap}, not {cap_val}"
                )
            return existing
        record = AllocationRecord(
            org_id=org_id,
            billing_window=billing_window,
            cap=cap_val,
            settled_total=0,
            grants={},
            version=0,
            free_pool=cap_val,
        )
        self.accounts[key] = record
        if self._default_account_key is None and len(self.accounts) == 1:
            self._default_account_key = key
        self.assert_invariants()
        return record

    def _resolve_account_key(
        self,
        org_id: str | None = None,
        billing_window: str | None = None,
    ) -> tuple[str, str]:
        if org_id is not None and billing_window is not None:
            key = (org_id, billing_window)
            if key not in self.accounts:
                raise GrantNotFoundError(f"unknown allocation account {key}")
            return key
        if org_id is not None or billing_window is not None:
            raise InvalidAmountError("provide both org_id and billing_window or neither")
        if self._default_account_key is not None and self._default_account_key in self.accounts:
            return self._default_account_key
        if len(self.accounts) == 1:
            return next(iter(self.accounts))
        raise InvalidAmountError(
            "org_id and billing_window are required when multiple accounts exist"
        )

    def account(
        self,
        org_id: str | None = None,
        billing_window: str | None = None,
    ) -> AllocationRecord:
        return self.accounts[self._resolve_account_key(org_id, billing_window)]

    def grant(self, grant_id: str) -> GrantRecord:
        key = self._grant_index.get(grant_id)
        if key is None or grant_id not in self.accounts[key].grants:
            raise GrantNotFoundError(f"unknown grant_id {grant_id!r}")
        return self.accounts[key].grants[grant_id]

    def _lookup_account_and_grant(
        self,
        grant_id: str,
    ) -> tuple[AllocationRecord, GrantRecord]:
        _require_non_empty_str(grant_id, "grant_id")
        key = self._grant_index.get(grant_id)
        if key is None or grant_id not in self.accounts[key].grants:
            raise GrantNotFoundError(f"unknown grant_id {grant_id!r}")
        acct = self.accounts[key]
        return acct, acct.grants[grant_id]

    @staticmethod
    def _check_expected_version(
        account: AllocationRecord,
        expected_version: int | None,
    ) -> None:
        if expected_version is not None:
            exp = _require_int(expected_version, "expected_version", minimum=0)
            if account.version != exp:
                raise OptimisticCasError(
                    f"allocation version conflict for {(account.org_id, account.billing_window)}: "
                    f"expected {exp}, current {account.version}"
                )

    @staticmethod
    def _check_holder_fence(
        grant: GrantRecord,
        holder_id: str,
        holder_epoch: int,
    ) -> None:
        _require_non_empty_str(holder_id, "holder_id")
        epoch = _require_int(holder_epoch, "holder_epoch", minimum=1)
        if grant.holder_id != holder_id or grant.holder_epoch != epoch:
            raise StaleHolderError(
                f"fenced holder on grant {grant.grant_id!r}: got ({holder_id!r}, epoch={epoch}), "
                f"current ({grant.holder_id!r}, epoch={grant.holder_epoch})"
            )

    def free_pool(
        self,
        org_id: str | None = None,
        billing_window: str | None = None,
    ) -> int:
        acct = self.account(org_id, billing_window)
        self.verify_account_invariants(acct, min_holder_epochs=self._min_holder_epochs)
        assert acct.free_pool is not None
        return acct.free_pool

    def issue_grant(
        self,
        grant_id: str,
        region: str,
        holder_id: str,
        amount: int,
        expires_at_ms: int,
        *,
        org_id: str | None = None,
        billing_window: str | None = None,
        now_ms: int | None = None,
        expected_version: int | None = None,
        min_directory_version: int | None = None,
    ) -> GrantRecord:
        _require_non_empty_str(grant_id, "grant_id")
        _require_non_empty_str(region, "region")
        _require_non_empty_str(holder_id, "holder_id")
        amt = _require_int(amount, "amount", minimum=1)
        exp_ms = _require_int(expires_at_ms, "expires_at_ms", minimum=1)
        acct = self.account(org_id, billing_window)
        self._check_expected_version(acct, expected_version)

        if self.directory is not None:
            if now_ms is None:
                raise StaleDirectoryError(
                    "now_ms is required to verify versioned directory freshness"
                )
            self.directory.authorize_grant(
                acct.org_id,
                now_ms=now_ms,
                min_version=min_directory_version,
            )

        if now_ms is not None:
            ts = _require_int(now_ms, "now_ms", minimum=0)
            if ts >= exp_ms:
                raise GrantExpiredError(
                    f"grant {grant_id!r} expires_at_ms ({exp_ms}) is not after now_ms ({ts})"
                )

        existing_acct_key = self._grant_index.get(grant_id)
        if existing_acct_key is not None:
            target_key = (acct.org_id, acct.billing_window)
            if existing_acct_key != target_key:
                raise GrantConflictError(
                    f"grant_id {grant_id!r} already belongs to account {existing_acct_key}"
                )
            existing = acct.grants[grant_id]
            if (
                existing.region == region
                and existing.holder_id == holder_id
                and existing.initial_allocated == amt
                and existing.expires_at_ms == exp_ms
            ):
                self.assert_invariants()
                return existing
            raise GrantConflictError(
                f"conflicting re-issuance for grant_id {grant_id!r}"
            )

        available = acct.computed_free_pool()
        if amt > available:
            raise CapExceededError(
                f"cannot issue grant {grant_id!r} of {amt}: free_pool is {available} "
                f"(cap={acct.cap}, settled={acct.settled_total}, "
                f"outstanding={acct.outstanding_rights()})"
            )

        grant = GrantRecord(
            grant_id=grant_id,
            org_id=acct.org_id,
            billing_window=acct.billing_window,
            region=region,
            holder_id=holder_id,
            holder_epoch=1,
            allocated=amt,
            initial_allocated=amt,
            settled=0,
            reserved={},
            settled_requests={},
            pending_return=0,
            uncertain_amount=0,
            expires_at_ms=exp_ms,
            state="active",
            reconciled_settled=0,
        )
        acct.grants[grant_id] = grant
        assert acct.free_pool is not None
        acct.free_pool -= amt
        acct.version += 1
        self._grant_index[grant_id] = (acct.org_id, acct.billing_window)
        self._min_holder_epochs[grant_id] = grant.holder_epoch
        self.assert_invariants()
        return grant

    def reserve(
        self,
        grant_id: str,
        holder_id: str,
        holder_epoch: int,
        request_id: str,
        max_charge: int,
        now_ms: int,
        *,
        expected_version: int | None = None,
    ) -> GrantRecord:
        acct, grant = self._lookup_account_and_grant(grant_id)
        self._check_expected_version(acct, expected_version)
        _require_non_empty_str(request_id, "request_id")
        charge = _require_int(max_charge, "max_charge", minimum=1)
        ts = _require_int(now_ms, "now_ms", minimum=0)

        self._check_holder_fence(grant, holder_id, holder_epoch)
        if grant.state == "expired_unreconciled":
            raise GrantExpiredError(f"grant {grant_id!r} is expired_unreconciled")
        if grant.state != "active":
            raise GrantStateError(
                f"cannot reserve on grant {grant_id!r} in state {grant.state!r}"
            )
        if ts >= grant.expires_at_ms:
            raise GrantExpiredError(
                f"grant {grant_id!r} expired at {grant.expires_at_ms}ms (now={ts}ms)"
            )

        if request_id in grant.settled_requests:
            raise ReservationConflictError(
                f"request_id {request_id!r} was already settled on grant {grant_id!r}"
            )
        if request_id in grant.reserved:
            if grant.reserved[request_id] == charge:
                self.assert_invariants()
                return grant
            raise ReservationConflictError(
                f"conflicting reservation for request_id {request_id!r}: "
                f"existing {grant.reserved[request_id]}, requested {charge}"
            )

        remaining = grant.remaining_spendable()
        if charge > remaining:
            raise InsufficientGrantBalanceError(
                f"grant {grant_id!r} has only {remaining} spendable credits, cannot reserve {charge}"
            )

        grant.reserved[request_id] = charge
        acct.version += 1
        self.assert_invariants()
        return grant

    def settle(
        self,
        grant_id: str,
        holder_id: str,
        holder_epoch: int,
        request_id: str,
        actual_charge: int,
        *,
        expected_version: int | None = None,
    ) -> GrantRecord:
        acct, grant = self._lookup_account_and_grant(grant_id)
        self._check_expected_version(acct, expected_version)
        _require_non_empty_str(request_id, "request_id")
        charge = _require_int(actual_charge, "actual_charge", minimum=0)

        self._check_holder_fence(grant, holder_id, holder_epoch)
        if grant.state == "expired_unreconciled":
            raise GrantExpiredError(f"grant {grant_id!r} is expired_unreconciled")
        if grant.state != "active":
            raise GrantStateError(
                f"cannot settle on grant {grant_id!r} in state {grant.state!r}"
            )

        if request_id in grant.settled_requests:
            prior = grant.settled_requests[request_id]
            if prior == charge:
                self.assert_invariants()
                return grant
            raise ConflictingSettlementError(
                f"conflicting duplicate settle for request_id {request_id!r}: "
                f"already settled {prior}, received {charge}"
            )

        if request_id not in grant.reserved:
            raise ReservationNotFoundError(
                f"no active reservation for request_id {request_id!r} on grant {grant_id!r}"
            )
        max_charge = grant.reserved[request_id]
        if charge > max_charge:
            raise InvalidAmountError(
                f"actual_charge {charge} exceeds reserved max_charge {max_charge} "
                f"for request_id {request_id!r}"
            )

        del grant.reserved[request_id]
        grant.settled_requests[request_id] = charge
        grant.settled += charge
        acct.settled_total += charge
        acct.version += 1
        self.assert_invariants()
        return grant

    def begin_return(
        self,
        grant_id: str,
        holder_id: str,
        holder_epoch: int,
        amount: int,
        *,
        expected_version: int | None = None,
    ) -> GrantRecord:
        acct, grant = self._lookup_account_and_grant(grant_id)
        self._check_expected_version(acct, expected_version)
        amt = _require_int(amount, "amount", minimum=1)

        self._check_holder_fence(grant, holder_id, holder_epoch)
        if grant.state == "expired_unreconciled":
            raise GrantExpiredError(f"grant {grant_id!r} is expired_unreconciled")
        if grant.state != "active":
            raise GrantStateError(
                f"cannot begin_return on grant {grant_id!r} in state {grant.state!r}"
            )

        remaining = grant.remaining_spendable()
        if amt > remaining:
            raise InsufficientGrantBalanceError(
                f"cannot return {amt} from grant {grant_id!r}: only {remaining} unreserved remaining"
            )

        # Fence further spending at the old holder epoch and keep returned rights
        # locked in pending_return until verified acknowledgment completes.
        grant.state = "returning"
        grant.holder_epoch += 1
        grant.pending_return += amt
        acct.version += 1
        self._min_holder_epochs[grant_id] = grant.holder_epoch
        self.assert_invariants()
        return grant

    def complete_return(
        self,
        grant_id: str,
        verified_amount: int,
        *,
        expected_version: int | None = None,
    ) -> GrantRecord:
        acct, grant = self._lookup_account_and_grant(grant_id)
        self._check_expected_version(acct, expected_version)
        amt = _require_int(verified_amount, "verified_amount", minimum=1)

        if grant.state == "expired_unreconciled":
            raise GrantExpiredError(f"grant {grant_id!r} is expired_unreconciled")
        if grant.state != "returning":
            raise GrantStateError(
                f"cannot complete_return on grant {grant_id!r} in state {grant.state!r}"
            )
        if amt > grant.pending_return:
            raise InvalidAmountError(
                f"verified_amount {amt} exceeds pending_return {grant.pending_return}"
            )

        grant.allocated -= amt
        grant.pending_return -= amt
        assert acct.free_pool is not None
        acct.free_pool += amt
        if grant.pending_return > 0:
            grant.state = "returning"
        elif grant.allocated == grant.settled and not grant.reserved:
            grant.state = "closed"
        else:
            grant.state = "active"
        acct.version += 1
        self.assert_invariants()
        return grant

    def expire_without_final_report(
        self,
        grant_id: str,
        now_ms: int,
        *,
        expected_version: int | None = None,
    ) -> GrantRecord:
        acct, grant = self._lookup_account_and_grant(grant_id)
        self._check_expected_version(acct, expected_version)
        ts = _require_int(now_ms, "now_ms", minimum=0)

        if ts < grant.expires_at_ms:
            raise GrantStateError(
                f"cannot expire grant {grant_id!r} at {ts}ms before expires_at_ms {grant.expires_at_ms}ms"
            )
        if grant.state == "expired_unreconciled":
            self.assert_invariants()
            return grant
        if grant.state == "closed":
            raise GrantStateError(f"cannot expire already closed grant {grant_id!r}")

        unverified_exposure = grant.allocated - grant.settled
        grant.state = "expired_unreconciled"
        grant.holder_epoch += 1
        grant.uncertain_amount = unverified_exposure
        grant.pending_return = 0
        grant.reserved.clear()
        acct.version += 1
        self._min_holder_epochs[grant_id] = grant.holder_epoch
        self.assert_invariants()
        return grant

    def reconcile_expired_grant(
        self,
        grant_id: str,
        final_settled_delta: int,
        *,
        expected_version: int | None = None,
    ) -> GrantRecord:
        acct, grant = self._lookup_account_and_grant(grant_id)
        self._check_expected_version(acct, expected_version)
        delta = _require_int(final_settled_delta, "final_settled_delta", minimum=0)

        if grant.state != "expired_unreconciled":
            raise GrantStateError(
                f"cannot reconcile grant {grant_id!r} in state {grant.state!r}"
            )
        if delta > grant.uncertain_amount:
            raise InvalidAmountError(
                f"final_settled_delta {delta} exceeds uncertain_amount {grant.uncertain_amount}"
            )

        verified_unused = grant.uncertain_amount - delta
        grant.settled += delta
        grant.reconciled_settled += delta
        acct.settled_total += delta
        grant.allocated -= verified_unused
        grant.uncertain_amount = 0
        assert acct.free_pool is not None
        acct.free_pool += verified_unused
        grant.state = "closed"
        acct.version += 1
        self.assert_invariants()
        return grant

    @staticmethod
    def verify_account_invariants(
        account: AllocationRecord,
        *,
        min_holder_epochs: dict[str, int] | None = None,
    ) -> None:
        if isinstance(account.cap, bool) or not isinstance(account.cap, int) or account.cap < 0:
            raise InvariantViolationError(f"invalid account cap: {account.cap!r}")
        if (
            isinstance(account.version, bool)
            or not isinstance(account.version, int)
            or account.version < 0
        ):
            raise InvariantViolationError(f"invalid account version: {account.version!r}")
        if (
            isinstance(account.settled_total, bool)
            or not isinstance(account.settled_total, int)
            or account.settled_total < 0
        ):
            raise InvariantViolationError(
                f"invalid account settled_total: {account.settled_total!r}"
            )
        if (
            account.free_pool is None
            or isinstance(account.free_pool, bool)
            or not isinstance(account.free_pool, int)
            or account.free_pool < 0
        ):
            raise InvariantViolationError(f"invalid account free_pool: {account.free_pool!r}")

        settled_sum = 0
        outstanding_sum = 0
        seen_grant_ids: set[str] = set()

        for key_gid, grant in account.grants.items():
            if grant.grant_id != key_gid:
                raise InvariantViolationError(
                    f"grant map key {key_gid!r} != grant.grant_id {grant.grant_id!r}"
                )
            if grant.grant_id in seen_grant_ids:
                raise InvariantViolationError(f"duplicate grant_id {grant.grant_id!r}")
            seen_grant_ids.add(grant.grant_id)

            if grant.org_id != account.org_id or grant.billing_window != account.billing_window:
                raise InvariantViolationError(
                    f"grant {grant.grant_id!r} account mismatch: "
                    f"{(grant.org_id, grant.billing_window)} != {(account.org_id, account.billing_window)}"
                )
            if grant.state not in GRANT_STATES:
                raise InvariantViolationError(
                    f"grant {grant.grant_id!r} has unknown state {grant.state!r}"
                )
            if (
                isinstance(grant.holder_epoch, bool)
                or not isinstance(grant.holder_epoch, int)
                or grant.holder_epoch < 1
            ):
                raise InvariantViolationError(
                    f"grant {grant.grant_id!r} has invalid holder_epoch {grant.holder_epoch!r}"
                )
            if min_holder_epochs is not None and grant.grant_id in min_holder_epochs:
                if grant.holder_epoch < min_holder_epochs[grant.grant_id]:
                    raise InvariantViolationError(
                        f"grant {grant.grant_id!r} holder_epoch regressed: "
                        f"{grant.holder_epoch} < {min_holder_epochs[grant.grant_id]}"
                    )

            for field_name in (
                "allocated",
                "settled",
                "pending_return",
                "uncertain_amount",
                "reconciled_settled",
            ):
                val = getattr(grant, field_name)
                if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                    raise InvariantViolationError(
                        f"grant {grant.grant_id!r} {field_name} must be non-negative int, got {val!r}"
                    )

            if grant.settled > grant.allocated:
                raise InvariantViolationError(
                    f"grant {grant.grant_id!r} settled ({grant.settled}) > allocated ({grant.allocated})"
                )

            for req_id, reserved_amt in grant.reserved.items():
                if isinstance(reserved_amt, bool) or not isinstance(reserved_amt, int) or reserved_amt <= 0:
                    raise InvariantViolationError(
                        f"grant {grant.grant_id!r} reservation {req_id!r} must be positive int"
                    )
                if req_id in grant.settled_requests:
                    raise InvariantViolationError(
                        f"grant {grant.grant_id!r} request {req_id!r} is both reserved and settled"
                    )

            for req_id, settled_amt in grant.settled_requests.items():
                if isinstance(settled_amt, bool) or not isinstance(settled_amt, int) or settled_amt < 0:
                    raise InvariantViolationError(
                        f"grant {grant.grant_id!r} settled request {req_id!r} must be non-negative int"
                    )

            expected_grant_settled = sum(grant.settled_requests.values()) + grant.reconciled_settled
            if grant.settled != expected_grant_settled:
                raise InvariantViolationError(
                    f"grant {grant.grant_id!r} settled ({grant.settled}) != "
                    f"settled_requests + reconciled ({expected_grant_settled})"
                )

            reserved_total = grant.reserved_total()
            if grant.state == "active":
                if grant.pending_return != 0 or grant.uncertain_amount != 0:
                    raise InvariantViolationError(
                        f"active grant {grant.grant_id!r} cannot hold pending_return or uncertain_amount"
                    )
                if grant.allocated - grant.settled - reserved_total < 0:
                    raise InvariantViolationError(
                        f"active grant {grant.grant_id!r} has negative remaining balance"
                    )
            elif grant.state == "returning":
                if grant.pending_return <= 0 or grant.uncertain_amount != 0:
                    raise InvariantViolationError(
                        f"returning grant {grant.grant_id!r} must have pending_return > 0 and uncertain_amount == 0"
                    )
                if grant.allocated - grant.settled - reserved_total - grant.pending_return < 0:
                    raise InvariantViolationError(
                        f"returning grant {grant.grant_id!r} has negative remaining balance"
                    )
            elif grant.state == "expired_unreconciled":
                if grant.pending_return != 0 or reserved_total != 0:
                    raise InvariantViolationError(
                        f"expired_unreconciled grant {grant.grant_id!r} must have no pending_return or active reservations"
                    )
                if grant.uncertain_amount != grant.allocated - grant.settled:
                    raise InvariantViolationError(
                        f"expired_unreconciled grant {grant.grant_id!r} uncertain_amount "
                        f"({grant.uncertain_amount}) != allocated - settled ({grant.allocated - grant.settled})"
                    )
            elif grant.state == "closed":
                if (
                    grant.pending_return != 0
                    or grant.uncertain_amount != 0
                    or reserved_total != 0
                    or grant.allocated != grant.settled
                ):
                    raise InvariantViolationError(
                        f"closed grant {grant.grant_id!r} still has open exposure"
                    )

            if grant.remaining_spendable() < 0:
                raise InvariantViolationError(
                    f"grant {grant.grant_id!r} has negative remaining_spendable"
                )

            settled_sum += grant.settled
            outstanding_sum += grant.outstanding_rights()

        if account.settled_total != settled_sum:
            raise InvariantViolationError(
                f"account settled_total ({account.settled_total}) != sum(grant.settled) ({settled_sum})"
            )
        if account.settled_total + outstanding_sum > account.cap:
            raise InvariantViolationError(
                f"global cap exceeded: settled_total ({account.settled_total}) + "
                f"outstanding ({outstanding_sum}) > cap ({account.cap})"
            )
        expected_free_pool = account.cap - account.settled_total - outstanding_sum
        if expected_free_pool < 0:
            raise InvariantViolationError(f"negative free_pool ({expected_free_pool})")
        if account.free_pool != expected_free_pool:
            raise InvariantViolationError(
                f"free_pool mismatch: recorded {account.free_pool} != expected {expected_free_pool}"
            )

    def assert_invariants(self) -> None:
        global_grant_ids: set[str] = set()
        for acct_key, acct in self.accounts.items():
            if (acct.org_id, acct.billing_window) != acct_key:
                raise InvariantViolationError(
                    f"account map key {acct_key} != {(acct.org_id, acct.billing_window)}"
                )
            self.verify_account_invariants(acct, min_holder_epochs=self._min_holder_epochs)
            for gid in acct.grants:
                if gid in global_grant_ids:
                    raise InvariantViolationError(f"duplicate grant_id {gid!r} across accounts")
                global_grant_ids.add(gid)

    def verify_persisted_account(self, persisted: AllocationRecord) -> None:
        """Verify invariants and exact field-by-field parity of a persisted record."""
        self.verify_account_invariants(persisted, min_holder_epochs=self._min_holder_epochs)
        expected = self.account(persisted.org_id, persisted.billing_window)
        if persisted.to_dict() != expected.to_dict():
            raise InvariantViolationError(
                f"persisted allocation record diverges from oracle: "
                f"persisted={persisted.to_dict()!r} != expected={expected.to_dict()!r}"
            )

    @classmethod
    def verify_negative_controls(cls) -> dict[str, bool]:
        """Inject known accounting bugs and prove assert_invariants() catches every one."""
        controls: dict[str, bool] = {}

        def _expect_caught(name: str, mutate_fn) -> None:
            oracle = cls(org_id="org-neg", billing_window="2026-12", cap=100)
            oracle.issue_grant("g1", "sa-east-1", "holder-a", 60, expires_at_ms=60_000)
            oracle.issue_grant("g2", "us-east-1", "holder-b", 25, expires_at_ms=30_000)
            oracle.reserve("g1", "holder-a", 1, "req-1", 50, now_ms=1_000)
            oracle.settle("g1", "holder-a", 1, "req-1", 40)
            mutate_fn(oracle)
            try:
                oracle.assert_invariants()
            except InvariantViolationError:
                controls[name] = True
            else:
                raise AssertionError(
                    f"negative control {name!r} failed: invariant violation went undetected"
                )

        # (a) Double-settled request (second charge of 40 bypassing request_id deduplication).
        def _inject_double_settle(oracle: CreditsEscrowOracle) -> None:
            acct = oracle.account()
            g1 = acct.grants["g1"]
            g1.settled += 20
            acct.settled_total += 20

        # (b) Over-cap grant (grant of 16 issued when free_pool is 15 -> total 101 > cap 100).
        def _inject_over_cap_grant(oracle: CreditsEscrowOracle) -> None:
            acct = oracle.account()
            acct.grants["g3"] = GrantRecord(
                grant_id="g3",
                org_id="org-neg",
                billing_window="2026-12",
                region="eu-west-1",
                holder_id="holder-c",
                holder_epoch=1,
                allocated=16,
                expires_at_ms=60_000,
                state="active",
            )
            acct.free_pool = 0

        # (c) Prematurely credited unverified return (free_pool increased before complete_return).
        def _inject_premature_return_credit(oracle: CreditsEscrowOracle) -> None:
            oracle.begin_return("g1", "holder-a", 1, 20)
            acct = oracle.account()
            assert acct.free_pool is not None
            acct.free_pool += 20

        # (d) Expired grant illegally credited to free_pool before reconciliation.
        def _inject_expired_grant_credit(oracle: CreditsEscrowOracle) -> None:
            oracle.expire_without_final_report("g2", now_ms=30_000)
            acct = oracle.account()
            assert acct.free_pool is not None
            acct.free_pool += 25

        # (e) Holder epoch regression after fencing.
        def _inject_epoch_regression(oracle: CreditsEscrowOracle) -> None:
            oracle.begin_return("g1", "holder-a", 1, 20)
            oracle.account().grants["g1"].holder_epoch = 1

        # (f) Negative grant remaining balance.
        def _inject_negative_grant_balance(oracle: CreditsEscrowOracle) -> None:
            oracle.account().grants["g1"].reserved["req-over"] = 25

        _expect_caught("double_settled_request", _inject_double_settle)
        _expect_caught("over_cap_grant", _inject_over_cap_grant)
        _expect_caught("prematurely_credited_return", _inject_premature_return_credit)
        _expect_caught("expired_grant_credited_to_free_pool", _inject_expired_grant_credit)
        _expect_caught("holder_epoch_regression", _inject_epoch_regression)
        _expect_caught("negative_grant_balance", _inject_negative_grant_balance)
        return controls
