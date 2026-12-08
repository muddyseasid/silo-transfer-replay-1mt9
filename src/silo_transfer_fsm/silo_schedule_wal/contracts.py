"""SQLite WAL ledger contracts for silo inventory, policy versions, and dispatches."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class SiloStatus(str, Enum):
    ACTIVE = "ACTIVE"
    EMPTY = "EMPTY"
    MAINTENANCE = "MAINTENANCE"
    LOCKED = "LOCKED"


class SessionLifecycle(str, Enum):
    OPEN = "OPEN"
    REVOKED_STALE = "REVOKED_STALE"
    CLOSED = "CLOSED"


class DispatchStatus(str, Enum):
    COMMITTED = "COMMITTED"
    IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
    REJECTED = "REJECTED"


class WalLedgerError(Exception):
    """Base error raised by the silo schedule WAL storage layer."""

    code: str = "WAL_LEDGER_ERROR"

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        if code:
            self.code = code


class OptimisticLockConflictError(WalLedgerError):
    code: str = "OPTIMISTIC_LOCK_CONFLICT"


class IdempotencyConflictError(WalLedgerError):
    code: str = "IDEMPOTENCY_CONFLICT"


class PolicyVersionConflictError(WalLedgerError):
    code: str = "POLICY_VERSION_STALE"


class SiloNotFoundError(WalLedgerError):
    code: str = "SILO_NOT_FOUND"


@dataclass(frozen=True)
class SiloBinState:
    silo_id: str
    grain_type: str
    capacity_tons: float
    current_tons: float
    reserved_tons: float
    status: SiloStatus
    row_version: int
    updated_at: str

    def safe_capacity_tons(self, overload_margin_pct: float) -> float:
        factor = max(0.0, 1.0 - (overload_margin_pct / 100.0))
        return round(self.capacity_tons * factor, 4)

    def remaining_safe_tons(self, overload_margin_pct: float) -> float:
        headroom = self.safe_capacity_tons(overload_margin_pct) - self.current_tons - self.reserved_tons
        return round(max(0.0, headroom), 4)

    def to_dict(self, overload_margin_pct: float | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "silo_id": self.silo_id,
            "grain_type": self.grain_type,
            "capacity_tons": round(self.capacity_tons, 4),
            "current_tons": round(self.current_tons, 4),
            "reserved_tons": round(self.reserved_tons, 4),
            "status": self.status.value,
            "row_version": self.row_version,
            "updated_at": self.updated_at,
        }
        if overload_margin_pct is not None:
            payload["safe_limit_tons"] = self.safe_capacity_tons(overload_margin_pct)
            payload["remaining_safe_tons"] = self.remaining_safe_tons(overload_margin_pct)
        return payload


@dataclass(frozen=True)
class PolicyVersionSpec:
    version: int
    active: bool
    overload_margin_pct: float
    max_single_transfer_tons: float
    allowed_conveyors: tuple[str, ...]
    forbidden_mix_pairs: tuple[tuple[str, str], ...]
    note: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "active": self.active,
            "overload_margin_pct": self.overload_margin_pct,
            "max_single_transfer_tons": self.max_single_transfer_tons,
            "allowed_conveyors": list(self.allowed_conveyors),
            "forbidden_mix_pairs": [list(pair) for pair in self.forbidden_mix_pairs],
            "note": self.note,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class ShiftSessionRecord:
    session_id: str
    shift_name: str
    bound_policy_version: int
    status: SessionLifecycle
    bytes_processed: int
    frames_committed: int
    frames_quarantined: int
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "shift_name": self.shift_name,
            "bound_policy_version": self.bound_policy_version,
            "status": self.status.value,
            "bytes_processed": self.bytes_processed,
            "frames_committed": self.frames_committed,
            "frames_quarantined": self.frames_quarantined,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class DispatchLedgerEntry:
    dispatch_id: str
    idempotency_key: str
    order_id: str
    session_id: str
    cmd: str
    src_silo: str
    dst_silo: str
    grain_type: str
    tonnage: float
    policy_version: int
    conveyor: str
    payload: dict[str, Any] = field(default_factory=dict)
    status: DispatchStatus = DispatchStatus.COMMITTED
    created_at: str = ""
    shift_name: str = ""

    def payload_fingerprint(self) -> str:
        """Canonical, order-independent hashable rendering of the gate PAYLOAD block."""
        return json.dumps(
            self.payload or {},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

    def fingerprint(self) -> str:
        # The gate payload is part of the order identity: a same ORDER_ID (or idempotency
        # key) replayed with a changed PAYLOAD block is an IDEMPOTENCY_CONFLICT, not a
        # retry of the original receipt.
        return (
            f"{self.cmd}|{self.order_id}|{self.src_silo}|{self.dst_silo}|"
            f"{self.grain_type}|{self.tonnage:.4f}|{self.conveyor}|P={self.payload_fingerprint()}"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "dispatch_id": self.dispatch_id,
            "idempotency_key": self.idempotency_key,
            "order_id": self.order_id,
            "session_id": self.session_id,
            "shift_name": self.shift_name,
            "cmd": self.cmd,
            "src_silo": self.src_silo,
            "dst_silo": self.dst_silo,
            "grain_type": self.grain_type,
            "tonnage": round(self.tonnage, 4),
            "policy_version": self.policy_version,
            "conveyor": self.conveyor,
            "payload": self.payload,
            "status": self.status.value,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class QuarantineAuditRow:
    ticket_id: str
    session_id: str
    order_id: str
    reason_code: str
    severity: str
    policy_version: int
    byte_offset: int
    detail: str
    raw_excerpt: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticket_id": self.ticket_id,
            "session_id": self.session_id,
            "order_id": self.order_id,
            "reason_code": self.reason_code,
            "severity": self.severity,
            "policy_version": self.policy_version,
            "byte_offset": self.byte_offset,
            "detail": self.detail,
            "raw_excerpt": self.raw_excerpt,
            "created_at": self.created_at,
        }
