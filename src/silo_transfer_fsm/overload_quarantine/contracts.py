"""Contracts for fault quarantine ticketing and byte-level frame resynchronization."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class QuarantineSeverity(str, Enum):
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class QuarantineCategory(str, Enum):
    CAPACITY_OVERLOAD = "CAPACITY_OVERLOAD"
    GRAIN_MIX_FORBIDDEN = "GRAIN_MIX_FORBIDDEN"
    POLICY_VERSION_STALE = "POLICY_VERSION_STALE"
    STALE_POLICY_REVOKED = "STALE_POLICY_REVOKED"
    FSM_ILLEGAL_TRANSITION = "FSM_ILLEGAL_TRANSITION"
    FSM_TRUNCATED_EOF = "FSM_TRUNCATED_EOF"
    LEX_NESTING_OVERFLOW = "LEX_NESTING_OVERFLOW"
    LEX_UNCLOSED_QUOTE = "LEX_UNCLOSED_QUOTE"
    UTF8_CORRUPTION = "UTF8_CORRUPTION"
    BUFFER_OVERFLOW = "BUFFER_OVERFLOW"
    OPTIMISTIC_LOCK_CONFLICT = "OPTIMISTIC_LOCK_CONFLICT"
    IDEMPOTENCY_CONFLICT = "IDEMPOTENCY_CONFLICT"
    VALIDATION_REJECTED = "VALIDATION_REJECTED"


@dataclass(frozen=True)
class QuarantineTicket:
    ticket_id: str
    session_id: str
    order_id: str
    reason_code: str
    severity: QuarantineSeverity
    policy_version: int
    byte_offset: int
    detail: str
    raw_excerpt: str
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticket_id": self.ticket_id,
            "session_id": self.session_id,
            "order_id": self.order_id,
            "reason_code": self.reason_code,
            "severity": self.severity.value,
            "policy_version": self.policy_version,
            "byte_offset": self.byte_offset,
            "detail": self.detail,
            "raw_excerpt": self.raw_excerpt,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class ResyncOutcome:
    """Result of scanning raw bytes to recover the next valid BEGIN_TRANSFER marker."""

    synced: bool
    discarded_bytes: int
    recovered_tail: bytes
    marker_byte_offset: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "synced": self.synced,
            "discarded_bytes": self.discarded_bytes,
            "recovered_tail_len": len(self.recovered_tail),
            "marker_byte_offset": self.marker_byte_offset,
        }
