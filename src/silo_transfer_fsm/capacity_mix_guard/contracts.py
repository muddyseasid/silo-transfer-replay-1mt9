"""Contracts for silo capacity overload checking, grain mix rules, and priority verdicts."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class GuardRuleCode(str, Enum):
    POLICY_VERSION_STALE = "POLICY_VERSION_STALE"
    CONVEYOR_INVALID = "CONVEYOR_INVALID"
    SILO_NOT_FOUND = "SILO_NOT_FOUND"
    SILO_UNAVAILABLE = "SILO_UNAVAILABLE"
    GRAIN_MIX_FORBIDDEN = "GRAIN_MIX_FORBIDDEN"
    CAPACITY_OVERLOAD = "CAPACITY_OVERLOAD"
    SINGLE_TRANSFER_LIMIT = "SINGLE_TRANSFER_LIMIT"
    SOURCE_UNDERFLOW = "SOURCE_UNDERFLOW"
    SOURCE_GRAIN_MISMATCH = "SOURCE_GRAIN_MISMATCH"
    SELF_TRANSFER_FORBIDDEN = "SELF_TRANSFER_FORBIDDEN"


RULE_PRIORITY: dict[GuardRuleCode, int] = {
    GuardRuleCode.POLICY_VERSION_STALE: 100,
    GuardRuleCode.SILO_NOT_FOUND: 92,
    GuardRuleCode.CONVEYOR_INVALID: 90,
    GuardRuleCode.SILO_UNAVAILABLE: 88,
    GuardRuleCode.GRAIN_MIX_FORBIDDEN: 80,
    GuardRuleCode.CAPACITY_OVERLOAD: 70,
    GuardRuleCode.SINGLE_TRANSFER_LIMIT: 65,
    GuardRuleCode.SOURCE_UNDERFLOW: 60,
    GuardRuleCode.SOURCE_GRAIN_MISMATCH: 58,
    GuardRuleCode.SELF_TRANSFER_FORBIDDEN: 55,
}


@dataclass(frozen=True)
class RuleViolation:
    code: GuardRuleCode
    priority: int
    message: str
    context: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "priority": self.priority,
            "message": self.message,
            "context": self.context,
        }


@dataclass(frozen=True)
class GuardVerdict:
    """Deterministic safety verdict produced by evaluating a transfer directive frame."""

    allowed: bool
    order_id: str
    active_policy_version: int
    session_policy_version: int
    primary_code: str
    violations: tuple[RuleViolation, ...] = ()
    projected_dst_tons: float = 0.0
    dst_safe_limit_tons: float = 0.0
    src_row_version: int | None = None
    dst_row_version: int | None = None
    canonical_grain: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "allowed": self.allowed,
            "order_id": self.order_id,
            "active_policy_version": self.active_policy_version,
            "session_policy_version": self.session_policy_version,
            "primary_code": self.primary_code,
            "violations": [v.to_dict() for v in self.violations],
            "projected_dst_tons": round(self.projected_dst_tons, 4),
            "dst_safe_limit_tons": round(self.dst_safe_limit_tons, 4),
            "src_row_version": self.src_row_version,
            "dst_row_version": self.dst_row_version,
            "canonical_grain": self.canonical_grain,
        }
