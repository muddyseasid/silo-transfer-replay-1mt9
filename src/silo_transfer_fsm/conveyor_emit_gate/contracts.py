"""Contracts for early-emit vs buffered-validation conveyor dispatch gate."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from silo_transfer_fsm.capacity_mix_guard.contracts import GuardVerdict
from silo_transfer_fsm.overload_quarantine.contracts import QuarantineTicket
from silo_transfer_fsm.silo_schedule_wal.contracts import DispatchLedgerEntry


class EmitMode(str, Enum):
    EARLY_STREAM = "EARLY_STREAM"
    BUFFERED_COMMIT = "BUFFERED_COMMIT"
    FAULT_ISOLATED = "FAULT_ISOLATED"


class GateDecision(str, Enum):
    EARLY_EMITTED = "EARLY_EMITTED"
    EARLY_ALREADY_EMITTED = "EARLY_ALREADY_EMITTED"
    COMMITTED = "COMMITTED"
    IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
    QUARANTINED = "QUARANTINED"


@dataclass(frozen=True)
class EarlyQueryPayload:
    order_id: str
    cmd: str
    policy_version: int
    silos: tuple[dict[str, Any], ...] = ()
    mix_preview: dict[str, Any] = field(default_factory=dict)
    found: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "cmd": self.cmd,
            "policy_version": self.policy_version,
            "found": self.found,
            "silos": list(self.silos),
            "mix_preview": self.mix_preview,
        }


@dataclass(frozen=True)
class GateOutcome:
    decision: GateDecision
    emit_mode: EmitMode
    order_id: str
    cmd: str = ""
    dispatch: DispatchLedgerEntry | None = None
    query_result: EarlyQueryPayload | None = None
    verdict: GuardVerdict | None = None
    quarantine_ticket: QuarantineTicket | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "decision": self.decision.value,
            "emit_mode": self.emit_mode.value,
            "order_id": self.order_id,
            "cmd": self.cmd,
        }
        if self.dispatch is not None:
            out["dispatch"] = self.dispatch.to_dict()
        if self.query_result is not None:
            out["query_result"] = self.query_result.to_dict()
        if self.verdict is not None:
            out["verdict"] = self.verdict.to_dict()
        if self.quarantine_ticket is not None:
            out["quarantine_ticket"] = self.quarantine_ticket.to_dict()
        return out
