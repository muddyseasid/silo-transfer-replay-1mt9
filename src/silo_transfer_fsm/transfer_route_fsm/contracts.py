"""Contracts for the grain silo transfer route protocol state machine."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class FsmState(str, Enum):
    IDLE = "IDLE"
    IN_HEADER = "IN_HEADER"
    IN_PAYLOAD = "IN_PAYLOAD"
    READY_TO_CLOSE = "READY_TO_CLOSE"
    RESYNCING = "RESYNCING"


class TransferCommand(str, Enum):
    QUERY_LEVEL = "QUERY_LEVEL"
    CHECK_MIX_RULE = "CHECK_MIX_RULE"
    START_CONVEYOR = "START_CONVEYOR"
    SELECT_SILO = "SELECT_SILO"
    TRANSFER_GRAIN = "TRANSFER_GRAIN"
    PURGE_SILO = "PURGE_SILO"
    STOP_CONVEYOR = "STOP_CONVEYOR"

    @property
    def is_read_only(self) -> bool:
        return self in (TransferCommand.QUERY_LEVEL, TransferCommand.CHECK_MIX_RULE)


class FsmEventKind(str, Enum):
    EARLY_READ_READY = "EARLY_READ_READY"
    FRAME_COMPLETE = "FRAME_COMPLETE"
    FRAME_FAULT = "FRAME_FAULT"


@dataclass(frozen=True)
class TransferCommandFrame:
    """Validated structural representation of a parsed transfer directive frame."""

    session_id: str
    cmd: TransferCommand
    order_id: str
    idempotency_key: str
    conveyor: str
    src_silo: str
    dst_silo: str
    silo_id: str
    grain_type: str
    tonnage: float
    policy_version: int | None
    fields: dict[str, str] = field(default_factory=dict)
    payload: dict[str, Any] = field(default_factory=dict)
    start_byte: int = 0
    end_byte: int = 0
    early_emitted: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "cmd": self.cmd.value,
            "order_id": self.order_id,
            "idempotency_key": self.idempotency_key,
            "conveyor": self.conveyor,
            "src_silo": self.src_silo,
            "dst_silo": self.dst_silo,
            "silo_id": self.silo_id,
            "grain_type": self.grain_type,
            "tonnage": round(self.tonnage, 4),
            "policy_version": self.policy_version,
            "payload": self.payload,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "early_emitted": self.early_emitted,
        }


@dataclass(frozen=True)
class FsmFaultDetail:
    reason_code: str
    message: str
    order_id: str
    byte_offset: int
    raw_excerpt: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "reason_code": self.reason_code,
            "message": self.message,
            "order_id": self.order_id,
            "byte_offset": self.byte_offset,
            "raw_excerpt": self.raw_excerpt,
        }


@dataclass(frozen=True)
class FsmEvent:
    kind: FsmEventKind
    frame: TransferCommandFrame | None = None
    fault: FsmFaultDetail | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"kind": self.kind.value}
        if self.frame is not None:
            data["frame"] = self.frame.to_dict()
        if self.fault is not None:
            data["fault"] = self.fault.to_dict()
        return data
