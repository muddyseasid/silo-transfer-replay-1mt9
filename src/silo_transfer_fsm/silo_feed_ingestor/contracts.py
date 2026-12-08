"""Contracts for shift session stream ingestion and bounded byte ring buffering."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class BackpressurePolicy(str, Enum):
    REJECT = "REJECT"
    EVICT_AND_SIGNAL = "EVICT_AND_SIGNAL"


class IngestorError(Exception):
    code: str = "INGESTOR_ERROR"

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        if code:
            self.code = code


class BackpressureLimitError(IngestorError):
    code: str = "BUFFER_OVERFLOW"


class SessionNotOpenError(IngestorError):
    code: str = "SESSION_NOT_OPEN"


@dataclass(frozen=True)
class BufferMetrics:
    buffered_bytes: int
    max_buffer_bytes: int
    peak_buffered_bytes: int
    total_ingested_bytes: int
    total_drained_bytes: int
    compaction_count: int
    backpressure_events: int

    def utilization_ratio(self) -> float:
        if self.max_buffer_bytes <= 0:
            return 0.0
        return round(self.buffered_bytes / self.max_buffer_bytes, 4)

    def to_dict(self) -> dict[str, Any]:
        return {
            "buffered_bytes": self.buffered_bytes,
            "max_buffer_bytes": self.max_buffer_bytes,
            "peak_buffered_bytes": self.peak_buffered_bytes,
            "total_ingested_bytes": self.total_ingested_bytes,
            "total_drained_bytes": self.total_drained_bytes,
            "compaction_count": self.compaction_count,
            "backpressure_events": self.backpressure_events,
            "utilization_ratio": self.utilization_ratio(),
        }


@dataclass(frozen=True)
class IngestReceipt:
    session_id: str
    shift_name: str
    bound_policy_version: int
    accepted_bytes: int
    buffered_bytes: int
    evicted_bytes: int = 0
    policy_stale: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "shift_name": self.shift_name,
            "bound_policy_version": self.bound_policy_version,
            "accepted_bytes": self.accepted_bytes,
            "buffered_bytes": self.buffered_bytes,
            "evicted_bytes": self.evicted_bytes,
            "policy_stale": self.policy_stale,
        }


@dataclass(frozen=True)
class SessionChannelSnapshot:
    session_id: str
    shift_name: str
    bound_policy_version: int
    active_policy_version: int
    policy_stale: bool
    metrics: BufferMetrics

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "shift_name": self.shift_name,
            "bound_policy_version": self.bound_policy_version,
            "active_policy_version": self.active_policy_version,
            "policy_stale": self.policy_stale,
            "metrics": self.metrics.to_dict(),
        }
