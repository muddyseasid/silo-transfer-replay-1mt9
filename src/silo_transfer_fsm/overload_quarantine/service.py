"""Quarantine ticket persistence and incremental byte-level frame resynchronization."""

from __future__ import annotations

import hashlib
import itertools
from typing import Sequence

from silo_transfer_fsm.overload_quarantine.contracts import (
    QuarantineCategory,
    QuarantineSeverity,
    QuarantineTicket,
    ResyncOutcome,
)
from silo_transfer_fsm.silo_schedule_wal.contracts import QuarantineAuditRow
from silo_transfer_fsm.silo_schedule_wal.service import SiloScheduleWalService

FRAME_SYNC_MARKER = b"BEGIN_TRANSFER"
UTF8_BOM_PREFIX = b"\xef\xbb\xbf"


def classify_severity(reason_code: str) -> QuarantineSeverity:
    critical_codes = {
        QuarantineCategory.CAPACITY_OVERLOAD.value,
        QuarantineCategory.GRAIN_MIX_FORBIDDEN.value,
        QuarantineCategory.BUFFER_OVERFLOW.value,
        QuarantineCategory.STALE_POLICY_REVOKED.value,
    }
    warning_codes = {
        QuarantineCategory.UTF8_CORRUPTION.value,
        QuarantineCategory.FSM_TRUNCATED_EOF.value,
    }
    if reason_code in critical_codes:
        return QuarantineSeverity.CRITICAL
    if reason_code in warning_codes:
        return QuarantineSeverity.WARNING
    return QuarantineSeverity.ERROR


class StreamFrameResyncer:
    """Bounded-memory byte scanner locating the next BEGIN_TRANSFER boundary across chunk splits."""

    def __init__(self, marker: bytes = FRAME_SYNC_MARKER) -> None:
        self._marker = marker
        self._window = bytearray()
        self._discarded_total: int = 0
        self._active: bool = False
        self._stream_offset: int = 0

    @property
    def is_resyncing(self) -> bool:
        return self._active

    @property
    def discarded_total(self) -> int:
        return self._discarded_total

    def enter_resync(self, current_byte_offset: int = 0) -> None:
        self._active = True
        self._window.clear()
        self._stream_offset = max(0, int(current_byte_offset))

    def reset(self) -> None:
        self._active = False
        self._window.clear()
        self._discarded_total = 0
        self._stream_offset = 0

    def scan_chunk(self, chunk: bytes | bytearray) -> ResyncOutcome:
        """Scan bytes while in resync mode until a valid line-aligned marker is located."""
        raw = bytes(chunk)
        if not self._active:
            return ResyncOutcome(
                synced=True,
                discarded_bytes=0,
                recovered_tail=raw,
                marker_byte_offset=self._stream_offset,
            )

        base_offset = self._stream_offset - len(self._window)
        self._window.extend(raw)
        self._stream_offset += len(raw)

        idx = self._find_valid_marker_index(self._window)
        if idx >= 0:
            discarded = idx
            self._discarded_total += discarded
            recovered = bytes(self._window[idx:])
            self._window.clear()
            self._active = False
            return ResyncOutcome(
                synced=True,
                discarded_bytes=discarded,
                recovered_tail=recovered,
                marker_byte_offset=max(0, base_offset + idx),
            )

        keep = len(self._marker) + len(UTF8_BOM_PREFIX) + 2
        if len(self._window) > keep:
            drop = len(self._window) - keep
            del self._window[:drop]
            self._discarded_total += drop
            return ResyncOutcome(
                synced=False,
                discarded_bytes=drop,
                recovered_tail=b"",
                marker_byte_offset=-1,
            )
        return ResyncOutcome(
            synced=False,
            discarded_bytes=0,
            recovered_tail=b"",
            marker_byte_offset=-1,
        )

    def _find_valid_marker_index(self, buf: bytearray) -> int:
        search_from = 0
        marker_len = len(self._marker)
        while True:
            pos = buf.find(self._marker, search_from)
            if pos < 0:
                return -1
            line_boundary = pos == 0 or buf[pos - 1] in (10, 13)
            bom_boundary = (
                pos >= 3
                and bytes(buf[pos - 3 : pos]) == UTF8_BOM_PREFIX
                and (pos == 3 or buf[pos - 4] in (10, 13))
            )
            if not (line_boundary or bom_boundary):
                search_from = pos + 1
                continue
            after = pos + marker_len
            if after >= len(buf):
                return -1
            if buf[after] not in (10, 13, 32, 9):
                search_from = pos + 1
                continue
            return pos - 3 if bom_boundary else pos


class OverloadQuarantineService:
    """Issues deterministic quarantine tickets, persists audit rows, and manages resync state."""

    def __init__(
        self,
        wal: SiloScheduleWalService,
        *,
        max_excerpt_bytes: int = 256,
    ) -> None:
        self._wal = wal
        self._max_excerpt_bytes = max(32, int(max_excerpt_bytes))
        self._seq = itertools.count(1)
        self._resyncers: dict[str, StreamFrameResyncer] = {}

    def get_resyncer(self, session_id: str) -> StreamFrameResyncer:
        resyncer = self._resyncers.get(session_id)
        if resyncer is None:
            resyncer = StreamFrameResyncer()
            self._resyncers[session_id] = resyncer
        return resyncer

    def drop_session_resyncer(self, session_id: str) -> None:
        self._resyncers.pop(session_id, None)

    def quarantine(
        self,
        *,
        session_id: str,
        order_id: str,
        reason_code: str,
        policy_version: int,
        byte_offset: int,
        detail: str,
        raw_excerpt: str | bytes = "",
        severity: QuarantineSeverity | None = None,
    ) -> QuarantineTicket:
        excerpt = self._truncate_excerpt(raw_excerpt)
        sev = severity or classify_severity(reason_code)
        seq_no = next(self._seq)
        digest = hashlib.sha256(
            f"{session_id}|{order_id}|{reason_code}|{byte_offset}|{seq_no}".encode("utf-8")
        ).hexdigest()[:10].upper()
        ticket_id = f"QRT-{seq_no:05d}-{digest}"
        audit_row = QuarantineAuditRow(
            ticket_id=ticket_id,
            session_id=session_id,
            order_id=order_id or "UNASSIGNED",
            reason_code=reason_code,
            severity=sev.value,
            policy_version=int(policy_version),
            byte_offset=max(0, int(byte_offset)),
            detail=detail,
            raw_excerpt=excerpt,
            created_at="",
        )
        saved = self._wal.record_quarantine(audit_row)
        return QuarantineTicket(
            ticket_id=saved.ticket_id,
            session_id=saved.session_id,
            order_id=saved.order_id,
            reason_code=saved.reason_code,
            severity=QuarantineSeverity(saved.severity),
            policy_version=saved.policy_version,
            byte_offset=saved.byte_offset,
            detail=saved.detail,
            raw_excerpt=saved.raw_excerpt,
            created_at=saved.created_at,
        )

    def list_recent(self, limit: int = 100) -> list[QuarantineTicket]:
        rows = self._wal.list_quarantine(limit=limit)
        return [
            QuarantineTicket(
                ticket_id=row.ticket_id,
                session_id=row.session_id,
                order_id=row.order_id,
                reason_code=row.reason_code,
                severity=QuarantineSeverity(row.severity),
                policy_version=row.policy_version,
                byte_offset=row.byte_offset,
                detail=row.detail,
                raw_excerpt=row.raw_excerpt,
                created_at=row.created_at,
            )
            for row in rows
        ]

    def summarize_by_reason(self, tickets: Sequence[QuarantineTicket]) -> dict[str, int]:
        counts: dict[str, int] = {}
        for ticket in tickets:
            counts[ticket.reason_code] = counts.get(ticket.reason_code, 0) + 1
        return counts

    def _truncate_excerpt(self, raw_excerpt: str | bytes) -> str:
        if isinstance(raw_excerpt, bytes):
            clipped = raw_excerpt[: self._max_excerpt_bytes]
            return clipped.decode("utf-8", errors="replace")
        encoded = raw_excerpt.encode("utf-8")
        if len(encoded) <= self._max_excerpt_bytes:
            return raw_excerpt
        return encoded[: self._max_excerpt_bytes].decode("utf-8", errors="ignore") + "..."
