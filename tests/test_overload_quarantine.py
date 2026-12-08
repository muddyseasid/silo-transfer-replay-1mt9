"""Unit tests for overload_quarantine ticketing and byte-level frame resynchronization."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from silo_transfer_fsm.coordinator import FALLBACK_DEFAULTS, SiloTransferCoordinator
from silo_transfer_fsm.overload_quarantine import (
    OverloadQuarantineService,
    QuarantineSeverity,
    StreamFrameResyncer,
    classify_severity,
)
from silo_transfer_fsm.silo_schedule_wal import SiloScheduleWalService


class TestOverloadQuarantine(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._wal = SiloScheduleWalService(Path(self._tmp.name) / "quarantine.db")
        self._wal.seed_defaults(FALLBACK_DEFAULTS)
        self._svc = OverloadQuarantineService(self._wal, max_excerpt_bytes=64)

    def tearDown(self) -> None:
        self._wal.close()
        self._tmp.cleanup()

    def test_quarantine_ticket_persisted_with_truncated_excerpt(self) -> None:
        long_excerpt = "优质白小麦超载报文-" * 20
        ticket = self._svc.quarantine(
            session_id="shift-q1",
            order_id="ORD-Q1",
            reason_code="CAPACITY_OVERLOAD",
            policy_version=1,
            byte_offset=512,
            detail="Target silo exceeded 95% safe limit",
            raw_excerpt=long_excerpt,
        )
        self.assertEqual(ticket.severity, QuarantineSeverity.CRITICAL)
        self.assertLessEqual(len(ticket.raw_excerpt.encode("utf-8")), 70)
        recent = self._svc.list_recent(limit=10)
        self.assertEqual(len(recent), 1)
        self.assertEqual(recent[0].ticket_id, ticket.ticket_id)

    def test_resyncer_finds_split_begin_marker_across_single_bytes(self) -> None:
        resyncer = StreamFrameResyncer()
        resyncer.enter_resync(current_byte_offset=100)
        payload = b"junk\xff\xfeGARBAGE\nBEGIN_TRANSFER\nCMD=QUERY_LEVEL\n"
        recovered = b""
        synced_at = -1
        for byte in payload:
            outcome = resyncer.scan_chunk(bytes([byte]))
            if outcome.synced:
                recovered = outcome.recovered_tail
                synced_at = outcome.marker_byte_offset
                break
        self.assertFalse(resyncer.is_resyncing)
        self.assertEqual(recovered, b"BEGIN_TRANSFER\n")
        self.assertEqual(synced_at, 114)

    def test_resyncer_ignores_partial_prefix_and_bom_before_marker(self) -> None:
        resyncer = StreamFrameResyncer()
        resyncer.enter_resync(current_byte_offset=0)
        # False markers: mid-line BEGIN_TRANSFER and BEGIN_TRANSFER_FAKE must be skipped
        stream = (
            b"NOISE_BEGIN_TRANSFER\n"
            b"BEGIN_TRANSFER_FAKE\n"
            b"\xef\xbb\xbfBEGIN_TRANSFER\r\nCMD=STOP_CONVEYOR\r\n"
        )
        tail = b""
        for i in range(0, len(stream), 3):
            out = resyncer.scan_chunk(stream[i : i + 3])
            if out.synced:
                tail = out.recovered_tail + stream[i + 3 :]
                break
        self.assertTrue(tail.startswith(b"\xef\xbb\xbfBEGIN_TRANSFER\r\n"))

    def test_resyncer_bounds_memory_on_large_garbage_prefix(self) -> None:
        resyncer = StreamFrameResyncer()
        resyncer.enter_resync(0)
        for _ in range(100):
            out = resyncer.scan_chunk(b"X" * 1024)
            self.assertFalse(out.synced)
        self.assertGreater(resyncer.discarded_total, 100_000)
        final = resyncer.scan_chunk(b"\nBEGIN_TRANSFER\nCMD=QUERY_LEVEL\n")
        self.assertTrue(final.synced)
        self.assertTrue(final.recovered_tail.startswith(b"BEGIN_TRANSFER\n"))

    def test_summarize_by_reason_and_severity_classification(self) -> None:
        self.assertEqual(classify_severity("GRAIN_MIX_FORBIDDEN"), QuarantineSeverity.CRITICAL)
        self.assertEqual(classify_severity("FSM_TRUNCATED_EOF"), QuarantineSeverity.WARNING)
        self.assertEqual(classify_severity("FSM_ILLEGAL_TRANSITION"), QuarantineSeverity.ERROR)
        t1 = self._svc.quarantine(
            session_id="s1", order_id="O1", reason_code="CAPACITY_OVERLOAD", policy_version=1, byte_offset=0, detail="d1"
        )
        t2 = self._svc.quarantine(
            session_id="s1", order_id="O2", reason_code="CAPACITY_OVERLOAD", policy_version=1, byte_offset=10, detail="d2"
        )
        t3 = self._svc.quarantine(
            session_id="s1", order_id="O3", reason_code="FSM_TRUNCATED_EOF", policy_version=1, byte_offset=20, detail="d3"
        )
        summary = self._svc.summarize_by_reason([t1, t2, t3])
        self.assertEqual(summary, {"CAPACITY_OVERLOAD": 2, "FSM_TRUNCATED_EOF": 1})

    def test_coordinator_resyncs_after_truncated_eof_and_bad_frames(self) -> None:
        coord = SiloTransferCoordinator(Path(self._tmp.name) / "coord_q.db")
        try:
            coord.open_session("shift-rec", "NIGHT")
            stream = (
                b"BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=BAD-QUOTE\n"
                b'CONVEYOR="unterminated\nEND_TRANSFER\n'
                b"BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=GOOD-1\n"
                b"IDEMPOTENCY_KEY=k-good-1\nCONVEYOR=BELT-01\nEND_TRANSFER\n"
                b"BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=TRUNC-TAIL\n"
            )
            r1 = coord.feed_bytes("shift-rec", stream)
            r2 = coord.flush_session("shift-rec")
            self.assertEqual(len(r1.dispatches), 1)
            self.assertEqual(r1.dispatches[0]["order_id"], "GOOD-1")
            reasons = [q["reason_code"] for q in r1.quarantined] + [q["reason_code"] for q in r2.quarantined]
            self.assertIn("LEX_UNCLOSED_QUOTE", reasons)
            self.assertIn("FSM_TRUNCATED_EOF", reasons)
        finally:
            coord.close()
