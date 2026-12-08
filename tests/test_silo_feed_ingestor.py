"""Unit tests for silo_feed_ingestor bounded buffers and shift session isolation."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from silo_transfer_fsm.coordinator import FALLBACK_DEFAULTS
from silo_transfer_fsm.silo_feed_ingestor import (
    BackpressureLimitError,
    BackpressurePolicy,
    BoundedByteRing,
    SessionNotOpenError,
    SiloFeedIngestorService,
)
from silo_transfer_fsm.silo_schedule_wal import SessionLifecycle, SiloScheduleWalService


class TestSiloFeedIngestor(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._wal = SiloScheduleWalService(Path(self._tmp.name) / "ingestor.db")
        self._wal.seed_defaults(FALLBACK_DEFAULTS)
        self._svc = SiloFeedIngestorService(
            self._wal,
            max_session_buffer_bytes=256,
            compaction_threshold=64,
        )

    def tearDown(self) -> None:
        self._wal.close()
        self._tmp.cleanup()

    def test_bounded_ring_rejects_overflow_and_tracks_backpressure(self) -> None:
        ring = BoundedByteRing(max_buffer_bytes=32, compaction_threshold=16)
        ring.append(b"A" * 20)
        with self.assertRaises(BackpressureLimitError):
            ring.append(b"B" * 16, policy=BackpressurePolicy.REJECT)
        metrics = ring.metrics()
        self.assertEqual(metrics.buffered_bytes, 20)
        self.assertEqual(metrics.backpressure_events, 1)

    def test_bounded_ring_evict_policy_drops_stale_bytes(self) -> None:
        ring = BoundedByteRing(max_buffer_bytes=32, compaction_threshold=16)
        ring.append(b"OLD_DATA_1234567890")
        evicted = ring.append(b"FRESH_PAYLOAD_1234", policy=BackpressurePolicy.EVICT_AND_SIGNAL)
        self.assertEqual(evicted, 19)
        self.assertEqual(ring.drain(), b"FRESH_PAYLOAD_1234")

    def test_compaction_avoids_quadratic_growth_under_single_byte_drain(self) -> None:
        ring = BoundedByteRing(max_buffer_bytes=512, compaction_threshold=64)
        total = 400
        ring.append(b"x" * total)
        collected = bytearray()
        for _ in range(total):
            collected.extend(ring.drain(1))
        self.assertEqual(len(collected), total)
        metrics = ring.metrics()
        self.assertEqual(metrics.buffered_bytes, 0)
        self.assertGreaterEqual(metrics.compaction_count, 2)

    def test_multi_shift_sessions_maintain_independent_buffers(self) -> None:
        self._svc.open_session("shift-a", shift_name="DAY")
        self._svc.open_session("shift-b", shift_name="NIGHT")
        r1 = self._svc.push_chunk("shift-a", b"BEGIN_TRANSFER\n")
        r2 = self._svc.push_chunk("shift-b", b"CMD=QUERY_LEVEL\n")
        self.assertEqual(r1.bound_policy_version, 1)
        self.assertEqual(r2.bound_policy_version, 1)
        self.assertEqual(self._svc.drain_chunk("shift-a"), b"BEGIN_TRANSFER\n")
        self.assertEqual(self._svc.drain_chunk("shift-b"), b"CMD=QUERY_LEVEL\n")
        with self.assertRaises(SessionNotOpenError):
            self._svc.push_chunk("unknown-shift", b"data")

    def test_stale_session_detection_after_policy_version_bump(self) -> None:
        self._svc.open_session("shift-a", shift_name="DAY")
        self._wal.publish_policy_version(
            overload_margin_pct=10.0,
            max_single_transfer_tons=2000.0,
            allowed_conveyors=["BELT-01"],
            forbidden_mix_pairs=[["优质白小麦", "非转基因大豆"]],
            note="v2",
        )
        receipt = self._svc.push_chunk("shift-a", b"BEGIN_TRANSFER\n")
        self.assertTrue(receipt.policy_stale)
        stale = self._svc.find_stale_sessions(active_policy_version=2)
        self.assertEqual(stale, ["shift-a"])
        wal_rec = self._wal.get_session("shift-a")
        self.assertIsNotNone(wal_rec)
        assert wal_rec is not None
        self.assertEqual(wal_rec.status, SessionLifecycle.REVOKED_STALE)

    def test_rebind_and_close_session_updates_wal_lifecycle(self) -> None:
        self._svc.open_session("shift-c", shift_name="SWING")
        self._wal.publish_policy_version(
            overload_margin_pct=7.5,
            max_single_transfer_tons=2500.0,
            allowed_conveyors=["BELT-01", "BELT-02"],
            forbidden_mix_pairs=[],
            note="v2",
        )
        rebound = self._svc.rebind_session_policy("shift-c", 2)
        self.assertFalse(rebound.policy_stale)
        self.assertEqual(rebound.bound_policy_version, 2)
        closed = self._svc.close_session("shift-c")
        self.assertEqual(closed.session_id, "shift-c")
        wal_rec = self._wal.get_session("shift-c")
        assert wal_rec is not None
        self.assertEqual(wal_rec.status, SessionLifecycle.CLOSED)
