"""Unit tests for silo_schedule_wal SQLite WAL transactions, optimistic locks, and versions."""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from silo_transfer_fsm.coordinator import FALLBACK_DEFAULTS
from silo_transfer_fsm.silo_schedule_wal import (
    DispatchLedgerEntry,
    DispatchStatus,
    IdempotencyConflictError,
    OptimisticLockConflictError,
    PolicyVersionConflictError,
    SiloScheduleWalService,
    SiloStatus,
)


class TestSiloScheduleWal(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._wal = SiloScheduleWalService(Path(self._tmp.name) / "wal.db")
        self._wal.seed_defaults(FALLBACK_DEFAULTS)

    def tearDown(self) -> None:
        self._wal.close()
        self._tmp.cleanup()

    def _entry(
        self,
        *,
        idem: str,
        order_id: str,
        src: str = "S-01",
        dst: str = "S-02",
        grain: str = "优质白小麦",
        tonnage: float = 400.0,
    ) -> DispatchLedgerEntry:
        return DispatchLedgerEntry(
            dispatch_id="",
            idempotency_key=idem,
            order_id=order_id,
            session_id="sess-wal",
            cmd="TRANSFER_GRAIN",
            src_silo=src,
            dst_silo=dst,
            grain_type=grain,
            tonnage=tonnage,
            policy_version=1,
            conveyor="BELT-01",
        )

    def test_wal_mode_enabled_and_defaults_seeded_idempotently(self) -> None:
        snap = self._wal.health_snapshot()
        self.assertEqual(snap["journal_mode"].lower(), "wal")
        self.assertEqual(snap["silo_count"], 6)
        self.assertEqual(snap["active_policy_version"], 1)
        # Re-seeding must remain idempotent
        self._wal.seed_defaults(FALLBACK_DEFAULTS)
        self.assertEqual(len(self._wal.list_silos()), 6)

    def test_atomic_transfer_increments_row_versions_and_updates_bins(self) -> None:
        committed = self._wal.commit_transfer_atomic(
            entry=self._entry(idem="idem-w1", order_id="W-1", tonnage=600.0),
            expected_policy_version=1,
            expected_src_version=1,
            expected_dst_version=1,
            mutate_mode="TRANSFER",
        )
        self.assertEqual(committed.status, DispatchStatus.COMMITTED)
        s1 = self._wal.get_silo("S-01")
        s2 = self._wal.get_silo("S-02")
        assert s1 is not None and s2 is not None
        self.assertAlmostEqual(s1.current_tons, 2600.0)
        self.assertAlmostEqual(s2.current_tons, 2400.0)
        self.assertEqual(s1.row_version, 2)
        self.assertEqual(s2.row_version, 2)

    def test_optimistic_lock_conflict_blocks_stale_row_version_write(self) -> None:
        self._wal.commit_transfer_atomic(
            entry=self._entry(idem="idem-v1", order_id="V-1", tonnage=200.0),
            expected_policy_version=1,
            expected_src_version=1,
            expected_dst_version=1,
            mutate_mode="TRANSFER",
        )
        with self.assertRaises(OptimisticLockConflictError):
            self._wal.commit_transfer_atomic(
                entry=self._entry(idem="idem-v2-stale", order_id="V-2", tonnage=200.0),
                expected_policy_version=1,
                expected_src_version=1,  # Stale version! Actual is 2
                expected_dst_version=2,
                mutate_mode="TRANSFER",
            )
        # Verify atomic rollback preserved exact tonnage from first commit
        s1 = self._wal.get_silo("S-01")
        s2 = self._wal.get_silo("S-02")
        assert s1 is not None and s2 is not None
        self.assertAlmostEqual(s1.current_tons, 3000.0)
        self.assertAlmostEqual(s2.current_tons, 2000.0)

    def test_idempotency_key_replay_and_conflicting_payload_rejection(self) -> None:
        e1 = self._entry(idem="idem-dup", order_id="DUP-1", tonnage=300.0)
        c1 = self._wal.commit_transfer_atomic(entry=e1, expected_policy_version=1, mutate_mode="TRANSFER")
        c2 = self._wal.commit_transfer_atomic(entry=e1, expected_policy_version=1, mutate_mode="TRANSFER")
        self.assertEqual(c1.status, DispatchStatus.COMMITTED)
        self.assertEqual(c2.status, DispatchStatus.IDEMPOTENT_REPLAY)
        self.assertEqual(c1.dispatch_id, c2.dispatch_id)

        e_bad = self._entry(idem="idem-dup", order_id="DUP-1", tonnage=999.0)
        with self.assertRaises(IdempotencyConflictError):
            self._wal.commit_transfer_atomic(entry=e_bad, expected_policy_version=1, mutate_mode="TRANSFER")

    def test_policy_version_publish_and_rollback_preserve_history(self) -> None:
        p2 = self._wal.publish_policy_version(
            overload_margin_pct=10.0,
            max_single_transfer_tons=2000.0,
            allowed_conveyors=["BELT-01"],
            forbidden_mix_pairs=[["优质白小麦", "黄玉米"]],
            note="v2 storm",
        )
        self.assertEqual(p2.version, 2)
        with self.assertRaises(PolicyVersionConflictError):
            self._wal.commit_transfer_atomic(
                entry=self._entry(idem="idem-old-pol", order_id="OLD-POL", tonnage=100.0),
                expected_policy_version=1,
                mutate_mode="TRANSFER",
            )
        restored = self._wal.rollback_policy_version(1)
        self.assertEqual(restored.version, 1)
        self.assertEqual(len(self._wal.list_policies()), 2)

    def test_empty_source_transitions_to_empty_status_and_clears_grain(self) -> None:
        # S-06 has 1200t of 粳稻谷 -> transfer all 1200t into empty S-04
        self._wal.commit_transfer_atomic(
            entry=self._entry(
                idem="idem-drain-s6",
                order_id="DRAIN-6",
                src="S-06",
                dst="S-04",
                grain="粳稻谷",
                tonnage=1200.0,
            ),
            expected_policy_version=1,
            mutate_mode="TRANSFER",
        )
        s6 = self._wal.get_silo("S-06")
        s4 = self._wal.get_silo("S-04")
        assert s6 is not None and s4 is not None
        self.assertEqual(s6.status, SiloStatus.EMPTY)
        self.assertEqual(s6.grain_type, "")
        self.assertAlmostEqual(s6.current_tons, 0.0)
        self.assertEqual(s4.status, SiloStatus.ACTIVE)
        self.assertEqual(s4.grain_type, "粳稻谷")
        self.assertAlmostEqual(s4.current_tons, 1200.0)

    def test_concurrent_transfer_threads_preserve_total_grain_conservation(self) -> None:
        before_total = sum(s.current_tons for s in self._wal.list_silos())
        errors: list[Exception] = []

        def worker(idx: int) -> None:
            try:
                self._wal.commit_transfer_atomic(
                    entry=self._entry(
                        idem=f"idem-thr-{idx}",
                        order_id=f"THR-{idx}",
                        src="S-01",
                        dst="S-02",
                        tonnage=50.0,
                    ),
                    expected_policy_version=1,
                    mutate_mode="TRANSFER",
                )
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        after_total = sum(s.current_tons for s in self._wal.list_silos())
        self.assertAlmostEqual(before_total, after_total, places=3)
        s1 = self._wal.get_silo("S-01")
        s2 = self._wal.get_silo("S-02")
        assert s1 is not None and s2 is not None
        self.assertAlmostEqual(s1.current_tons, 2600.0)
        self.assertAlmostEqual(s2.current_tons, 2400.0)
