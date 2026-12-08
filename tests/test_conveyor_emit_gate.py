"""Unit tests for conveyor_emit_gate early-emit vs buffered commit arbitration."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from silo_transfer_fsm.capacity_mix_guard import CapacityMixGuardService
from silo_transfer_fsm.conveyor_emit_gate import (
    ConveyorEmitGateService,
    EmitMode,
    GateDecision,
)
from silo_transfer_fsm.coordinator import FALLBACK_DEFAULTS, SiloTransferCoordinator
from silo_transfer_fsm.overload_quarantine import OverloadQuarantineService
from silo_transfer_fsm.silo_schedule_wal import (
    DispatchLedgerEntry,
    SiloScheduleWalService,
    SiloStatus,
)
from silo_transfer_fsm.transfer_route_fsm import (
    FsmEvent,
    FsmEventKind,
    TransferCommand,
    TransferCommandFrame,
)


class TestConveyorEmitGate(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._db = Path(self._tmp.name) / "gate.db"
        self._wal = SiloScheduleWalService(self._db)
        self._wal.seed_defaults(FALLBACK_DEFAULTS)
        self._wal.register_session("sess-g1", "SHIFT-A", 1)
        self._guard = CapacityMixGuardService(self._wal)
        self._quarantine = OverloadQuarantineService(self._wal)
        self._gate = ConveyorEmitGateService(
            wal=self._wal,
            guard=self._guard,
            quarantine=self._quarantine,
        )

    def tearDown(self) -> None:
        self._wal.close()
        self._tmp.cleanup()

    def test_early_query_emits_immediately_while_action_stays_buffered(self) -> None:
        coord = SiloTransferCoordinator(Path(self._tmp.name) / "coord_early.db")
        try:
            coord.open_session("shift-early", "DAY")
            # Feed complete QUERY_LEVEL keys + half of a TRANSFER_GRAIN frame
            chunk = (
                b"BEGIN_TRANSFER\nCMD=QUERY_LEVEL\nORDER_ID=Q-EARLY-1\nSILO_ID=S-01\nEND_TRANSFER\n"
                b"BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=T-HOLD-1\nIDEMPOTENCY_KEY=k-hold-1\n"
                b"CONVEYOR=BELT-01\nSRC_SILO=S-01\nDST_SILO=S-02\n"
            )
            res1 = coord.feed_bytes("shift-early", chunk)
            self.assertEqual(len(res1.early_queries), 1)
            self.assertEqual(res1.early_queries[0]["order_id"], "Q-EARLY-1")
            self.assertEqual(len(res1.dispatches), 0)

            # Complete the buffered action frame in a second chunk
            tail = 'GRAIN_TYPE="优质白小麦"\nTONNAGE=250.0\nPOLICY_VER=1\nEND_TRANSFER\n'.encode("utf-8")
            res2 = coord.feed_bytes("shift-early", tail)
            self.assertEqual(len(res2.dispatches), 1)
            self.assertEqual(res2.dispatches[0]["order_id"], "T-HOLD-1")
        finally:
            coord.close()

    def test_transfer_commit_updates_source_and_target_silos_atomically(self) -> None:
        frame = TransferCommandFrame(
            session_id="sess-g1",
            cmd=TransferCommand.TRANSFER_GRAIN,
            order_id="TRF-G1",
            idempotency_key="idem-g1",
            conveyor="BELT-01",
            src_silo="S-01",
            dst_silo="S-02",
            silo_id="",
            grain_type="优质白小麦",
            tonnage=700.0,
            policy_version=1,
        )
        out = self._gate.arbitrate(
            FsmEvent(kind=FsmEventKind.FRAME_COMPLETE, frame=frame),
            session_id="sess-g1",
            session_policy_version=1,
        )
        self.assertEqual(out.decision, GateDecision.COMMITTED)
        self.assertEqual(out.emit_mode, EmitMode.BUFFERED_COMMIT)
        s1 = self._wal.get_silo("S-01")
        s2 = self._wal.get_silo("S-02")
        assert s1 is not None and s2 is not None
        self.assertAlmostEqual(s1.current_tons, 2500.0)
        self.assertAlmostEqual(s2.current_tons, 2500.0)

    def test_idempotent_retry_replays_without_double_tonnage_mutation(self) -> None:
        frame = TransferCommandFrame(
            session_id="sess-g1",
            cmd=TransferCommand.TRANSFER_GRAIN,
            order_id="TRF-IDEM",
            idempotency_key="idem-fixed-key",
            conveyor="BELT-01",
            src_silo="S-01",
            dst_silo="S-02",
            silo_id="",
            grain_type="优质白小麦",
            tonnage=500.0,
            policy_version=1,
        )
        first = self._gate.arbitrate(
            FsmEvent(kind=FsmEventKind.FRAME_COMPLETE, frame=frame),
            session_id="sess-g1",
            session_policy_version=1,
        )
        second = self._gate.arbitrate(
            FsmEvent(kind=FsmEventKind.FRAME_COMPLETE, frame=frame),
            session_id="sess-g1",
            session_policy_version=1,
        )
        self.assertEqual(first.decision, GateDecision.COMMITTED)
        self.assertEqual(second.decision, GateDecision.IDEMPOTENT_REPLAY)
        s1 = self._wal.get_silo("S-01")
        assert s1 is not None
        self.assertAlmostEqual(s1.current_tons, 2700.0)

    def test_overload_and_mix_rejection_quarantines_without_mutating_wal(self) -> None:
        bad_frame = TransferCommandFrame(
            session_id="sess-g1",
            cmd=TransferCommand.TRANSFER_GRAIN,
            order_id="TRF-MIX",
            idempotency_key="idem-mix-reject",
            conveyor="BELT-02",
            src_silo="S-01",
            dst_silo="S-03",
            silo_id="",
            grain_type="优质白小麦",
            tonnage=300.0,
            policy_version=1,
        )
        out = self._gate.arbitrate(
            FsmEvent(kind=FsmEventKind.FRAME_COMPLETE, frame=bad_frame),
            session_id="sess-g1",
            session_policy_version=1,
        )
        self.assertEqual(out.decision, GateDecision.QUARANTINED)
        self.assertIsNotNone(out.quarantine_ticket)
        assert out.quarantine_ticket is not None
        self.assertEqual(out.quarantine_ticket.reason_code, "GRAIN_MIX_FORBIDDEN")
        s1 = self._wal.get_silo("S-01")
        assert s1 is not None
        self.assertAlmostEqual(s1.current_tons, 3200.0)

    def test_purge_silo_clears_bin_to_empty_and_records_dispatch(self) -> None:
        frame = TransferCommandFrame(
            session_id="sess-g1",
            cmd=TransferCommand.PURGE_SILO,
            order_id="PRG-06",
            idempotency_key="idem-prg-06",
            conveyor="BELT-03",
            src_silo="",
            dst_silo="",
            silo_id="S-06",
            grain_type="",
            tonnage=0.0,
            policy_version=1,
        )
        out = self._gate.arbitrate(
            FsmEvent(kind=FsmEventKind.FRAME_COMPLETE, frame=frame),
            session_id="sess-g1",
            session_policy_version=1,
        )
        self.assertEqual(out.decision, GateDecision.COMMITTED)
        s6 = self._wal.get_silo("S-06")
        assert s6 is not None
        self.assertEqual(s6.status, SiloStatus.EMPTY)
        self.assertAlmostEqual(s6.current_tons, 0.0)
        self.assertEqual(s6.grain_type, "")

    def test_optimistic_lock_conflict_quarantined_gracefully(self) -> None:
        # Pre-register an idempotency key with a different payload to exercise WAL conflict handling
        self._wal.commit_transfer_atomic(
            entry=DispatchLedgerEntry(
                dispatch_id="",
                idempotency_key="idem-clash",
                order_id="ORIG-1",
                session_id="sess-g1",
                cmd="START_CONVEYOR",
                src_silo="",
                dst_silo="",
                grain_type="",
                tonnage=0.0,
                policy_version=1,
                conveyor="BELT-01",
            ),
            expected_policy_version=1,
            mutate_mode="CONTROL",
        )
        conflicting = TransferCommandFrame(
            session_id="sess-g1",
            cmd=TransferCommand.STOP_CONVEYOR,
            order_id="CLASH-2",
            idempotency_key="idem-clash",
            conveyor="BELT-02",
            src_silo="",
            dst_silo="",
            silo_id="",
            grain_type="",
            tonnage=0.0,
            policy_version=1,
        )
        out = self._gate.arbitrate(
            FsmEvent(kind=FsmEventKind.FRAME_COMPLETE, frame=conflicting),
            session_id="sess-g1",
            session_policy_version=1,
        )
        self.assertEqual(out.decision, GateDecision.QUARANTINED)
        assert out.quarantine_ticket is not None
        self.assertEqual(out.quarantine_ticket.reason_code, "IDEMPOTENCY_CONFLICT")
