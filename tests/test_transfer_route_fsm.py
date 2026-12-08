"""Unit tests for transfer_route_fsm protocol state transitions and recovery."""

from __future__ import annotations

import unittest

from silo_transfer_fsm.kv_block_scanner import IncrementalKvBlockScanner, LexerConfig
from silo_transfer_fsm.transfer_route_fsm import (
    FsmEventKind,
    FsmState,
    TransferCommand,
    TransferRouteFsm,
)
from silo_transfer_fsm.utf8_grain_decoder import IncrementalUtf8GrainDecoder


class TestTransferRouteFsm(unittest.TestCase):
    def _run_fsm(self, raw: bytes, *, step: int = 3, max_depth: int = 8, flush_eof: bool = True):
        dec = IncrementalUtf8GrainDecoder()
        lex = IncrementalKvBlockScanner(LexerConfig(max_nesting_depth=max_depth))
        fsm = TransferRouteFsm("s-test")
        events = []
        for i in range(0, len(raw), step):
            seg = dec.feed(raw[i : i + step])
            for tok in lex.feed_segment(seg):
                events.extend(fsm.consume_token(tok))
        if flush_eof:
            for tok in lex.feed_segment(dec.finish()) + lex.finish():
                events.extend(fsm.consume_token(tok))
            events.extend(fsm.finish_eof(dec.stats().total_bytes))
        return fsm, events

    def test_valid_transfer_frame_lifecycle_with_payload(self) -> None:
        raw = (
            "BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=T-01\nIDEMPOTENCY_KEY=k-01\n"
            'CONVEYOR=BELT-01\nSRC_SILO=S-01\nDST_SILO=S-02\nGRAIN_TYPE="优质白小麦"\n'
            'TONNAGE=1,100.25\nPOLICY_VER=1\nPAYLOAD{gate="V-1"}\nEND_TRANSFER\n'
        ).encode("utf-8")
        fsm, events = self._run_fsm(raw, step=1)
        self.assertEqual(fsm.state, FsmState.IDLE)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].kind, FsmEventKind.FRAME_COMPLETE)
        assert events[0].frame is not None
        self.assertEqual(events[0].frame.cmd, TransferCommand.TRANSFER_GRAIN)
        self.assertAlmostEqual(events[0].frame.tonnage, 1100.25)
        self.assertEqual(events[0].frame.payload, {"gate": "V-1"})

    def test_read_only_query_level_emits_early_before_end_marker(self) -> None:
        raw = b"BEGIN_TRANSFER\nCMD=QUERY_LEVEL\nORDER_ID=Q-99\nSILO_ID=S-01\n"
        fsm, events = self._run_fsm(raw, step=2, flush_eof=False)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].kind, FsmEventKind.EARLY_READ_READY)
        assert events[0].frame is not None
        self.assertTrue(events[0].frame.early_emitted)
        self.assertEqual(fsm.state, FsmState.IN_HEADER)

    def test_illegal_transitions_and_nested_begin_recover_cleanly(self) -> None:
        raw = (
            b"END_TRANSFER\n"
            b"BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=UNCLOSED-1\n"
            b"BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=GOOD-1\n"
            b"IDEMPOTENCY_KEY=k-good\nCONVEYOR=BELT-01\nEND_TRANSFER\n"
        )
        fsm, events = self._run_fsm(raw, step=1)
        faults = [e for e in events if e.kind == FsmEventKind.FRAME_FAULT]
        completes = [e for e in events if e.kind == FsmEventKind.FRAME_COMPLETE]
        self.assertEqual(len(faults), 2)
        self.assertTrue(all(f.fault.reason_code == "FSM_ILLEGAL_TRANSITION" for f in faults if f.fault))
        self.assertEqual(len(completes), 1)
        assert completes[0].frame is not None
        self.assertEqual(completes[0].frame.order_id, "GOOD-1")
        self.assertEqual(fsm.state, FsmState.IDLE)

    def test_truncated_eof_frame_emits_fault_without_completing(self) -> None:
        raw = b"BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=EOF-HALF\nSRC_SILO=S-01\n"
        fsm, events = self._run_fsm(raw, step=5, flush_eof=True)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].kind, FsmEventKind.FRAME_FAULT)
        assert events[0].fault is not None
        self.assertEqual(events[0].fault.reason_code, "FSM_TRUNCATED_EOF")
        self.assertEqual(fsm.completed_count, 0)

    def test_revoke_uncommitted_enters_resync_and_ignores_old_tail(self) -> None:
        dec = IncrementalUtf8GrainDecoder()
        lex = IncrementalKvBlockScanner()
        fsm = TransferRouteFsm("s-policy")
        part1 = b"BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=STALE-1\nSRC_SILO=S-01\n"
        for tok in lex.feed_segment(dec.feed(part1)):
            fsm.consume_token(tok)
        self.assertTrue(fsm.has_uncommitted_frame)

        revoked = fsm.revoke_uncommitted(old_policy_version=1, new_policy_version=2)
        self.assertIsNotNone(revoked)
        assert revoked is not None and revoked.fault is not None
        self.assertEqual(revoked.fault.reason_code, "STALE_POLICY_REVOKED")
        self.assertEqual(fsm.state, FsmState.RESYNCING)

        # Remainder of revoked frame must be ignored until next BEGIN_TRANSFER
        part2 = (
            b"DST_SILO=S-02\nTONNAGE=100\nEND_TRANSFER\n"
            b"BEGIN_TRANSFER\nCMD=STOP_CONVEYOR\nORDER_ID=NEW-2\n"
            b"IDEMPOTENCY_KEY=k-new2\nCONVEYOR=BELT-01\nEND_TRANSFER\n"
        )
        emitted = []
        for tok in lex.feed_segment(dec.feed(part2)):
            emitted.extend(fsm.consume_token(tok))
        self.assertEqual(len(emitted), 1)
        self.assertEqual(emitted[0].kind, FsmEventKind.FRAME_COMPLETE)
        assert emitted[0].frame is not None
        self.assertEqual(emitted[0].frame.order_id, "NEW-2")

    def test_duplicate_or_missing_required_fields_rejected(self) -> None:
        dup_raw = (
            b"BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=D-1\nORDER_ID=D-2\n"
            b"IDEMPOTENCY_KEY=k1\nCONVEYOR=BELT-01\nEND_TRANSFER\n"
        )
        _, dup_events = self._run_fsm(dup_raw, step=2)
        self.assertEqual(dup_events[0].kind, FsmEventKind.FRAME_FAULT)
        assert dup_events[0].fault is not None
        self.assertEqual(dup_events[0].fault.reason_code, "FSM_ILLEGAL_TRANSITION")

        miss_raw = b"BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=M-1\nEND_TRANSFER\n"
        _, miss_events = self._run_fsm(miss_raw, step=4)
        self.assertEqual(miss_events[0].kind, FsmEventKind.FRAME_FAULT)
        assert miss_events[0].fault is not None
        self.assertEqual(miss_events[0].fault.reason_code, "FSM_MISSING_REQUIRED_FIELD")

    def test_lex_error_triggers_resync_until_next_begin_marker(self) -> None:
        raw = (
            b"BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=BAD-NEST\n"
            b"PAYLOAD{{{{{{a=1}}}}}}\n"
            b"IDEMPOTENCY_KEY=ignored\nEND_TRANSFER\n"
            b"BEGIN_TRANSFER\nCMD=STOP_CONVEYOR\nORDER_ID=OK-AFTER\n"
            b"IDEMPOTENCY_KEY=k-ok\nCONVEYOR=BELT-02\nEND_TRANSFER\n"
        )
        _, events = self._run_fsm(raw, step=1, max_depth=3)
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0].kind, FsmEventKind.FRAME_FAULT)
        assert events[0].fault is not None
        self.assertEqual(events[0].fault.reason_code, "LEX_NESTING_OVERFLOW")
        self.assertEqual(events[1].kind, FsmEventKind.FRAME_COMPLETE)
        assert events[1].frame is not None
        self.assertEqual(events[1].frame.order_id, "OK-AFTER")
