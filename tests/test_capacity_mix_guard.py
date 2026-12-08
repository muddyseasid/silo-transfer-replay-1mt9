"""Unit tests for capacity_mix_guard overload margin, grain anti-mix, and priority rules."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from silo_transfer_fsm.capacity_mix_guard import (
    CapacityMixGuardService,
    GuardRuleCode,
    canonical_grain_name,
)
from silo_transfer_fsm.coordinator import FALLBACK_DEFAULTS
from silo_transfer_fsm.silo_schedule_wal import SiloScheduleWalService
from silo_transfer_fsm.transfer_route_fsm import TransferCommand, TransferCommandFrame


class TestCapacityMixGuard(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._wal = SiloScheduleWalService(Path(self._tmp.name) / "guard.db")
        self._wal.seed_defaults(FALLBACK_DEFAULTS)
        self._guard = CapacityMixGuardService(self._wal)

    def tearDown(self) -> None:
        self._wal.close()
        self._tmp.cleanup()

    def _frame(
        self,
        *,
        cmd: TransferCommand = TransferCommand.TRANSFER_GRAIN,
        order_id: str = "ORD-1",
        conveyor: str = "BELT-01",
        src_silo: str = "S-01",
        dst_silo: str = "S-02",
        grain_type: str = "优质白小麦",
        tonnage: float = 500.0,
        policy_version: int | None = 1,
    ) -> TransferCommandFrame:
        return TransferCommandFrame(
            session_id="sess-1",
            cmd=cmd,
            order_id=order_id,
            idempotency_key=f"idem-{order_id}",
            conveyor=conveyor,
            src_silo=src_silo,
            dst_silo=dst_silo,
            silo_id=src_silo,
            grain_type=grain_type,
            tonnage=tonnage,
            policy_version=policy_version,
        )

    def test_valid_same_grain_and_empty_silo_transfer_allowed(self) -> None:
        verdict = self._guard.evaluate(self._frame(tonnage=1000.0), session_policy_version=1)
        self.assertTrue(verdict.allowed)
        self.assertEqual(verdict.primary_code, "OK")
        self.assertEqual(verdict.src_row_version, 1)
        self.assertEqual(verdict.dst_row_version, 1)

        to_empty = self._guard.evaluate(
            self._frame(src_silo="S-05", dst_silo="S-04", grain_type="黄玉米", tonnage=1500.0),
            session_policy_version=1,
        )
        self.assertTrue(to_empty.allowed)

    def test_grain_mix_forbidden_blocks_incompatible_variety(self) -> None:
        # S-01 holds 优质白小麦, S-03 holds 非转基因大豆
        verdict = self._guard.evaluate(
            self._frame(src_silo="S-01", dst_silo="S-03", grain_type="优质白小麦", tonnage=300.0),
            session_policy_version=1,
        )
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.primary_code, GuardRuleCode.GRAIN_MIX_FORBIDDEN.value)

    def test_capacity_overload_respects_policy_safety_margin(self) -> None:
        # S-02 capacity 5000, margin 5% => safe limit 4750; current 1800 => max incoming 2950
        verdict_over = self._guard.evaluate(
            self._frame(src_silo="S-01", dst_silo="S-02", grain_type="优质白小麦", tonnage=2960.0),
            session_policy_version=1,
        )
        self.assertFalse(verdict_over.allowed)
        self.assertEqual(verdict_over.primary_code, GuardRuleCode.CAPACITY_OVERLOAD.value)
        self.assertAlmostEqual(verdict_over.dst_safe_limit_tons, 4750.0)

    def test_multi_rule_conflict_priority_selects_deterministic_primary_code(self) -> None:
        # Triggers GRAIN_MIX_FORBIDDEN (80), CAPACITY_OVERLOAD (70), SINGLE_TRANSFER_LIMIT (65), SOURCE_UNDERFLOW (60)
        verdict = self._guard.evaluate(
            self._frame(
                src_silo="S-01",
                dst_silo="S-03",
                grain_type="优质白小麦",
                tonnage=3500.0,
            ),
            session_policy_version=1,
        )
        self.assertFalse(verdict.allowed)
        codes = [v.code for v in verdict.violations]
        self.assertEqual(verdict.primary_code, GuardRuleCode.GRAIN_MIX_FORBIDDEN.value)
        self.assertEqual(
            codes,
            [
                GuardRuleCode.GRAIN_MIX_FORBIDDEN,
                GuardRuleCode.CAPACITY_OVERLOAD,
                GuardRuleCode.SINGLE_TRANSFER_LIMIT,
                GuardRuleCode.SOURCE_UNDERFLOW,
            ],
        )

    def test_stale_session_and_frame_policy_version_rejected_first(self) -> None:
        self._wal.publish_policy_version(
            overload_margin_pct=8.0,
            max_single_transfer_tons=2000.0,
            allowed_conveyors=["BELT-01"],
            forbidden_mix_pairs=[["优质白小麦", "非转基因大豆"]],
            note="v2",
        )
        verdict = self._guard.evaluate(
            self._frame(src_silo="S-01", dst_silo="S-03", tonnage=2500.0, policy_version=1),
            session_policy_version=1,
        )
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.primary_code, GuardRuleCode.POLICY_VERSION_STALE.value)
        self.assertEqual(verdict.active_policy_version, 2)

    def test_emoji_decorated_grain_matches_canonical_cjk_variety(self) -> None:
        self.assertEqual(canonical_grain_name("优质白小麦🌾"), "优质白小麦")
        verdict = self._guard.evaluate(
            self._frame(grain_type="优质白小麦🌾", tonnage=200.0),
            session_policy_version=1,
        )
        self.assertTrue(verdict.allowed)
        self.assertEqual(verdict.canonical_grain, "优质白小麦")

    def test_source_underflow_self_transfer_and_disallowed_conveyor_blocked(self) -> None:
        bad_conv = self._guard.evaluate(
            self._frame(conveyor="BELT-99", src_silo="S-01", dst_silo="S-01", tonnage=9999.0),
            session_policy_version=1,
        )
        self.assertFalse(bad_conv.allowed)
        self.assertEqual(bad_conv.primary_code, GuardRuleCode.CONVEYOR_INVALID.value)
        violation_codes = {v.code for v in bad_conv.violations}
        self.assertIn(GuardRuleCode.SELF_TRANSFER_FORBIDDEN, violation_codes)
        self.assertIn(GuardRuleCode.SOURCE_UNDERFLOW, violation_codes)
