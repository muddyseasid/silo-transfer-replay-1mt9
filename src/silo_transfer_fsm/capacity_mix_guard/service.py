"""Capacity headroom overload guard, grain anti-mix matrix, and rule conflict arbiter."""

from __future__ import annotations

import functools
import unicodedata

from silo_transfer_fsm.capacity_mix_guard.contracts import (
    RULE_PRIORITY,
    GuardRuleCode,
    GuardVerdict,
    RuleViolation,
)
from silo_transfer_fsm.silo_schedule_wal.contracts import PolicyVersionSpec, SiloBinState, SiloStatus
from silo_transfer_fsm.silo_schedule_wal.service import SiloScheduleWalService
from silo_transfer_fsm.transfer_route_fsm.contracts import TransferCommand, TransferCommandFrame
from silo_transfer_fsm.utf8_grain_decoder.service import normalize_grain_label


@functools.lru_cache(maxsize=8192)
def canonical_grain_name(raw_name: str) -> str:
    """Normalize grain variety label by stripping decorative emoji/symbols while preserving CJK."""
    normalized = normalize_grain_label(raw_name)
    kept = [
        ch
        for ch in normalized
        if unicodedata.category(ch) not in ("So", "Cf") and not (0xFE00 <= ord(ch) <= 0xFE0F)
    ]
    return "".join(kept).strip()


class GrainMixMatrix:
    """Symmetric grain incompatibility lookup built from active policy rules."""

    def __init__(self, forbidden_pairs: tuple[tuple[str, str], ...]) -> None:
        self._pairs: set[frozenset[str]] = set()
        for left, right in forbidden_pairs:
            a = canonical_grain_name(left)
            b = canonical_grain_name(right)
            if a and b and a != b:
                self._pairs.add(frozenset((a, b)))

    def is_explicitly_forbidden(self, grain_a: str, grain_b: str) -> bool:
        a = canonical_grain_name(grain_a)
        b = canonical_grain_name(grain_b)
        if not a or not b or a == b:
            return False
        return frozenset((a, b)) in self._pairs

    def is_mix_compatible(self, existing_grain: str, incoming_grain: str) -> tuple[bool, str]:
        existing = canonical_grain_name(existing_grain)
        incoming = canonical_grain_name(incoming_grain)
        if not existing:
            return True, "target silo is empty"
        if existing == incoming:
            return True, "identical grain variety"
        if self.is_explicitly_forbidden(existing, incoming):
            return False, f"explicitly prohibited grain mix pair: '{existing}' x '{incoming}'"
        return False, f"cross-variety grain mixing rejected: occupied '{existing}' vs incoming '{incoming}'"


class CapacityMixGuardService:
    """Evaluates silo headroom, grain compatibility, and policy currency with priority arbitration."""

    def __init__(self, wal: SiloScheduleWalService) -> None:
        self._wal = wal
        # Policy versions are immutable once published; the anti-mix matrix only depends
        # on the version's forbidden pair tuple, so building it per frame is pure waste.
        self._matrix_cache: dict[int, GrainMixMatrix] = {}

    def _matrix_for(self, policy: PolicyVersionSpec) -> GrainMixMatrix:
        matrix = self._matrix_cache.get(policy.version)
        if matrix is None:
            matrix = GrainMixMatrix(policy.forbidden_mix_pairs)
            self._matrix_cache[policy.version] = matrix
        return matrix

    def evaluate(
        self,
        frame: TransferCommandFrame,
        *,
        session_policy_version: int,
    ) -> GuardVerdict:
        """Run all safety rules against live WAL state and return a priority-ranked verdict."""
        policy = self._wal.get_active_policy_cached()
        violations: list[RuleViolation] = []
        canon_grain = canonical_grain_name(frame.grain_type) if frame.grain_type else ""

        self._check_policy_currency(frame, session_policy_version, policy, violations)

        src_row_ver: int | None = None
        dst_row_ver: int | None = None
        projected_dst = 0.0
        safe_limit = 0.0

        if frame.cmd in (
            TransferCommand.START_CONVEYOR,
            TransferCommand.STOP_CONVEYOR,
            TransferCommand.SELECT_SILO,
            TransferCommand.TRANSFER_GRAIN,
            TransferCommand.PURGE_SILO,
        ):
            self._check_conveyor(frame.conveyor, policy, violations)

        if frame.cmd == TransferCommand.SELECT_SILO:
            target = self._wal.get_silo_cached(frame.silo_id)
            if target is None:
                self._add_violation(
                    violations,
                    GuardRuleCode.SILO_NOT_FOUND,
                    f"Selected silo '{frame.silo_id}' does not exist",
                    {"silo_id": frame.silo_id},
                )
            else:
                src_row_ver = target.row_version
                self._check_silo_operable(target, "selected", violations)

        elif frame.cmd == TransferCommand.PURGE_SILO:
            target = self._wal.get_silo_cached(frame.silo_id)
            if target is None:
                self._add_violation(
                    violations,
                    GuardRuleCode.SILO_NOT_FOUND,
                    f"Purge target silo '{frame.silo_id}' does not exist",
                    {"silo_id": frame.silo_id},
                )
            else:
                src_row_ver = target.row_version
                self._check_silo_operable(target, "purge", violations)

        elif frame.cmd in (TransferCommand.TRANSFER_GRAIN, TransferCommand.CHECK_MIX_RULE):
            src_row_ver, dst_row_ver, projected_dst, safe_limit = self._evaluate_transfer_rules(
                frame=frame,
                policy=policy,
                canon_grain=canon_grain,
                violations=violations,
            )

        ranked = tuple(sorted(violations, key=lambda item: (-item.priority, item.code.value)))
        allowed = len(ranked) == 0
        primary = "OK" if allowed else ranked[0].code.value
        return GuardVerdict(
            allowed=allowed,
            order_id=frame.order_id,
            active_policy_version=policy.version,
            session_policy_version=session_policy_version,
            primary_code=primary,
            violations=ranked,
            projected_dst_tons=projected_dst,
            dst_safe_limit_tons=safe_limit,
            src_row_version=src_row_ver,
            dst_row_version=dst_row_ver,
            canonical_grain=canon_grain,
        )

    def _evaluate_transfer_rules(
        self,
        *,
        frame: TransferCommandFrame,
        policy: PolicyVersionSpec,
        canon_grain: str,
        violations: list[RuleViolation],
    ) -> tuple[int | None, int | None, float, float]:
        src = self._wal.get_silo_cached(frame.src_silo)
        dst = self._wal.get_silo_cached(frame.dst_silo)
        src_ver = src.row_version if src is not None else None
        dst_ver = dst.row_version if dst is not None else None
        projected_dst = 0.0
        safe_limit = 0.0

        if frame.src_silo == frame.dst_silo and frame.src_silo:
            self._add_violation(
                violations,
                GuardRuleCode.SELF_TRANSFER_FORBIDDEN,
                f"Source and destination silo cannot be identical ('{frame.src_silo}')",
                {"silo_id": frame.src_silo},
            )

        if src is None:
            self._add_violation(
                violations,
                GuardRuleCode.SILO_NOT_FOUND,
                f"Source silo '{frame.src_silo}' does not exist",
                {"src_silo": frame.src_silo},
            )
        else:
            self._check_silo_operable(src, "source", violations)

        if dst is None:
            self._add_violation(
                violations,
                GuardRuleCode.SILO_NOT_FOUND,
                f"Destination silo '{frame.dst_silo}' does not exist",
                {"dst_silo": frame.dst_silo},
            )
        else:
            self._check_silo_operable(dst, "destination", violations)

        matrix = self._matrix_for(policy)
        if dst is not None and dst.current_tons > 1e-6:
            compatible, detail = matrix.is_mix_compatible(dst.grain_type, canon_grain)
            if not compatible:
                self._add_violation(
                    violations,
                    GuardRuleCode.GRAIN_MIX_FORBIDDEN,
                    f"Destination silo '{dst.silo_id}' mix violation: {detail}",
                    {
                        "dst_silo": dst.silo_id,
                        "existing_grain": dst.grain_type,
                        "incoming_grain": canon_grain,
                    },
                )

        if dst is not None:
            safe_limit = dst.safe_capacity_tons(policy.overload_margin_pct)
            projected_dst = round(dst.current_tons + dst.reserved_tons + frame.tonnage, 4)
            if frame.cmd == TransferCommand.TRANSFER_GRAIN and projected_dst > safe_limit + 1e-6:
                self._add_violation(
                    violations,
                    GuardRuleCode.CAPACITY_OVERLOAD,
                    (
                        f"Destination silo '{dst.silo_id}' projected load {projected_dst:.2f}t "
                        f"exceeds safe limit {safe_limit:.2f}t (margin {policy.overload_margin_pct:.1f}%)"
                    ),
                    {
                        "dst_silo": dst.silo_id,
                        "current_tons": dst.current_tons,
                        "incoming_tons": frame.tonnage,
                        "projected_tons": projected_dst,
                        "safe_limit_tons": safe_limit,
                    },
                )

        if frame.cmd == TransferCommand.TRANSFER_GRAIN and frame.tonnage > policy.max_single_transfer_tons + 1e-6:
            self._add_violation(
                violations,
                GuardRuleCode.SINGLE_TRANSFER_LIMIT,
                (
                    f"Requested tonnage {frame.tonnage:.2f}t exceeds policy single-transfer "
                    f"cap {policy.max_single_transfer_tons:.2f}t"
                ),
                {
                    "tonnage": frame.tonnage,
                    "max_single_transfer_tons": policy.max_single_transfer_tons,
                },
            )

        if src is not None and frame.cmd == TransferCommand.TRANSFER_GRAIN:
            if src.current_tons + 1e-6 < frame.tonnage:
                self._add_violation(
                    violations,
                    GuardRuleCode.SOURCE_UNDERFLOW,
                    f"Source silo '{src.silo_id}' has {src.current_tons:.2f}t, below requested {frame.tonnage:.2f}t",
                    {
                        "src_silo": src.silo_id,
                        "available_tons": src.current_tons,
                        "requested_tons": frame.tonnage,
                    },
                )
            src_canon = canonical_grain_name(src.grain_type)
            if src.current_tons > 1e-6 and src_canon and canon_grain and src_canon != canon_grain:
                self._add_violation(
                    violations,
                    GuardRuleCode.SOURCE_GRAIN_MISMATCH,
                    f"Source silo '{src.silo_id}' contains '{src.grain_type}', not '{canon_grain}'",
                    {
                        "src_silo": src.silo_id,
                        "source_grain": src.grain_type,
                        "declared_grain": canon_grain,
                    },
                )

        return src_ver, dst_ver, projected_dst, safe_limit

    def _check_policy_currency(
        self,
        frame: TransferCommandFrame,
        session_policy_version: int,
        policy: PolicyVersionSpec,
        violations: list[RuleViolation],
    ) -> None:
        if int(session_policy_version) != policy.version:
            self._add_violation(
                violations,
                GuardRuleCode.POLICY_VERSION_STALE,
                (
                    f"Session bound to obsolete policy v{session_policy_version}; "
                    f"active WAL policy is v{policy.version}"
                ),
                {
                    "session_policy_version": session_policy_version,
                    "active_policy_version": policy.version,
                },
            )
            return
        if frame.policy_version is not None and int(frame.policy_version) != policy.version:
            self._add_violation(
                violations,
                GuardRuleCode.POLICY_VERSION_STALE,
                f"Frame declared POLICY_VER={frame.policy_version}, active policy is v{policy.version}",
                {
                    "frame_policy_version": frame.policy_version,
                    "active_policy_version": policy.version,
                },
            )

    def _check_conveyor(
        self,
        conveyor: str,
        policy: PolicyVersionSpec,
        violations: list[RuleViolation],
    ) -> None:
        if conveyor not in policy.allowed_conveyors:
            self._add_violation(
                violations,
                GuardRuleCode.CONVEYOR_INVALID,
                f"Conveyor '{conveyor}' is not enabled in policy v{policy.version}",
                {"conveyor": conveyor, "allowed": list(policy.allowed_conveyors)},
            )

    def _check_silo_operable(
        self,
        silo: SiloBinState,
        role: str,
        violations: list[RuleViolation],
    ) -> None:
        if silo.status in (SiloStatus.MAINTENANCE, SiloStatus.LOCKED):
            self._add_violation(
                violations,
                GuardRuleCode.SILO_UNAVAILABLE,
                f"{role.capitalize()} silo '{silo.silo_id}' is in status {silo.status.value}",
                {"silo_id": silo.silo_id, "status": silo.status.value},
            )

    @staticmethod
    def _add_violation(
        violations: list[RuleViolation],
        code: GuardRuleCode,
        message: str,
        context: dict[str, object],
    ) -> None:
        violations.append(
            RuleViolation(
                code=code,
                priority=RULE_PRIORITY[code],
                message=message,
                context=context,
            )
        )
