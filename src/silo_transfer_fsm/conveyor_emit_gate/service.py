"""Arbitration gate separating incremental read early-emit from full buffered action commits."""

from __future__ import annotations

import threading

from silo_transfer_fsm.capacity_mix_guard.service import CapacityMixGuardService
from silo_transfer_fsm.conveyor_emit_gate.contracts import (
    EarlyQueryPayload,
    EmitMode,
    GateDecision,
    GateOutcome,
)
from silo_transfer_fsm.overload_quarantine.service import OverloadQuarantineService
from silo_transfer_fsm.silo_schedule_wal.contracts import (
    DispatchLedgerEntry,
    DispatchStatus,
    WalLedgerError,
)
from silo_transfer_fsm.silo_schedule_wal.service import SiloScheduleWalService
from silo_transfer_fsm.transfer_route_fsm.contracts import (
    FsmEvent,
    FsmEventKind,
    TransferCommand,
    TransferCommandFrame,
)


class ConveyorEmitGateService:
    """Routes FSM events to immediate read emission, atomic WAL commit, or quarantine."""

    def __init__(
        self,
        *,
        wal: SiloScheduleWalService,
        guard: CapacityMixGuardService,
        quarantine: OverloadQuarantineService,
    ) -> None:
        self._wal = wal
        self._guard = guard
        self._quarantine = quarantine
        # Serializes the safety-evaluation + atomic-commit critical section across shift
        # sessions so verdict row versions stay current and concurrent shifts never produce
        # spurious optimistic-lock quarantines on shared silos. Parsing stays outside it.
        self._commit_lock = threading.RLock()

    def arbitrate(
        self,
        event: FsmEvent,
        *,
        session_id: str,
        session_policy_version: int,
        shift_name: str = "",
    ) -> GateOutcome:
        """Process a single FSM event according to early-emit vs buffered-validation policy."""
        if event.kind == FsmEventKind.FRAME_FAULT and event.fault is not None:
            fault = event.fault
            ticket = self._quarantine.quarantine(
                session_id=session_id,
                order_id=fault.order_id,
                reason_code=fault.reason_code,
                policy_version=session_policy_version,
                byte_offset=fault.byte_offset,
                detail=fault.message,
                raw_excerpt=fault.raw_excerpt,
            )
            return GateOutcome(
                decision=GateDecision.QUARANTINED,
                emit_mode=EmitMode.FAULT_ISOLATED,
                order_id=fault.order_id,
                quarantine_ticket=ticket,
            )

        assert event.frame is not None
        frame = event.frame

        if event.kind == FsmEventKind.EARLY_READ_READY:
            return self._execute_read_query(frame, session_policy_version=session_policy_version)

        if frame.cmd.is_read_only:
            if frame.early_emitted:
                return GateOutcome(
                    decision=GateDecision.EARLY_ALREADY_EMITTED,
                    emit_mode=EmitMode.EARLY_STREAM,
                    order_id=frame.order_id,
                    cmd=frame.cmd.value,
                )
            return self._execute_read_query(frame, session_policy_version=session_policy_version)

        return self._validate_and_commit_action(
            frame,
            session_id=session_id,
            session_policy_version=session_policy_version,
            shift_name=shift_name,
        )

    def _execute_read_query(
        self,
        frame: TransferCommandFrame,
        *,
        session_policy_version: int,
    ) -> GateOutcome:
        policy = self._wal.get_active_policy()
        if frame.cmd == TransferCommand.QUERY_LEVEL:
            if frame.silo_id == "ALL":
                silos = tuple(
                    silo.to_dict(overload_margin_pct=policy.overload_margin_pct)
                    for silo in self._wal.list_silos()
                )
                payload = EarlyQueryPayload(
                    order_id=frame.order_id,
                    cmd=frame.cmd.value,
                    policy_version=policy.version,
                    silos=silos,
                    found=True,
                )
            else:
                silo = self._wal.get_silo(frame.silo_id)
                if silo is None:
                    payload = EarlyQueryPayload(
                        order_id=frame.order_id,
                        cmd=frame.cmd.value,
                        policy_version=policy.version,
                        silos=(),
                        found=False,
                    )
                else:
                    payload = EarlyQueryPayload(
                        order_id=frame.order_id,
                        cmd=frame.cmd.value,
                        policy_version=policy.version,
                        silos=(silo.to_dict(overload_margin_pct=policy.overload_margin_pct),),
                        found=True,
                    )
            return GateOutcome(
                decision=GateDecision.EARLY_EMITTED,
                emit_mode=EmitMode.EARLY_STREAM,
                order_id=frame.order_id,
                cmd=frame.cmd.value,
                query_result=payload,
            )

        verdict = self._guard.evaluate(frame, session_policy_version=session_policy_version)
        payload = EarlyQueryPayload(
            order_id=frame.order_id,
            cmd=frame.cmd.value,
            policy_version=policy.version,
            mix_preview=verdict.to_dict(),
            found=True,
        )
        return GateOutcome(
            decision=GateDecision.EARLY_EMITTED,
            emit_mode=EmitMode.EARLY_STREAM,
            order_id=frame.order_id,
            cmd=frame.cmd.value,
            query_result=payload,
            verdict=verdict,
        )

    def _validate_and_commit_action(
        self,
        frame: TransferCommandFrame,
        *,
        session_id: str,
        session_policy_version: int,
        shift_name: str = "",
    ) -> GateOutcome:
        # Resolve the mutation shape and build the ledger request first so that retry
        # adjudication can happen BEFORE live safety re-evaluation. Once an order has been
        # committed, its original receipt is authoritative: even if the destination has
        # since reached the safety line, an identical retry must replay the original receipt
        # and never deduct material again.
        mutate_mode = "CONTROL"
        src_silo = frame.src_silo or frame.silo_id
        dst_silo = frame.dst_silo
        if frame.cmd == TransferCommand.TRANSFER_GRAIN:
            mutate_mode = "TRANSFER"
        elif frame.cmd == TransferCommand.PURGE_SILO:
            mutate_mode = "PURGE"
            src_silo = frame.silo_id

        owner_shift = shift_name or self._shift_for_session(session_id)
        entry = DispatchLedgerEntry(
            dispatch_id="",
            idempotency_key=frame.idempotency_key,
            order_id=frame.order_id,
            session_id=session_id,
            shift_name=owner_shift,
            cmd=frame.cmd.value,
            src_silo=src_silo,
            dst_silo=dst_silo,
            grain_type=frame.grain_type,
            tonnage=frame.tonnage,
            policy_version=session_policy_version,
            conveyor=frame.conveyor,
            payload=frame.payload,
        )

        with self._commit_lock:
            # 1) Ledger-first idempotency / same-number payload adjudication.
            try:
                replayed = self._wal.find_committed_request(entry)
            except WalLedgerError as exc:
                return self._quarantine_request(
                    frame=frame,
                    session_id=session_id,
                    session_policy_version=session_policy_version,
                    reason_code=exc.code,
                    detail=str(exc),
                    excerpt=f"CMD={frame.cmd.value}; ORDER={frame.order_id}; IDEM={frame.idempotency_key}",
                )
            if replayed is not None:
                return GateOutcome(
                    decision=GateDecision.IDEMPOTENT_REPLAY,
                    emit_mode=EmitMode.BUFFERED_COMMIT,
                    order_id=frame.order_id,
                    cmd=frame.cmd.value,
                    dispatch=replayed,
                )

            # 2) Fresh safety evaluation against current water levels and active policy.
            verdict = self._guard.evaluate(frame, session_policy_version=session_policy_version)
            if not verdict.allowed:
                detail_parts = [f"[{v.code.value}] {v.message}" for v in verdict.violations]
                excerpt = (
                    f"CMD={frame.cmd.value}; SRC={frame.src_silo or frame.silo_id}; "
                    f"DST={frame.dst_silo}; GRAIN={frame.grain_type}; TONS={frame.tonnage}"
                )
                ticket = self._quarantine.quarantine(
                    session_id=session_id,
                    order_id=frame.order_id,
                    reason_code=verdict.primary_code,
                    policy_version=session_policy_version,
                    byte_offset=frame.start_byte,
                    detail=" | ".join(detail_parts),
                    raw_excerpt=excerpt,
                )
                return GateOutcome(
                    decision=GateDecision.QUARANTINED,
                    emit_mode=EmitMode.BUFFERED_COMMIT,
                    order_id=frame.order_id,
                    cmd=frame.cmd.value,
                    verdict=verdict,
                    quarantine_ticket=ticket,
                )

            try:
                committed = self._wal.commit_transfer_atomic(
                    entry=entry,
                    expected_policy_version=verdict.active_policy_version,
                    expected_src_version=verdict.src_row_version,
                    expected_dst_version=verdict.dst_row_version,
                    mutate_mode=mutate_mode,
                )
            except WalLedgerError as exc:
                return self._quarantine_request(
                    frame=frame,
                    session_id=session_id,
                    session_policy_version=session_policy_version,
                    reason_code=exc.code,
                    detail=str(exc),
                    excerpt=f"CMD={frame.cmd.value}; IDEM={frame.idempotency_key}",
                    verdict=verdict,
                )

            if committed.status == DispatchStatus.COMMITTED:
                decision = GateDecision.COMMITTED
            else:
                decision = GateDecision.IDEMPOTENT_REPLAY

            return GateOutcome(
                decision=decision,
                emit_mode=EmitMode.BUFFERED_COMMIT,
                order_id=frame.order_id,
                cmd=frame.cmd.value,
                dispatch=committed,
                verdict=verdict,
            )

    def _shift_for_session(self, session_id: str) -> str:
        record = self._wal.get_session(session_id)
        return record.shift_name if record is not None else ""

    def _quarantine_request(
        self,
        *,
        frame: TransferCommandFrame,
        session_id: str,
        session_policy_version: int,
        reason_code: str,
        detail: str,
        excerpt: str,
        verdict=None,
    ) -> GateOutcome:
        ticket = self._quarantine.quarantine(
            session_id=session_id,
            order_id=frame.order_id,
            reason_code=reason_code,
            policy_version=session_policy_version,
            byte_offset=frame.start_byte,
            detail=detail,
            raw_excerpt=excerpt,
        )
        return GateOutcome(
            decision=GateDecision.QUARANTINED,
            emit_mode=EmitMode.BUFFERED_COMMIT,
            order_id=frame.order_id,
            cmd=frame.cmd.value,
            verdict=verdict,
            quarantine_ticket=ticket,
        )
