"""Protocol state machine for grain conveyor transfer directives and recovery."""

from __future__ import annotations

from typing import Any

from silo_transfer_fsm.kv_block_scanner.contracts import LexToken, LexTokenKind
from silo_transfer_fsm.kv_block_scanner.service import parse_formatted_tonnage
from silo_transfer_fsm.transfer_route_fsm.contracts import (
    FsmEvent,
    FsmEventKind,
    FsmFaultDetail,
    FsmState,
    TransferCommand,
    TransferCommandFrame,
)

REQUIRED_KEYS_BY_CMD: dict[TransferCommand, tuple[str, ...]] = {
    TransferCommand.QUERY_LEVEL: ("ORDER_ID", "SILO_ID"),
    TransferCommand.CHECK_MIX_RULE: ("ORDER_ID", "SRC_SILO", "DST_SILO", "GRAIN_TYPE"),
    TransferCommand.START_CONVEYOR: ("ORDER_ID", "IDEMPOTENCY_KEY", "CONVEYOR"),
    TransferCommand.SELECT_SILO: ("ORDER_ID", "IDEMPOTENCY_KEY", "SILO_ID", "CONVEYOR"),
    TransferCommand.TRANSFER_GRAIN: (
        "ORDER_ID",
        "IDEMPOTENCY_KEY",
        "CONVEYOR",
        "SRC_SILO",
        "DST_SILO",
        "GRAIN_TYPE",
        "TONNAGE",
    ),
    TransferCommand.PURGE_SILO: ("ORDER_ID", "IDEMPOTENCY_KEY", "SILO_ID", "CONVEYOR"),
    TransferCommand.STOP_CONVEYOR: ("ORDER_ID", "IDEMPOTENCY_KEY", "CONVEYOR"),
}


class TransferRouteFsm:
    """Deterministic incremental protocol FSM supporting early read emit and fault resync."""

    def __init__(self, session_id: str) -> None:
        self._session_id = session_id
        self._state = FsmState.IDLE
        self._fields: dict[str, str] = {}
        self._payload: dict[str, Any] = {}
        self._has_payload = False
        self._frame_start_byte = 0
        self._early_emitted = False
        self._completed_count = 0
        self._fault_count = 0

    @property
    def state(self) -> FsmState:
        return self._state

    @property
    def has_uncommitted_frame(self) -> bool:
        return self._state in (FsmState.IN_HEADER, FsmState.IN_PAYLOAD, FsmState.READY_TO_CLOSE)

    @property
    def completed_count(self) -> int:
        return self._completed_count

    @property
    def fault_count(self) -> int:
        return self._fault_count

    def reset(self) -> None:
        self._state = FsmState.IDLE
        self._clear_frame()

    def _clear_frame(self) -> None:
        self._fields.clear()
        self._payload.clear()
        self._has_payload = False
        self._frame_start_byte = 0
        self._early_emitted = False

    def revoke_uncommitted(self, *, old_policy_version: int, new_policy_version: int) -> FsmEvent | None:
        """Invalidate any open uncommitted partial frame when policy version upgrades or rolls back."""
        if not self.has_uncommitted_frame:
            return None
        order_id = self._fields.get("ORDER_ID", "UNCOMMITTED")
        excerpt = self._build_excerpt()
        start_byte = self._frame_start_byte
        self._clear_frame()
        self._state = FsmState.RESYNCING
        self._fault_count += 1
        return FsmEvent(
            kind=FsmEventKind.FRAME_FAULT,
            fault=FsmFaultDetail(
                reason_code="STALE_POLICY_REVOKED",
                message=(
                    f"Revoked uncommitted partial frame '{order_id}' bound to policy "
                    f"v{old_policy_version} after switch to v{new_policy_version}"
                ),
                order_id=order_id,
                byte_offset=start_byte,
                raw_excerpt=excerpt,
            ),
        )

    def consume_token(self, token: LexToken) -> list[FsmEvent]:
        """Advance state machine by one lexical token and return emitted events."""
        events: list[FsmEvent] = []

        if self._state == FsmState.RESYNCING:
            if token.kind == LexTokenKind.BEGIN_MARKER:
                self._clear_frame()
                self._frame_start_byte = token.start_byte
                self._state = FsmState.IN_HEADER
            return events

        if token.kind == LexTokenKind.LEX_ERROR:
            order_id = self._fields.get("ORDER_ID", "UNASSIGNED")
            excerpt = self._build_excerpt(token.error_detail)
            self._clear_frame()
            self._state = FsmState.RESYNCING
            self._fault_count += 1
            events.append(
                FsmEvent(
                    kind=FsmEventKind.FRAME_FAULT,
                    fault=FsmFaultDetail(
                        reason_code=token.error_code or "LEX_ERROR",
                        message=token.error_detail or "Lexical error in stream",
                        order_id=order_id,
                        byte_offset=token.start_byte,
                        raw_excerpt=excerpt,
                    ),
                )
            )
            return events

        if token.kind == LexTokenKind.BEGIN_MARKER:
            if self._state != FsmState.IDLE:
                order_id = self._fields.get("ORDER_ID", "UNCLOSED")
                excerpt = self._build_excerpt("Nested BEGIN_TRANSFER before END_TRANSFER")
                start_byte = self._frame_start_byte
                self._fault_count += 1
                events.append(
                    FsmEvent(
                        kind=FsmEventKind.FRAME_FAULT,
                        fault=FsmFaultDetail(
                            reason_code="FSM_ILLEGAL_TRANSITION",
                            message=f"Unexpected BEGIN_TRANSFER while in state {self._state.value}",
                            order_id=order_id,
                            byte_offset=start_byte,
                            raw_excerpt=excerpt,
                        ),
                    )
                )
            self._clear_frame()
            self._frame_start_byte = token.start_byte
            self._state = FsmState.IN_HEADER
            return events

        if self._state == FsmState.IDLE:
            self._fault_count += 1
            events.append(
                FsmEvent(
                    kind=FsmEventKind.FRAME_FAULT,
                    fault=FsmFaultDetail(
                        reason_code="FSM_ILLEGAL_TRANSITION",
                        message=f"Token {token.kind.value} received outside BEGIN_TRANSFER frame",
                        order_id="OUTSIDE_FRAME",
                        byte_offset=token.start_byte,
                        raw_excerpt=f"{token.key}={token.value}" if token.key else token.value,
                    ),
                )
            )
            return events

        if token.kind == LexTokenKind.KV_PAIR:
            if self._state == FsmState.IN_PAYLOAD:
                events.append(self._fault_and_resync("FSM_ILLEGAL_TRANSITION", "KV pair received inside open PAYLOAD", token.start_byte))
                return events
            if token.key in self._fields:
                events.append(self._fault_and_resync("FSM_ILLEGAL_TRANSITION", f"Duplicate directive field '{token.key}'", token.start_byte))
                return events
            self._fields[token.key] = token.value
            early_evt = self._try_early_read_emit(token.end_byte)
            if early_evt is not None:
                events.append(early_evt)
            return events

        if token.kind == LexTokenKind.PAYLOAD_OPEN:
            if self._has_payload or self._state != FsmState.IN_HEADER:
                events.append(
                    self._fault_and_resync(
                        "FSM_ILLEGAL_TRANSITION",
                        f"PAYLOAD open not permitted in state {self._state.value}",
                        token.start_byte,
                    )
                )
                return events
            self._state = FsmState.IN_PAYLOAD
            return events

        if token.kind == LexTokenKind.PAYLOAD_BLOCK:
            if self._state != FsmState.IN_PAYLOAD:
                events.append(
                    self._fault_and_resync(
                        "FSM_ILLEGAL_TRANSITION",
                        f"PAYLOAD block completed in invalid state {self._state.value}",
                        token.start_byte,
                    )
                )
                return events
            self._payload = dict(token.payload)
            self._has_payload = True
            self._state = FsmState.READY_TO_CLOSE
            return events

        if token.kind == LexTokenKind.END_MARKER:
            if self._state == FsmState.IN_PAYLOAD:
                events.append(self._fault_and_resync("FSM_ILLEGAL_TRANSITION", "END_TRANSFER received before PAYLOAD closed", token.start_byte))
                return events
            events.append(self._finalize_frame(token.end_byte))
            return events

        return events

    def finish_eof(self, byte_offset: int) -> list[FsmEvent]:
        """Handle stream EOF; any unclosed directive frame becomes a truncated-EOF fault."""
        events: list[FsmEvent] = []
        if self.has_uncommitted_frame:
            order_id = self._fields.get("ORDER_ID", "TRUNCATED_EOF")
            excerpt = self._build_excerpt("EOF before END_TRANSFER")
            start_byte = self._frame_start_byte
            self._clear_frame()
            self._state = FsmState.IDLE
            self._fault_count += 1
            events.append(
                FsmEvent(
                    kind=FsmEventKind.FRAME_FAULT,
                    fault=FsmFaultDetail(
                        reason_code="FSM_TRUNCATED_EOF",
                        message=f"Truncated directive frame '{order_id}' at EOF (offset {byte_offset})",
                        order_id=order_id,
                        byte_offset=start_byte,
                        raw_excerpt=excerpt,
                    ),
                )
            )
        else:
            self._state = FsmState.IDLE
        return events

    def _try_early_read_emit(self, end_byte: int) -> FsmEvent | None:
        if self._early_emitted:
            return None
        raw_cmd = self._fields.get("CMD", "").upper()
        try:
            cmd = TransferCommand(raw_cmd)
        except ValueError:
            return None
        if not cmd.is_read_only:
            return None
        required = REQUIRED_KEYS_BY_CMD[cmd]
        if not all(self._fields.get(k, "") for k in required):
            return None
        frame, error = self._assemble_frame(cmd=cmd, end_byte=end_byte, early=True)
        if error is not None or frame is None:
            return None
        self._early_emitted = True
        return FsmEvent(kind=FsmEventKind.EARLY_READ_READY, frame=frame)

    def _finalize_frame(self, end_byte: int) -> FsmEvent:
        raw_cmd = self._fields.get("CMD", "").upper()
        try:
            cmd = TransferCommand(raw_cmd)
        except ValueError:
            return self._fault_to_idle("FSM_ILLEGAL_TRANSITION", f"Unsupported CMD '{raw_cmd}'", self._frame_start_byte)

        required = REQUIRED_KEYS_BY_CMD[cmd]
        missing = [k for k in required if not self._fields.get(k, "")]
        if missing:
            return self._fault_to_idle(
                "FSM_MISSING_REQUIRED_FIELD",
                f"CMD {cmd.value} missing required keys: {', '.join(missing)}",
                self._frame_start_byte,
            )

        frame, err = self._assemble_frame(cmd=cmd, end_byte=end_byte, early=self._early_emitted)
        if err is not None or frame is None:
            return self._fault_to_idle("FSM_INVALID_FIELD_VALUE", err or "Invalid frame field", self._frame_start_byte)

        self._clear_frame()
        self._state = FsmState.IDLE
        self._completed_count += 1
        return FsmEvent(kind=FsmEventKind.FRAME_COMPLETE, frame=frame)

    def _assemble_frame(
        self,
        *,
        cmd: TransferCommand,
        end_byte: int,
        early: bool,
    ) -> tuple[TransferCommandFrame | None, str | None]:
        tonnage = 0.0
        if "TONNAGE" in self._fields and self._fields["TONNAGE"] != "":
            try:
                tonnage = parse_formatted_tonnage(self._fields["TONNAGE"])
            except ValueError as exc:
                return None, str(exc)

        policy_ver: int | None = None
        if "POLICY_VER" in self._fields and self._fields["POLICY_VER"] != "":
            try:
                policy_ver = int(self._fields["POLICY_VER"])
                if policy_ver <= 0:
                    return None, f"POLICY_VER must be positive, got {policy_ver}"
            except ValueError:
                return None, f"Invalid integer POLICY_VER '{self._fields['POLICY_VER']}'"

        frame = TransferCommandFrame(
            session_id=self._session_id,
            cmd=cmd,
            order_id=self._fields.get("ORDER_ID", ""),
            idempotency_key=self._fields.get("IDEMPOTENCY_KEY", ""),
            conveyor=self._fields.get("CONVEYOR", "").upper(),
            src_silo=self._fields.get("SRC_SILO", "").upper(),
            dst_silo=self._fields.get("DST_SILO", "").upper(),
            silo_id=self._fields.get("SILO_ID", "").upper(),
            grain_type=self._fields.get("GRAIN_TYPE", ""),
            tonnage=tonnage,
            policy_version=policy_ver,
            fields=dict(self._fields),
            payload=dict(self._payload),
            start_byte=self._frame_start_byte,
            end_byte=end_byte,
            early_emitted=early,
        )
        return frame, None

    def _fault_and_resync(self, code: str, message: str, byte_offset: int) -> FsmEvent:
        order_id = self._fields.get("ORDER_ID", "UNASSIGNED")
        excerpt = self._build_excerpt(message)
        self._clear_frame()
        self._state = FsmState.RESYNCING
        self._fault_count += 1
        return FsmEvent(
            kind=FsmEventKind.FRAME_FAULT,
            fault=FsmFaultDetail(
                reason_code=code,
                message=message,
                order_id=order_id,
                byte_offset=byte_offset,
                raw_excerpt=excerpt,
            ),
        )

    def _fault_to_idle(self, code: str, message: str, byte_offset: int) -> FsmEvent:
        order_id = self._fields.get("ORDER_ID", "UNASSIGNED")
        excerpt = self._build_excerpt(message)
        self._clear_frame()
        self._state = FsmState.IDLE
        self._fault_count += 1
        return FsmEvent(
            kind=FsmEventKind.FRAME_FAULT,
            fault=FsmFaultDetail(
                reason_code=code,
                message=message,
                order_id=order_id,
                byte_offset=byte_offset,
                raw_excerpt=excerpt,
            ),
        )

    def _build_excerpt(self, note: str = "") -> str:
        pairs = [f"{k}={v}" for k, v in list(self._fields.items())[:6]]
        summary = "; ".join(pairs)
        if note:
            return f"{summary} | {note}" if summary else note
        return summary
