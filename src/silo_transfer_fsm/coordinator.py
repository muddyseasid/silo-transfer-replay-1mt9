"""End-to-end coordinator wiring all eight silo transfer streaming and guard modules."""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from silo_transfer_fsm.capacity_mix_guard import CapacityMixGuardService
from silo_transfer_fsm.conveyor_emit_gate import (
    ConveyorEmitGateService,
    GateDecision,
    GateOutcome,
)
from silo_transfer_fsm.kv_block_scanner import IncrementalKvBlockScanner, LexerConfig
from silo_transfer_fsm.overload_quarantine import (
    OverloadQuarantineService,
    QuarantineTicket,
)
from silo_transfer_fsm.silo_feed_ingestor import (
    BackpressureLimitError,
    BackpressurePolicy,
    SessionChannelSnapshot,
    SiloFeedIngestorService,
)
from silo_transfer_fsm.silo_schedule_wal import (
    DispatchLedgerEntry,
    PolicyVersionSpec,
    SiloBinState,
    SiloScheduleWalService,
)
from silo_transfer_fsm.transfer_route_fsm import FsmState, TransferRouteFsm
from silo_transfer_fsm.utf8_grain_decoder import (
    IncrementalUtf8GrainDecoder,
    Utf8DecodeAnomaly,
)

FALLBACK_DEFAULTS: dict[str, Any] = {
    "runtime": {
        "max_session_buffer_bytes": 65536,
        "compaction_threshold_bytes": 4096,
        "max_payload_nesting_depth": 8,
        "max_token_length": 4096,
        "max_quarantine_excerpt_bytes": 256,
        "default_http_host": "0.0.0.0",
        "default_http_port": 8000,
    },
    "default_policy": {
        "version": 1,
        "overload_margin_pct": 5.0,
        "max_single_transfer_tons": 3000.0,
        "note": "Default port grain silo safety policy v1",
        "allowed_conveyors": ["BELT-01", "BELT-02", "BELT-03", "ELEV-N1", "ELEV-S2"],
        "forbidden_mix_pairs": [
            ["优质白小麦", "非转基因大豆"],
            ["优质白小麦", "黄玉米"],
            ["非转基因大豆", "转基因大豆"],
            ["黄玉米", "转基因玉米"],
            ["粳稻谷", "啤酒大麦"],
            ["优质白小麦", "粳稻谷"],
        ],
    },
    "initial_silos": [
        {"silo_id": "S-01", "grain_type": "优质白小麦", "capacity_tons": 5000.0, "current_tons": 3200.0, "status": "ACTIVE"},
        {"silo_id": "S-02", "grain_type": "优质白小麦", "capacity_tons": 5000.0, "current_tons": 1800.0, "status": "ACTIVE"},
        {"silo_id": "S-03", "grain_type": "非转基因大豆", "capacity_tons": 4500.0, "current_tons": 2900.0, "status": "ACTIVE"},
        {"silo_id": "S-04", "grain_type": "", "capacity_tons": 4000.0, "current_tons": 0.0, "status": "EMPTY"},
        {"silo_id": "S-05", "grain_type": "黄玉米", "capacity_tons": 6000.0, "current_tons": 5400.0, "status": "ACTIVE"},
        {"silo_id": "S-06", "grain_type": "粳稻谷", "capacity_tons": 3500.0, "current_tons": 1200.0, "status": "ACTIVE"},
    ],
}


def load_default_config(config_path: str | Path | None = None) -> dict[str, Any]:
    if config_path is not None:
        candidate = Path(config_path)
    else:
        candidate = Path(__file__).resolve().parents[2] / "config" / "defaults.json"
    if candidate.is_file():
        return json.loads(candidate.read_text(encoding="utf-8"))
    return json.loads(json.dumps(FALLBACK_DEFAULTS))


@dataclass(frozen=True)
class FeedBatchResult:
    session_id: str
    bound_policy_version: int
    active_policy_version: int
    bytes_consumed: int
    bom_stripped: int
    fsm_state: str
    outcomes: tuple[GateOutcome, ...] = ()
    utf8_anomalies: tuple[Utf8DecodeAnomaly, ...] = ()
    early_queries: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    dispatches: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    quarantined: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "bound_policy_version": self.bound_policy_version,
            "active_policy_version": self.active_policy_version,
            "bytes_consumed": self.bytes_consumed,
            "bom_stripped": self.bom_stripped,
            "fsm_state": self.fsm_state,
            "early_queries": list(self.early_queries),
            "dispatches": list(self.dispatches),
            "quarantined": list(self.quarantined),
            "utf8_anomalies": [item.to_dict() for item in self.utf8_anomalies],
            "outcomes": [item.to_dict() for item in self.outcomes],
        }


class _SessionPipeline:
    __slots__ = ("decoder", "scanner", "fsm")

    def __init__(self, session_id: str, lexer_config: LexerConfig) -> None:
        self.decoder = IncrementalUtf8GrainDecoder(strip_inline_bom=True)
        self.scanner = IncrementalKvBlockScanner(config=lexer_config)
        self.fsm = TransferRouteFsm(session_id=session_id)


class SiloTransferCoordinator:
    """Thread-safe coordinator propagating policy versions and silo state across all modules."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        config: dict[str, Any] | None = None,
    ) -> None:
        self._config = config or load_default_config()
        rt = self._config["runtime"]
        # Registry lock guards the session pipeline/lock maps only. Each shift session has
        # its own reentrant lock so independent shifts parse and feed concurrently; the
        # gate's commit lock serializes the safety+commit critical section (see gate).
        self._registry_lock = threading.RLock()
        self._policy_lock = threading.RLock()
        self._lifecycle_lock = threading.RLock()
        self._session_locks: dict[str, threading.RLock] = {}
        self._wal = SiloScheduleWalService(db_path)
        self._wal.seed_defaults(self._config)
        self._ingestor = SiloFeedIngestorService(
            self._wal,
            max_session_buffer_bytes=int(rt.get("max_session_buffer_bytes", 65536)),
            compaction_threshold=int(rt.get("compaction_threshold_bytes", 4096)),
        )
        self._quarantine = OverloadQuarantineService(
            self._wal,
            max_excerpt_bytes=int(rt.get("max_quarantine_excerpt_bytes", 256)),
        )
        self._guard = CapacityMixGuardService(self._wal)
        self._gate = ConveyorEmitGateService(
            wal=self._wal,
            guard=self._guard,
            quarantine=self._quarantine,
        )
        self._lexer_cfg = LexerConfig(
            max_nesting_depth=int(rt.get("max_payload_nesting_depth", 8)),
            max_token_length=int(rt.get("max_token_length", 4096)),
        )
        self._pipelines: dict[str, _SessionPipeline] = {}

    @property
    def wal(self) -> SiloScheduleWalService:
        return self._wal

    @property
    def ingestor(self) -> SiloFeedIngestorService:
        return self._ingestor

    @property
    def guard(self) -> CapacityMixGuardService:
        return self._guard

    @property
    def quarantine_service(self) -> OverloadQuarantineService:
        return self._quarantine

    def close(self) -> None:
        with self._lifecycle_lock:
            self._wal.close()

    def _session_lock(self, session_id: str) -> threading.RLock:
        lock = self._session_locks.get(session_id)
        if lock is not None:
            return lock
        with self._registry_lock:
            lock = self._session_locks.get(session_id)
            if lock is None:
                lock = threading.RLock()
                self._session_locks[session_id] = lock
            return lock

    def open_session(
        self,
        session_id: str,
        shift_name: str = "SHIFT-A",
        *,
        max_buffer_bytes: int | None = None,
    ) -> SessionChannelSnapshot:
        # Reconnect / re-bind with the same session id must preserve the stream pipeline and
        # buffered bytes (a reconnect is not a new conversation); only a brand-new session
        # gets fresh parser/FSM state. The ledger always records the current shift binding,
        # while every dispatched receipt keeps the immutable shift_name snapshot taken at
        # commit time so a handover can never re-attribute the old shift's receipts.
        lock = self._session_lock(session_id)
        with lock:
            with self._registry_lock:
                existing_pipe = self._pipelines.get(session_id)
            if existing_pipe is not None:
                active_ver = self._wal.get_active_policy().version
                snap = self._ingestor.rebind_session_policy(
                    session_id,
                    active_ver,
                    shift_name=shift_name,
                )
                return snap

            snap = self._ingestor.open_session(
                session_id,
                shift_name,
                max_buffer_bytes=max_buffer_bytes,
            )
            with self._registry_lock:
                self._pipelines[session_id] = _SessionPipeline(session_id, self._lexer_cfg)
            self._quarantine.get_resyncer(session_id).reset()
            return snap

    def rebind_session(self, session_id: str) -> tuple[SessionChannelSnapshot, list[QuarantineTicket]]:
        lock = self._session_lock(session_id)
        with lock:
            active_ver = self._wal.get_active_policy().version
            old_ver = self._ingestor.get_bound_policy_version(session_id)
            revoked = self._revoke_session_partial_frame(
                session_id=session_id,
                old_version=old_ver,
                new_version=active_ver,
            )
            snap = self._ingestor.rebind_session_policy(session_id, active_ver)
            pipe = self._pipelines.get(session_id)
            if pipe is not None and pipe.fsm.state == FsmState.RESYNCING:
                pipe.scanner.reset()
            return snap, revoked

    def feed_bytes(
        self,
        session_id: str,
        chunk: bytes | bytearray,
        *,
        backpressure_policy: BackpressurePolicy = BackpressurePolicy.REJECT,
        auto_open: bool = False,
    ) -> FeedBatchResult:
        lock = self._session_lock(session_id)
        with lock:
            if auto_open and session_id not in self._pipelines:
                self.open_session(session_id)
            pipe = self._pipelines.get(session_id)
            if pipe is None:
                raise KeyError(f"Session '{session_id}' has not been opened")

            try:
                receipt, drained = self._ingestor.ingest_chunk(
                    session_id,
                    chunk,
                    backpressure_policy=backpressure_policy,
                )
            except BackpressureLimitError:
                self._quarantine.quarantine(
                    session_id=session_id,
                    order_id="BACKPRESSURE",
                    reason_code="BUFFER_OVERFLOW",
                    policy_version=self._ingestor.get_bound_policy_version(session_id),
                    byte_offset=pipe.decoder.stats().total_bytes,
                    detail=f"Incoming chunk of {len(chunk)} bytes exceeded bounded session buffer",
                    raw_excerpt=bytes(chunk[:128]),
                )
                raise

            resyncer = self._quarantine.get_resyncer(session_id)
            if resyncer.is_resyncing:
                resync_res = resyncer.scan_chunk(drained)
                if not resync_res.synced:
                    return self._build_batch_result(
                        session_id=session_id,
                        bound_ver=receipt.bound_policy_version,
                        bytes_consumed=len(drained),
                        bom_stripped=0,
                        fsm_state=pipe.fsm.state.value,
                        outcomes=[],
                        anomalies=[],
                    )
                drained = resync_res.recovered_tail
                pipe.scanner.reset()
                pipe.fsm.reset()

            decoded = pipe.decoder.feed(drained)
            tokens = pipe.scanner.feed_segment(decoded)
            outcomes: list[GateOutcome] = []
            for tok in tokens:
                for evt in pipe.fsm.consume_token(tok):
                    outcomes.append(
                        self._gate.arbitrate(
                            evt,
                            session_id=session_id,
                            session_policy_version=receipt.bound_policy_version,
                            shift_name=receipt.shift_name,
                        )
                    )

            return self._build_batch_result(
                session_id=session_id,
                bound_ver=receipt.bound_policy_version,
                bytes_consumed=len(drained),
                bom_stripped=decoded.bom_stripped,
                fsm_state=pipe.fsm.state.value,
                outcomes=outcomes,
                anomalies=list(decoded.anomalies),
            )

    def flush_session(self, session_id: str) -> FeedBatchResult:
        lock = self._session_lock(session_id)
        with lock:
            pipe = self._pipelines.get(session_id)
            if pipe is None:
                raise KeyError(f"Session '{session_id}' has not been opened")
            bound_ver = self._ingestor.get_bound_policy_version(session_id)
            shift_name = self._ingestor.get_shift_name(session_id)
            self._ingestor.flush_session_metrics(session_id)
            outcomes: list[GateOutcome] = []
            anomalies: list[Utf8DecodeAnomaly] = []

            tail_seg = pipe.decoder.finish()
            anomalies.extend(tail_seg.anomalies)
            tokens = pipe.scanner.feed_segment(tail_seg)
            tokens.extend(pipe.scanner.finish())
            for tok in tokens:
                for evt in pipe.fsm.consume_token(tok):
                    outcomes.append(
                        self._gate.arbitrate(
                            evt,
                            session_id=session_id,
                            session_policy_version=bound_ver,
                            shift_name=shift_name,
                        )
                    )

            eof_events = pipe.fsm.finish_eof(pipe.decoder.stats().total_bytes)
            for evt in eof_events:
                outcomes.append(
                    self._gate.arbitrate(
                        evt,
                        session_id=session_id,
                        session_policy_version=bound_ver,
                        shift_name=shift_name,
                    )
                )

            return self._build_batch_result(
                session_id=session_id,
                bound_ver=bound_ver,
                bytes_consumed=0,
                bom_stripped=0,
                fsm_state=pipe.fsm.state.value,
                outcomes=outcomes,
                anomalies=anomalies,
            )

    def publish_policy(
        self,
        *,
        overload_margin_pct: float,
        max_single_transfer_tons: float,
        allowed_conveyors: list[str] | tuple[str, ...],
        forbidden_mix_pairs: list[list[str]] | tuple[tuple[str, str], ...],
        note: str = "",
    ) -> tuple[PolicyVersionSpec, list[QuarantineTicket]]:
        with self._policy_lock:
            old_ver = self._wal.get_active_policy().version
            new_policy = self._wal.publish_policy_version(
                overload_margin_pct=overload_margin_pct,
                max_single_transfer_tons=max_single_transfer_tons,
                allowed_conveyors=allowed_conveyors,
                forbidden_mix_pairs=forbidden_mix_pairs,
                note=note,
            )
            revoked = self._propagate_policy_change(old_ver=old_ver, new_ver=new_policy.version)
            return new_policy, revoked

    def rollback_policy(self, target_version: int) -> tuple[PolicyVersionSpec, list[QuarantineTicket]]:
        with self._policy_lock:
            old_ver = self._wal.get_active_policy().version
            restored = self._wal.rollback_policy_version(target_version)
            revoked = self._propagate_policy_change(old_ver=old_ver, new_ver=restored.version)
            return restored, revoked

    def _propagate_policy_change(self, *, old_ver: int, new_ver: int) -> list[QuarantineTicket]:
        revoked: list[QuarantineTicket] = []
        stale_sessions = self._ingestor.find_stale_sessions(new_ver)
        for sid in stale_sessions:
            revoked.extend(
                self._revoke_session_partial_frame(
                    session_id=sid,
                    old_version=old_ver,
                    new_version=new_ver,
                )
            )
        return revoked

    def _revoke_session_partial_frame(
        self,
        *,
        session_id: str,
        old_version: int,
        new_version: int,
    ) -> list[QuarantineTicket]:
        # Serialize against in-flight chunk processing for this exact session; RLock keeps
        # the rebind path (which already holds the session lock) reentrant.
        with self._session_lock(session_id):
            with self._registry_lock:
                pipe = self._pipelines.get(session_id)
            if pipe is None:
                return []
            self._ingestor.clear_session_buffer(session_id)
            evt = pipe.fsm.revoke_uncommitted(
                old_policy_version=old_version,
                new_policy_version=new_version,
            )
            if evt is None:
                return []
            pipe.scanner.reset()
            outcome = self._gate.arbitrate(
                evt,
                session_id=session_id,
                session_policy_version=old_version,
                shift_name=self._ingestor.get_shift_name(session_id),
            )
            return [outcome.quarantine_ticket] if outcome.quarantine_ticket is not None else []

    def _build_batch_result(
        self,
        *,
        session_id: str,
        bound_ver: int,
        bytes_consumed: int,
        bom_stripped: int,
        fsm_state: str,
        outcomes: list[GateOutcome],
        anomalies: list[Utf8DecodeAnomaly],
    ) -> FeedBatchResult:
        active_ver = self._wal.cached_active_policy_version()
        early_queries = tuple(
            o.query_result.to_dict()
            for o in outcomes
            if o.decision == GateDecision.EARLY_EMITTED and o.query_result is not None
        )
        dispatches = tuple(
            o.dispatch.to_dict()
            for o in outcomes
            if o.decision in (GateDecision.COMMITTED, GateDecision.IDEMPOTENT_REPLAY)
            and o.dispatch is not None
        )
        quarantined = tuple(
            o.quarantine_ticket.to_dict()
            for o in outcomes
            if o.decision == GateDecision.QUARANTINED and o.quarantine_ticket is not None
        )
        return FeedBatchResult(
            session_id=session_id,
            bound_policy_version=bound_ver,
            active_policy_version=active_ver,
            bytes_consumed=bytes_consumed,
            bom_stripped=bom_stripped,
            fsm_state=fsm_state,
            outcomes=tuple(outcomes),
            utf8_anomalies=tuple(anomalies),
            early_queries=early_queries,
            dispatches=dispatches,
            quarantined=quarantined,
        )

    def list_silos_with_limits(self) -> list[dict[str, Any]]:
        policy = self._wal.get_active_policy()
        silos: list[SiloBinState] = self._wal.list_silos()
        return [s.to_dict(overload_margin_pct=policy.overload_margin_pct) for s in silos]

    def list_dispatches(
        self,
        limit: int = 100,
        *,
        session_id: str | None = None,
        shift_name: str | None = None,
    ) -> list[dict[str, Any]]:
        entries: list[DispatchLedgerEntry] = self._wal.list_dispatches(
            limit=limit,
            session_id=session_id,
            shift_name=shift_name,
        )
        return [item.to_dict() for item in entries]

    def list_quarantine(
        self,
        limit: int = 100,
        *,
        session_id: str | None = None,
    ) -> list[dict[str, Any]]:
        if session_id is not None:
            rows = self._wal.list_quarantine(limit=limit, session_id=session_id)
            return [row.to_dict() for row in rows]
        return [ticket.to_dict() for ticket in self._quarantine.list_recent(limit=limit)]

    # ------------------------------------------------------------------
    # Receipt ownership adjudication and shift reconciliation
    # ------------------------------------------------------------------

    def list_session_receipts(self, session_id: str, limit: int = 200) -> dict[str, Any]:
        """Adjudicate which ledger receipts a live/reconnected session may collect.

        A session can only claim receipts whose owning ``session_id`` matches exactly;
        receipts committed by another shift/session are never handed to it, even after a
        reconnect that reuses a terminal. Old shifts keep full read-only reconciliation
        access to their immutable ledger rows via :meth:`list_shift_receipts`.
        """
        session_record = self._wal.get_session(session_id)
        receipts = [
            entry.to_dict()
            for entry in self._wal.list_dispatches(limit=limit, session_id=session_id)
        ]
        return {
            "session_id": session_id,
            "shift_name": session_record.shift_name if session_record is not None else "",
            "session_known": session_record is not None,
            "adjudicated": True,
            "claim_rule": "dispatch.session_id == requesting_session_id",
            "count": len(receipts),
            "receipts": receipts,
        }

    def list_shift_receipts(self, shift_name: str, limit: int = 200) -> dict[str, Any]:
        """Reconcile every receipt snapshotted under a shift name (across reconnects)."""
        receipts = [
            entry.to_dict()
            for entry in self._wal.list_dispatches(limit=limit, shift_name=shift_name)
        ]
        session_ids = [
            rec.session_id for rec in self._wal.list_shift_sessions() if rec.shift_name == shift_name
        ]
        quarantined = self._wal.list_quarantine(limit=limit, session_ids=session_ids)
        return {
            "shift_name": shift_name,
            "adjudicated": True,
            "claim_rule": "dispatch.shift_name == requesting_shift_name (immutable snapshot)",
            "session_ids": session_ids,
            "count": len(receipts),
            "receipts": receipts,
            "quarantine_count": len(quarantined),
            "quarantined": [row.to_dict() for row in quarantined],
        }

    def claim_receipts(
        self,
        session_id: str,
        dispatch_ids: list[str] | tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        """System-side claim adjudication for a reconnecting shift terminal.

        With no ``dispatch_ids`` the session claims all receipts it owns. Explicit ids are
        checked one by one: owned receipts are returned as the original ledger receipts;
        foreign or unknown ids are reported under ``denied`` with the adjudication reason.
        """
        owned = self._wal.list_dispatches(limit=1000, session_id=session_id)
        owned_by_id = {item.dispatch_id: item for item in owned}
        requested = list(dispatch_ids) if dispatch_ids else [item.dispatch_id for item in owned]

        claimed: list[dict[str, Any]] = []
        denied: list[dict[str, Any]] = []
        for dispatch_id in requested:
            entry = owned_by_id.get(dispatch_id)
            if entry is not None:
                claimed.append(entry.to_dict())
                continue
            target = self._wal.get_dispatch(dispatch_id)
            if target is None:
                denied.append(
                    {
                        "dispatch_id": dispatch_id,
                        "allowed": False,
                        "reason": "RECEIPT_NOT_FOUND",
                        "detail": "No dispatch receipt exists with this id in the ledger",
                    }
                )
            else:
                denied.append(
                    {
                        "dispatch_id": dispatch_id,
                        "allowed": False,
                        "reason": "RECEIPT_OWNED_BY_OTHER_SESSION",
                        "detail": (
                            f"Receipt belongs to session '{target.session_id}' "
                            f"(shift '{target.shift_name}'); requesting session '{session_id}' "
                            "cannot claim another shift's receipt"
                        ),
                        "owner_session_id": target.session_id,
                        "owner_shift_name": target.shift_name,
                    }
                )
        return {
            "ok": True,
            "session_id": session_id,
            "adjudicated": True,
            "claimed_count": len(claimed),
            "denied_count": len(denied),
            "claimed": claimed,
            "denied": denied,
        }

    def health(self) -> dict[str, Any]:
        snap = self._wal.health_snapshot()
        return {
            "ok": True,
            "service": "silo_transfer_fsm",
            "active_sessions": len(self._pipelines),
            **snap,
        }
