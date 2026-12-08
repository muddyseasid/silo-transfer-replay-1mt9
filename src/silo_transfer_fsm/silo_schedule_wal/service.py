"""SQLite WAL storage service for silo capacity projections, policies, and dispatches."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from silo_transfer_fsm.silo_schedule_wal.contracts import (
    DispatchLedgerEntry,
    DispatchStatus,
    IdempotencyConflictError,
    OptimisticLockConflictError,
    PolicyVersionConflictError,
    PolicyVersionSpec,
    QuarantineAuditRow,
    SessionLifecycle,
    ShiftSessionRecord,
    SiloBinState,
    SiloNotFoundError,
    SiloStatus,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class SiloScheduleWalService:
    """Thread-safe SQLite WAL repository maintaining silo levels, policies, and ledger."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._active_policy_cache: PolicyVersionSpec | None = None
        self._conn = sqlite3.connect(
            str(self._db_path),
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._configure_and_migrate()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _configure_and_migrate(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS silo_bins (
                    silo_id TEXT PRIMARY KEY,
                    grain_type TEXT NOT NULL,
                    capacity_tons REAL NOT NULL,
                    current_tons REAL NOT NULL,
                    reserved_tons REAL NOT NULL DEFAULT 0.0,
                    status TEXT NOT NULL,
                    row_version INTEGER NOT NULL DEFAULT 1,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS policy_versions (
                    version INTEGER PRIMARY KEY,
                    active INTEGER NOT NULL,
                    overload_margin_pct REAL NOT NULL,
                    max_single_transfer_tons REAL NOT NULL,
                    allowed_conveyors_json TEXT NOT NULL,
                    forbidden_mix_json TEXT NOT NULL,
                    note TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shift_sessions (
                    session_id TEXT PRIMARY KEY,
                    shift_name TEXT NOT NULL,
                    bound_policy_version INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    bytes_processed INTEGER NOT NULL DEFAULT 0,
                    frames_committed INTEGER NOT NULL DEFAULT 0,
                    frames_quarantined INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS dispatch_ledger (
                    dispatch_id TEXT PRIMARY KEY,
                    idempotency_key TEXT UNIQUE NOT NULL,
                    order_id TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    cmd TEXT NOT NULL,
                    src_silo TEXT NOT NULL,
                    dst_silo TEXT NOT NULL,
                    grain_type TEXT NOT NULL,
                    tonnage REAL NOT NULL,
                    policy_version INTEGER NOT NULL,
                    conveyor TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    request_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS quarantine_log (
                    ticket_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    policy_version INTEGER NOT NULL,
                    byte_offset INTEGER NOT NULL,
                    detail TEXT NOT NULL,
                    raw_excerpt TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    def seed_defaults(self, config: dict[str, Any]) -> None:
        """Idempotently populate initial policy version and silo bin baselines."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                now = _utc_now()
                pol_count = self._conn.execute("SELECT COUNT(*) FROM policy_versions;").fetchone()[0]
                if pol_count == 0:
                    pol = config["default_policy"]
                    self._conn.execute(
                        """
                        INSERT INTO policy_versions (
                            version, active, overload_margin_pct, max_single_transfer_tons,
                            allowed_conveyors_json, forbidden_mix_json, note, created_at
                        ) VALUES (?, 1, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            int(pol["version"]),
                            float(pol["overload_margin_pct"]),
                            float(pol["max_single_transfer_tons"]),
                            json.dumps(pol["allowed_conveyors"], ensure_ascii=False),
                            json.dumps(pol["forbidden_mix_pairs"], ensure_ascii=False),
                            str(pol.get("note", "")),
                            now,
                        ),
                    )
                silo_count = self._conn.execute("SELECT COUNT(*) FROM silo_bins;").fetchone()[0]
                if silo_count == 0:
                    for item in config["initial_silos"]:
                        self._conn.execute(
                            """
                            INSERT INTO silo_bins (
                                silo_id, grain_type, capacity_tons, current_tons,
                                reserved_tons, status, row_version, updated_at
                            ) VALUES (?, ?, ?, ?, 0.0, ?, 1, ?);
                            """,
                            (
                                str(item["silo_id"]),
                                str(item.get("grain_type", "")),
                                float(item["capacity_tons"]),
                                float(item["current_tons"]),
                                str(item.get("status", SiloStatus.ACTIVE.value)),
                                now,
                            ),
                        )
                self._conn.execute("COMMIT;")
                self._active_policy_cache = None
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def _row_to_silo(self, row: sqlite3.Row) -> SiloBinState:
        return SiloBinState(
            silo_id=row["silo_id"],
            grain_type=row["grain_type"],
            capacity_tons=float(row["capacity_tons"]),
            current_tons=float(row["current_tons"]),
            reserved_tons=float(row["reserved_tons"]),
            status=SiloStatus(row["status"]),
            row_version=int(row["row_version"]),
            updated_at=row["updated_at"],
        )

    def _row_to_policy(self, row: sqlite3.Row) -> PolicyVersionSpec:
        conveyors = tuple(str(c) for c in json.loads(row["allowed_conveyors_json"]))
        pairs = tuple((str(a), str(b)) for a, b in json.loads(row["forbidden_mix_json"]))
        return PolicyVersionSpec(
            version=int(row["version"]),
            active=bool(row["active"]),
            overload_margin_pct=float(row["overload_margin_pct"]),
            max_single_transfer_tons=float(row["max_single_transfer_tons"]),
            allowed_conveyors=conveyors,
            forbidden_mix_pairs=pairs,
            note=row["note"],
            created_at=row["created_at"],
        )

    def get_silo(self, silo_id: str) -> SiloBinState | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM silo_bins WHERE silo_id = ?;", (silo_id,)).fetchone()
            return self._row_to_silo(row) if row is not None else None

    def list_silos(self) -> list[SiloBinState]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM silo_bins ORDER BY silo_id ASC;").fetchall()
            return [self._row_to_silo(row) for row in rows]

    def get_active_policy(self) -> PolicyVersionSpec:
        with self._lock:
            if self._active_policy_cache is not None:
                return self._active_policy_cache
            row = self._conn.execute(
                "SELECT * FROM policy_versions WHERE active = 1 ORDER BY version DESC LIMIT 1;"
            ).fetchone()
            if row is None:
                raise PolicyVersionConflictError("No active policy version configured in WAL")
            self._active_policy_cache = self._row_to_policy(row)
            return self._active_policy_cache

    def list_policies(self) -> list[PolicyVersionSpec]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM policy_versions ORDER BY version ASC;").fetchall()
            return [self._row_to_policy(row) for row in rows]

    def publish_policy_version(
        self,
        *,
        overload_margin_pct: float,
        max_single_transfer_tons: float,
        allowed_conveyors: list[str] | tuple[str, ...],
        forbidden_mix_pairs: list[list[str]] | tuple[tuple[str, str], ...],
        note: str = "",
    ) -> PolicyVersionSpec:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                max_row = self._conn.execute("SELECT COALESCE(MAX(version), 0) FROM policy_versions;").fetchone()
                next_ver = int(max_row[0]) + 1
                now = _utc_now()
                self._conn.execute("UPDATE policy_versions SET active = 0 WHERE active = 1;")
                self._conn.execute(
                    """
                    INSERT INTO policy_versions (
                        version, active, overload_margin_pct, max_single_transfer_tons,
                        allowed_conveyors_json, forbidden_mix_json, note, created_at
                    ) VALUES (?, 1, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        next_ver,
                        float(overload_margin_pct),
                        float(max_single_transfer_tons),
                        json.dumps(list(allowed_conveyors), ensure_ascii=False),
                        json.dumps([list(pair) for pair in forbidden_mix_pairs], ensure_ascii=False),
                        note,
                        now,
                    ),
                )
                self._conn.execute("COMMIT;")
                self._active_policy_cache = None
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return self.get_active_policy()

    def rollback_policy_version(self, target_version: int) -> PolicyVersionSpec:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                exists = self._conn.execute(
                    "SELECT version FROM policy_versions WHERE version = ?;",
                    (int(target_version),),
                ).fetchone()
                if exists is None:
                    raise PolicyVersionConflictError(f"Policy version {target_version} does not exist")
                self._conn.execute("UPDATE policy_versions SET active = 0 WHERE active = 1;")
                self._conn.execute(
                    "UPDATE policy_versions SET active = 1 WHERE version = ?;",
                    (int(target_version),),
                )
                self._conn.execute("COMMIT;")
                self._active_policy_cache = None
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return self.get_active_policy()

    def register_session(self, session_id: str, shift_name: str, policy_version: int) -> ShiftSessionRecord:
        with self._lock:
            now = _utc_now()
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT INTO shift_sessions (
                        session_id, shift_name, bound_policy_version, status,
                        bytes_processed, frames_committed, frames_quarantined, updated_at
                    ) VALUES (?, ?, ?, ?, 0, 0, 0, ?)
                    ON CONFLICT(session_id) DO UPDATE SET
                        shift_name = excluded.shift_name,
                        bound_policy_version = excluded.bound_policy_version,
                        status = excluded.status,
                        updated_at = excluded.updated_at;
                    """,
                    (session_id, shift_name, int(policy_version), SessionLifecycle.OPEN.value, now),
                )
                self._conn.execute("COMMIT;")
                self._active_policy_cache = None
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            rec = self.get_session(session_id)
            assert rec is not None
            return rec

    def get_session(self, session_id: str) -> ShiftSessionRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM shift_sessions WHERE session_id = ?;", (session_id,)
            ).fetchone()
            if row is None:
                return None
            return ShiftSessionRecord(
                session_id=row["session_id"],
                shift_name=row["shift_name"],
                bound_policy_version=int(row["bound_policy_version"]),
                status=SessionLifecycle(row["status"]),
                bytes_processed=int(row["bytes_processed"]),
                frames_committed=int(row["frames_committed"]),
                frames_quarantined=int(row["frames_quarantined"]),
                updated_at=row["updated_at"],
            )

    def update_session_metrics(
        self,
        session_id: str,
        *,
        delta_bytes: int = 0,
        delta_committed: int = 0,
        delta_quarantined: int = 0,
        status: SessionLifecycle | None = None,
    ) -> None:
        with self._lock:
            now = _utc_now()
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                if status is not None:
                    self._conn.execute(
                        """
                        UPDATE shift_sessions
                        SET bytes_processed = bytes_processed + ?,
                            frames_committed = frames_committed + ?,
                            frames_quarantined = frames_quarantined + ?,
                            status = ?,
                            updated_at = ?
                        WHERE session_id = ?;
                        """,
                        (delta_bytes, delta_committed, delta_quarantined, status.value, now, session_id),
                    )
                else:
                    self._conn.execute(
                        """
                        UPDATE shift_sessions
                        SET bytes_processed = bytes_processed + ?,
                            frames_committed = frames_committed + ?,
                            frames_quarantined = frames_quarantined + ?,
                            updated_at = ?
                        WHERE session_id = ?;
                        """,
                        (delta_bytes, delta_committed, delta_quarantined, now, session_id),
                    )
                self._conn.execute("COMMIT;")
                self._active_policy_cache = None
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def commit_transfer_atomic(
        self,
        *,
        entry: DispatchLedgerEntry,
        expected_policy_version: int,
        expected_src_version: int | None = None,
        expected_dst_version: int | None = None,
        mutate_mode: str = "TRANSFER",
    ) -> DispatchLedgerEntry:
        """Atomically persist dispatch order and mutate silo tonnage with optimistic locking."""
        with self._lock:
            now = _utc_now()
            req_fp = entry.fingerprint()
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM dispatch_ledger WHERE idempotency_key = ?;",
                    (entry.idempotency_key,),
                ).fetchone()
                if existing is not None:
                    if existing["request_fingerprint"] != req_fp:
                        raise IdempotencyConflictError(
                            f"Idempotency key '{entry.idempotency_key}' reused with conflicting payload"
                        )
                    self._conn.execute("COMMIT;")
                    return DispatchLedgerEntry(
                        dispatch_id=existing["dispatch_id"],
                        idempotency_key=existing["idempotency_key"],
                        order_id=existing["order_id"],
                        session_id=existing["session_id"],
                        cmd=existing["cmd"],
                        src_silo=existing["src_silo"],
                        dst_silo=existing["dst_silo"],
                        grain_type=existing["grain_type"],
                        tonnage=float(existing["tonnage"]),
                        policy_version=int(existing["policy_version"]),
                        conveyor=existing["conveyor"],
                        payload=json.loads(existing["payload_json"]),
                        status=DispatchStatus.IDEMPOTENT_REPLAY,
                        created_at=existing["created_at"],
                    )

                active_row = self._conn.execute(
                    "SELECT version, overload_margin_pct FROM policy_versions WHERE active = 1 LIMIT 1;"
                ).fetchone()
                if active_row is None or int(active_row["version"]) != int(expected_policy_version):
                    raise PolicyVersionConflictError(
                        f"Expected active policy v{expected_policy_version}, "
                        f"current is v{active_row['version'] if active_row else 'NONE'}"
                    )
                margin_pct = float(active_row["overload_margin_pct"])

                if mutate_mode == "TRANSFER":
                    src = self._conn.execute(
                        "SELECT * FROM silo_bins WHERE silo_id = ?;", (entry.src_silo,)
                    ).fetchone()
                    dst = self._conn.execute(
                        "SELECT * FROM silo_bins WHERE silo_id = ?;", (entry.dst_silo,)
                    ).fetchone()
                    if src is None:
                        raise SiloNotFoundError(f"Source silo '{entry.src_silo}' not found")
                    if dst is None:
                        raise SiloNotFoundError(f"Destination silo '{entry.dst_silo}' not found")
                    src_ver = int(src["row_version"]) if expected_src_version is None else int(expected_src_version)
                    dst_ver = int(dst["row_version"]) if expected_dst_version is None else int(expected_dst_version)
                    new_src_tons = round(float(src["current_tons"]) - entry.tonnage, 4)
                    new_dst_tons = round(float(dst["current_tons"]) + entry.tonnage, 4)
                    safe_dst_limit = round(float(dst["capacity_tons"]) * max(0.0, 1.0 - margin_pct / 100.0), 4)
                    if new_src_tons < -1e-6 or new_dst_tons > safe_dst_limit + 1e-6:
                        raise OptimisticLockConflictError(
                            f"Concurrent tonnage drift violated capacity envelope for {entry.src_silo}->{entry.dst_silo}"
                        )
                    src_status = SiloStatus.EMPTY.value if new_src_tons <= 1e-6 else SiloStatus.ACTIVE.value
                    src_grain = "" if new_src_tons <= 1e-6 else src["grain_type"]
                    cur1 = self._conn.execute(
                        """
                        UPDATE silo_bins
                        SET current_tons = ?, grain_type = ?, status = ?,
                            row_version = row_version + 1, updated_at = ?
                        WHERE silo_id = ? AND row_version = ? AND current_tons + 1e-6 >= ?;
                        """,
                        (max(0.0, new_src_tons), src_grain, src_status, now, entry.src_silo, src_ver, entry.tonnage),
                    )
                    if cur1.rowcount != 1:
                        raise OptimisticLockConflictError(
                            f"Optimistic version mismatch on source silo '{entry.src_silo}' (expected v{src_ver})"
                        )
                    dst_grain = dst["grain_type"] or entry.grain_type
                    cur2 = self._conn.execute(
                        """
                        UPDATE silo_bins
                        SET current_tons = ?, grain_type = ?, status = ?,
                            row_version = row_version + 1, updated_at = ?
                        WHERE silo_id = ? AND row_version = ?;
                        """,
                        (new_dst_tons, dst_grain, SiloStatus.ACTIVE.value, now, entry.dst_silo, dst_ver),
                    )
                    if cur2.rowcount != 1:
                        raise OptimisticLockConflictError(
                            f"Optimistic version mismatch on target silo '{entry.dst_silo}' (expected v{dst_ver})"
                        )
                elif mutate_mode == "PURGE":
                    target_id = entry.src_silo or entry.dst_silo
                    row = self._conn.execute("SELECT * FROM silo_bins WHERE silo_id = ?;", (target_id,)).fetchone()
                    if row is None:
                        raise SiloNotFoundError(f"Silo '{target_id}' not found for purge")
                    ver = int(row["row_version"]) if expected_src_version is None else int(expected_src_version)
                    cur = self._conn.execute(
                        """
                        UPDATE silo_bins
                        SET current_tons = 0.0, grain_type = '', status = ?,
                            row_version = row_version + 1, updated_at = ?
                        WHERE silo_id = ? AND row_version = ?;
                        """,
                        (SiloStatus.EMPTY.value, now, target_id, ver),
                    )
                    if cur.rowcount != 1:
                        raise OptimisticLockConflictError(
                            f"Optimistic version mismatch purging silo '{target_id}' (expected v{ver})"
                        )

                dispatch_id = entry.dispatch_id or (
                    "DSP-" + hashlib.sha256(f"{entry.idempotency_key}:{now}".encode("utf-8")).hexdigest()[:12].upper()
                )
                self._conn.execute(
                    """
                    INSERT INTO dispatch_ledger (
                        dispatch_id, idempotency_key, order_id, session_id, cmd,
                        src_silo, dst_silo, grain_type, tonnage, policy_version,
                        conveyor, payload_json, request_fingerprint, status, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        dispatch_id,
                        entry.idempotency_key,
                        entry.order_id,
                        entry.session_id,
                        entry.cmd,
                        entry.src_silo,
                        entry.dst_silo,
                        entry.grain_type,
                        float(entry.tonnage),
                        int(expected_policy_version),
                        entry.conveyor,
                        json.dumps(entry.payload, ensure_ascii=False, sort_keys=True),
                        req_fp,
                        DispatchStatus.COMMITTED.value,
                        now,
                    ),
                )
                self._conn.execute("COMMIT;")
                return DispatchLedgerEntry(
                    dispatch_id=dispatch_id,
                    idempotency_key=entry.idempotency_key,
                    order_id=entry.order_id,
                    session_id=entry.session_id,
                    cmd=entry.cmd,
                    src_silo=entry.src_silo,
                    dst_silo=entry.dst_silo,
                    grain_type=entry.grain_type,
                    tonnage=float(entry.tonnage),
                    policy_version=int(expected_policy_version),
                    conveyor=entry.conveyor,
                    payload=entry.payload,
                    status=DispatchStatus.COMMITTED,
                    created_at=now,
                )
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def record_quarantine(self, row: QuarantineAuditRow) -> QuarantineAuditRow:
        with self._lock:
            created = row.created_at or _utc_now()
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO quarantine_log (
                        ticket_id, session_id, order_id, reason_code, severity,
                        policy_version, byte_offset, detail, raw_excerpt, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        row.ticket_id,
                        row.session_id,
                        row.order_id,
                        row.reason_code,
                        row.severity,
                        int(row.policy_version),
                        int(row.byte_offset),
                        row.detail,
                        row.raw_excerpt,
                        created,
                    ),
                )
                self._conn.execute("COMMIT;")
                self._active_policy_cache = None
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
            return QuarantineAuditRow(
                ticket_id=row.ticket_id,
                session_id=row.session_id,
                order_id=row.order_id,
                reason_code=row.reason_code,
                severity=row.severity,
                policy_version=row.policy_version,
                byte_offset=row.byte_offset,
                detail=row.detail,
                raw_excerpt=row.raw_excerpt,
                created_at=created,
            )

    def list_dispatches(self, limit: int = 100) -> list[DispatchLedgerEntry]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM dispatch_ledger ORDER BY rowid DESC LIMIT ?;", (int(limit),)
            ).fetchall()
            return [
                DispatchLedgerEntry(
                    dispatch_id=r["dispatch_id"],
                    idempotency_key=r["idempotency_key"],
                    order_id=r["order_id"],
                    session_id=r["session_id"],
                    cmd=r["cmd"],
                    src_silo=r["src_silo"],
                    dst_silo=r["dst_silo"],
                    grain_type=r["grain_type"],
                    tonnage=float(r["tonnage"]),
                    policy_version=int(r["policy_version"]),
                    conveyor=r["conveyor"],
                    payload=json.loads(r["payload_json"]),
                    status=DispatchStatus(r["status"]),
                    created_at=r["created_at"],
                )
                for r in rows
            ]

    def list_quarantine(self, limit: int = 100) -> list[QuarantineAuditRow]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM quarantine_log ORDER BY rowid DESC LIMIT ?;", (int(limit),)
            ).fetchall()
            return [
                QuarantineAuditRow(
                    ticket_id=r["ticket_id"],
                    session_id=r["session_id"],
                    order_id=r["order_id"],
                    reason_code=r["reason_code"],
                    severity=r["severity"],
                    policy_version=int(r["policy_version"]),
                    byte_offset=int(r["byte_offset"]),
                    detail=r["detail"],
                    raw_excerpt=r["raw_excerpt"],
                    created_at=r["created_at"],
                )
                for r in rows
            ]

    def health_snapshot(self) -> dict[str, Any]:
        with self._lock:
            mode = self._conn.execute("PRAGMA journal_mode;").fetchone()[0]
            silos = self._conn.execute("SELECT COUNT(*) FROM silo_bins;").fetchone()[0]
            dispatches = self._conn.execute("SELECT COUNT(*) FROM dispatch_ledger;").fetchone()[0]
            quarantined = self._conn.execute("SELECT COUNT(*) FROM quarantine_log;").fetchone()[0]
            policy = self.get_active_policy()
            return {
                "journal_mode": mode,
                "silo_count": int(silos),
                "dispatch_count": int(dispatches),
                "quarantine_count": int(quarantined),
                "active_policy_version": policy.version,
            }
