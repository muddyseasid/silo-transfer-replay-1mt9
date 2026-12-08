"""SQLite WAL storage service for silo capacity projections, policies, and dispatches."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from dataclasses import replace as replace_dataclass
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
        self._silo_cache: dict[str, SiloBinState] | None = None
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
                    shift_name TEXT NOT NULL DEFAULT '',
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
            self._migrate_ledger_indexes()

    def _migrate_ledger_indexes(self) -> None:
        """Add the shift ownership column (older snapshots) and adjudication indexes."""
        columns = {row["name"] for row in self._conn.execute("PRAGMA table_info(dispatch_ledger);").fetchall()}
        if "shift_name" not in columns:
            self._conn.execute(
                "ALTER TABLE dispatch_ledger ADD COLUMN shift_name TEXT NOT NULL DEFAULT '';"
            )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_dispatch_session ON dispatch_ledger(session_id);"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_dispatch_order ON dispatch_ledger(order_id);"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_dispatch_shift ON dispatch_ledger(shift_name);"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_quarantine_session ON quarantine_log(session_id);"
        )
        # One committed receipt per business order number. Older databases that already
        # contain duplicate order ids keep the non-unique index instead of failing startup.
        duplicate = self._conn.execute(
            "SELECT order_id FROM dispatch_ledger GROUP BY order_id HAVING COUNT(*) > 1 LIMIT 1;"
        ).fetchone()
        if duplicate is None:
            self._conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_dispatch_order_unique "
                "ON dispatch_ledger(order_id);"
            )

    def _load_silo_cache(self) -> dict[str, SiloBinState]:
        rows = self._conn.execute("SELECT * FROM silo_bins ORDER BY silo_id ASC;").fetchall()
        return {row["silo_id"]: self._row_to_silo(row) for row in rows}

    def _row_to_dispatch(self, row: sqlite3.Row, *, replay: bool = False) -> DispatchLedgerEntry:
        keys = row.keys()
        return DispatchLedgerEntry(
            dispatch_id=row["dispatch_id"],
            idempotency_key=row["idempotency_key"],
            order_id=row["order_id"],
            session_id=row["session_id"],
            shift_name=row["shift_name"] if "shift_name" in keys else "",
            cmd=row["cmd"],
            src_silo=row["src_silo"],
            dst_silo=row["dst_silo"],
            grain_type=row["grain_type"],
            tonnage=float(row["tonnage"]),
            policy_version=int(row["policy_version"]),
            conveyor=row["conveyor"],
            payload=json.loads(row["payload_json"]),
            status=DispatchStatus.IDEMPOTENT_REPLAY if replay else DispatchStatus(row["status"]),
            created_at=row["created_at"],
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
                self._silo_cache = self._load_silo_cache()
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
            if self._silo_cache is None:
                self._silo_cache = self._load_silo_cache()
            return self._silo_cache.get(silo_id)

    def get_silo_cached(self, silo_id: str) -> SiloBinState | None:
        """Lock-free projection read for the serialized arbitration hot path."""
        cache = self._silo_cache
        if cache is None:
            return self.get_silo(silo_id)
        return cache.get(silo_id)

    def list_silos(self) -> list[SiloBinState]:
        with self._lock:
            if self._silo_cache is None:
                self._silo_cache = self._load_silo_cache()
            return list(self._silo_cache.values())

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

    def cached_active_policy_version(self) -> int:
        """Hot-path policy version read without taking the WAL lock (cache reference is
        atomically replaced on publish/rollback; a miss falls back to the locked load)."""
        cache = self._active_policy_cache
        if cache is not None:
            return cache.version
        return self.get_active_policy().version

    def get_active_policy_cached(self) -> PolicyVersionSpec:
        """Hot-path full policy spec read from the immutable-by-version cache."""
        cache = self._active_policy_cache
        if cache is not None:
            return cache
        return self.get_active_policy()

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
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def find_committed_request(
        self, entry: DispatchLedgerEntry
    ) -> DispatchLedgerEntry | None:
        """Adjudicate a retried order against the ledger before safety re-validation.

        Matches by idempotency key first (client retry token) and then by business
        ORDER_ID. An identical fingerprint returns the ORIGINAL receipt as a replay;
        a changed fingerprint (e.g. altered gate PAYLOAD) raises IdempotencyConflictError.
        """
        with self._lock:
            req_fp = entry.fingerprint()
            row = self._conn.execute(
                "SELECT * FROM dispatch_ledger WHERE idempotency_key = ? LIMIT 1;",
                (entry.idempotency_key,),
            ).fetchone()
            if row is None and entry.order_id:
                row = self._conn.execute(
                    "SELECT * FROM dispatch_ledger WHERE order_id = ? ORDER BY rowid ASC LIMIT 1;",
                    (entry.order_id,),
                ).fetchone()
            if row is None:
                return None
            if row["request_fingerprint"] != req_fp:
                raise IdempotencyConflictError(
                    f"Order '{entry.order_id}' (idempotency key '{entry.idempotency_key}') "
                    "was replayed with a changed gate payload fingerprint; isolating"
                )
            return self._row_to_dispatch(row, replay=True)

    def get_dispatch(self, dispatch_id: str) -> DispatchLedgerEntry | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dispatch_ledger WHERE dispatch_id = ?;",
                (dispatch_id,),
            ).fetchone()
            return self._row_to_dispatch(row) if row is not None else None

    def list_shift_sessions(self) -> list[ShiftSessionRecord]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM shift_sessions ORDER BY session_id ASC;").fetchall()
            return [
                ShiftSessionRecord(
                    session_id=row["session_id"],
                    shift_name=row["shift_name"],
                    bound_policy_version=int(row["bound_policy_version"]),
                    status=SessionLifecycle(row["status"]),
                    bytes_processed=int(row["bytes_processed"]),
                    frames_committed=int(row["frames_committed"]),
                    frames_quarantined=int(row["frames_quarantined"]),
                    updated_at=row["updated_at"],
                )
                for row in rows
            ]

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
                            f"Idempotency key '{entry.idempotency_key}' reused with a "
                            "changed gate payload fingerprint"
                        )
                    self._conn.execute("COMMIT;")
                    return self._row_to_dispatch(existing, replay=True)

                # Business ORDER_ID identity: one committed receipt per order number.
                # Same order + same gate request is the original-order retry; a changed
                # PAYLOAD (or any gate field) is an isolation-grade conflict.
                order_row = self._conn.execute(
                    "SELECT * FROM dispatch_ledger WHERE order_id = ? ORDER BY rowid ASC LIMIT 1;",
                    (entry.order_id,),
                ).fetchone()
                if order_row is not None:
                    if order_row["request_fingerprint"] != req_fp:
                        raise IdempotencyConflictError(
                            f"Order '{entry.order_id}' reused with changed gate payload; "
                            "same-number order with a different gate load must be quarantined"
                        )
                    self._conn.execute("COMMIT;")
                    return self._row_to_dispatch(order_row, replay=True)

                active_row = self._conn.execute(
                    "SELECT version, overload_margin_pct FROM policy_versions WHERE active = 1 LIMIT 1;"
                ).fetchone()
                if active_row is None or int(active_row["version"]) != int(expected_policy_version):
                    raise PolicyVersionConflictError(
                        f"Expected active policy v{expected_policy_version}, "
                        f"current is v{active_row['version'] if active_row else 'NONE'}"
                    )
                margin_pct = float(active_row["overload_margin_pct"])

                cache_updates: dict[str, SiloBinState] = {}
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
                    src_state = self._row_to_silo(src)
                    dst_state = self._row_to_silo(dst)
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
                    cache_updates[entry.src_silo] = replace_dataclass(
                        src_state,
                        current_tons=max(0.0, new_src_tons),
                        grain_type=src_grain,
                        status=SiloStatus(src_status),
                        row_version=src_ver + 1,
                        updated_at=now,
                    )
                    cache_updates[entry.dst_silo] = replace_dataclass(
                        dst_state,
                        current_tons=new_dst_tons,
                        grain_type=dst_grain,
                        status=SiloStatus.ACTIVE,
                        row_version=dst_ver + 1,
                        updated_at=now,
                    )
                elif mutate_mode == "PURGE":
                    target_id = entry.src_silo or entry.dst_silo
                    row = self._conn.execute("SELECT * FROM silo_bins WHERE silo_id = ?;", (target_id,)).fetchone()
                    if row is None:
                        raise SiloNotFoundError(f"Silo '{target_id}' not found for purge")
                    target_state = self._row_to_silo(row)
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
                    cache_updates[target_id] = replace_dataclass(
                        target_state,
                        current_tons=0.0,
                        grain_type="",
                        status=SiloStatus.EMPTY,
                        row_version=ver + 1,
                        updated_at=now,
                    )

                dispatch_id = entry.dispatch_id or (
                    "DSP-" + hashlib.sha256(f"{entry.idempotency_key}:{now}".encode("utf-8")).hexdigest()[:12].upper()
                )
                self._conn.execute(
                    """
                    INSERT INTO dispatch_ledger (
                        dispatch_id, idempotency_key, order_id, session_id, shift_name, cmd,
                        src_silo, dst_silo, grain_type, tonnage, policy_version,
                        conveyor, payload_json, request_fingerprint, status, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        dispatch_id,
                        entry.idempotency_key,
                        entry.order_id,
                        entry.session_id,
                        entry.shift_name or "",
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
                # Fold the per-session committed counter into the same atomic transaction so
                # the hot commit path needs only one write transaction per dispatch.
                self._conn.execute(
                    """
                    UPDATE shift_sessions
                    SET frames_committed = frames_committed + 1, updated_at = ?
                    WHERE session_id = ?;
                    """,
                    (now, entry.session_id),
                )
                self._conn.execute("COMMIT;")
                if self._silo_cache is not None:
                    self._silo_cache.update(cache_updates)
                return DispatchLedgerEntry(
                    dispatch_id=dispatch_id,
                    idempotency_key=entry.idempotency_key,
                    order_id=entry.order_id,
                    session_id=entry.session_id,
                    shift_name=entry.shift_name or "",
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
            except sqlite3.IntegrityError as exc:
                self._conn.execute("ROLLBACK;")
                raise IdempotencyConflictError(
                    f"Concurrent duplicate order/idempotency submission for "
                    f"'{entry.order_id}'/'{entry.idempotency_key}': {exc}"
                ) from exc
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
                self._conn.execute(
                    """
                    UPDATE shift_sessions
                    SET frames_quarantined = frames_quarantined + 1, updated_at = ?
                    WHERE session_id = ?;
                    """,
                    (created, row.session_id),
                )
                self._conn.execute("COMMIT;")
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

    def list_dispatches(
        self,
        limit: int = 100,
        *,
        session_id: str | None = None,
        shift_name: str | None = None,
    ) -> list[DispatchLedgerEntry]:
        with self._lock:
            sql = "SELECT * FROM dispatch_ledger WHERE 1 = 1"
            params: list[Any] = []
            if session_id:
                sql += " AND session_id = ?"
                params.append(session_id)
            if shift_name:
                sql += " AND shift_name = ?"
                params.append(shift_name)
            sql += " ORDER BY rowid DESC LIMIT ?"
            params.append(int(limit))
            rows = self._conn.execute(sql, tuple(params)).fetchall()
            return [self._row_to_dispatch(r) for r in rows]

    def list_quarantine(
        self,
        limit: int = 100,
        *,
        session_id: str | None = None,
        session_ids: tuple[str, ...] | list[str] | None = None,
    ) -> list[QuarantineAuditRow]:
        with self._lock:
            sql = "SELECT * FROM quarantine_log WHERE 1 = 1"
            params: list[Any] = []
            if session_id:
                sql += " AND session_id = ?"
                params.append(session_id)
            elif session_ids:
                ids = [str(sid) for sid in session_ids]
                sql += f" AND session_id IN ({','.join('?' for _ in ids)})"
                params.extend(ids)
            sql += " ORDER BY rowid DESC LIMIT ?"
            params.append(int(limit))
            rows = self._conn.execute(sql, tuple(params)).fetchall()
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
