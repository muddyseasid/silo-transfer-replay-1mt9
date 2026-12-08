"""Standard-library ThreadingHTTPServer API for silo transfer streaming and guard controls."""

from __future__ import annotations

import base64
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from silo_transfer_fsm.coordinator import SiloTransferCoordinator
from silo_transfer_fsm.silo_feed_ingestor import BackpressureLimitError, SessionNotOpenError
from silo_transfer_fsm.silo_schedule_wal import PolicyVersionConflictError

API_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service and SQLite WAL health check"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP endpoints"},
    {"method": "GET", "path": "/api/v1/silos", "summary": "List silo bins with live tonnage and safe limits"},
    {"method": "GET", "path": "/api/v1/policies", "summary": "List policy version history and active policy"},
    {"method": "POST", "path": "/api/v1/policies", "summary": "Publish a new policy version and revoke stale frames"},
    {"method": "POST", "path": "/api/v1/policies/rollback", "summary": "Rollback active policy version"},
    {"method": "GET", "path": "/api/v1/sessions", "summary": "List active shift feed sessions and buffer metrics"},
    {"method": "POST", "path": "/api/v1/sessions", "summary": "Open or rebind a shift feed session"},
    {"method": "POST", "path": "/api/v1/sessions/{session_id}/feed", "summary": "Feed raw UTF-8/base64 stream bytes"},
    {"method": "POST", "path": "/api/v1/sessions/{session_id}/flush", "summary": "Flush EOF and isolate truncated frames"},
    {"method": "GET", "path": "/api/v1/sessions/{session_id}/receipts", "summary": "Adjudicated receipts claimable by this session only"},
    {"method": "POST", "path": "/api/v1/sessions/{session_id}/receipts/claim", "summary": "System adjudicates receipt claims for a reconnecting shift"},
    {"method": "GET", "path": "/api/v1/shifts/{shift_name}/receipts", "summary": "Immutable shift-scoped reconciliation receipts"},
    {"method": "GET", "path": "/api/v1/dispatches", "summary": "List committed conveyor dispatch orders (filter by session_id/shift_name)"},
    {"method": "GET", "path": "/api/v1/quarantine", "summary": "List quarantined overload/mix/syntax tickets"},
)


class SiloTransferHttpServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        coordinator: SiloTransferCoordinator,
    ) -> None:
        self.coordinator = coordinator
        super().__init__(server_address, SiloTransferRequestHandler)


class SiloTransferRequestHandler(BaseHTTPRequestHandler):
    server: SiloTransferHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)
        limit = self._parse_limit(qs)

        if path == "/healthz":
            self._send_json(HTTPStatus.OK, self.server.coordinator.health())
            return
        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"ok": True, "routes": list(API_ROUTES)})
            return
        if path == "/api/v1/silos":
            policy = self.server.coordinator.wal.get_active_policy()
            self._send_json(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "policy_version": policy.version,
                    "silos": self.server.coordinator.list_silos_with_limits(),
                },
            )
            return
        if path == "/api/v1/policies":
            active = self.server.coordinator.wal.get_active_policy()
            policies = [p.to_dict() for p in self.server.coordinator.wal.list_policies()]
            self._send_json(
                HTTPStatus.OK,
                {"ok": True, "active_version": active.version, "policies": policies},
            )
            return
        if path == "/api/v1/sessions":
            sessions = [s.to_dict() for s in self.server.coordinator.ingestor.list_sessions()]
            self._send_json(HTTPStatus.OK, {"ok": True, "sessions": sessions})
            return
        if path == "/api/v1/dispatches":
            session_filter = qs.get("session_id", [""])[0].strip() or None
            shift_filter = qs.get("shift_name", [""])[0].strip() or None
            items = self.server.coordinator.list_dispatches(
                limit=limit,
                session_id=session_filter,
                shift_name=shift_filter,
            )
            self._send_json(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "count": len(items),
                    "dispatches": items,
                    "filters": {"session_id": session_filter, "shift_name": shift_filter},
                },
            )
            return
        if path == "/api/v1/quarantine":
            session_filter = qs.get("session_id", [""])[0].strip() or None
            items = self.server.coordinator.list_quarantine(limit=limit, session_id=session_filter)
            self._send_json(HTTPStatus.OK, {"ok": True, "count": len(items), "quarantine": items})
            return

        parts = [seg for seg in path.split("/") if seg]
        # /api/v1/sessions/{session_id}/receipts
        if len(parts) == 5 and parts[:3] == ["api", "v1", "sessions"] and parts[4] == "receipts":
            payload = self.server.coordinator.list_session_receipts(parts[3], limit=limit)
            self._send_json(HTTPStatus.OK, {"ok": True, **payload})
            return
        # /api/v1/shifts/{shift_name}/receipts
        if (
            len(parts) == 5
            and parts[:2] == ["api", "v1"]
            and parts[2] == "shifts"
            and parts[4] == "receipts"
        ):
            payload = self.server.coordinator.list_shift_receipts(parts[3], limit=limit)
            self._send_json(HTTPStatus.OK, {"ok": True, **payload})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown route: {path}"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            body = self._read_json_body()
        except ValueError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            return

        if path == "/api/v1/sessions":
            self._handle_open_session(body)
            return
        if path == "/api/v1/policies":
            self._handle_publish_policy(body)
            return
        if path == "/api/v1/policies/rollback":
            self._handle_rollback_policy(body)
            return

        parts = [seg for seg in path.split("/") if seg]
        # /api/v1/sessions/{session_id}/receipts/claim
        if (
            len(parts) == 6
            and parts[:3] == ["api", "v1", "sessions"]
            and parts[4] == "receipts"
            and parts[5] == "claim"
        ):
            self._handle_claim_receipts(parts[3], body)
            return

        if len(parts) == 5 and parts[:3] == ["api", "v1", "sessions"]:
            session_id = parts[3]
            action = parts[4]
            if action == "feed":
                self._handle_feed(session_id, body)
                return
            if action == "flush":
                self._handle_flush(session_id)
                return
            if action == "rebind":
                self._handle_rebind(session_id)
                return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown route: {path}"})

    def _handle_claim_receipts(self, session_id: str, body: dict[str, Any]) -> None:
        raw_ids = body.get("dispatch_ids")
        dispatch_ids = None
        if raw_ids is not None:
            if not isinstance(raw_ids, list) or not all(isinstance(item, str) for item in raw_ids):
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"ok": False, "error": "dispatch_ids must be a list of strings"},
                )
                return
            dispatch_ids = raw_ids
        result = self.server.coordinator.claim_receipts(session_id, dispatch_ids)
        self._send_json(HTTPStatus.OK, result)

    def _handle_open_session(self, body: dict[str, Any]) -> None:
        session_id = str(body.get("session_id", "")).strip()
        if not session_id:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "session_id is required"})
            return
        shift_name = str(body.get("shift_name", "SHIFT-A")).strip() or "SHIFT-A"
        max_buf = body.get("max_buffer_bytes")
        max_buf_int = int(max_buf) if max_buf is not None else None
        snap = self.server.coordinator.open_session(
            session_id,
            shift_name=shift_name,
            max_buffer_bytes=max_buf_int,
        )
        self._send_json(HTTPStatus.CREATED, {"ok": True, "session": snap.to_dict()})

    def _handle_rebind(self, session_id: str) -> None:
        try:
            snap, revoked = self.server.coordinator.rebind_session(session_id)
        except SessionNotOpenError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
            return
        self._send_json(
            HTTPStatus.OK,
            {
                "ok": True,
                "session": snap.to_dict(),
                "revoked_frames": [t.to_dict() for t in revoked],
            },
        )

    def _handle_feed(self, session_id: str, body: dict[str, Any]) -> None:
        raw_bytes: bytes
        if "chunk_b64" in body:
            try:
                raw_bytes = base64.b64decode(str(body["chunk_b64"]), validate=True)
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": f"Invalid base64: {exc}"})
                return
        elif "text" in body:
            raw_bytes = str(body["text"]).encode("utf-8")
        else:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"ok": False, "error": "Provide 'text' or 'chunk_b64' in feed payload"},
            )
            return

        auto_open = bool(body.get("auto_open", False))
        try:
            result = self.server.coordinator.feed_bytes(session_id, raw_bytes, auto_open=auto_open)
        except (KeyError, SessionNotOpenError) as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
            return
        except BackpressureLimitError as exc:
            self._send_json(
                HTTPStatus.TOO_MANY_REQUESTS,
                {"ok": False, "code": exc.code, "error": str(exc)},
            )
            return
        self._send_json(HTTPStatus.OK, {"ok": True, "result": result.to_dict()})

    def _handle_flush(self, session_id: str) -> None:
        try:
            result = self.server.coordinator.flush_session(session_id)
        except (KeyError, SessionNotOpenError) as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
            return
        self._send_json(HTTPStatus.OK, {"ok": True, "result": result.to_dict()})

    def _handle_publish_policy(self, body: dict[str, Any]) -> None:
        current = self.server.coordinator.wal.get_active_policy()
        margin = float(body.get("overload_margin_pct", current.overload_margin_pct))
        max_single = float(body.get("max_single_transfer_tons", current.max_single_transfer_tons))
        conveyors = body.get("allowed_conveyors", list(current.allowed_conveyors))
        mix_pairs = body.get("forbidden_mix_pairs", [list(p) for p in current.forbidden_mix_pairs])
        note = str(body.get("note", "API policy update"))
        new_policy, revoked = self.server.coordinator.publish_policy(
            overload_margin_pct=margin,
            max_single_transfer_tons=max_single,
            allowed_conveyors=conveyors,
            forbidden_mix_pairs=mix_pairs,
            note=note,
        )
        self._send_json(
            HTTPStatus.CREATED,
            {
                "ok": True,
                "policy": new_policy.to_dict(),
                "revoked_frames": [t.to_dict() for t in revoked],
            },
        )

    def _handle_rollback_policy(self, body: dict[str, Any]) -> None:
        if "target_version" not in body:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "target_version is required"})
            return
        try:
            target = int(body["target_version"])
            restored, revoked = self.server.coordinator.rollback_policy(target)
        except (ValueError, PolicyVersionConflictError) as exc:
            self._send_json(HTTPStatus.CONFLICT, {"ok": False, "error": str(exc)})
            return
        self._send_json(
            HTTPStatus.OK,
            {
                "ok": True,
                "policy": restored.to_dict(),
                "revoked_frames": [t.to_dict() for t in revoked],
            },
        )

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        if length > 2 * 1024 * 1024:
            raise ValueError("Request body exceeds 2MB limit")
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return data

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    @staticmethod
    def _parse_limit(qs: dict[str, list[str]]) -> int:
        raw = qs.get("limit", ["100"])[0]
        try:
            return max(1, min(1000, int(raw)))
        except ValueError:
            return 100


def create_http_server(
    host: str,
    port: int,
    coordinator: SiloTransferCoordinator,
) -> SiloTransferHttpServer:
    return SiloTransferHttpServer((host, int(port)), coordinator)
