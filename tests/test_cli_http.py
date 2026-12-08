"""Integration tests for CLI subcommands (demo/bench/fuzz) and live ThreadingHTTPServer API."""

from __future__ import annotations

import base64
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from silo_transfer_fsm.cli import main as cli_main
from silo_transfer_fsm.coordinator import SiloTransferCoordinator
from silo_transfer_fsm.http_api import create_http_server


class TestCliAndHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._data_dir = Path(self._tmp.name)
        self._coord = SiloTransferCoordinator(self._data_dir / "http_test.db")
        self._server = create_http_server("127.0.0.1", 0, self._coord)
        self._port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=3.0)
        self._coord.close()
        self._tmp.cleanup()

    def _req(self, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
        url = f"http://127.0.0.1:{self._port}{path}"
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_cli_demo_returns_ok_json_and_updates_silos(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["demo", "--data-dir", str(self._data_dir)])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["bom_stripped"], 1)
        self.assertGreaterEqual(payload["early_queries_emitted"], 1)
        self.assertGreaterEqual(payload["dispatches_processed"], 2)
        self.assertGreaterEqual(payload["quarantined_events"], 3)

    def test_cli_bench_measures_throughput_p95_and_memory(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "120", "--data-dir", str(self._data_dir)])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["items"], 120)
        self.assertGreater(payload["throughput_frames_per_sec"], 50.0)
        self.assertGreater(payload["peak_memory_kb"], 0.0)
        self.assertLess(payload["elapsed_seconds"], 5.0)

    def test_cli_fuzz_verifies_three_way_chunk_invariance(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["fuzz", "--seed", "77", "--iterations", "15", "--data-dir", str(self._data_dir)])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["ok"])
        self.assertTrue(payload["invariance_verified"])
        self.assertEqual(payload["random_split_matches"], 15)
        self.assertGreaterEqual(payload["recovered_dispatches"], 2)
        self.assertIn("GRAIN_MIX_FORBIDDEN", payload["quarantine_reasons"])
        self.assertIn("LEX_NESTING_OVERFLOW", payload["quarantine_reasons"])
        self.assertIn("FSM_TRUNCATED_EOF", payload["quarantine_reasons"])

    def test_http_healthz_routes_and_silo_listing(self) -> None:
        st_h, health = self._req("GET", "/healthz")
        self.assertEqual(st_h, 200)
        self.assertTrue(health["ok"])
        self.assertEqual(health["active_policy_version"], 1)

        st_r, routes = self._req("GET", "/routes")
        self.assertEqual(st_r, 200)
        paths = {r["path"] for r in routes["routes"]}
        self.assertIn("/api/v1/silos", paths)
        self.assertIn("/api/v1/policies", paths)

        st_s, silos = self._req("GET", "/api/v1/silos")
        self.assertEqual(st_s, 200)
        self.assertEqual(len(silos["silos"]), 6)

    def test_http_streaming_feed_arbitrary_split_and_early_query(self) -> None:
        st_open, opened = self._req("POST", "/api/v1/sessions", {"session_id": "http-s1", "shift_name": "SHIFT-1"})
        self.assertEqual(st_open, 201)
        self.assertEqual(opened["session"]["bound_policy_version"], 1)

        raw = (
            b"\xef\xbb\xbfBEGIN_TRANSFER\nCMD=QUERY_LEVEL\nORDER_ID=HQ-1\nSILO_ID=S-01\nEND_TRANSFER\n"
            + (
                "BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=HT-1\nIDEMPOTENCY_KEY=h-k1\n"
                'CONVEYOR=BELT-01\nSRC_SILO=S-01\nDST_SILO=S-02\nGRAIN_TYPE="优质白小麦🌾"\n'
                "TONNAGE=450.50\nPOLICY_VER=1\nEND_TRANSFER\n"
            ).encode("utf-8")
        )
        # Split directly in the middle of the BOM and Chinese grain name
        mid = len(raw) // 2
        part1 = base64.b64encode(raw[:mid]).decode("ascii")
        part2 = base64.b64encode(raw[mid:]).decode("ascii")

        st1, res1 = self._req("POST", "/api/v1/sessions/http-s1/feed", {"chunk_b64": part1})
        self.assertEqual(st1, 200)
        self.assertEqual(len(res1["result"]["early_queries"]), 1)
        self.assertEqual(len(res1["result"]["dispatches"]), 0)

        st2, res2 = self._req("POST", "/api/v1/sessions/http-s1/feed", {"chunk_b64": part2})
        self.assertEqual(st2, 200)
        self.assertEqual(len(res2["result"]["dispatches"]), 1)

        st_d, ledger = self._req("GET", "/api/v1/dispatches")
        self.assertEqual(st_d, 200)
        self.assertEqual(ledger["count"], 1)

    def test_http_policy_upgrade_revokes_uncommitted_and_rollback_restores(self) -> None:
        self._req("POST", "/api/v1/sessions", {"session_id": "http-pol", "shift_name": "SHIFT-P"})
        self._req(
            "POST",
            "/api/v1/sessions/http-pol/feed",
            {"text": "BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=INFLIGHT-P\nSRC_SILO=S-01\n"},
        )
        st_up, up = self._req(
            "POST",
            "/api/v1/policies",
            {"overload_margin_pct": 9.0, "max_single_transfer_tons": 2200.0, "note": "v2"},
        )
        self.assertEqual(st_up, 201)
        self.assertEqual(up["policy"]["version"], 2)
        self.assertEqual(len(up["revoked_frames"]), 1)
        self.assertEqual(up["revoked_frames"][0]["reason_code"], "STALE_POLICY_REVOKED")

        st_rb, rb = self._req("POST", "/api/v1/policies/rollback", {"target_version": 1})
        self.assertEqual(st_rb, 200)
        self.assertEqual(rb["policy"]["version"], 1)

    def test_http_flush_quarantines_truncated_frame_and_backpressure_returns_429(self) -> None:
        self._req(
            "POST",
            "/api/v1/sessions",
            {"session_id": "http-cap", "shift_name": "CAP", "max_buffer_bytes": 64},
        )
        st_over, over = self._req("POST", "/api/v1/sessions/http-cap/feed", {"text": "X" * 128})
        self.assertEqual(st_over, 429)
        self.assertEqual(over["code"], "BUFFER_OVERFLOW")

        self._req("POST", "/api/v1/sessions/http-cap/feed", {"text": "BEGIN_TRANSFER\nCMD=STOP_CONVEYOR\n"})
        st_fl, fl = self._req("POST", "/api/v1/sessions/http-cap/flush", {})
        self.assertEqual(st_fl, 200)
        self.assertEqual(fl["result"]["quarantined"][0]["reason_code"], "FSM_TRUNCATED_EOF")

        st_q, qlog = self._req("GET", "/api/v1/quarantine")
        self.assertEqual(st_q, 200)
        reasons = {row["reason_code"] for row in qlog["quarantine"]}
        self.assertIn("BUFFER_OVERFLOW", reasons)
        self.assertIn("FSM_TRUNCATED_EOF", reasons)
