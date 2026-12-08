"""Task requirement tests: idempotent retry at safety line, payload-fingerprint isolation,
policy-switch reconciliation / receipt ownership adjudication, split-vs-whole parity, and
multi-shift concurrency conservation."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from silo_transfer_fsm.cli import main as cli_main
from silo_transfer_fsm.coordinator import FALLBACK_DEFAULTS, SiloTransferCoordinator
from silo_transfer_fsm.http_api import create_http_server


def transfer_frame(
    order_id: str,
    idem: str,
    tons: str = "100.00",
    *,
    payload: str | None = "",
    src: str = "S-01",
    dst: str = "S-02",
    grain: str = "优质白小麦",
    policy_ver: str = "1",
    conveyor: str = "BELT-01",
) -> bytes:
    payload_block = f"PAYLOAD{{{payload}}}\n" if payload is not None else ""
    return (
        f"BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID={order_id}\n"
        f"IDEMPOTENCY_KEY={idem}\nCONVEYOR={conveyor}\n"
        f"SRC_SILO={src}\nDST_SILO={dst}\nGRAIN_TYPE=\"{grain}\"\n"
        f"TONNAGE={tons}\nPOLICY_VER={policy_ver}\n"
        f"{payload_block}END_TRANSFER\n"
    ).encode("utf-8")


def normalized_events(result) -> list[tuple]:
    """Projection stable across chunk plans and fresh databases (no generated ids/timestamps)."""
    events: list[tuple] = []
    for outcome in result.outcomes:
        if outcome.dispatch is not None:
            events.append(
                (
                    "dispatch",
                    outcome.order_id,
                    outcome.decision.value,
                    outcome.dispatch.status.value,
                    json.dumps(outcome.dispatch.payload, ensure_ascii=False, sort_keys=True),
                )
            )
        if outcome.quarantine_ticket is not None:
            events.append(
                ("quarantine", outcome.order_id, outcome.quarantine_ticket.reason_code)
            )
    return events


class TestIdempotentRetryAtSafetyLine(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.coord = SiloTransferCoordinator(
            Path(self._tmp.name) / "req.db", config=FALLBACK_DEFAULTS
        )
        self.coord.open_session("shift-retry", shift_name="DAY-SHIFT")

    def tearDown(self) -> None:
        self.coord.close()
        self._tmp.cleanup()

    def test_retry_after_target_reaches_safety_line_returns_original_receipt(self) -> None:
        # S-02 starts at 1800t; safe line under v1 margin 5% is 4750t. 1800+2950 == 4750.
        first = self.coord.feed_bytes(
            "shift-retry",
            transfer_frame("ORD-SAFE", "idem-safe", "2,950.00", payload='moisture=12.4'),
        )
        self.assertEqual(len(first.dispatches), 1)
        original = first.dispatches[0]
        self.assertEqual(original["status"], "COMMITTED")
        self.assertEqual(original["session_id"], "shift-retry")
        self.assertEqual(original["shift_name"], "DAY-SHIFT")
        dst = self.coord.wal.get_silo("S-02")
        src = self.coord.wal.get_silo("S-01")
        assert dst is not None and src is not None
        self.assertAlmostEqual(dst.current_tons, 4750.0, places=3)
        self.assertAlmostEqual(src.current_tons, 250.0, places=3)

        # The target is now exactly at the safety line: a naive re-validation would raise
        # CAPACITY_OVERLOAD, but the identical original-order retry must replay the receipt.
        retry = self.coord.feed_bytes(
            "shift-retry",
            transfer_frame("ORD-SAFE", "idem-safe", "2,950.00", payload='moisture=12.4'),
        )
        self.assertEqual(len(retry.dispatches), 1)
        replay = retry.dispatches[0]
        self.assertEqual(replay["dispatch_id"], original["dispatch_id"])
        self.assertEqual(replay["status"], "IDEMPOTENT_REPLAY")
        self.assertEqual(
            [o.decision.value for o in retry.outcomes], ["IDEMPOTENT_REPLAY"]
        )

        dst2 = self.coord.wal.get_silo("S-02")
        src2 = self.coord.wal.get_silo("S-01")
        assert dst2 is not None and src2 is not None
        self.assertAlmostEqual(dst2.current_tons, 4750.0, places=3)
        self.assertAlmostEqual(src2.current_tons, 250.0, places=3)
        # Exactly one ledger row for the order; no duplicate material deduction.
        ledger = self.coord.list_dispatches(limit=1000)
        self.assertEqual(len(ledger), 1)
        self.assertEqual(ledger[0]["dispatch_id"], original["dispatch_id"])

    def test_retry_in_single_byte_chunks_also_returns_original_receipt(self) -> None:
        frame = transfer_frame("ORD-BYTE", "idem-byte", "100.00", payload='seq=1')
        first = self.coord.feed_bytes("shift-retry", frame)
        original_id = first.dispatches[0]["dispatch_id"]

        retry_frame = transfer_frame("ORD-BYTE", "idem-byte", "100.00", payload='seq=1')
        result = None
        for byte in retry_frame:
            result = self.coord.feed_bytes("shift-retry", bytes([byte]))
        assert result is not None
        self.assertEqual(len(result.dispatches), 1)
        self.assertEqual(result.dispatches[0]["dispatch_id"], original_id)
        self.assertEqual(result.dispatches[0]["status"], "IDEMPOTENT_REPLAY")
        self.assertAlmostEqual(self.coord.wal.get_silo("S-02").current_tons, 1900.0, places=3)

    def test_same_order_changed_payload_is_isolated_regardless_of_idem_key(self) -> None:
        first = self.coord.feed_bytes(
            "shift-retry",
            transfer_frame("ORD-CFG", "idem-cfg", "100.00", payload='gate=["V-1"]'),
        )
        self.assertEqual(len(first.dispatches), 1)
        before = self.coord.list_dispatches(limit=1000)
        tons_before = self.coord.wal.get_silo("S-02").current_tons

        # Same idempotency key, altered gate payload -> IDEMPOTENCY_CONFLICT quarantine.
        changed_same_key = self.coord.feed_bytes(
            "shift-retry",
            transfer_frame("ORD-CFG", "idem-cfg", "100.00", payload='gate=["V-9"]'),
        )
        self.assertEqual(len(changed_same_key.dispatches), 0)
        self.assertEqual(changed_same_key.quarantined[0]["reason_code"], "IDEMPOTENCY_CONFLICT")

        # Same ORDER_ID but a fresh idempotency key and altered payload is also isolated.
        changed_new_key = self.coord.feed_bytes(
            "shift-retry",
            transfer_frame("ORD-CFG", "idem-cfg-2", "100.00", payload='gate=["V-7"]'),
        )
        self.assertEqual(len(changed_new_key.dispatches), 0)
        self.assertEqual(changed_new_key.quarantined[0]["reason_code"], "IDEMPOTENCY_CONFLICT")

        after = self.coord.list_dispatches(limit=1000)
        self.assertEqual(len(after), len(before))
        self.assertEqual(
            [q["reason_code"] for q in self.coord.list_quarantine(limit=100)],
            ["IDEMPOTENCY_CONFLICT", "IDEMPOTENCY_CONFLICT"],
        )
        self.assertAlmostEqual(self.coord.wal.get_silo("S-02").current_tons, tons_before, places=3)


class TestSplitWholeParityForAdjudication(unittest.TestCase):
    def _run_plan(self, raw: bytes, chunk_sizes: list[int], db_name: str) -> list[tuple]:
        tmp = tempfile.TemporaryDirectory()
        try:
            coord = SiloTransferCoordinator(Path(tmp.name) / db_name, config=FALLBACK_DEFAULTS)
            coord.open_session("split-s", shift_name="SPLIT-SHIFT")
            events: list[tuple] = []
            pos = idx = 0
            while pos < len(raw):
                step = chunk_sizes[idx % len(chunk_sizes)]
                result = coord.feed_bytes("split-s", raw[pos : pos + step])
                events.extend(normalized_events(result))
                pos += step
                idx += 1
            flush = coord.flush_session("split-s")
            events.extend(normalized_events(flush))
            coord.close()
            return events
        finally:
            tmp.cleanup()

    def test_commit_replay_and_payload_conflict_identical_across_splits(self) -> None:
        raw = (
            transfer_frame("ORD-PARITY", "idem-parity", "120.00", payload='moisture=12.4, gate=["V-1"]')
            + transfer_frame("ORD-PARITY", "idem-parity", "120.00", payload='moisture=12.4, gate=["V-1"]')
            + transfer_frame("ORD-PARITY", "idem-parity", "120.00", payload='moisture=13.1, gate=["V-2"]')
        )
        whole = self._run_plan(raw, [len(raw)], "whole.db")
        bytewise = self._run_plan(raw, [1], "byte.db")
        randomish = self._run_plan(raw, [1, 3, 7, 17, 2, 11], "rand.db")
        expected = [
            ("dispatch", "ORD-PARITY", "COMMITTED", "COMMITTED",
             json.dumps({"gate": ["V-1"], "moisture": 12.4}, ensure_ascii=False, sort_keys=True)),
            ("dispatch", "ORD-PARITY", "IDEMPOTENT_REPLAY", "IDEMPOTENT_REPLAY",
             json.dumps({"gate": ["V-1"], "moisture": 12.4}, ensure_ascii=False, sort_keys=True)),
            ("quarantine", "ORD-PARITY", "IDEMPOTENCY_CONFLICT"),
        ]
        self.assertEqual(whole, expected)
        self.assertEqual(bytewise, expected)
        self.assertEqual(randomish, expected)


class TestPolicySwitchReconciliationAndClaims(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.coord = SiloTransferCoordinator(
            Path(self._tmp.name) / "policy.db", config=FALLBACK_DEFAULTS
        )
        self.coord.open_session("s-day", shift_name="DAY-SHIFT")
        self.coord.open_session("s-night", shift_name="NIGHT-SHIFT")

    def tearDown(self) -> None:
        self.coord.close()
        self._tmp.cleanup()

    def test_old_shift_reconciles_but_stale_session_cannot_commit_new_orders(self) -> None:
        day = self.coord.feed_bytes(
            "s-day", transfer_frame("DAY-1", "idem-day-1", "100.00", payload='shift=day')
        )
        night = self.coord.feed_bytes(
            "s-night", transfer_frame(
                "NIGHT-1", "idem-night-1", "100.00", payload='shift=night',
                src="S-02", dst="S-01",
            )
        )
        day_id = day.dispatches[0]["dispatch_id"]
        night_id = night.dispatches[0]["dispatch_id"]
        self.assertNotEqual(day_id, night_id)

        current = self.coord.wal.get_active_policy()
        self.coord.publish_policy(
            overload_margin_pct=current.overload_margin_pct,
            max_single_transfer_tons=current.max_single_transfer_tons,
            allowed_conveyors=list(current.allowed_conveyors),
            forbidden_mix_pairs=[list(p) for p in current.forbidden_mix_pairs],
            note="rule switch v2",
        )
        self.assertEqual(self.coord.wal.get_active_policy().version, 2)

        # Old sessions still bound to v1 must not effect new orders under the new rules.
        stale_day = self.coord.feed_bytes(
            "s-day", transfer_frame("DAY-NEW", "idem-day-new", "50.00", payload='v=old')
        )
        stale_night = self.coord.feed_bytes(
            "s-night",
            transfer_frame("NIGHT-NEW", "idem-night-new", "50.00", payload='v=old', src="S-02", dst="S-01"),
        )
        self.assertEqual(len(stale_day.dispatches), 0)
        self.assertEqual(stale_day.quarantined[0]["reason_code"], "POLICY_VERSION_STALE")
        self.assertEqual(len(stale_night.dispatches), 0)
        self.assertEqual(stale_night.quarantined[0]["reason_code"], "POLICY_VERSION_STALE")

        # The ledger remains the reconciliation source for the old shift.
        all_ledger = self.coord.list_dispatches(limit=1000)
        self.assertEqual({d["order_id"] for d in all_ledger}, {"DAY-1", "NIGHT-1"})

        day_receipts = self.coord.list_session_receipts("s-day")
        self.assertEqual(day_receipts["count"], 1)
        self.assertEqual(day_receipts["receipts"][0]["dispatch_id"], day_id)
        self.assertEqual(day_receipts["receipts"][0]["shift_name"], "DAY-SHIFT")

        night_receipts = self.coord.list_session_receipts("s-night")
        self.assertEqual([r["dispatch_id"] for r in night_receipts["receipts"]], [night_id])

        day_shift = self.coord.list_shift_receipts("DAY-SHIFT")
        self.assertEqual([r["order_id"] for r in day_shift["receipts"]], ["DAY-1"])
        night_shift = self.coord.list_shift_receipts("NIGHT-SHIFT")
        self.assertEqual([r["order_id"] for r in night_shift["receipts"]], ["NIGHT-1"])

        # System adjudicates claims: the night session cannot collect the day receipt.
        denied = self.coord.claim_receipts("s-night", dispatch_ids=[day_id])
        self.assertEqual(denied["claimed_count"], 0)
        self.assertEqual(denied["denied_count"], 1)
        self.assertEqual(denied["denied"][0]["reason"], "RECEIPT_OWNED_BY_OTHER_SESSION")

        day_claim = self.coord.claim_receipts("s-day", dispatch_ids=[day_id])
        self.assertEqual(day_claim["claimed_count"], 1)
        self.assertEqual(day_claim["denied_count"], 0)

        # After explicit rebind to the active policy the session may commit new orders
        # whose frame policy version matches the new active version.
        snap, _revoked = self.coord.rebind_session("s-day")
        self.assertEqual(snap.bound_policy_version, 2)
        rebound = self.coord.feed_bytes(
            "s-day",
            transfer_frame(
                "DAY-2", "idem-day-2", "50.00", payload='v=new',
                src="S-06", dst="S-04", grain="粳稻谷", policy_ver="2",
            ),
        )
        self.assertEqual(len(rebound.dispatches), 1, rebound.quarantined)
        self.assertEqual(rebound.dispatches[0]["order_id"], "DAY-2")


class TestHttpReceiptAdjudicationAndPolicySwitch(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.coord = SiloTransferCoordinator(
            Path(self._tmp.name) / "http_req.db", config=FALLBACK_DEFAULTS
        )
        self.server = create_http_server("127.0.0.1", 0, self.coord)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3.0)
        self.coord.close()
        self._tmp.cleanup()

    def _req(self, method: str, path: str, body: dict | None = None):
        url = f"http://127.0.0.1:{self.port}{path}"
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_http_receipt_routes_adjudicate_ownership_and_stale_session_rejected(self) -> None:
        st, opened_day = self._req("POST", "/api/v1/sessions", {"session_id": "h-day", "shift_name": "DAY"})
        self.assertEqual(st, 201)
        self.assertEqual(opened_day["session"]["bound_policy_version"], 1)
        st, opened_night = self._req("POST", "/api/v1/sessions", {"session_id": "h-night", "shift_name": "NIGHT"})
        self.assertEqual(st, 201)

        day_frame = transfer_frame("H-DAY", "h-idem-day", "80.00", payload='a=1').decode()
        night_frame = transfer_frame(
            "H-NIGHT", "h-idem-night", "80.00", payload='a=2', src="S-02", dst="S-01"
        ).decode()
        st, day_res = self._req("POST", "/api/v1/sessions/h-day/feed", {"text": day_frame})
        self.assertEqual(st, 200)
        self.assertEqual(len(day_res["result"]["dispatches"]), 1)
        day_id = day_res["result"]["dispatches"][0]["dispatch_id"]

        st, night_res = self._req("POST", "/api/v1/sessions/h-night/feed", {"text": night_frame})
        self.assertEqual(st, 200)
        night_id = night_res["result"]["dispatches"][0]["dispatch_id"]

        st, receipts = self._req("GET", "/api/v1/sessions/h-day/receipts")
        self.assertEqual(st, 200)
        self.assertEqual(receipts["count"], 1)
        self.assertEqual(receipts["receipts"][0]["dispatch_id"], day_id)

        st, night_receipts = self._req("GET", "/api/v1/sessions/h-night/receipts")
        self.assertEqual([r["dispatch_id"] for r in night_receipts["receipts"]], [night_id])

        st, shift_rec = self._req("GET", "/api/v1/shifts/DAY/receipts")
        self.assertEqual(st, 200)
        self.assertEqual([r["order_id"] for r in shift_rec["receipts"]], ["H-DAY"])

        st, filtered = self._req("GET", "/api/v1/dispatches?session_id=h-day")
        self.assertEqual(st, 200)
        self.assertEqual({d["session_id"] for d in filtered["dispatches"]}, {"h-day"})

        st, claim = self._req(
            "POST", "/api/v1/sessions/h-night/receipts/claim", {"dispatch_ids": [day_id]}
        )
        self.assertEqual(st, 200)
        self.assertEqual(claim["claimed_count"], 0)
        self.assertEqual(claim["denied"][0]["reason"], "RECEIPT_OWNED_BY_OTHER_SESSION")

        st, own_claim = self._req(
            "POST", "/api/v1/sessions/h-day/receipts/claim", {"dispatch_ids": [day_id]}
        )
        self.assertEqual(st, 200)
        self.assertEqual(own_claim["claimed_count"], 1)

        # Rule switch: the old h-day session must not commit new orders.
        st, _ = self._req("POST", "/api/v1/policies", {"note": "http v2"})
        self.assertEqual(st, 201)
        stale_frame = transfer_frame("H-DAY-NEW", "h-idem-day-new", "40.00").decode()
        st, stale = self._req("POST", "/api/v1/sessions/h-day/feed", {"text": stale_frame})
        self.assertEqual(st, 200)
        self.assertEqual(stale["result"]["dispatches"], [])
        self.assertEqual(
            stale["result"]["quarantined"][0]["reason_code"], "POLICY_VERSION_STALE"
        )

        # The ledger still serves reconciliation after the switch.
        st, ledger = self._req("GET", "/api/v1/dispatches?limit=100")
        self.assertEqual(st, 200)
        self.assertGreaterEqual(ledger["count"], 2)


class TestConcurrentShiftsConservation(unittest.TestCase):
    def test_eight_shifts_concurrent_feeds_commit_without_loss_or_double_deduction(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        try:
            coord = SiloTransferCoordinator(Path(tmp.name) / "conc.db", config=FALLBACK_DEFAULTS)
            workers, per_worker = 8, 40
            before_total = sum(s.current_tons for s in coord.wal.list_silos())
            errors: list[str] = []
            barrier = threading.Barrier(workers + 1)

            def worker(w: int) -> None:
                sid = f"conc-{w}"
                coord.open_session(sid, shift_name=f"CONC-{w}")
                barrier.wait()
                for j in range(per_worker):
                    idx = w * per_worker + j
                    if idx % 3 == 0:
                        frame = (
                            f"BEGIN_TRANSFER\nCMD=QUERY_LEVEL\nORDER_ID=CQ-{idx}\n"
                            f"SILO_ID=S-01\nEND_TRANSFER\n"
                        ).encode()
                    else:
                        src = "S-01" if idx % 2 == 0 else "S-02"
                        dst = "S-02" if src == "S-01" else "S-01"
                        frame = transfer_frame(
                            f"CO-{idx}", f"cidem-{idx}", "12.50",
                            payload=f"seq={idx}", src=src, dst=dst,
                        )
                    try:
                        coord.feed_bytes(sid, frame)
                    except Exception as exc:  # noqa: BLE001
                        errors.append(f"{sid}: {type(exc).__name__}: {exc}")

            threads = [threading.Thread(target=worker, args=(w,)) for w in range(workers)]
            for t in threads:
                t.start()
            barrier.wait()
            for t in threads:
                t.join()

            self.assertEqual(errors, [])
            after_total = sum(s.current_tons for s in coord.wal.list_silos())
            self.assertAlmostEqual(before_total, after_total, places=3)

            action_frames = sum(
                1 for i in range(workers * per_worker) if i % 3 != 0
            )
            ledger = coord.list_dispatches(limit=10000)
            self.assertEqual(len(ledger), action_frames)
            reasons = {q["reason_code"] for q in coord.list_quarantine(limit=10000)}
            self.assertNotIn("IDEMPOTENCY_CONFLICT", reasons)
            self.assertNotIn("OPTIMISTIC_LOCK_CONFLICT", reasons)
            coord.close()
        finally:
            tmp.cleanup()


class TestBenchConcurrentCli(unittest.TestCase):
    def test_bench_concurrent_subcommand_reports_metrics(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        try:
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli_main(
                    [
                        "bench-concurrent",
                        "--workers", "2",
                        "--per-worker", "30",
                        "--chunk", "whole",
                        "--data-dir", tmp.name,
                    ]
                )
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue())
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["total_frames"], 60)
            self.assertEqual(payload["errors"], [])
            self.assertGreater(payload["throughput_frames_per_sec"], 50.0)
            self.assertGreater(payload["p95_frame_latency_ms"], 0.0)
            self.assertGreater(payload["peak_rss_kb"], 0)

            # Direct function call also returns the structured metric payload.
            from silo_transfer_fsm.cli import run_bench_concurrent

            result = run_bench_concurrent(2, 30, "whole", Path(tmp.name))
            self.assertTrue(result["ok"])
            self.assertEqual(result["total_frames"], 60)
            self.assertEqual(result["errors"], [])
            self.assertGreater(result["throughput_frames_per_sec"], 50.0)
            self.assertGreater(result["p95_frame_latency_ms"], 0.0)
            self.assertGreater(result["peak_rss_kb"], 0)
        finally:
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main()
