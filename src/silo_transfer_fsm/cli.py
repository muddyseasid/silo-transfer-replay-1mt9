"""CLI entrypoint for demo, bench, fuzz, and serve subcommands."""

from __future__ import annotations

import argparse
import json
import os
import random
import resource
import sys
import tempfile
import threading
import time
import tracemalloc
from pathlib import Path
from typing import Any

from silo_transfer_fsm.coordinator import SiloTransferCoordinator
from silo_transfer_fsm.http_api import create_http_server


def default_data_dir() -> Path:
    env_dir = os.environ.get("DATA_DIR")
    if env_dir:
        return Path(env_dir)
    return Path(tempfile.gettempdir()) / "silo_transfer_fsm"


def _build_demo_stream_bytes() -> bytes:
    script = (
        "\ufeffBEGIN_TRANSFER\r\n"
        "CMD=QUERY_LEVEL\r\n"
        "ORDER_ID=QRY-DEMO-01\r\n"
        "SILO_ID=S-01\r\n"
        "END_TRANSFER\r\n"
        "BEGIN_TRANSFER\n"
        "CMD=TRANSFER_GRAIN\n"
        "ORDER_ID=TRF-DEMO-01\n"
        "IDEMPOTENCY_KEY=idem-demo-01\n"
        "CONVEYOR=BELT-01\n"
        "SRC_SILO=S-01\n"
        "DST_SILO=S-02\n"
        'GRAIN_TYPE="优质白小麦🌾"\n'
        "TONNAGE=1,150.50\n"
        "POLICY_VER=1\n"
        "PAYLOAD{\n"
        '  route_chain={elevator="ELEV-N1", gate_valves=["V-101","V-102"], dust_suppressor=true},\n'
        "  moisture_pct=12.4,\n"
        '  operator_note="东区一号仓倒仓至二号仓\\n含水率复核"\n'
        "}\n"
        "END_TRANSFER\n"
        # Exact original-order retry (same gate payload including dust_suppressor):
        # must return the original receipt and never deduct again, even though S-02
        # has already absorbed the first transfer.
        "BEGIN_TRANSFER\n"
        "CMD=TRANSFER_GRAIN\n"
        "ORDER_ID=TRF-DEMO-01\n"
        "IDEMPOTENCY_KEY=idem-demo-01\n"
        "CONVEYOR=BELT-01\n"
        "SRC_SILO=S-01\n"
        "DST_SILO=S-02\n"
        'GRAIN_TYPE="优质白小麦🌾"\n'
        "TONNAGE=1,150.50\n"
        "POLICY_VER=1\n"
        "PAYLOAD{\n"
        '  route_chain={elevator="ELEV-N1", gate_valves=["V-101","V-102"], dust_suppressor=true},\n'
        "  moisture_pct=12.4,\n"
        '  operator_note="东区一号仓倒仓至二号仓\\n含水率复核"\n'
        "}\n"
        "END_TRANSFER\n"
        # Same order number and idempotency key but a CHANGED gate payload: isolate.
        "BEGIN_TRANSFER\n"
        "CMD=TRANSFER_GRAIN\n"
        "ORDER_ID=TRF-DEMO-01\n"
        "IDEMPOTENCY_KEY=idem-demo-01\n"
        "CONVEYOR=BELT-01\n"
        "SRC_SILO=S-01\n"
        "DST_SILO=S-02\n"
        'GRAIN_TYPE="优质白小麦🌾"\n'
        "TONNAGE=1,150.50\n"
        "POLICY_VER=1\n"
        "PAYLOAD{moisture_pct=13.9, gate_valves=[\"V-101\",\"V-999\"]}\n"
        "END_TRANSFER\n"
        "BEGIN_TRANSFER\n"
        "CMD=TRANSFER_GRAIN\n"
        "ORDER_ID=TRF-DEMO-MIX-BLOCK\n"
        "IDEMPOTENCY_KEY=idem-demo-mix\n"
        "CONVEYOR=BELT-02\n"
        "SRC_SILO=S-01\n"
        "DST_SILO=S-03\n"
        'GRAIN_TYPE="优质白小麦"\n'
        "TONNAGE=400.00\n"
        "POLICY_VER=1\n"
        "END_TRANSFER\n"
        "BEGIN_TRANSFER\n"
        "CMD=TRANSFER_GRAIN\n"
        "ORDER_ID=TRF-DEMO-OVERLOAD\n"
        "IDEMPOTENCY_KEY=idem-demo-overload\n"
        "CONVEYOR=BELT-03\n"
        "SRC_SILO=S-05\n"
        "DST_SILO=S-04\n"
        'GRAIN_TYPE="黄玉米"\n'
        "TONNAGE=3,900.00\n"
        "POLICY_VER=1\n"
        "END_TRANSFER\n"
        "BEGIN_TRANSFER\n"
        "CMD=TRANSFER_GRAIN\n"
        "ORDER_ID=TRF-DEMO-TO-EMPTY\n"
        "IDEMPOTENCY_KEY=idem-demo-empty\n"
        "CONVEYOR=BELT-03\n"
        "SRC_SILO=S-05\n"
        "DST_SILO=S-04\n"
        'GRAIN_TYPE="黄玉米"\n'
        "TONNAGE=1,200.00\n"
        "POLICY_VER=1\n"
        "END_TRANSFER\n"
    )
    return script.encode("utf-8")


def run_demo(data_dir: Path) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="silo_demo_", dir=str(data_dir)) as tmp:
        coord = SiloTransferCoordinator(Path(tmp) / "demo.db")
        try:
            coord.open_session("shift-day-01", shift_name="DAY-SHIFT")
            raw = _build_demo_stream_bytes()
            early_count = 0
            dispatches: list[dict[str, Any]] = []
            quarantined: list[dict[str, Any]] = []
            bom_total = 0

            # Feed in irregular 11-byte chunks to split BOM, CJK, Emoji, and PAYLOAD tokens
            step = 11
            for idx in range(0, len(raw), step):
                res = coord.feed_bytes("shift-day-01", raw[idx : idx + step])
                early_count += len(res.early_queries)
                dispatches.extend(res.dispatches)
                quarantined.extend(res.quarantined)
                bom_total += res.bom_stripped

            # Open partial frame on shift-day-01 and upgrade policy to verify stale revocation
            partial = (
                "BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=TRF-INFLIGHT\n"
                "IDEMPOTENCY_KEY=idem-inflight\nSRC_SILO=S-01\n"
            ).encode("utf-8")
            coord.feed_bytes("shift-day-01", partial)
            pol_v2, revoked_upgrade = coord.publish_policy(
                overload_margin_pct=8.0,
                max_single_transfer_tons=2500.0,
                allowed_conveyors=["BELT-01", "BELT-02", "BELT-03", "ELEV-N1"],
                forbidden_mix_pairs=list(coord.wal.get_active_policy().forbidden_mix_pairs),
                note="Tightened storm-season headroom margin v2",
            )
            pol_v1, _ = coord.rollback_policy(1)

            # Truncated EOF frame check
            coord.open_session("shift-night-02", shift_name="NIGHT-SHIFT")
            coord.feed_bytes("shift-night-02", b"BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=TRUNC-01\n")
            flush_res = coord.flush_session("shift-night-02")
            quarantined.extend(flush_res.quarantined)

            # Receipt ownership adjudication after a shift handover/reconnect: the day
            # shift's receipts are claimable by its own session; a foreign handover session
            # that tries to claim them is denied by the system.
            day_receipts = coord.list_session_receipts("shift-day-01")
            coord.open_session("shift-handover-03", shift_name="HANDOVER-SHIFT")
            foreign = coord.list_session_receipts("shift-handover-03")
            day_dispatch_ids = [r["dispatch_id"] for r in day_receipts["receipts"]]
            foreign_claim = coord.claim_receipts("shift-handover-03", dispatch_ids=day_dispatch_ids)
            day_claim = coord.claim_receipts("shift-day-01")
            shift_recon = coord.list_shift_receipts("DAY-SHIFT")

            return {
                "ok": True,
                "mode": "demo",
                "bom_stripped": bom_total,
                "early_queries_emitted": early_count,
                "dispatches_processed": len(dispatches),
                "quarantined_events": len(quarantined) + len(revoked_upgrade),
                "revoked_on_policy_upgrade": [t.to_dict() for t in revoked_upgrade],
                "policy_upgraded_to": pol_v2.version,
                "policy_rolled_back_to": pol_v1.version,
                "receipt_adjudication": {
                    "day_session_id": "shift-day-01",
                    "day_receipt_count": day_receipts["count"],
                    "day_claim_claimed": day_claim["claimed_count"],
                    "foreign_session_id": "shift-handover-03",
                    "foreign_owned_receipt_count": foreign["count"],
                    "foreign_claim_denied": foreign_claim["denied_count"],
                    "foreign_claim_reasons": [d["reason"] for d in foreign_claim["denied"]],
                    "day_shift_reconciled_receipts": shift_recon["count"],
                },
                "final_silos": coord.list_silos_with_limits(),
            }
        finally:
            coord.close()


def _build_bench_frames(count: int) -> list[bytes]:
    frames: list[bytes] = []
    for idx in range(count):
        if idx % 3 == 0:
            block = (
                f"BEGIN_TRANSFER\nCMD=QUERY_LEVEL\nORDER_ID=Q-{idx:05d}\n"
                f"SILO_ID=S-01\nEND_TRANSFER\n"
            )
        else:
            src = "S-01" if idx % 2 == 0 else "S-02"
            dst = "S-02" if src == "S-01" else "S-01"
            block = (
                f"BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=B-{idx:05d}\n"
                f"IDEMPOTENCY_KEY=idem-b-{idx:05d}\nCONVEYOR=BELT-01\n"
                f"SRC_SILO={src}\nDST_SILO={dst}\nGRAIN_TYPE=\"优质白小麦🌾\"\n"
                f"TONNAGE=12.50\nPOLICY_VER=1\n"
                f'PAYLOAD{{seq={idx}, gate=["V-1","V-2"], ok=true}}\n'
                f"END_TRANSFER\n"
            )
        frames.append(block.encode("utf-8"))
    return frames


def _run_bench_pass(
    coord: SiloTransferCoordinator,
    frames: list[bytes],
    *,
    collect_latency: bool,
) -> dict[str, Any]:
    latencies_ms: list[float] = []
    total_bytes = 0
    early_total = 0
    commit_total = 0
    t0 = time.perf_counter()
    for idx, frame_bytes in enumerate(frames):
        f_start = time.perf_counter() if collect_latency else 0.0
        split_pt = max(1, (idx % 13) + 1)
        for pos in range(0, len(frame_bytes), split_pt):
            res = coord.feed_bytes("bench-stream", frame_bytes[pos : pos + split_pt])
            total_bytes += res.bytes_consumed
            early_total += len(res.early_queries)
            commit_total += len(res.dispatches)
        if collect_latency:
            latencies_ms.append((time.perf_counter() - f_start) * 1000.0)
    elapsed_s = max(1e-6, time.perf_counter() - t0)
    p95 = 0.0
    if latencies_ms:
        latencies_ms.sort()
        p95_idx = min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.95))
        p95 = round(latencies_ms[p95_idx], 4)
    return {
        "elapsed_seconds": round(elapsed_s, 4),
        "throughput_frames_per_sec": round(len(frames) / elapsed_s, 2),
        "p95_frame_latency_ms": p95,
        "total_bytes": total_bytes,
        "early_queries": early_total,
        "committed_dispatches": commit_total,
    }


def run_bench(items: int, data_dir: Path) -> dict[str, Any]:
    count = max(20, int(items))
    frames = _build_bench_frames(count)
    with tempfile.TemporaryDirectory(prefix="silo_bench_", dir=str(data_dir)) as tmp:
        # Timing/latency pass runs WITHOUT tracemalloc so the profiler's allocation hooks
        # do not distort throughput and P95; the memory peak is measured in a dedicated
        # instrumented pass below (same workload and chunk plan).
        coord = SiloTransferCoordinator(Path(tmp) / "bench.db")
        try:
            coord.open_session("bench-stream", shift_name="BENCH")
            timed = _run_bench_pass(coord, frames, collect_latency=True)
        finally:
            coord.close()

        peak_bytes = 0
        mem_coord = SiloTransferCoordinator(Path(tmp) / "bench_mem.db")
        try:
            mem_coord.open_session("bench-stream", shift_name="BENCH")
            tracemalloc.start()
            _run_bench_pass(mem_coord, frames, collect_latency=False)
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
        finally:
            mem_coord.close()

        return {
            "ok": True,
            "mode": "bench",
            "items": count,
            "total_bytes": timed["total_bytes"],
            "early_queries": timed["early_queries"],
            "committed_dispatches": timed["committed_dispatches"],
            "elapsed_seconds": timed["elapsed_seconds"],
            "throughput_frames_per_sec": timed["throughput_frames_per_sec"],
            "p95_frame_latency_ms": timed["p95_frame_latency_ms"],
            "peak_memory_kb": round(peak_bytes / 1024.0, 2),
        }


def _concurrent_frame_bytes(idx: int) -> bytes:
    if idx % 3 == 0:
        return (
            f"BEGIN_TRANSFER\nCMD=QUERY_LEVEL\nORDER_ID=Q-{idx:07d}\n"
            f"SILO_ID=S-01\nEND_TRANSFER\n"
        ).encode("utf-8")
    src = "S-01" if idx % 2 == 0 else "S-02"
    dst = "S-02" if src == "S-01" else "S-01"
    return (
        f"BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=B-{idx:07d}\n"
        f"IDEMPOTENCY_KEY=idem-b-{idx:07d}\nCONVEYOR=BELT-01\n"
        f"SRC_SILO={src}\nDST_SILO={dst}\nGRAIN_TYPE=\"优质白小麦🌾\"\n"
        f"TONNAGE=12.50\nPOLICY_VER=1\n"
        f'PAYLOAD{{seq={idx}, gate=["V-1","V-2"], ok=true}}\n'
        f"END_TRANSFER\n"
    ).encode("utf-8")


def run_bench_concurrent(
    workers: int,
    per_worker: int,
    chunk_mode: str,
    data_dir: Path,
) -> dict[str, Any]:
    """Multi-shift concurrency benchmark: P95 per-frame latency, aggregate throughput, RSS."""
    worker_count = max(1, int(workers))
    frames_per_worker = max(20, int(per_worker))
    mode = chunk_mode if chunk_mode in ("whole", "split", "byte") else "whole"
    total_frames = worker_count * frames_per_worker

    with tempfile.TemporaryDirectory(prefix="silo_bench_conc_", dir=str(data_dir)) as tmp:
        coord = SiloTransferCoordinator(Path(tmp) / "bench_conc.db")
        try:
            frames = [_concurrent_frame_bytes(i) for i in range(total_frames)]
            latencies: list[float] = []
            lat_lock = threading.Lock()
            errors: list[str] = []
            barrier = threading.Barrier(worker_count + 1)

            def worker(w: int) -> None:
                sid = f"bench-shift-{w:02d}"
                try:
                    coord.open_session(sid, shift_name=f"BENCH-SHIFT-{w:02d}")
                    barrier.wait()
                    start_idx = w * frames_per_worker
                    local_lat: list[float] = []
                    for j in range(frames_per_worker):
                        idx = start_idx + j
                        frame = frames[idx]
                        f_start = time.perf_counter()
                        if mode == "whole":
                            coord.feed_bytes(sid, frame)
                        elif mode == "byte":
                            for byte in frame:
                                coord.feed_bytes(sid, bytes([byte]))
                        else:
                            split_pt = max(1, (idx % 13) + 1)
                            for pos in range(0, len(frame), split_pt):
                                coord.feed_bytes(sid, frame[pos : pos + split_pt])
                        local_lat.append((time.perf_counter() - f_start) * 1000.0)
                    with lat_lock:
                        latencies.extend(local_lat)
                except BaseException as exc:  # pragma: no cover - reported in benchmark output
                    errors.append(f"worker-{w}: {type(exc).__name__}: {exc}")

            threads = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(worker_count)]
            for thread in threads:
                thread.start()
            barrier.wait()
            t_start = time.perf_counter()
            for thread in threads:
                thread.join()
            elapsed_s = max(1e-6, time.perf_counter() - t_start)

            latencies.sort()
            n = len(latencies)

            def percentile(p: float) -> float:
                return round(latencies[min(n - 1, int(n * p))], 4) if n else 0.0

            rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            dispatch_count = len(coord.list_dispatches(limit=100000))
            return {
                "ok": not errors,
                "mode": "bench-concurrent",
                "workers": worker_count,
                "per_worker": frames_per_worker,
                "chunk_mode": mode,
                "total_frames": total_frames,
                "elapsed_seconds": round(elapsed_s, 4),
                "throughput_frames_per_sec": round(total_frames / elapsed_s, 2),
                "p50_frame_latency_ms": percentile(0.50),
                "p95_frame_latency_ms": percentile(0.95),
                "p99_frame_latency_ms": percentile(0.99),
                "max_frame_latency_ms": round(latencies[-1], 4) if latencies else 0.0,
                "mean_frame_latency_ms": round(sum(latencies) / n, 4) if n else 0.0,
                "peak_rss_kb": int(rss_kb),
                "committed_dispatches": dispatch_count,
                "errors": errors,
            }
        finally:
            coord.close()


def _run_stream_with_chunk_plan(raw: bytes, chunk_sizes: list[int], work_dir: Path) -> dict[str, Any]:
    coord = SiloTransferCoordinator(work_dir / "state.db")
    try:
        coord.open_session("fuzz-s1", shift_name="FUZZ")
        early_queries: list[dict[str, Any]] = []
        dispatches: list[dict[str, Any]] = []
        quarantine_reasons: list[str] = []
        utf8_anomalies: list[tuple[str, int, int]] = []
        bom_total = 0

        pos = 0
        idx = 0
        while pos < len(raw):
            step = chunk_sizes[idx % len(chunk_sizes)]
            chunk = raw[pos : pos + step]
            pos += step
            idx += 1
            res = coord.feed_bytes("fuzz-s1", chunk)
            bom_total += res.bom_stripped
            for eq in res.early_queries:
                sanitized_silos = [
                    {k: v for k, v in silo.items() if k != "updated_at"}
                    for silo in eq.get("silos", [])
                ]
                early_queries.append({**eq, "silos": sanitized_silos})
            dispatches.extend(
                {
                    "order_id": d["order_id"],
                    "cmd": d["cmd"],
                    "src_silo": d["src_silo"],
                    "dst_silo": d["dst_silo"],
                    "grain_type": d["grain_type"],
                    "tonnage": d["tonnage"],
                    "payload": d["payload"],
                    "status": d["status"],
                }
                for d in res.dispatches
            )
            quarantine_reasons.extend(q["reason_code"] for q in res.quarantined)
            utf8_anomalies.extend((a.kind.value, a.byte_start, a.byte_end) for a in res.utf8_anomalies)

        flush_res = coord.flush_session("fuzz-s1")
        quarantine_reasons.extend(q["reason_code"] for q in flush_res.quarantined)
        utf8_anomalies.extend((a.kind.value, a.byte_start, a.byte_end) for a in flush_res.utf8_anomalies)
        silos = [
            (s["silo_id"], s["grain_type"], s["current_tons"], s["status"])
            for s in coord.list_silos_with_limits()
        ]
        return {
            "bom_total": bom_total,
            "early_queries": early_queries,
            "dispatches": dispatches,
            "quarantine_reasons": quarantine_reasons,
            "utf8_anomalies": utf8_anomalies,
            "silos": silos,
        }
    finally:
        coord.close()


def run_fuzz(seed: int, iterations: int, data_dir: Path) -> dict[str, Any]:
    rng = random.Random(seed)
    iters = max(5, int(iterations))
    base_stream = (
        b"\xef\xbb\xbf"
        + (
            "BEGIN_TRANSFER\r\nCMD=QUERY_LEVEL\r\nORDER_ID=FQ-1\r\nSILO_ID=S-02\r\nEND_TRANSFER\r\n"
            "BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=FT-1\nIDEMPOTENCY_KEY=fk-1\n"
            'CONVEYOR=BELT-01\nSRC_SILO=S-01\nDST_SILO=S-02\nGRAIN_TYPE="优质白小麦🌾"\n'
            "TONNAGE=250.25\nPOLICY_VER=1\n"
            'PAYLOAD{valve="V-9", note="batch e\u0301\\n\\u5c0f\\u9ea6", nested={depth_ok=[1,2,3]}}\n'
            "END_TRANSFER\n"
            "BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=FT-MIX\nIDEMPOTENCY_KEY=fk-mix\n"
            'CONVEYOR=BELT-02\nSRC_SILO=S-01\nDST_SILO=S-03\nGRAIN_TYPE="优质白小麦"\n'
            "TONNAGE=100.00\nPOLICY_VER=1\nEND_TRANSFER\n"
            "BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=FT-DEEP\nIDEMPOTENCY_KEY=fk-deep\n"
            "CONVEYOR=BELT-01\nPAYLOAD{{{{{{{{{{bad=1}}}}}}}}}}\nEND_TRANSFER\n"
            "BEGIN_TRANSFER\nCMD=TRANSFER_GRAIN\nORDER_ID=FT-RECOVER\nIDEMPOTENCY_KEY=fk-rec\n"
            'CONVEYOR=BELT-03\nSRC_SILO=S-05\nDST_SILO=S-04\nGRAIN_TYPE="黄玉米"\n'
            "TONNAGE=1,000.00\nPOLICY_VER=1\nEND_TRANSFER\n"
            "BEGIN_TRANSFER\nCMD=STOP_CONVEYOR\nORDER_ID=FT-EOF-TRUNC\n"
        ).encode("utf-8")
    )
    adversarial = (
        b"\xef\xbb\xbf"
        + b"BEGIN_TRANSFER\nCMD=QUERY_LEVEL\nORDER_ID=BAD-UTF8\nSILO_ID=S-01\n"
        + b"# bad bytes: \xff\xfe\xed\xa0\x80\xc0\xaf\n"
        + b"END_TRANSFER\n"
        + b"BEGIN_TRANSFER\nCMD=START_CONVEYOR\nORDER_ID=GOOD-AFTER-BAD\n"
        + b"IDEMPOTENCY_KEY=idem-good-after-bad\nCONVEYOR=BELT-01\nEND_TRANSFER\n"
    )

    invariance_matches = 0
    adversarial_quarantines = 0
    adversarial_utf8_anomalies = 0

    with tempfile.TemporaryDirectory(prefix="silo_fuzz_", dir=str(data_dir)) as tmp_root:
        tmp = Path(tmp_root)
        single_res = _run_stream_with_chunk_plan(base_stream, [len(base_stream)], tmp / "whole")
        byte_res = _run_stream_with_chunk_plan(base_stream, [1], tmp / "byte1")
        if single_res != byte_res:
            raise AssertionError("1-byte streaming diverged from whole-buffer streaming")

        for i in range(iters):
            plan = [rng.randint(1, 17) for _ in range(32)]
            rand_res = _run_stream_with_chunk_plan(base_stream, plan, tmp / f"rand_{i}")
            if rand_res != single_res:
                raise AssertionError(f"Random chunk iteration {i} diverged from canonical parse")
            invariance_matches += 1

        adv_whole = _run_stream_with_chunk_plan(adversarial, [len(adversarial)], tmp / "adv_whole")
        adv_byte = _run_stream_with_chunk_plan(adversarial, [1], tmp / "adv_byte")
        if adv_whole != adv_byte:
            raise AssertionError("Adversarial UTF-8 stream diverged between 1-byte and whole-chunk")
        adversarial_quarantines = len(single_res["quarantine_reasons"])
        adversarial_utf8_anomalies = len(adv_byte["utf8_anomalies"])

    return {
        "ok": True,
        "mode": "fuzz",
        "seed": seed,
        "iterations": iters,
        "invariance_verified": True,
        "random_split_matches": invariance_matches,
        "quarantined_in_canonical_stream": adversarial_quarantines,
        "quarantine_reasons": single_res["quarantine_reasons"],
        "adversarial_utf8_anomalies": adversarial_utf8_anomalies,
        "recovered_dispatches": len(single_res["dispatches"]),
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="silo_transfer_fsm",
        description="Grain silo transfer streaming parser, overload/mix guard, and HTTP service",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", aliases=["run"], help="Run end-to-end streaming transfer demo")
    p_demo.add_argument("--data-dir", type=Path, default=default_data_dir())

    p_bench = sub.add_parser("bench", help="Benchmark throughput, P95 latency, and peak memory")
    p_bench.add_argument("--items", type=int, default=600)
    p_bench.add_argument("--data-dir", type=Path, default=default_data_dir())

    p_bench_conc = sub.add_parser(
        "bench-concurrent",
        help="Multi-shift concurrent throughput/P95/RSS benchmark",
    )
    p_bench_conc.add_argument("--workers", type=int, default=8)
    p_bench_conc.add_argument("--per-worker", type=int, default=200)
    p_bench_conc.add_argument("--chunk", choices=["whole", "split", "byte"], default="whole")
    p_bench_conc.add_argument("--data-dir", type=Path, default=default_data_dir())

    p_fuzz = sub.add_parser(
        "fuzz",
        aliases=["fault-replay"],
        help="Run arbitrary-split invariance and fault fuzzing",
    )
    p_fuzz.add_argument("--seed", type=int, default=42)
    p_fuzz.add_argument("--iterations", type=int, default=40)
    p_fuzz.add_argument("--data-dir", type=Path, default=default_data_dir())

    p_serve = sub.add_parser("serve", help="Start HTTP API server")
    p_serve.add_argument("--host", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8000)
    p_serve.add_argument("--data-dir", type=Path, default=default_data_dir())
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    # Compatibility aliases referenced by RUNNING.md probing guidance.
    if args.command == "run":
        args.command = "demo"
    elif args.command == "fault-replay":
        args.command = "fuzz"
    data_dir: Path = args.data_dir
    data_dir.mkdir(parents=True, exist_ok=True)

    if args.command == "demo":
        result = run_demo(data_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    if args.command == "bench":
        result = run_bench(args.items, data_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    if args.command == "bench-concurrent":
        result = run_bench_concurrent(
            args.workers,
            args.per_worker,
            args.chunk,
            data_dir,
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    if args.command == "fuzz":
        result = run_fuzz(args.seed, args.iterations, data_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    if args.command == "serve":
        coord = SiloTransferCoordinator(data_dir / "silo_transfer.db")
        server = create_http_server(args.host, args.port, coord)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            coord.close()
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
