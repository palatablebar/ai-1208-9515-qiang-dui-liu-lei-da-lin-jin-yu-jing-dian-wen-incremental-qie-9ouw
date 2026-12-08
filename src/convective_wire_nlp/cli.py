"""CLI entrypoint for convective radar bulletin demo, benchmark, fuzzing, and HTTP service."""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any

from convective_wire_nlp.coordinator import (
    ConvectiveWirePipeline,
    build_sample_convective_stream,
)
from convective_wire_nlp.http_api import create_http_server
from convective_wire_nlp.radar_alert_wal import CalibrationProfile


def _default_data_dir() -> str:
    return os.environ.get("DATA_DIR") or os.path.join(
        tempfile.gettempdir(), "convective_wire_nlp"
    )


def run_demo(data_dir: str | None = None) -> dict[str, Any]:
    """Execute realistic end-to-end radar wire streaming, calibration switch, and WAL audit."""
    tmp_ctx = tempfile.TemporaryDirectory(prefix="convective_wire_demo_") if data_dir is None else None
    base_dir = data_dir if data_dir is not None else tmp_ctx.name
    pipeline = ConvectiveWirePipeline(data_dir=base_dir)
    try:
        raw_stream = build_sample_convective_stream()
        # Split into 7-byte slices to split BOM, CJK place names, DMS symbols, and emoji.
        chunks = [raw_stream[i : i + 7] for i in range(0, len(raw_stream), 7)]
        summary = pipeline.process_wire_stream(
            session_id="demo-z9371-stream",
            station_code="Z9371",
            chunks=chunks,
            close_eof=True,
        )

        # Demonstrate mid-stream calibration switch isolating an uncommitted partial frame.
        pipeline.open_session("demo-z9371-switch", "Z9371")
        partial_frame = (
            "ZCZC 109\n"
            'MSG_ID=CN-Z9371-20261208-009;STATION=Z9371;LEVEL=RED;HAZARD=HAIL;TITLE="切换前残报"\n'
            "CELL{id=C09,az=115.0°,rng=33.0km,dbz=63.0,vil=51.0}\n"
        ).encode("utf-8")
        pipeline.process_chunk("demo-z9371-switch", partial_frame, eof=False)
        active = pipeline.wal.get_active_calibration("Z9371")
        assert active is not None
        next_ver = f"CAL-2026.12-R{active.optimistic_rev + 1}"
        upgraded = CalibrationProfile(
            station_code="Z9371",
            calib_version=next_ver,
            origin_lat=active.origin_lat,
            origin_lon=active.origin_lon,
            az_offset_deg=round(active.az_offset_deg + 0.5, 2),
            max_range_km=active.max_range_km,
            min_dbz=active.min_dbz,
            severe_dbz=active.severe_dbz,
            severe_vil_kgm2=active.severe_vil_kgm2,
            max_coord_drift_km=active.max_coord_drift_km,
        )
        switched = pipeline.switch_station_calibration(upgraded, expected_rev=active.optimistic_rev)
        stale_report = pipeline.process_chunk("demo-z9371-switch", b"NNNN\n", eof=True)

        eq_report = ConvectiveWirePipeline.verify_split_equivalence(
            raw_stream, station_code="Z9371", seed=42
        )
        return {
            "ok": eq_report.equivalent and stale_report.version_invalidated,
            "data_dir": base_dir,
            "stream_summary": {
                "total_bytes": summary["total_bytes"],
                "bom_stripped": summary["bom_stripped"],
                "decode_fault_count": summary["decode_fault_count"],
                "early_emissions": len(summary["early_emissions"]),
                "decisions": len(summary["decisions"]),
                "quarantined": len(summary["quarantined"]),
            },
            "calibration_switch": {
                "new_version": switched.calib_version,
                "optimistic_rev": switched.optimistic_rev,
                "stale_session_isolated": stale_report.version_invalidated,
                "stale_quarantined": len(stale_report.quarantined),
            },
            "split_equivalence": eq_report.equivalent,
            "wal_counts": pipeline.wal.summary_counts(),
        }
    finally:
        pipeline.close()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def run_bench(items: int = 600, data_dir: str | None = None) -> dict[str, Any]:
    """Measure incremental parsing throughput, P95 frame latency, and peak tracemalloc memory."""
    count = max(10, items)
    tmp_ctx = tempfile.TemporaryDirectory(prefix="convective_wire_bench_") if data_dir is None else None
    base_dir = data_dir if data_dir is not None else tmp_ctx.name
    tracemalloc.start()
    start_wall = time.perf_counter()
    latencies_ms: list[float] = []

    pipeline = ConvectiveWirePipeline(data_dir=base_dir)
    try:
        pipeline.open_session("bench-z9371", "Z9371")
        total_bytes = 0
        alerts_committed = 0
        for idx in range(count):
            az = (idx * 13.7) % 359.5
            rng_km = 12.0 + (idx % 140)
            dbz = 35.0 + (idx % 34)
            vil = 12.0 + (idx % 48)
            level = "RED" if dbz >= 60.0 else "BLUE"
            hazard = "HAIL" if dbz >= 60.0 else "RAIN"
            frame = (
                f"ZCZC {idx % 999:03d}\n"
                f'MSG_ID=BENCH-Z9371-{idx:05d};STATION=Z9371;LEVEL={level};HAZARD={hazard};'
                f'TITLE="基准对流单体#{idx} 34°30′N 113°25′E"\n'
                f'CELL{{id=C{idx:04d},az={az:.1f}°,rng={rng_km:.1f}km,dbz={dbz:.1f},vil={vil:.1f},loc="河南站点"}}\n'
                f'TRACK{{id=T{idx:04d},dir=NE,spd=42.0km/h,eta=15min,zone="郑州"}}\n'
                "NNNN\n"
            ).encode("utf-8")
            total_bytes += len(frame)
            t0 = time.perf_counter()
            split_at = len(frame) // 3
            r1 = pipeline.process_chunk("bench-z9371", frame[:split_at], eof=False)
            r2 = pipeline.process_chunk("bench-z9371", frame[split_at:], eof=False)
            t1 = time.perf_counter()
            latencies_ms.append((t1 - t0) * 1000.0)
            for dec in (*r1.decisions, *r2.decisions):
                if dec.action.value.startswith("RELEASED_"):
                    alerts_committed += 1

        pipeline.process_chunk("bench-z9371", b"", eof=True)
        elapsed_s = max(1e-6, time.perf_counter() - start_wall)
        current_mem, peak_mem = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        pipeline.close()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()

    latencies_ms.sort()
    p95_idx = min(len(latencies_ms) - 1, int(math.ceil(0.95 * len(latencies_ms))) - 1)
    p95_ms = latencies_ms[p95_idx] if latencies_ms else 0.0
    throughput = count / elapsed_s
    return {
        "ok": alerts_committed == count and elapsed_s < 10.0,
        "items": count,
        "alerts_committed": alerts_committed,
        "total_bytes": total_bytes,
        "elapsed_seconds": round(elapsed_s, 4),
        "throughput_bulletins_per_sec": round(throughput, 2),
        "p95_latency_ms": round(p95_ms, 4),
        "current_memory_kib": round(current_mem / 1024.0, 2),
        "peak_memory_kib": round(peak_mem / 1024.0, 2),
    }


def _build_adversarial_corpus(rng: random.Random, iteration: int) -> bytes:
    parts: list[bytes] = []
    if iteration % 2 == 0:
        parts.append(b"\xef\xbb\xbf")

    # Case 1: valid severe bulletin with CJK + DMS + emoji + escaped quotes
    az1 = rng.uniform(1.0, 358.0)
    rng1 = rng.uniform(5.0, 180.0)
    dbz1 = rng.uniform(58.0, 72.0)
    parts.append(
        (
            f"ZCZC {iteration % 999:03d}\n"
            f'MSG_ID=FUZZ-OK-{iteration:04d};STATION=Z9371;LEVEL=RED;HAZARD=HAIL,TORNADO;'
            f'TITLE="巩义冰雹强对流 #{iteration} 34°45′N 112°58′E ⛈️"\n'
            f'NOTE="阵风 \\"12级\\" 伴冰雹"\n'
            f'CELL{{id=C01,az={az1:.2f}°,rng={rng1:.2f}km,dbz={dbz1:.1f},vil=54.0,loc="巩义"}}\n'
            "NNNN\n"
        ).encode("utf-8")
    )

    # Case 2: injected binary noise + invalid UTF-8 + truncated frame before next ZCZC
    parts.append(b"\xff\xfe\xc0\xaf\xed\xa0\x80\x80NOISE_BURST\n")
    parts.append(
        (
            "ZCZC 888\n"
            f'MSG_ID=FUZZ-TRUNC-{iteration:04d};STATION=Z9371;LEVEL=ORANGE\n'
            "CELL{id=C99,az=120.0°,rng=30.0km,dbz=61.0\n"
        ).encode("utf-8")
    )

    # Case 3: excessive nesting depth frame (should be quarantined cleanly without poisoning next frame)
    parts.append(
        (
            "ZCZC 889\n"
            f'MSG_ID=FUZZ-DEEP-{iteration:04d};STATION=Z9371;LEVEL=BLUE\n'
            "CELL{a={b={c={d={e={f=1}}}}}}\n"
            "NNNN\n"
        ).encode("utf-8")
    )

    # Case 4: out-of-range polar azimuth / range frame (quarantined by grid_coord_guard)
    parts.append(
        (
            "ZCZC 890\n"
            f'MSG_ID=FUZZ-OOB-{iteration:04d};STATION=Z9371;LEVEL=YELLOW\n'
            "CELL{id=C77,az=415.0°,rng=999.0km,dbz=50.0}\n"
            "NNNN\n"
        ).encode("utf-8")
    )

    # Case 5: recovery bulletin after all faults (must still parse cleanly!)
    parts.append(
        (
            "ZCZC 891\n"
            f'MSG_ID=FUZZ-RECOVER-{iteration:04d};STATION=Z9371;LEVEL=BLUE;'
            f'TITLE="恢复回波追踪 #{iteration}"\n'
            f'CELL{{id=C02,az=95.5°,rng=48.0km,dbz=36.0,vil=12.0,loc="中牟"}}\n'
            f'TRACK{{id=T02,dir=E,spd=35.0km/h,eta=25min,zone="郑州东"}}\n'
            "NNNN\n"
        ).encode("utf-8")
    )

    # Case 6: truncated EOF tail on odd iterations
    if iteration % 2 == 1:
        parts.append(
            f'ZCZC 892\nMSG_ID=FUZZ-EOF-{iteration:04d};STATION=Z9371;LEVEL=RED\nCELL{{id=C88,az=45°'.encode(
                "utf-8"
            )
        )
    return b"".join(parts)


def run_fuzz(seed: int = 42, iterations: int = 40, data_dir: str | None = None) -> dict[str, Any]:
    """Run randomized arbitrary-split and adversarial wire corruption fuzz verification."""
    iters = max(1, iterations)
    rng = random.Random(seed)
    eq_passed = 0
    total_quarantined = 0
    total_released = 0
    total_decode_faults = 0
    mismatches = 0

    for idx in range(iters):
        corpus = _build_adversarial_corpus(rng, idx)
        report = ConvectiveWirePipeline.verify_split_equivalence(
            corpus, station_code="Z9371", seed=seed + idx
        )
        if report.equivalent:
            eq_passed += 1
        else:
            mismatches += 1
        sig = report.whole_signature
        total_decode_faults += int(sig["decode_fault_count"])
        total_quarantined += len(sig["quarantined"])
        total_released += sum(
            1 for d in sig["decisions"] if str(d["action"]).startswith("RELEASED_")
        )

    expected_released = iters * 2
    return {
        "ok": mismatches == 0 and total_released == expected_released and total_quarantined >= iters * 3,
        "seed": seed,
        "iterations": iters,
        "equivalence_passed": eq_passed,
        "mismatches": mismatches,
        "total_released_alerts": total_released,
        "total_quarantined_frames": total_quarantined,
        "total_decode_faults": total_decode_faults,
        "data_dir_hint": data_dir or _default_data_dir(),
    }


def build_recall_scenario_stream() -> bytes:
    """Construct the acceptance corpus for early-emit -> recall/quarantine adjudication."""
    upgrade_red = (
        "ZCZC 501\n"
        'MSG_ID=RECALL-UPGRADE-RED;STATION=Z9371;LEVEL=BLUE;'
        'TITLE="先发弱回波后尾报升红"\n'
        'CELL{id=C-WEAK,az=210.0°,rng=30.0km,dbz=34.0,vil=8.0,loc="郑州西南"}\n'
        'CELL{id=C-STRONG,az=228.5°,rng=41.2km,dbz=66.5,vil=58.0,top=13.4km,'
        'loc="新密伏羲山",core={dbz=68.5,rot=21.0}}\n'
        'TRACK{id=T-WEAK,dir=NE,spd=40.0km/h,eta=18min,zone="郑州城区"}\n'
        "NNNN\n"
    ).encode("utf-8")

    oob_recall = (
        "ZCZC 502\n"
        'MSG_ID=RECALL-OOB;STATION=Z9371;LEVEL=BLUE;TITLE="越界报文回收弱回波"\n'
        'CELL{id=C-OK,az=100.0°,rng=25.0km,dbz=36.0,vil=10.0,loc="中牟"}\n'
        'TRACK{id=T-OOB,dir=E,spd=35.0km/h,eta=20min,zone="郑州东"}\n'
        "CELL{id=C-BAD,az=415.0°,rng=999.0km,dbz=50.0}\n"
        "NNNN\n"
    ).encode("utf-8")

    orange_empty = (
        "ZCZC 503\n"
        'MSG_ID=RECALL-ORANGE-EMPTY;STATION=Z9371;LEVEL=ORANGE;'
        'TITLE="无有效单体橙警"\n'
        "NNNN\n"
    ).encode("utf-8")

    tornado_empty = (
        "ZCZC 504\n"
        'MSG_ID=RECALL-TORNADO-EMPTY;STATION=Z9371;LEVEL=YELLOW;HAZARD=TORNADO;'
        'TITLE="无有效单体龙卷报"\n'
        "NNNN\n"
    ).encode("utf-8")

    # Truncated tail MUST remain last: its frame has no NNNN and ends mid-frame.
    truncated_recall = (
        "ZCZC 505\n"
        'MSG_ID=RECALL-TRUNC;STATION=Z9371;LEVEL=BLUE;TITLE="截断报文回收"\n'
        'CELL{id=C-TRUNC,az=120.0°,rng=28.0km,dbz=35.0,vil=9.0}\n'
        'TRACK{id=T-TRUNC,dir=NE,spd=38.0km/h,eta=16min,zone="新郑"}\n'
    ).encode("utf-8")

    return (
        b"\xef\xbb\xbf"
        + upgrade_red
        + b"\n"
        + oob_recall
        + b"\n"
        + orange_empty
        + b"\n"
        + tornado_empty
        + b"\n"
        + truncated_recall
    )


def evaluate_recall_invariants(summary: dict[str, Any], ledger: dict[str, Any]) -> dict[str, Any]:
    """Check the task's recall/quarantine invariants against one whole-packet run."""
    changes = summary.get("alert_changes", [])
    by_bulletin: dict[str, list[dict[str, Any]]] = {}
    for change in changes:
        by_bulletin.setdefault(change.get("bulletin_id", ""), []).append(change)

    checks: dict[str, bool] = {}

    upgrade_changes = by_bulletin.get("RECALL-UPGRADE-RED", [])
    upgrade_kinds = [c["change_type"] for c in upgrade_changes]
    upgrade_retract_reasons = [
        c.get("reason_code") for c in upgrade_changes if c["change_type"] == "RETRACT"
    ]
    checks["upgrade_has_early_emits"] = upgrade_kinds.count("EARLY_EMIT") >= 2
    checks["upgrade_has_red_retraction"] = (
        "UPGRADED_TO_RED" in upgrade_retract_reasons
    )
    checks["upgrade_final_red_commit"] = any(
        c["change_type"] == "FINAL_COMMIT" and c.get("severity") == "RED"
        for c in upgrade_changes
    )

    oob_changes = by_bulletin.get("RECALL-OOB", [])
    oob_reasons = [
        c.get("reason_code") for c in oob_changes if c["change_type"] == "RETRACT"
    ]
    checks["oob_retracts_early_echoes"] = (
        len(oob_changes) > 0
        and "QUARANTINED_INVALID_COORDINATES" in oob_reasons
        and any(c["change_type"] == "EARLY_EMIT" for c in oob_changes)
    )

    trunc_changes = by_bulletin.get("RECALL-TRUNC", [])
    trunc_reasons = [
        c.get("reason_code") for c in trunc_changes if c["change_type"] == "RETRACT"
    ]
    checks["truncation_retracts_early_echoes"] = (
        "QUARANTINED_FRAME_FAULT" in trunc_reasons
        and any(c["change_type"] == "EARLY_EMIT" for c in trunc_changes)
    )

    orange_decisions = [
        d for d in summary.get("decisions", [])
        if d.get("bulletin_id") == "RECALL-ORANGE-EMPTY"
    ]
    checks["orange_empty_quarantined"] = any(
        d.get("action") == "QUARANTINED" for d in orange_decisions
    )
    tornado_decisions = [
        d for d in summary.get("decisions", [])
        if d.get("bulletin_id") == "RECALL-TORNADO-EMPTY"
    ]
    checks["tornado_empty_quarantined"] = any(
        d.get("action") == "QUARANTINED" for d in tornado_decisions
    )

    ledger_by_id = {entry["bulletin_id"]: entry for entry in ledger.get("ledger", [])}
    upgrade_entry = ledger_by_id.get("RECALL-UPGRADE-RED")
    checks["ledger_upgrade_single_red_authority"] = (
        upgrade_entry is not None
        and upgrade_entry.get("status") == "COMMITTED"
        and upgrade_entry.get("severity") == "RED"
        and not upgrade_entry.get("active_echoes")
    )
    for bulletin_id in ("RECALL-OOB", "RECALL-TRUNC"):
        entry = ledger_by_id.get(bulletin_id)
        checks[f"ledger_{bulletin_id.lower()}_no_active_echo"] = (
            entry is not None and not entry.get("active_echoes")
        )
    blocked_ids = {"RECALL-ORANGE-EMPTY", "RECALL-TORNADO-EMPTY", "RECALL-OOB", "RECALL-TRUNC"}
    committed_ids = {
        alert.get("bulletin_id")
        for alert in ledger.get("effective_ledger", [])
        if alert.get("status") == "COMMITTED"
        and alert.get("final_alert")
    }
    checks["blocked_bulletins_have_no_committed_alert"] = not (blocked_ids & committed_ids)

    return {"ok": all(checks.values()), "checks": checks}


def run_replay(
    data_dir: str | None = None,
    station: str | None = None,
    session_id: str | None = None,
    stream_file: str | None = None,
    chunk_size: int = 0,
    compare_splits: bool = False,
    seed: int = 42,
) -> dict[str, Any]:
    """Replay the persisted alert ledger, or replay a raw capture file through the intake entry."""
    if stream_file:
        raw = Path(stream_file).read_bytes()
        tmp_ctx = (
            tempfile.TemporaryDirectory(prefix="convective_wire_replay_")
            if data_dir is None
            else None
        )
        base_dir = data_dir if data_dir is not None else tmp_ctx.name  # type: ignore[union-attr]
        pipeline = ConvectiveWirePipeline(data_dir=base_dir)
        try:
            chunks = (
                [raw[i : i + chunk_size] for i in range(0, len(raw), chunk_size)]
                if chunk_size and chunk_size > 0
                else [raw]
            )
            replay = pipeline.replay_wire_stream(
                raw,
                station_code=station or "Z9371",
                session_id=session_id,
                chunks=chunks,
                close_eof=True,
            )
            result: dict[str, Any] = {
                "ok": True,
                "mode": "stream-file",
                "stream_file": stream_file,
                "total_bytes": len(raw),
                "chunk_size": chunk_size or len(raw),
                **replay,
            }
            if compare_splits:
                eq = ConvectiveWirePipeline.verify_split_equivalence(
                    raw, station_code=station or "Z9371", seed=seed
                )
                result["split_equivalence"] = {
                    "equivalent": eq.equivalent,
                    "alert_changes_equivalent": eq.alert_changes_equivalent,
                    "seed": eq.seed,
                    "total_bytes": eq.total_bytes,
                }
                result["ok"] = bool(eq.equivalent and eq.alert_changes_equivalent)
            return result
        finally:
            pipeline.close()
            if tmp_ctx is not None:
                tmp_ctx.cleanup()

    base_dir = data_dir or _default_data_dir()
    pipeline = ConvectiveWirePipeline(data_dir=base_dir)
    try:
        report = pipeline.replay_alert_ledger(station_code=station, session_id=session_id)
        return {"ok": True, "mode": "wal-ledger", "data_dir": base_dir, **report}
    finally:
        pipeline.close()


def run_fault_replay(seed: int = 42, iterations: int = 40, data_dir: str | None = None) -> dict[str, Any]:
    """Verify recall/quarantine scenario invariants plus adversarial split equivalence."""
    corpus = build_recall_scenario_stream()
    tmp_ctx = tempfile.TemporaryDirectory(prefix="convective_wire_fault_replay_") if data_dir is None else None
    base_dir = data_dir if data_dir is not None else tmp_ctx.name  # type: ignore[union-attr]
    pipeline = ConvectiveWirePipeline(data_dir=base_dir)
    try:
        summary = pipeline.process_wire_stream(
            session_id="fault-replay-recall",
            station_code="Z9371",
            chunks=[corpus],
            close_eof=True,
        )
        ledger = pipeline.replay_alert_ledger(station_code="Z9371", session_id="fault-replay-recall")
        invariants = evaluate_recall_invariants(summary, ledger)
    finally:
        pipeline.close()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()

    eq_report = ConvectiveWirePipeline.verify_split_equivalence(corpus, station_code="Z9371", seed=seed)

    rng = random.Random(seed)
    eq_passed = 0
    total_retractions = 0
    total_quarantined = 0
    total_released = 0
    for idx in range(max(1, iterations)):
        adversarial = _build_adversarial_corpus(rng, idx)
        report = ConvectiveWirePipeline.verify_split_equivalence(
            adversarial, station_code="Z9371", seed=seed + idx
        )
        if report.equivalent and report.alert_changes_equivalent:
            eq_passed += 1
        sig = report.whole_signature
        total_retractions += sum(
            1 for c in sig.get("alert_changes", []) if c["change_type"] == "RETRACT"
        )
        total_quarantined += len(sig["quarantined"])
        total_released += sum(
            1 for d in sig["decisions"] if str(d["action"]).startswith("RELEASED_")
        )

    ok = (
        invariants["ok"]
        and eq_report.equivalent
        and eq_report.alert_changes_equivalent
        and eq_passed == max(1, iterations)
    )
    return {
        "ok": ok,
        "seed": seed,
        "iterations": iterations,
        "recall_invariants": invariants,
        "recall_split_equivalence": {
            "equivalent": eq_report.equivalent,
            "alert_changes_equivalent": eq_report.alert_changes_equivalent,
            "total_bytes": eq_report.total_bytes,
        },
        "adversarial_equivalence_passed": eq_passed,
        "adversarial_total_retractions": total_retractions,
        "adversarial_total_quarantined": total_quarantined,
        "adversarial_total_released": total_released,
        "data_dir_hint": data_dir or _default_data_dir(),
    }


def build_parser() -> argparse.ArgumentParser:
    """Construct CLI argument parser for demo, bench, fuzz, replay, fault-replay, and serve subcommands."""
    parser = argparse.ArgumentParser(
        prog="convective_wire_nlp",
        description="Incremental parser and geodesic grid restorer for convective radar bulletins.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end convective radar wire workflow")
    p_demo.add_argument("--data-dir", default=None, help="Directory for SQLite WAL files")

    p_bench = sub.add_parser("bench", help="Benchmark incremental throughput, P95 latency, and memory")
    p_bench.add_argument("--items", type=int, default=600, help="Number of radar bulletins to stream")
    p_bench.add_argument("--data-dir", default=None, help="Directory for SQLite WAL files")

    p_fuzz = sub.add_parser("fuzz", help="Run arbitrary-split equivalence and adversarial wire fuzzing")
    p_fuzz.add_argument("--seed", type=int, default=42, help="PRNG seed")
    p_fuzz.add_argument("--iterations", type=int, default=40, help="Number of adversarial stream iterations")
    p_fuzz.add_argument("--data-dir", default=None, help="Directory for SQLite WAL files")

    p_replay = sub.add_parser("replay", help="Replay the alert ledger from WAL or a raw wire capture")
    p_replay.add_argument("--data-dir", default=None, help="Directory for SQLite WAL files")
    p_replay.add_argument("--station", default=None, help="Optional station code filter")
    p_replay.add_argument("--session-id", default=None, help="Optional session id filter")
    p_replay.add_argument("--stream-file", default=None, help="Raw radar capture file to replay through the intake entry")
    p_replay.add_argument("--chunk-size", type=int, default=0, help="Split capture into fixed-size chunks (0 = whole packet)")
    p_replay.add_argument("--compare-splits", action="store_true", help="Also verify 1-byte/random split alert-change equivalence")
    p_replay.add_argument("--seed", type=int, default=42, help="PRNG seed for split equivalence")

    p_fault = sub.add_parser(
        "fault-replay",
        help="Replay recall/quarantine scenarios and verify split-invariant alert changes",
    )
    p_fault.add_argument("--seed", type=int, default=42, help="PRNG seed for adversarial splits")
    p_fault.add_argument("--iterations", type=int, default=40, help="Number of adversarial corpus iterations")
    p_fault.add_argument("--data-dir", default=None, help="Directory for SQLite WAL files")

    p_serve = sub.add_parser("serve", help="Run HTTP JSON API server backed by SQLite WAL")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host address")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind port")
    p_serve.add_argument("--data-dir", default=None, help="Directory for SQLite WAL files")

    p_run = sub.add_parser("run", help="Alias of serve: run the HTTP JSON API server")
    p_run.add_argument("--host", default="0.0.0.0", help="Bind host address")
    p_run.add_argument("--port", type=int, default=8000, help="Bind port")
    p_run.add_argument("--data-dir", default=None, help="Directory for SQLite WAL files")
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint returning process exit status."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        res = run_demo(data_dir=args.data_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if args.command == "bench":
        res = run_bench(items=args.items, data_dir=args.data_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if args.command == "fuzz":
        res = run_fuzz(seed=args.seed, iterations=args.iterations, data_dir=args.data_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if args.command == "replay":
        res = run_replay(
            data_dir=args.data_dir,
            station=args.station,
            session_id=args.session_id,
            stream_file=args.stream_file,
            chunk_size=args.chunk_size,
            compare_splits=args.compare_splits,
            seed=args.seed,
        )
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if args.command == "fault-replay":
        res = run_fault_replay(seed=args.seed, iterations=args.iterations, data_dir=args.data_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1

    if args.command in {"serve", "run"}:
        data_dir = args.data_dir or _default_data_dir()
        srv = create_http_server(args.host, args.port, data_dir=data_dir)
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            srv.server_close()
            srv.pipeline.close()
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
