"""Acceptance tests for the alert-change ledger, early-emit recall, and ledger replay.

These tests encode the operational requirements from the task brief:

* routine weak echoes are emitted early, while red confirmation stays at the tail;
* a same-bulletin upgrade to RED recalls the earlier weak emissions;
* frames isolated for out-of-bounds coordinates or truncation leave no live echo;
* ORANGE alerts and TORNADO reports without a valid cell are not released;
* arbitrary splitting and whole-packet replay produce identical alert changes;
* the persisted WAL ledger can be replayed by the duty officer (CLI/API/pipeline).
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from convective_wire_nlp.cli import (
    build_recall_scenario_stream,
    run_fault_replay,
    run_replay,
)
from convective_wire_nlp.coordinator import ConvectiveWirePipeline


UPGRADE_RED_STREAM = (
    "ZCZC 601\n"
    'MSG_ID=ACC-UPGRADE-RED;STATION=Z9371;LEVEL=BLUE;'
    'TITLE="先发弱回波尾报升红"\n'
    'CELL{id=C-WEAK,az=210.0°,rng=30.0km,dbz=34.0,vil=8.0,loc="郑州西南"}\n'
    'CELL{id=C-STRONG,az=228.5°,rng=41.2km,dbz=66.5,vil=58.0,core={dbz=68.5,rot=21.0}}\n'
    'TRACK{id=T-WEAK,dir=NE,spd=40.0km/h,eta=18min,zone="郑州城区"}\n'
    "NNNN\n"
).encode("utf-8")

OOB_RECALL_STREAM = (
    "ZCZC 602\n"
    'MSG_ID=ACC-OOB;STATION=Z9371;LEVEL=BLUE;TITLE="越界隔离回收"\n'
    'CELL{id=C-OK,az=100.0°,rng=25.0km,dbz=36.0,vil=10.0}\n'
    'TRACK{id=T-OK,dir=E,spd=35.0km/h,eta=20min}\n'
    "CELL{id=C-BAD,az=415.0°,rng=999.0km,dbz=50.0}\n"
    "NNNN\n"
).encode("utf-8")

TRUNC_RECALL_STREAM = (
    "ZCZC 603\n"
    'MSG_ID=ACC-TRUNC;STATION=Z9371;LEVEL=BLUE;TITLE="截断隔离回收"\n'
    'CELL{id=C-T,az=120.0°,rng=28.0km,dbz=35.0,vil=9.0}\n'
    'TRACK{id=T-T,dir=NE,spd=38.0km/h,eta=16min}\n'
).encode("utf-8")

ORANGE_EMPTY_STREAM = (
    "ZCZC 604\n"
    'MSG_ID=ACC-ORANGE-EMPTY;STATION=Z9371;LEVEL=ORANGE;TITLE="无单体橙警"\n'
    "NNNN\n"
).encode("utf-8")

TORNADO_EMPTY_STREAM = (
    "ZCZC 605\n"
    'MSG_ID=ACC-TORNADO-EMPTY;STATION=Z9371;LEVEL=YELLOW;HAZARD=TORNADO;'
    'TITLE="无单体龙卷报"\n'
    "NNNN\n"
).encode("utf-8")


def _change_kinds(summary: dict, bulletin_id: str) -> list[dict]:
    return [c for c in summary["alert_changes"] if c["bulletin_id"] == bulletin_id]


class TestAlertChangeLedgerAcceptance(unittest.TestCase):
    """End-to-end clauses of the radar alert ledger recall/replay requirement."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _pipeline(self) -> ConvectiveWirePipeline:
        return ConvectiveWirePipeline(data_dir=str(self.data_dir))

    def test_upgrade_to_red_recalls_prior_weak_echoes_and_commits_red(self) -> None:
        pipe = self._pipeline()
        try:
            summary = pipe.process_wire_stream(
                "acc-upgrade", "Z9371", [UPGRADE_RED_STREAM], close_eof=True
            )
            changes = _change_kinds(summary, "ACC-UPGRADE-RED")
            kinds = [c["change_type"] for c in changes]
            self.assertEqual(kinds.count("EARLY_EMIT"), 2)  # weak CELL + TRACK
            retracts = [c for c in changes if c["change_type"] == "RETRACT"]
            self.assertEqual(len(retracts), 2)
            self.assertTrue(
                all(c["reason_code"] == "UPGRADED_TO_RED" for c in retracts),
                [c["reason_code"] for c in retracts],
            )
            finals = [c for c in changes if c["change_type"] == "FINAL_COMMIT"]
            self.assertEqual(len(finals), 1)
            self.assertEqual(finals[0]["severity"], "RED")

            alerts = pipe.wal.list_alerts("Z9371")
            self.assertEqual(
                [a.bulletin_id for a in alerts if a.bulletin_id == "ACC-UPGRADE-RED"],
                ["ACC-UPGRADE-RED"],
            )
            red = [a for a in alerts if a.bulletin_id == "ACC-UPGRADE-RED"][0]
            self.assertEqual(red.severity, "RED")

            ledger = pipe.replay_alert_ledger("Z9371", "acc-upgrade")
            entry = next(e for e in ledger["ledger"] if e["bulletin_id"] == "ACC-UPGRADE-RED")
            self.assertEqual(entry["status"], "COMMITTED")
            self.assertEqual(entry["severity"], "RED")
            self.assertEqual(entry["active_echoes"], [])
            self.assertEqual(len(entry["retractions"]), 2)
            self.assertIsNotNone(entry["final_alert"])
        finally:
            pipe.close()

    def test_oob_quarantine_recalls_early_echoes_and_leaves_no_alert(self) -> None:
        pipe = self._pipeline()
        try:
            summary = pipe.process_wire_stream(
                "acc-oob", "Z9371", [OOB_RECALL_STREAM], close_eof=True
            )
            decisions = [
                d for d in summary["decisions"] if d["bulletin_id"] == "ACC-OOB"
            ]
            self.assertTrue(any(d["action"] == "QUARANTINED" for d in decisions))
            qcodes = [q["fault_code"] for q in summary["quarantined"]]
            self.assertTrue(any("AZIMUTH_OUT_OF_RANGE" in c for c in qcodes))

            changes = _change_kinds(summary, "ACC-OOB")
            reasons = {c["reason_code"] for c in changes if c["change_type"] == "RETRACT"}
            self.assertIn("QUARANTINED_INVALID_COORDINATES", reasons)
            self.assertTrue(any(c["change_type"] == "EARLY_EMIT" for c in changes))

            self.assertEqual(
                [a for a in pipe.wal.list_alerts("Z9371") if a.bulletin_id == "ACC-OOB"],
                [],
            )
            ledger = pipe.replay_alert_ledger("Z9371", "acc-oob")
            entry = next(e for e in ledger["ledger"] if e["bulletin_id"] == "ACC-OOB")
            self.assertEqual(entry["status"], "RETRACTED")
            self.assertEqual(entry["active_echoes"], [])
            self.assertIsNone(entry["final_alert"])
        finally:
            pipe.close()

    def test_truncated_tail_recalls_early_echoes_at_eof(self) -> None:
        pipe = self._pipeline()
        try:
            pipe.open_session("acc-trunc", "Z9371")
            # Feed the partial frame without EOF first, then flush EOF in a
            # separate call so the early emissions precede the truncation fault.
            rep1 = pipe.process_chunk("acc-trunc", TRUNC_RECALL_STREAM, eof=False)
            self.assertGreaterEqual(len(rep1.early_emissions), 2)
            rep2 = pipe.process_chunk("acc-trunc", b"", eof=True)
            fault_codes = [q.fault_code for q in rep2.quarantined]
            self.assertTrue(any("TRUNCATED_EOF_FRAME" in c for c in fault_codes))
            retract_decisions = [
                d for d in rep2.decisions if d.action.value == "RETRACT_EARLY_EMISSION"
            ]
            self.assertGreaterEqual(len(retract_decisions), 1)
            retract_records = [c for d in retract_decisions for c in d.changes]
            self.assertTrue(
                all(c.reason_code == "QUARANTINED_FRAME_FAULT" for c in retract_records)
            )

            ledger = pipe.replay_alert_ledger("Z9371", "acc-trunc")
            entry = next(e for e in ledger["ledger"] if e["bulletin_id"] == "ACC-TRUNC")
            self.assertEqual(entry["status"], "RETRACTED")
            self.assertEqual(entry["active_echoes"], [])
            self.assertEqual(
                [a for a in pipe.wal.list_alerts("Z9371") if a.bulletin_id == "ACC-TRUNC"],
                [],
            )
        finally:
            pipe.close()

    def test_orange_and_tornado_without_cells_are_not_released(self) -> None:
        pipe = self._pipeline()
        try:
            for stream, bulletin_id, code in (
                (ORANGE_EMPTY_STREAM, "ACC-ORANGE-EMPTY", "UNSUBSTANTIATED_ORANGE_NO_CELLS"),
                (TORNADO_EMPTY_STREAM, "ACC-TORNADO-EMPTY", "TORNADO_WITHOUT_VALID_CELL"),
            ):
                summary = pipe.process_wire_stream(
                    f"s-{bulletin_id}", "Z9371", [stream], close_eof=True
                )
                dec = next(d for d in summary["decisions"] if d["bulletin_id"] == bulletin_id)
                self.assertEqual(dec["action"], "QUARANTINED", bulletin_id)
                self.assertTrue(
                    any(code in q["fault_code"] for q in summary["quarantined"]),
                    f"{bulletin_id} missing quarantine code {code}",
                )
            ids = {a.bulletin_id for a in pipe.wal.list_alerts("Z9371")}
            self.assertNotIn("ACC-ORANGE-EMPTY", ids)
            self.assertNotIn("ACC-TORNADO-EMPTY", ids)
        finally:
            pipe.close()

    def test_arbitrary_splits_match_whole_packet_alert_changes(self) -> None:
        corpus = b"\xef\xbb\xbf" + UPGRADE_RED_STREAM + b"\n" + OOB_RECALL_STREAM + b"\n" + TRUNC_RECALL_STREAM
        report = ConvectiveWirePipeline.verify_split_equivalence(
            corpus, station_code="Z9371", seed=20261208
        )
        self.assertTrue(report.equivalent, "full signature mismatch across splits")
        self.assertTrue(report.alert_changes_equivalent, "alert change mismatch across splits")
        whole = report.change_signatures["whole"]
        byte_mode = report.change_signatures["single_byte"]
        rand_mode = report.change_signatures["random_chunk"]
        self.assertEqual(whole, byte_mode)
        self.assertEqual(whole, rand_mode)
        # The change sequence must contain the mandated recall reasons.
        reasons = {c["reason_code"] for c in whole if c["change_type"] == "RETRACT"}
        self.assertIn("UPGRADED_TO_RED", reasons)
        self.assertIn("QUARANTINED_INVALID_COORDINATES", reasons)
        self.assertIn("QUARANTINED_FRAME_FAULT", reasons)

    def test_ledger_replay_survives_pipeline_restart(self) -> None:
        pipe = self._pipeline()
        try:
            pipe.process_wire_stream("persist-s", "Z9371", [UPGRADE_RED_STREAM], close_eof=True)
        finally:
            pipe.close()

        # A brand-new pipeline over the same WAL directory replays the台账.
        pipe2 = self._pipeline()
        try:
            report = pipe2.replay_alert_ledger("Z9371", "persist-s")
            self.assertGreaterEqual(report["change_count"], 5)
            entry = next(e for e in report["ledger"] if e["bulletin_id"] == "ACC-UPGRADE-RED")
            self.assertEqual(entry["status"], "COMMITTED")
            self.assertEqual(entry["severity"], "RED")
            self.assertEqual(len(report["quarantined"]), 0)
        finally:
            pipe2.close()

    def test_replay_cli_wal_mode_and_fault_replay_command(self) -> None:
        data_dir = str(self.data_dir)
        # Persist a scenario via the pipeline.
        pipe = self._pipeline()
        try:
            pipe.process_wire_stream("cli-s", "Z9371", [UPGRADE_RED_STREAM], close_eof=True)
        finally:
            pipe.close()

        result = run_replay(data_dir=data_dir, station="Z9371")
        self.assertTrue(result["ok"])
        self.assertEqual(result["mode"], "wal-ledger")
        self.assertTrue(
            any(e["bulletin_id"] == "ACC-UPGRADE-RED" and e["status"] == "COMMITTED"
                for e in result["ledger"])
        )

        fault = run_fault_replay(seed=11, iterations=2, data_dir=data_dir)
        self.assertTrue(fault["ok"], json.dumps(fault["recall_invariants"], ensure_ascii=False))
        self.assertTrue(fault["recall_split_equivalence"]["alert_changes_equivalent"])

    def test_replay_cli_stream_file_with_split_comparison(self) -> None:
        capture = Path(self._tmp.name) / "capture.bin"
        capture.write_bytes(build_recall_scenario_stream())
        result = run_replay(
            data_dir=str(self.data_dir),
            station="Z9371",
            stream_file=str(capture),
            chunk_size=5,
            compare_splits=True,
            seed=3,
        )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["mode"], "stream-file")
        self.assertGreater(result["retraction_count"], 0)
        self.assertTrue(result["split_equivalence"]["equivalent"])
        self.assertTrue(result["split_equivalence"]["alert_changes_equivalent"])


if __name__ == "__main__":
    unittest.main()
