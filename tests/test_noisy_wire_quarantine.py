"""Unit tests for noisy radar wire quarantine, ZCZC resync, and fault burst alarms."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from convective_wire_nlp.coordinator import ConvectiveWirePipeline
from convective_wire_nlp.noisy_wire_quarantine import (
    NoisyWireQuarantine,
    QuarantineConfig,
    QuarantineReason,
)
from convective_wire_nlp.radar_alert_wal import RadarAlertWalStore
from convective_wire_nlp.weather_bulletin_fsm import FsmEvent, FsmEventKind


class TestNoisyWireQuarantine(unittest.TestCase):
    """Verify quarantine persistence, raw/text ZCZC resynchronization, and recovery."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.wal = RadarAlertWalStore(Path(self._tmp.name) / "quarantine_test.sqlite3")
        self.quarantine = NoisyWireQuarantine(
            self.wal,
            config=QuarantineConfig(burst_window_size=6, burst_alarm_threshold=3),
        )

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_resync_raw_buffer_skips_binary_noise_to_valid_zczc(self) -> None:
        raw = b'\xff\xfe\x80NOISE"ZCZC"EMBEDDED\r\nZCZC 104\r\nMSG_ID=OK\r\nNNNN\r\n'
        plan = self.quarantine.resync_raw_buffer(raw, start_offset=0)
        self.assertTrue(plan.found_marker)
        self.assertEqual(raw[plan.next_marker_offset : plan.next_marker_offset + 8], b"ZCZC 104")
        self.assertGreater(plan.skipped_units, 10)

    def test_resync_text_stream_handles_missing_marker_gracefully(self) -> None:
        text = "\ufffd\ufffdCORRUPT_TAIL_NO_HEADER"
        plan = self.quarantine.resync_text_stream(text, start_offset=0)
        self.assertFalse(plan.found_marker)
        self.assertEqual(plan.next_marker_offset, len(text))
        self.assertEqual(plan.skipped_units, len(text))

    def test_resync_recovers_after_corrupted_nested_frame(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = ConvectiveWirePipeline(data_dir=tmpdir)
            try:
                raw = (
                    b"\xff\xfeGARBAGE\n"
                    b"ZCZC 301\nMSG_ID=NEST-BAD;STATION=Z9371;LEVEL=BLUE\n"
                    b"CELL{a={b={c={d={e={f=1}}}}}}\nNNNN\n"
                    + (
                        "ZCZC 302\n"
                        'MSG_ID=RECOVER-302;STATION=Z9371;LEVEL=BLUE;TITLE="重同步恢复"\n'
                        "CELL{id=C01,az=110.0°,rng=32.0km,dbz=36.0,vil=12.0}\n"
                        "NNNN\n"
                    ).encode("utf-8")
                )
                summary = pipe.process_wire_stream("q-rec", "Z9371", [raw[:11], raw[11:45], raw[45:]])
                self.assertGreaterEqual(len(summary["quarantined"]), 1)
                released = [
                    d for d in summary["decisions"] if d["action"].startswith("RELEASED_")
                ]
                self.assertEqual(len(released), 1)
                self.assertEqual(released[0]["bulletin_id"], "RECOVER-302")
            finally:
                pipe.close()

    def test_truncated_bulletin_before_next_zczc_resyncs(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = ConvectiveWirePipeline(data_dir=tmpdir)
            try:
                raw = (
                    "ZCZC 401\n"
                    'MSG_ID=TRUNC-401;STATION=Z9371;LEVEL=RED;HAZARD=HAIL\n'
                    "CELL{id=C01,az=140.0°,rng=35.0km,dbz=64.0\n"
                    "ZCZC 402\n"
                    'MSG_ID=CLEAN-402;STATION=Z9371;LEVEL=RED;HAZARD=HAIL;TITLE="完整强对流"\n'
                    "CELL{id=C02,az=142.0°,rng=36.0km,dbz=65.0,vil=52.0}\n"
                    "NNNN\n"
                ).encode("utf-8")
                summary = pipe.process_wire_stream("q-trunc", "Z9371", [raw[i : i + 5] for i in range(0, len(raw), 5)])
                fault_codes = [q["fault_code"] for q in summary["quarantined"]]
                self.assertTrue(any("TRUNCATED_BEFORE_NEXT_ZCZC" in fc for fc in fault_codes))
                alerts = pipe.wal.list_alerts("Z9371")
                self.assertEqual(len(alerts), 1)
                self.assertEqual(alerts[0].bulletin_id, "CLEAN-402")
            finally:
                pipe.close()

    def test_fsm_fault_persisted_and_burst_alarm_triggered_and_decays(self) -> None:
        for idx in range(3):
            ev = FsmEvent(
                kind=FsmEventKind.FRAME_FAULT,
                start_char=idx * 20,
                end_char=idx * 20 + 15,
                fault_code="TRUNCATED_EOF_FRAME",
                detail="Truncated bulletin tail",
                raw_excerpt=f"ZCZC {idx}",
            )
            self.quarantine.isolate_fsm_fault("s-burst", "Z9371", "CAL-2026.12-R1", ev, idx * 25)
        health = self.quarantine.station_health("Z9371")
        self.assertTrue(health.burst_alarm_active)
        self.assertEqual(health.total_quarantined, 3)

        # Six healthy frames flush the sliding window and clear the burst alarm.
        for _ in range(6):
            self.quarantine.record_healthy_frame("Z9371")
        self.assertFalse(self.quarantine.station_health("Z9371").burst_alarm_active)

    def test_isolate_frame_generates_deterministic_id_and_persists_wal(self) -> None:
        r1 = self.quarantine.isolate_frame(
            session_id="s-det",
            station_code="Z9200",
            calib_version="CAL-2026.12-R1",
            reason=QuarantineReason.INVALID_COORDINATES,
            fault_code="AZIMUTH_OUT_OF_RANGE",
            byte_offset=12,
            char_offset=10,
            raw_excerpt="CELL{az=450°}",
            detail="Azimuth 450 >= 360",
        )
        r2 = self.quarantine.isolate_frame(
            session_id="s-det",
            station_code="Z9200",
            calib_version="CAL-2026.12-R1",
            reason=QuarantineReason.INVALID_COORDINATES,
            fault_code="AZIMUTH_OUT_OF_RANGE",
            byte_offset=99,
            char_offset=10,
            raw_excerpt="CELL{az=450°}",
            detail="Azimuth 450 >= 360",
        )
        self.assertEqual(r1.quarantine_id, r2.quarantine_id)
        rows = self.wal.list_quarantined("Z9200")
        self.assertEqual(len(rows), 1)


if __name__ == "__main__":
    unittest.main()
