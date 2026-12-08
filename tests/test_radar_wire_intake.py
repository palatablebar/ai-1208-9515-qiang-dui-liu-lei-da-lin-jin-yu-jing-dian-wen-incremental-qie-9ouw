"""Unit tests for multi-station radar wire intake, backpressure quotas, and version binding."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from convective_wire_nlp.radar_alert_wal import CalibrationProfile, RadarAlertWalStore
from convective_wire_nlp.radar_wire_intake import (
    BufferBackpressureError,
    IntakeConfig,
    IntakeError,
    RadarWireIntake,
    SessionLifecycle,
)


class TestRadarWireIntake(unittest.TestCase):
    """Verify station session isolation, bounded buffer backpressure, and version propagation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.wal = RadarAlertWalStore(Path(self._tmp.name) / "intake_test.sqlite3")
        self.intake = RadarWireIntake(
            self.wal,
            config=IntakeConfig(
                max_session_buffer_bytes=128,
                max_global_buffer_bytes=256,
                max_sessions=8,
            ),
        )

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_multi_station_sessions_isolated_across_split_utf8(self) -> None:
        self.intake.open_session("s-zz", "Z9371")
        self.intake.open_session("s-gz", "Z9200")
        zz_raw = "郑州新密".encode("utf-8")
        gz_raw = "广州番禺".encode("utf-8")
        # Interleave partial UTF-8 sequences for two stations concurrently.
        self.intake.enqueue_chunk("s-zz", zz_raw[:4])
        self.intake.enqueue_chunk("s-gz", gz_raw[:5])
        d1 = self.intake.drain_decoded("s-zz")
        d2 = self.intake.drain_decoded("s-gz")
        self.intake.enqueue_chunk("s-zz", zz_raw[4:])
        self.intake.enqueue_chunk("s-gz", gz_raw[5:])
        d3 = self.intake.drain_decoded("s-zz", eof=True)
        d4 = self.intake.drain_decoded("s-gz", eof=True)
        self.assertEqual(d1.text + d3.text, "郑州新密")
        self.assertEqual(d2.text + d4.text, "广州番禺")
        self.assertEqual(d1.station_code, "Z9371")
        self.assertEqual(d2.station_code, "Z9200")

    def test_session_buffer_quota_raises_backpressure_error(self) -> None:
        self.intake.open_session("s-bp", "Z9371")
        self.intake.enqueue_chunk("s-bp", b"A" * 100)
        with self.assertRaises(BufferBackpressureError) as ctx:
            self.intake.enqueue_chunk("s-bp", b"B" * 40)
        self.assertEqual(ctx.exception.limit_bytes, 128)
        status = self.intake.get_session_status("s-bp")
        self.assertEqual(status.lifecycle, SessionLifecycle.BACKPRESSURED)
        # Draining queued bytes relieves backpressure cleanly.
        drained = self.intake.drain_decoded("s-bp")
        self.assertEqual(drained.consumed_bytes, 100)
        self.assertEqual(self.intake.get_session_status("s-bp").lifecycle, SessionLifecycle.ACTIVE)

    def test_global_buffer_quota_protects_across_sessions(self) -> None:
        self.intake.open_session("s1", "Z9371")
        self.intake.open_session("s2", "Z9200")
        self.intake.open_session("s3", "Z9512")
        self.intake.enqueue_chunk("s1", b"X" * 120)
        self.intake.enqueue_chunk("s2", b"Y" * 120)
        with self.assertRaises(BufferBackpressureError):
            self.intake.enqueue_chunk("s3", b"Z" * 30)

    def test_calibration_version_upgrade_isolates_stale_partial_frame(self) -> None:
        snap = self.intake.open_session("s-ver", "Z9371")
        self.assertEqual(snap.bound_calib_version, "CAL-2026.12-R1")
        self.intake.enqueue_chunk("s-ver", b"ZCZC 101\nMSG_ID=OLD-PARTIAL\n")

        active = self.wal.get_active_calibration("Z9371")
        assert active is not None
        upgraded = CalibrationProfile(
            station_code="Z9371",
            calib_version="CAL-2026.12-R2",
            origin_lat=active.origin_lat,
            origin_lon=active.origin_lon,
            az_offset_deg=1.0,
            max_range_km=230.0,
            min_dbz=15.0,
            severe_dbz=55.0,
            severe_vil_kgm2=42.0,
        )
        self.wal.update_calibration_optimistic(upgraded, expected_rev=1)

        drain = self.intake.drain_decoded("s-ver")
        self.assertTrue(drain.version_invalidated)
        self.assertEqual(drain.text, "")
        self.assertEqual(drain.active_calib_version, "CAL-2026.12-R2")
        status = self.intake.get_session_status("s-ver")
        self.assertEqual(status.lifecycle, SessionLifecycle.VERSION_STALE)
        self.assertEqual(status.queued_bytes, 0)

    def test_rebind_session_resumes_cleanly_under_new_calibration(self) -> None:
        self.intake.open_session("s-rebind", "Z9371")
        active = self.wal.get_active_calibration("Z9371")
        assert active is not None
        upgraded = CalibrationProfile(
            station_code="Z9371",
            calib_version="CAL-2026.12-R2",
            origin_lat=active.origin_lat,
            origin_lon=active.origin_lon,
            az_offset_deg=1.2,
            max_range_km=230.0,
            min_dbz=15.0,
            severe_dbz=55.0,
            severe_vil_kgm2=42.0,
        )
        self.wal.update_calibration_optimistic(upgraded, expected_rev=1)
        rebound = self.intake.rebind_session_to_active_calibration("s-rebind")
        self.assertEqual(rebound.bound_calib_version, "CAL-2026.12-R2")
        self.assertEqual(rebound.lifecycle, SessionLifecycle.ACTIVE)
        self.intake.enqueue_chunk("s-rebind", b"ZCZC 202\nNNNN\n")
        drain = self.intake.drain_decoded("s-rebind", eof=True)
        self.assertFalse(drain.version_invalidated)
        self.assertEqual(drain.text, "ZCZC 202\nNNNN\n")

    def test_session_station_mismatch_and_closed_session_rejected(self) -> None:
        self.intake.open_session("s-one", "Z9371")
        with self.assertRaises(IntakeError):
            self.intake.open_session("s-one", "Z9200")
        self.intake.close_session("s-one")
        with self.assertRaises(IntakeError):
            self.intake.enqueue_chunk("s-one", b"ZCZC")


if __name__ == "__main__":
    unittest.main()
