"""Unit tests for SQLite WAL storage, optimistic calibration locks, and alert dedup."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from convective_wire_nlp.radar_alert_wal import (
    AlertCommitStatus,
    AlertRecord,
    CalibrationConflictError,
    CalibrationProfile,
    QuarantineRecord,
    RadarAlertWalStore,
    SessionCheckpoint,
    WalStorageError,
)


class TestRadarAlertWal(unittest.TestCase):
    """Verify SQLite WAL durability, optimistic locking, rollback, and idempotency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "wal_test.sqlite3"
        self.store = RadarAlertWalStore(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_wal_mode_and_default_station_seed(self) -> None:
        self.assertEqual(self.store.journal_mode(), "wal")
        active = self.store.get_active_calibration("Z9371")
        self.assertIsNotNone(active)
        assert active is not None
        self.assertEqual(active.calib_version, "CAL-2026.12-R1")
        self.assertEqual(active.optimistic_rev, 1)
        counts = self.store.summary_counts()
        self.assertGreaterEqual(counts["stations"], 3)

    def test_optimistic_lock_rejects_stale_calibration_revision(self) -> None:
        active = self.store.get_active_calibration("Z9371")
        assert active is not None
        v2 = CalibrationProfile(
            station_code="Z9371",
            calib_version="CAL-2026.12-R2",
            origin_lat=active.origin_lat,
            origin_lon=active.origin_lon,
            az_offset_deg=1.1,
            max_range_km=230.0,
            min_dbz=15.0,
            severe_dbz=55.0,
            severe_vil_kgm2=42.0,
        )
        updated = self.store.update_calibration_optimistic(v2, expected_rev=1)
        self.assertEqual(updated.optimistic_rev, 2)
        self.assertEqual(updated.calib_version, "CAL-2026.12-R2")

        stale_v3 = CalibrationProfile(
            station_code="Z9371",
            calib_version="CAL-2026.12-R3",
            origin_lat=active.origin_lat,
            origin_lon=active.origin_lon,
            az_offset_deg=1.5,
            max_range_km=230.0,
            min_dbz=15.0,
            severe_dbz=55.0,
            severe_vil_kgm2=42.0,
        )
        with self.assertRaises(CalibrationConflictError) as ctx:
            self.store.update_calibration_optimistic(stale_v3, expected_rev=1)
        self.assertEqual(ctx.exception.expected_rev, 1)
        self.assertEqual(ctx.exception.actual_rev, 2)

    def test_calibration_rollback_invalidates_active_sessions(self) -> None:
        self.store.upsert_session_checkpoint(
            SessionCheckpoint(
                session_id="sess-r1",
                station_code="Z9371",
                bound_calib_version="CAL-2026.12-R1",
                consumed_bytes=120,
                consumed_chars=110,
                status="ACTIVE",
            )
        )
        active = self.store.get_active_calibration("Z9371")
        assert active is not None
        v2 = CalibrationProfile(
            station_code="Z9371",
            calib_version="CAL-2026.12-R2",
            origin_lat=active.origin_lat,
            origin_lon=active.origin_lon,
            az_offset_deg=0.8,
            max_range_km=230.0,
            min_dbz=15.0,
            severe_dbz=55.0,
            severe_vil_kgm2=42.0,
        )
        self.store.update_calibration_optimistic(v2, expected_rev=1)
        stale_cp = self.store.get_session_checkpoint("sess-r1")
        assert stale_cp is not None
        self.assertEqual(stale_cp.status, "VERSION_STALE")
        self.assertIn("CAL-2026.12-R2", stale_cp.invalidated_reason)

        rolled = self.store.rollback_calibration("Z9371", "CAL-2026.12-R1", expected_rev=2)
        self.assertEqual(rolled.calib_version, "CAL-2026.12-R1")
        self.assertEqual(rolled.optimistic_rev, 3)

    def test_idempotent_alert_dedup_prevents_double_commit(self) -> None:
        rec = AlertRecord(
            dedup_key="dedup-z9371-001",
            bulletin_id="CN-Z9371-001",
            station_code="Z9371",
            calib_version="CAL-2026.12-R1",
            severity="RED",
            declared_severity="RED",
            release_mode="BUFFERED_VERIFIED",
            hazard_tags=("HAIL", "TORNADO"),
            title="新密冰雹红色预警",
            cells=({"cell_id": "C01", "dbz": 66.5},),
        )
        first = self.store.commit_alert_idempotent(rec)
        second = self.store.commit_alert_idempotent(rec)
        self.assertEqual(first.status, AlertCommitStatus.COMMITTED)
        self.assertEqual(second.status, AlertCommitStatus.DUPLICATE_SUPPRESSED)
        self.assertEqual(len(self.store.list_alerts(station_code="Z9371")), 1)

    def test_commit_rejects_stale_calibration_version_alert(self) -> None:
        rec = AlertRecord(
            dedup_key="dedup-z9371-old",
            bulletin_id="CN-Z9371-OLD",
            station_code="Z9371",
            calib_version="CAL-OLD-R0",
            severity="ORANGE",
            declared_severity="ORANGE",
            release_mode="BUFFERED_VERIFIED",
            hazard_tags=("HAIL",),
            title="旧标定残报",
        )
        outcome = self.store.commit_alert_idempotent(rec, require_active_version=True)
        self.assertEqual(outcome.status, AlertCommitStatus.STALE_VERSION_REJECTED)
        self.assertEqual(outcome.active_calib_version, "CAL-2026.12-R1")
        self.assertEqual(len(self.store.list_alerts(station_code="Z9371")), 0)

    def test_quarantine_persistence_and_invalid_profile_validation(self) -> None:
        entry = QuarantineRecord(
            quarantine_id="QRN-Z9371-001",
            session_id="sess-q",
            station_code="Z9371",
            calib_version="CAL-2026.12-R1",
            fault_code="TRUNCATED_EOF:TRUNCATED_EOF_FRAME",
            byte_offset=42,
            char_offset=38,
            raw_excerpt="ZCZC 104 CELL{id=C01",
            resync_offset=42,
            detail="Missing NNNN terminator",
        )
        self.store.record_quarantine(entry)
        rows = self.store.list_quarantined("Z9371")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].quarantine_id, "QRN-Z9371-001")

        bad_profile = CalibrationProfile(
            station_code="Z9999",
            calib_version="CAL-BAD",
            origin_lat=120.0,
            origin_lon=113.0,
            az_offset_deg=0.0,
            max_range_km=200.0,
            min_dbz=15.0,
            severe_dbz=55.0,
            severe_vil_kgm2=40.0,
        )
        with self.assertRaises(WalStorageError):
            self.store.update_calibration_optimistic(bad_profile, expected_rev=0)


if __name__ == "__main__":
    unittest.main()
