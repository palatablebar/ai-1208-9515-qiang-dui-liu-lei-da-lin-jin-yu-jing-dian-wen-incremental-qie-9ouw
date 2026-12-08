"""Unit tests for alert release arbitration, conflict resolution, and calibration rollback."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from convective_wire_nlp.alert_release_policy import (
    AlertReleasePolicy,
    ReleaseAction,
    SeverityRank,
)
from convective_wire_nlp.grid_coord_guard import GridCoordGuard
from convective_wire_nlp.noisy_wire_quarantine import NoisyWireQuarantine
from convective_wire_nlp.radar_alert_wal import CalibrationProfile, RadarAlertWalStore
from convective_wire_nlp.weather_bulletin_fsm import (
    FsmEvent,
    FsmEventKind,
    ParsedBulletin,
    RawCellReading,
    RawTrackReading,
)


class TestAlertReleasePolicy(unittest.TestCase):
    """Verify early-emit vs buffered severe review, multi-rule conflicts, and version safety."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.wal = RadarAlertWalStore(Path(self._tmp.name) / "policy_test.sqlite3")
        self.guard = GridCoordGuard()
        self.quarantine = NoisyWireQuarantine(self.wal)
        self.policy = AlertReleasePolicy(self.wal, self.guard, self.quarantine)

    def tearDown(self) -> None:
        self.wal.close()
        self._tmp.cleanup()

    def test_routine_tracking_early_emits_while_red_hail_defers_to_whole_bulletin(self) -> None:
        routine_ev = FsmEvent(
            kind=FsmEventKind.TRACK_SEGMENT_READY,
            start_char=10,
            end_char=55,
            track=RawTrackReading(track_id="T01", direction="NE", speed_raw="35km/h", zone="中牟"),
            header_snapshot={
                "bulletin_id": "B-TRACK",
                "station_code": "Z9371",
                "declared_level": "BLUE",
                "hazard_tags": [],
            },
        )
        d_routine = self.policy.evaluate_early_segment("s1", "Z9371", "CAL-2026.12-R1", routine_ev)
        self.assertEqual(d_routine.action, ReleaseAction.EARLY_EMIT_TRACKING)
        self.assertIsNotNone(d_routine.early_event)

        red_ev = FsmEvent(
            kind=FsmEventKind.CELL_SEGMENT_READY,
            start_char=10,
            end_char=70,
            cell=RawCellReading(cell_id="C01", az_raw="220°", rng_raw="35km", dbz_raw="66.0", vil_raw="55.0"),
            header_snapshot={
                "bulletin_id": "B-RED",
                "station_code": "Z9371",
                "declared_level": "RED",
                "hazard_tags": ["HAIL", "TORNADO"],
            },
        )
        d_red = self.policy.evaluate_early_segment("s1", "Z9371", "CAL-2026.12-R1", red_ev)
        self.assertEqual(d_red.action, ReleaseAction.DEFER_TO_WHOLE_BULLETIN)
        self.assertIsNone(d_red.early_event)

    def test_physical_hail_tornado_overrides_declared_blue_level(self) -> None:
        # Early emit MUST be suppressed when a BLUE bulletin carries a physically severe cell.
        severe_cell = RawCellReading(
            cell_id="C01",
            az_raw="240.0°",
            rng_raw="32.0km",
            dbz_raw="66.5",
            vil_raw="59.0",
            core_dbz_raw="69.0",
            core_rot_raw="20.0",
        )
        seg_ev = FsmEvent(
            kind=FsmEventKind.CELL_SEGMENT_READY,
            start_char=20,
            end_char=90,
            cell=severe_cell,
            header_snapshot={
                "bulletin_id": "B-CONFLICT",
                "station_code": "Z9371",
                "declared_level": "BLUE",
                "hazard_tags": [],
            },
        )
        early_dec = self.policy.evaluate_early_segment("s1", "Z9371", "CAL-2026.12-R1", seg_ev)
        self.assertEqual(early_dec.action, ReleaseAction.DEFER_PHYSICAL_ESCALATION)

        bulletin = ParsedBulletin(
            seq_num="110",
            wmo_header="WSCI40 ZBAA 080930",
            bulletin_id="B-CONFLICT",
            station_code="Z9371",
            declared_level="BLUE",
            hazard_tags=("HAIL", "TORNADO"),
            title="低报等级但实测冰雹龙卷",
            notes=(),
            calib_ver_hint="",
            cells=(severe_cell,),
        )
        final_dec = self.policy.arbitrate_complete_bulletin("s1", "Z9371", "CAL-2026.12-R1", bulletin)
        self.assertEqual(final_dec.action, ReleaseAction.RELEASED_BUFFERED)
        self.assertEqual(final_dec.effective_severity, SeverityRank.RED.value)
        self.assertTrue(any("PHYSICAL_SEVERITY_ESCALATION" in n for n in final_dec.conflict_notes))

    def test_unsubstantiated_red_alert_held_for_review(self) -> None:
        weak_cell = RawCellReading(cell_id="C01", az_raw="100°", rng_raw="25km", dbz_raw="24.0", vil_raw="4.0")
        weak_red = ParsedBulletin(
            seq_num="111",
            wmo_header="WSCI40 ZBAA 080935",
            bulletin_id="B-WEAK-RED",
            station_code="Z9371",
            declared_level="RED",
            hazard_tags=("HAIL",),
            title="无强回波支撑的红警",
            notes=(),
            calib_ver_hint="",
            cells=(weak_cell,),
        )
        dec = self.policy.arbitrate_complete_bulletin("s1", "Z9371", "CAL-2026.12-R1", weak_red)
        self.assertEqual(dec.effective_severity, SeverityRank.ADVISORY_REVIEW.value)
        self.assertTrue(any("UNSUBSTANTIATED_RED_DOWNGRADED" in n for n in dec.conflict_notes))

        empty_red = ParsedBulletin(
            seq_num="112",
            wmo_header="WSCI40 ZBAA 080936",
            bulletin_id="B-EMPTY-RED",
            station_code="Z9371",
            declared_level="RED",
            hazard_tags=("TORNADO",),
            title="空单体红警",
            notes=(),
            calib_ver_hint="",
            cells=(),
        )
        qdec = self.policy.arbitrate_complete_bulletin("s1", "Z9371", "CAL-2026.12-R1", empty_red)
        self.assertEqual(qdec.action, ReleaseAction.QUARANTINED)

    def test_duplicate_cell_ids_retain_strongest_physical_reading(self) -> None:
        c_low = RawCellReading(cell_id="C01", az_raw="120°", rng_raw="30km", dbz_raw="34.0", vil_raw="10.0")
        c_high = RawCellReading(cell_id="C01", az_raw="120°", rng_raw="30km", dbz_raw="62.0", vil_raw="49.0")
        bulletin = ParsedBulletin(
            seq_num="113",
            wmo_header="WSCI40 ZBAA 080940",
            bulletin_id="B-DUP-CELL",
            station_code="Z9371",
            declared_level="ORANGE",
            hazard_tags=("HAIL",),
            title="重复单体冲突测试",
            notes=(),
            calib_ver_hint="",
            cells=(c_high, c_low),
        )
        dec = self.policy.arbitrate_complete_bulletin("s1", "Z9371", "CAL-2026.12-R1", bulletin)
        self.assertEqual(dec.action, ReleaseAction.RELEASED_BUFFERED)
        assert dec.alert_payload is not None
        self.assertEqual(len(dec.alert_payload["cells"]), 1)
        self.assertEqual(dec.alert_payload["cells"][0]["dbz"], 62.0)
        self.assertTrue(any("CELL_CONFLICT_RESOLVED" in n for n in dec.conflict_notes))

    def test_stale_version_bulletin_rejected_after_rollback(self) -> None:
        active = self.wal.get_active_calibration("Z9371")
        assert active is not None
        v2 = CalibrationProfile(
            station_code="Z9371",
            calib_version="CAL-2026.12-R2",
            origin_lat=active.origin_lat,
            origin_lon=active.origin_lon,
            az_offset_deg=0.9,
            max_range_km=230.0,
            min_dbz=15.0,
            severe_dbz=55.0,
            severe_vil_kgm2=42.0,
        )
        self.wal.update_calibration_optimistic(v2, expected_rev=1)
        self.wal.rollback_calibration("Z9371", "CAL-2026.12-R1", expected_rev=2)

        # Bulletin built under rolled-back CAL-2026.12-R2 MUST be quarantined.
        bulletin = ParsedBulletin(
            seq_num="114",
            wmo_header="WSCI40 ZBAA 080945",
            bulletin_id="B-STALE-V2",
            station_code="Z9371",
            declared_level="ORANGE",
            hazard_tags=("HAIL",),
            title="已回滚标定版本报文",
            notes=(),
            calib_ver_hint="",
            cells=(RawCellReading(cell_id="C01", az_raw="120°", rng_raw="30km", dbz_raw="58.0"),),
        )
        dec = self.policy.arbitrate_complete_bulletin("s-v2", "Z9371", "CAL-2026.12-R2", bulletin)
        self.assertEqual(dec.action, ReleaseAction.QUARANTINED)
        self.assertEqual(len(self.wal.list_alerts("Z9371")), 0)

    def test_retried_identical_bulletin_suppressed_by_dedup_key(self) -> None:
        bulletin = ParsedBulletin(
            seq_num="115",
            wmo_header="WSCI40 ZBAA 080950",
            bulletin_id="B-RETRY",
            station_code="Z9371",
            declared_level="ORANGE",
            hazard_tags=("HAIL",),
            title="重试去重测试",
            notes=(),
            calib_ver_hint="",
            cells=(RawCellReading(cell_id="C01", az_raw="120°", rng_raw="30km", dbz_raw="58.0"),),
        )
        d1 = self.policy.arbitrate_complete_bulletin("s1", "Z9371", "CAL-2026.12-R1", bulletin)
        d2 = self.policy.arbitrate_complete_bulletin("s1", "Z9371", "CAL-2026.12-R1", bulletin)
        self.assertEqual(d1.action, ReleaseAction.RELEASED_BUFFERED)
        self.assertEqual(d2.action, ReleaseAction.DUPLICATE_SUPPRESSED)
        self.assertEqual(d1.dedup_key, d2.dedup_key)


if __name__ == "__main__":
    unittest.main()
