"""Unit tests for radar polar-to-WGS84 restoration, DMS parsing, and physical threshold guard."""

from __future__ import annotations

import unittest

from convective_wire_nlp.grid_coord_guard import (
    CoordViolationCode,
    GridCoordGuard,
    haversine_km,
    parse_dms_or_decimal,
    polar_to_wgs84,
)
from convective_wire_nlp.radar_alert_wal import CalibrationProfile
from convective_wire_nlp.weather_bulletin_fsm import ParsedBulletin, RawCellReading


class TestGridCoordGuard(unittest.TestCase):
    """Verify geodesic coordinate recovery, DMS parsing, drift checks, and calibration guards."""

    def setUp(self) -> None:
        self.profile = CalibrationProfile(
            station_code="Z9371",
            calib_version="CAL-2026.12-R1",
            origin_lat=34.7061,
            origin_lon=113.6972,
            az_offset_deg=0.4,
            max_range_km=230.0,
            min_dbz=15.0,
            severe_dbz=55.0,
            severe_vil_kgm2=42.0,
            max_coord_drift_km=15.0,
        )
        self.guard = GridCoordGuard(grid_step_deg=0.05)

    def test_dms_parsing_and_hemisphere_signs(self) -> None:
        lat = parse_dms_or_decimal("34°31′12″N", is_lat=True)
        lon = parse_dms_or_decimal("113°23′06″E", is_lat=False)
        south = parse_dms_or_decimal("12°30′00″S", is_lat=True)
        west = parse_dms_or_decimal("75°15′00″W", is_lat=False)
        self.assertAlmostEqual(lat, 34.52, places=4)
        self.assertAlmostEqual(lon, 113.385, places=4)
        self.assertAlmostEqual(south, -12.5, places=4)
        self.assertAlmostEqual(west, -75.25, places=4)
        with self.assertRaises(ValueError):
            parse_dms_or_decimal("34°65′00″N", is_lat=True)

    def test_polar_to_wgs84_and_haversine_distance_roundtrip(self) -> None:
        lat, lon, corr_az = polar_to_wgs84(
            self.profile.origin_lat,
            self.profile.origin_lon,
            azimuth_deg=228.5,
            az_offset_deg=self.profile.az_offset_deg,
            range_km=41.2,
        )
        self.assertAlmostEqual(corr_az, 228.9, places=4)
        dist = haversine_km(self.profile.origin_lat, self.profile.origin_lon, lat, lon)
        self.assertAlmostEqual(dist, 41.2, places=2)
        self.assertLess(lat, self.profile.origin_lat)
        self.assertLess(lon, self.profile.origin_lon)

    def test_valid_cell_restores_grid_id_and_severe_flag(self) -> None:
        cell = RawCellReading(
            cell_id="C01",
            az_raw="228.5°",
            rng_raw="41.2km",
            dbz_raw="66.5",
            vil_raw="58.0",
            top_raw="13.4km",
            lat_raw="34°27′36″N",
            lon_raw="113°21′36″E",
            location="新密伏羲山",
            core_dbz_raw="68.5",
            core_rot_raw="20.0",
        )
        outcome = self.guard.validate_cell(cell, self.profile, "CAL-2026.12-R1")
        self.assertTrue(outcome.valid)
        assert outcome.cell is not None
        self.assertTrue(outcome.cell.is_severe_physical)
        self.assertTrue(outcome.cell.grid_id.startswith("G"))
        self.assertLess(outcome.cell.drift_km, 5.0)

    def test_excessive_polar_vs_explicit_coord_drift_rejected(self) -> None:
        # Polar points SW ~41km, but explicit lat/lon points far NE in Beijing.
        cell = RawCellReading(
            cell_id="C-DRIFT",
            az_raw="228.5°",
            rng_raw="41.2km",
            dbz_raw="60.0",
            lat_raw="39°54′00″N",
            lon_raw="116°24′00″E",
        )
        outcome = self.guard.validate_cell(cell, self.profile, "CAL-2026.12-R1")
        self.assertFalse(outcome.valid)
        self.assertEqual(outcome.violation, CoordViolationCode.COORD_DRIFT_MISMATCH)

    def test_out_of_bounds_azimuth_range_and_dbz_rejected(self) -> None:
        bad_az = RawCellReading(cell_id="C1", az_raw="375.0°", rng_raw="20km", dbz_raw="40")
        bad_rng = RawCellReading(cell_id="C2", az_raw="45.0°", rng_raw="310km", dbz_raw="40")
        bad_dbz = RawCellReading(cell_id="C3", az_raw="45.0°", rng_raw="20km", dbz_raw="98.0")
        self.assertEqual(
            self.guard.validate_cell(bad_az, self.profile, "CAL-2026.12-R1").violation,
            CoordViolationCode.AZIMUTH_OUT_OF_RANGE,
        )
        self.assertEqual(
            self.guard.validate_cell(bad_rng, self.profile, "CAL-2026.12-R1").violation,
            CoordViolationCode.RANGE_OUT_OF_BOUNDS,
        )
        self.assertEqual(
            self.guard.validate_cell(bad_dbz, self.profile, "CAL-2026.12-R1").violation,
            CoordViolationCode.DBZ_OUT_OF_BOUNDS,
        )

    def test_calibration_version_and_meter_unit_conversion(self) -> None:
        cell_m = RawCellReading(cell_id="CM", az_raw="90°", rng_raw="12,500m", dbz_raw="42.0")
        ok = self.guard.validate_cell(cell_m, self.profile, "CAL-2026.12-R1")
        self.assertTrue(ok.valid)
        assert ok.cell is not None
        self.assertAlmostEqual(ok.cell.range_km, 12.5, places=3)

        bulletin = ParsedBulletin(
            seq_num="101",
            wmo_header="WSCI40 ZBAA 080900",
            bulletin_id="B-VER",
            station_code="Z9371",
            declared_level="BLUE",
            hazard_tags=(),
            title="版本不匹配",
            notes=(),
            calib_ver_hint="CAL-OLD-R0",
            cells=(cell_m,),
        )
        res = self.guard.validate_bulletin_cells(bulletin, self.profile, "CAL-2026.12-R1")
        self.assertFalse(res.valid)
        self.assertEqual(res.violations[0][1], CoordViolationCode.CALIBRATION_VERSION_MISMATCH)


if __name__ == "__main__":
    unittest.main()
