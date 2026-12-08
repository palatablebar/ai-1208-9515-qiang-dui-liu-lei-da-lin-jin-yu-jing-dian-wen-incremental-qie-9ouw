"""Geodesic polar-to-WGS84 restoration, DMS decoding, and radar calibration enforcement."""

from __future__ import annotations

import math
import re
import weakref

from convective_wire_nlp.grid_coord_guard.contracts import (
    BulletinGridCheckResult,
    CellValidationOutcome,
    CoordViolationCode,
    RestoredGridCell,
)
from convective_wire_nlp.radar_alert_wal.contracts import CalibrationProfile
from convective_wire_nlp.weather_bulletin_fsm.contracts import ParsedBulletin, RawCellReading

EARTH_MEAN_RADIUS_KM = 6371.0088
GRID_RESOLUTION_DEG = 0.05

_QUANTITY_RE = re.compile(
    r"^\s*([+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)\s*([A-Za-z/%°]*)\s*$"
)
_DMS_RE = re.compile(
    r"^\s*([+-]?\d+(?:\.\d+)?)\s*°"
    r"(?:\s*(\d+(?:\.\d+)?)\s*[′'])?"
    r"(?:\s*(\d+(?:\.\d+)?)\s*[″\"])?"
    r"\s*([NSEWnsew])?\s*$"
)


def parse_numeric_quantity(raw: str) -> tuple[float, str]:
    """Parse numeric string with optional thousand separators and unit suffix."""
    if not raw or not raw.strip():
        raise ValueError("empty numeric field")
    match = _QUANTITY_RE.match(raw)
    if not match:
        raise ValueError(f"invalid numeric quantity: {raw!r}")
    num_str = match.group(1).replace(",", "")
    unit = match.group(2).lower()
    val = float(num_str)
    if not math.isfinite(val):
        raise ValueError(f"non-finite numeric quantity: {raw!r}")
    return val, unit


def parse_dms_or_decimal(raw: str, is_lat: bool) -> float:
    """Parse degree-minute-second string (e.g. 34°31′12″N) or decimal degrees into float."""
    if not raw or not raw.strip():
        raise ValueError("empty coordinate")
    dms_match = _DMS_RE.match(raw)
    if dms_match:
        deg = float(dms_match.group(1))
        mins = float(dms_match.group(2)) if dms_match.group(2) is not None else 0.0
        secs = float(dms_match.group(3)) if dms_match.group(3) is not None else 0.0
        hemi = (dms_match.group(4) or "").upper()
        if mins < 0.0 or mins >= 60.0 or secs < 0.0 or secs >= 60.0:
            raise ValueError(f"minutes/seconds out of range in {raw!r}")
        if is_lat and hemi in {"E", "W"}:
            raise ValueError(f"invalid latitude hemisphere {hemi}")
        if (not is_lat) and hemi in {"N", "S"}:
            raise ValueError(f"invalid longitude hemisphere {hemi}")
        sign = -1.0 if (deg < 0.0 or hemi in {"S", "W"}) else 1.0
        decimal = sign * (abs(deg) + mins / 60.0 + secs / 3600.0)
    else:
        decimal, unit = parse_numeric_quantity(raw)
        if unit and unit not in {"°", "deg"}:
            raise ValueError(f"unexpected coordinate unit {unit!r}")

    limit = 90.0 if is_lat else 180.0
    if not math.isfinite(decimal) or abs(decimal) > limit:
        raise ValueError(f"coordinate {decimal} outside [-{limit}, {limit}]")
    return decimal


def polar_to_wgs84(
    origin_lat: float,
    origin_lon: float,
    azimuth_deg: float,
    az_offset_deg: float,
    range_km: float,
) -> tuple[float, float, float]:
    """Project radar polar (azimuth, slant range) onto WGS-84 (lat, lon, corrected_azimuth)."""
    corrected_az = (azimuth_deg + az_offset_deg) % 360.0
    lat1 = math.radians(origin_lat)
    lon1 = math.radians(origin_lon)
    bearing = math.radians(corrected_az)
    angular_dist = range_km / EARTH_MEAN_RADIUS_KM

    sin_lat1 = math.sin(lat1)
    cos_lat1 = math.cos(lat1)
    sin_ang = math.sin(angular_dist)
    cos_ang = math.cos(angular_dist)

    sin_lat2 = max(-1.0, min(1.0, sin_lat1 * cos_ang + cos_lat1 * sin_ang * math.cos(bearing)))
    lat2 = math.asin(sin_lat2)
    lon2 = lon1 + math.atan2(
        math.sin(bearing) * sin_ang * cos_lat1,
        cos_ang - sin_lat1 * sin_lat2,
    )
    lat_deg = math.degrees(lat2)
    lon_deg = ((math.degrees(lon2) + 540.0) % 360.0) - 180.0
    return lat_deg, lon_deg, corrected_az


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance in kilometers between two WGS-84 points."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * (math.sin(dlambda / 2.0) ** 2)
    )
    a = max(0.0, min(1.0, a))
    return 2.0 * EARTH_MEAN_RADIUS_KM * math.asin(math.sqrt(a))


def to_mesoscale_grid(
    lat_deg: float,
    lon_deg: float,
    step_deg: float = GRID_RESOLUTION_DEG,
) -> tuple[int, int, str]:
    """Quantize WGS-84 coordinate onto deterministic 0.05-degree nowcast grid index."""
    row = int(math.floor((lat_deg + 90.0) / step_deg))
    col = int(math.floor((lon_deg + 180.0) / step_deg))
    return row, col, f"G{row:04d}_{col:04d}"


class GridCoordGuard:
    """Validates storm cell geometry, reflectivity bounds, and calibration alignment."""

    def __init__(self, grid_step_deg: float = GRID_RESOLUTION_DEG) -> None:
        if grid_step_deg <= 0.0 or grid_step_deg > 1.0:
            raise ValueError("grid_step_deg must be in (0, 1]")
        self.grid_step_deg = grid_step_deg
        # The FSM reuses the same RawCellReading instance in the segment event
        # and in the completed bulletin, so segment-time validation can be
        # reused by whole-bulletin review instead of re-parsing every field.
        self._cell_outcome_cache: "weakref.WeakKeyDictionary[RawCellReading, CellValidationOutcome]" = (
            weakref.WeakKeyDictionary()
        )

    def validate_cell(
        self,
        cell: RawCellReading,
        profile: CalibrationProfile,
        expected_calib_version: str,
    ) -> CellValidationOutcome:
        """Restore coordinates and validate physical & geometric bounds for one storm cell."""
        cached = self._cell_outcome_cache.get(cell)
        if (
            cached is not None
            and cached.valid
            and cached.cell is not None
            and profile.calib_version == expected_calib_version
            and cached.cell.calib_version == profile.calib_version
        ):
            return cached
        outcome = self._validate_cell_uncached(cell, profile, expected_calib_version)
        if outcome.valid:
            self._cell_outcome_cache[cell] = outcome
        return outcome

    def _validate_cell_uncached(
        self,
        cell: RawCellReading,
        profile: CalibrationProfile,
        expected_calib_version: str,
    ) -> CellValidationOutcome:
        """Restore coordinates and validate physical & geometric bounds for one storm cell."""
        if profile.calib_version != expected_calib_version:
            return CellValidationOutcome(
                valid=False,
                violation=CoordViolationCode.CALIBRATION_VERSION_MISMATCH,
                detail=(
                    f"Session/bulletin calibration {expected_calib_version} does not match "
                    f"active profile {profile.calib_version}"
                ),
            )

        try:
            az_val, az_unit = parse_numeric_quantity(cell.az_raw)
            if az_unit and az_unit not in {"°", "deg"}:
                raise ValueError(f"unsupported azimuth unit {az_unit}")
        except ValueError as exc:
            return CellValidationOutcome(
                valid=False,
                violation=CoordViolationCode.MALFORMED_NUMERIC_FIELD,
                detail=f"cell {cell.cell_id} azimuth: {exc}",
            )
        if not (0.0 <= az_val < 360.0):
            return CellValidationOutcome(
                valid=False,
                violation=CoordViolationCode.AZIMUTH_OUT_OF_RANGE,
                detail=f"cell {cell.cell_id} azimuth {az_val} outside [0, 360)",
            )

        try:
            rng_val, rng_unit = parse_numeric_quantity(cell.rng_raw)
            if rng_unit == "m":
                rng_val = rng_val / 1000.0
            elif rng_unit and rng_unit != "km":
                raise ValueError(f"unsupported range unit {rng_unit}")
        except ValueError as exc:
            return CellValidationOutcome(
                valid=False,
                violation=CoordViolationCode.MALFORMED_NUMERIC_FIELD,
                detail=f"cell {cell.cell_id} range: {exc}",
            )
        if not (0.0 < rng_val <= profile.max_range_km):
            return CellValidationOutcome(
                valid=False,
                violation=CoordViolationCode.RANGE_OUT_OF_BOUNDS,
                detail=(
                    f"cell {cell.cell_id} range {rng_val:.2f}km outside "
                    f"(0, {profile.max_range_km:.2f}km]"
                ),
            )

        try:
            dbz_val, dbz_unit = parse_numeric_quantity(cell.dbz_raw)
            if dbz_unit and dbz_unit != "dbz":
                raise ValueError(f"unsupported reflectivity unit {dbz_unit}")
        except ValueError as exc:
            return CellValidationOutcome(
                valid=False,
                violation=CoordViolationCode.MALFORMED_NUMERIC_FIELD,
                detail=f"cell {cell.cell_id} dbz: {exc}",
            )
        if not (-10.0 <= dbz_val <= 85.0):
            return CellValidationOutcome(
                valid=False,
                violation=CoordViolationCode.DBZ_OUT_OF_BOUNDS,
                detail=f"cell {cell.cell_id} reflectivity {dbz_val} dBZ outside [-10, 85]",
            )

        vil_val: float | None = None
        if cell.vil_raw:
            try:
                vil_val, _ = parse_numeric_quantity(cell.vil_raw)
            except ValueError as exc:
                return CellValidationOutcome(
                    valid=False,
                    violation=CoordViolationCode.MALFORMED_NUMERIC_FIELD,
                    detail=f"cell {cell.cell_id} vil: {exc}",
                )
            if not (0.0 <= vil_val <= 120.0):
                return CellValidationOutcome(
                    valid=False,
                    violation=CoordViolationCode.VIL_OUT_OF_BOUNDS,
                    detail=f"cell {cell.cell_id} VIL {vil_val} outside [0, 120]",
                )

        top_val: float | None = None
        if cell.top_raw:
            try:
                top_val, top_unit = parse_numeric_quantity(cell.top_raw)
                if top_unit == "m":
                    top_val = top_val / 1000.0
            except ValueError as exc:
                return CellValidationOutcome(
                    valid=False,
                    violation=CoordViolationCode.MALFORMED_NUMERIC_FIELD,
                    detail=f"cell {cell.cell_id} top: {exc}",
                )

        core_dbz: float | None = None
        if cell.core_dbz_raw:
            try:
                core_dbz, _ = parse_numeric_quantity(cell.core_dbz_raw)
            except ValueError as exc:
                return CellValidationOutcome(
                    valid=False,
                    violation=CoordViolationCode.MALFORMED_NUMERIC_FIELD,
                    detail=f"cell {cell.cell_id} core.dbz: {exc}",
                )

        core_rot: float | None = None
        if cell.core_rot_raw:
            try:
                core_rot, _ = parse_numeric_quantity(cell.core_rot_raw)
            except ValueError as exc:
                return CellValidationOutcome(
                    valid=False,
                    violation=CoordViolationCode.MALFORMED_NUMERIC_FIELD,
                    detail=f"cell {cell.cell_id} core.rot: {exc}",
                )

        restored_lat, restored_lon, corrected_az = polar_to_wgs84(
            profile.origin_lat,
            profile.origin_lon,
            az_val,
            profile.az_offset_deg,
            rng_val,
        )

        explicit_lat: float | None = None
        explicit_lon: float | None = None
        drift_km = 0.0
        if cell.lat_raw or cell.lon_raw:
            if not (cell.lat_raw and cell.lon_raw):
                return CellValidationOutcome(
                    valid=False,
                    violation=CoordViolationCode.LAT_LON_INVALID,
                    detail=f"cell {cell.cell_id} must specify both lat and lon when either is given",
                )
            try:
                explicit_lat = parse_dms_or_decimal(cell.lat_raw, is_lat=True)
                explicit_lon = parse_dms_or_decimal(cell.lon_raw, is_lat=False)
            except ValueError as exc:
                return CellValidationOutcome(
                    valid=False,
                    violation=CoordViolationCode.LAT_LON_INVALID,
                    detail=f"cell {cell.cell_id} explicit DMS/decimal: {exc}",
                )
            drift_km = haversine_km(restored_lat, restored_lon, explicit_lat, explicit_lon)
            if drift_km > profile.max_coord_drift_km:
                return CellValidationOutcome(
                    valid=False,
                    violation=CoordViolationCode.COORD_DRIFT_MISMATCH,
                    detail=(
                        f"cell {cell.cell_id} polar vs explicit lat/lon drift "
                        f"{drift_km:.2f}km exceeds {profile.max_coord_drift_km:.2f}km"
                    ),
                )

        effective_dbz = max(dbz_val, core_dbz) if core_dbz is not None else dbz_val
        is_severe = (
            effective_dbz >= profile.severe_dbz
            or (vil_val is not None and vil_val >= profile.severe_vil_kgm2)
            or (core_rot is not None and core_rot >= 15.0)
        )
        grid_row, grid_col, grid_id = to_mesoscale_grid(
            restored_lat, restored_lon, step_deg=self.grid_step_deg
        )
        restored = RestoredGridCell(
            cell_id=cell.cell_id,
            calib_version=profile.calib_version,
            azimuth_deg=az_val,
            corrected_azimuth_deg=corrected_az,
            range_km=rng_val,
            dbz=dbz_val,
            vil_kgm2=vil_val,
            echo_top_km=top_val,
            core_dbz=core_dbz,
            core_rotation=core_rot,
            restored_lat=restored_lat,
            restored_lon=restored_lon,
            explicit_lat=explicit_lat,
            explicit_lon=explicit_lon,
            drift_km=drift_km,
            grid_row=grid_row,
            grid_col=grid_col,
            grid_id=grid_id,
            location=cell.location,
            is_severe_physical=is_severe,
        )
        return CellValidationOutcome(valid=True, cell=restored)

    def validate_bulletin_cells(
        self,
        bulletin: ParsedBulletin,
        profile: CalibrationProfile,
        expected_calib_version: str,
    ) -> BulletinGridCheckResult:
        """Validate every storm cell in a bulletin against the station calibration profile."""
        if bulletin.station_code != profile.station_code:
            return BulletinGridCheckResult(
                valid=False,
                calib_version=profile.calib_version,
                violations=(
                    (
                        bulletin.bulletin_id or "HEADER",
                        CoordViolationCode.STATION_MISMATCH,
                        f"Bulletin station {bulletin.station_code} != profile {profile.station_code}",
                    ),
                ),
            )
        if bulletin.calib_ver_hint and bulletin.calib_ver_hint != profile.calib_version:
            return BulletinGridCheckResult(
                valid=False,
                calib_version=profile.calib_version,
                violations=(
                    (
                        bulletin.bulletin_id or "HEADER",
                        CoordViolationCode.CALIBRATION_VERSION_MISMATCH,
                        f"Bulletin header CALIB_VER={bulletin.calib_ver_hint} != active {profile.calib_version}",
                    ),
                ),
            )

        restored: list[RestoredGridCell] = []
        violations: list[tuple[str, CoordViolationCode, str]] = []
        for cell in bulletin.cells:
            outcome = self.validate_cell(cell, profile, expected_calib_version)
            if outcome.valid and outcome.cell is not None:
                restored.append(outcome.cell)
            else:
                assert outcome.violation is not None
                violations.append((cell.cell_id, outcome.violation, outcome.detail))

        return BulletinGridCheckResult(
            valid=len(violations) == 0,
            calib_version=profile.calib_version,
            restored_cells=tuple(restored),
            violations=tuple(violations),
        )
