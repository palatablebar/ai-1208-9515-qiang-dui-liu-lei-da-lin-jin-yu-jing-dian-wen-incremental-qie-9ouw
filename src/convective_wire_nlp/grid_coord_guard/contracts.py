"""Data contracts for radar polar-to-grid coordinate restoration and physical bounds validation."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class CoordViolationCode(str, Enum):
    """Enumerated geometric and physical validation failure reasons."""

    CALIBRATION_VERSION_MISMATCH = "CALIBRATION_VERSION_MISMATCH"
    STATION_MISMATCH = "STATION_MISMATCH"
    AZIMUTH_OUT_OF_RANGE = "AZIMUTH_OUT_OF_RANGE"
    RANGE_OUT_OF_BOUNDS = "RANGE_OUT_OF_BOUNDS"
    DBZ_OUT_OF_BOUNDS = "DBZ_OUT_OF_BOUNDS"
    VIL_OUT_OF_BOUNDS = "VIL_OUT_OF_BOUNDS"
    LAT_LON_INVALID = "LAT_LON_INVALID"
    COORD_DRIFT_MISMATCH = "COORD_DRIFT_MISMATCH"
    MALFORMED_NUMERIC_FIELD = "MALFORMED_NUMERIC_FIELD"


@dataclass(frozen=True)
class RestoredGridCell:
    """Validated radar storm cell with restored WGS-84 coordinates and mesoscale grid index."""

    cell_id: str
    calib_version: str
    azimuth_deg: float
    corrected_azimuth_deg: float
    range_km: float
    dbz: float
    vil_kgm2: float | None
    echo_top_km: float | None
    core_dbz: float | None
    core_rotation: float | None
    restored_lat: float
    restored_lon: float
    explicit_lat: float | None
    explicit_lon: float | None
    drift_km: float
    grid_row: int
    grid_col: int
    grid_id: str
    location: str
    is_severe_physical: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize restored grid cell to dictionary."""
        return {
            "cell_id": self.cell_id,
            "calib_version": self.calib_version,
            "azimuth_deg": round(self.azimuth_deg, 4),
            "corrected_azimuth_deg": round(self.corrected_azimuth_deg, 4),
            "range_km": round(self.range_km, 4),
            "dbz": round(self.dbz, 2),
            "vil_kgm2": None if self.vil_kgm2 is None else round(self.vil_kgm2, 2),
            "echo_top_km": None if self.echo_top_km is None else round(self.echo_top_km, 2),
            "core_dbz": None if self.core_dbz is None else round(self.core_dbz, 2),
            "core_rotation": None if self.core_rotation is None else round(self.core_rotation, 2),
            "restored_lat": round(self.restored_lat, 6),
            "restored_lon": round(self.restored_lon, 6),
            "explicit_lat": None if self.explicit_lat is None else round(self.explicit_lat, 6),
            "explicit_lon": None if self.explicit_lon is None else round(self.explicit_lon, 6),
            "drift_km": round(self.drift_km, 4),
            "grid_row": self.grid_row,
            "grid_col": self.grid_col,
            "grid_id": self.grid_id,
            "location": self.location,
            "is_severe_physical": self.is_severe_physical,
        }


@dataclass(frozen=True)
class CellValidationOutcome:
    """Validation result for one storm cell."""

    valid: bool
    cell: RestoredGridCell | None = None
    violation: CoordViolationCode | None = None
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize validation outcome."""
        return {
            "valid": self.valid,
            "cell": None if self.cell is None else self.cell.to_dict(),
            "violation": None if self.violation is None else self.violation.value,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class BulletinGridCheckResult:
    """Aggregate coordinate verification summary for an entire radar bulletin."""

    valid: bool
    calib_version: str
    restored_cells: tuple[RestoredGridCell, ...] = field(default_factory=tuple)
    violations: tuple[tuple[str, CoordViolationCode, str], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize aggregate grid check result."""
        return {
            "valid": self.valid,
            "calib_version": self.calib_version,
            "restored_cells": [c.to_dict() for c in self.restored_cells],
            "violations": [
                {"cell_id": cid, "code": code.value, "detail": msg}
                for cid, code, msg in self.violations
            ],
        }
