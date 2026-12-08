"""Data contracts and domain errors for SQLite WAL radar persistence."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class WalStorageError(RuntimeError):
    """Base error raised on radar WAL database contract violations."""


class CalibrationConflictError(WalStorageError):
    """Raised when an optimistic revision guard fails during calibration update."""

    def __init__(self, station_code: str, expected_rev: int, actual_rev: int) -> None:
        self.station_code = station_code
        self.expected_rev = expected_rev
        self.actual_rev = actual_rev
        super().__init__(
            f"Station {station_code} calibration revision conflict: "
            f"expected {expected_rev}, actual {actual_rev}"
        )


class AlertCommitStatus(str, Enum):
    """Outcome category for an idempotent weather alert commit."""

    COMMITTED = "COMMITTED"
    DUPLICATE_SUPPRESSED = "DUPLICATE_SUPPRESSED"
    STALE_VERSION_REJECTED = "STALE_VERSION_REJECTED"


@dataclass(frozen=True)
class CalibrationProfile:
    """Radar site geometric and reflectivity calibration parameters."""

    station_code: str
    calib_version: str
    origin_lat: float
    origin_lon: float
    az_offset_deg: float
    max_range_km: float
    min_dbz: float
    severe_dbz: float
    severe_vil_kgm2: float
    max_coord_drift_km: float = 15.0
    optimistic_rev: int = 1
    is_active: bool = True
    updated_at: str = ""

    def validate(self) -> None:
        """Check numeric bounds of station calibration settings."""
        if not self.station_code or not self.calib_version:
            raise WalStorageError("station_code and calib_version must be non-empty")
        if not (-90.0 <= self.origin_lat <= 90.0):
            raise WalStorageError(f"origin_lat out of bounds: {self.origin_lat}")
        if not (-180.0 <= self.origin_lon <= 180.0):
            raise WalStorageError(f"origin_lon out of bounds: {self.origin_lon}")
        if not (-45.0 <= self.az_offset_deg <= 45.0):
            raise WalStorageError(f"az_offset_deg out of bounds: {self.az_offset_deg}")
        if not (10.0 <= self.max_range_km <= 500.0):
            raise WalStorageError(f"max_range_km out of bounds: {self.max_range_km}")
        if self.severe_dbz <= self.min_dbz:
            raise WalStorageError("severe_dbz must exceed min_dbz")
        if self.severe_vil_kgm2 <= 0.0:
            raise WalStorageError("severe_vil_kgm2 must be positive")
        if self.max_coord_drift_km <= 0.0:
            raise WalStorageError("max_coord_drift_km must be positive")

    def to_dict(self) -> dict[str, Any]:
        """Serialize calibration profile into a plain JSON-safe dictionary."""
        return {
            "station_code": self.station_code,
            "calib_version": self.calib_version,
            "origin_lat": self.origin_lat,
            "origin_lon": self.origin_lon,
            "az_offset_deg": self.az_offset_deg,
            "max_range_km": self.max_range_km,
            "min_dbz": self.min_dbz,
            "severe_dbz": self.severe_dbz,
            "severe_vil_kgm2": self.severe_vil_kgm2,
            "max_coord_drift_km": self.max_coord_drift_km,
            "optimistic_rev": self.optimistic_rev,
            "is_active": self.is_active,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class SessionCheckpoint:
    """Persisted checkpoint for one station bulletin wire session."""

    session_id: str
    station_code: str
    bound_calib_version: str
    consumed_bytes: int
    consumed_chars: int
    status: str
    invalidated_reason: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize session checkpoint into a dictionary."""
        return {
            "session_id": self.session_id,
            "station_code": self.station_code,
            "bound_calib_version": self.bound_calib_version,
            "consumed_bytes": self.consumed_bytes,
            "consumed_chars": self.consumed_chars,
            "status": self.status,
            "invalidated_reason": self.invalidated_reason,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class AlertRecord:
    """Committed meteorological nowcast alert persisted in WAL."""

    dedup_key: str
    bulletin_id: str
    station_code: str
    calib_version: str
    severity: str
    declared_severity: str
    release_mode: str
    hazard_tags: tuple[str, ...]
    title: str
    cells: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    tracks: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    conflict_notes: tuple[str, ...] = field(default_factory=tuple)
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize committed alert into a dictionary."""
        return {
            "dedup_key": self.dedup_key,
            "bulletin_id": self.bulletin_id,
            "station_code": self.station_code,
            "calib_version": self.calib_version,
            "severity": self.severity,
            "declared_severity": self.declared_severity,
            "release_mode": self.release_mode,
            "hazard_tags": list(self.hazard_tags),
            "title": self.title,
            "cells": list(self.cells),
            "tracks": list(self.tracks),
            "conflict_notes": list(self.conflict_notes),
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class AlertCommitOutcome:
    """Result returned by an atomic alert commit attempt."""

    status: AlertCommitStatus
    dedup_key: str
    active_calib_version: str
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize commit outcome."""
        return {
            "status": self.status.value,
            "dedup_key": self.dedup_key,
            "active_calib_version": self.active_calib_version,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class QuarantineRecord:
    """Persisted record of an isolated malformed or stale wire segment."""

    quarantine_id: str
    session_id: str
    station_code: str
    calib_version: str
    fault_code: str
    byte_offset: int
    char_offset: int
    raw_excerpt: str
    resync_offset: int
    detail: str = ""
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize quarantine entry."""
        return {
            "quarantine_id": self.quarantine_id,
            "session_id": self.session_id,
            "station_code": self.station_code,
            "calib_version": self.calib_version,
            "fault_code": self.fault_code,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "raw_excerpt": self.raw_excerpt,
            "resync_offset": self.resync_offset,
            "detail": self.detail,
            "created_at": self.created_at,
        }
