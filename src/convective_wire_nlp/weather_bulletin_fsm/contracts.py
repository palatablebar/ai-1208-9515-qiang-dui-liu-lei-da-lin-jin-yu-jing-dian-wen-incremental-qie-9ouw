"""Protocol states, parsed bulletin structures, and incremental FSM events."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class FsmPhase(str, Enum):
    """States of the incremental convective radar bulletin protocol state machine."""

    IDLE = "IDLE"
    IN_HEADER = "IN_HEADER"
    IN_BODY = "IN_BODY"
    IN_BLOCK = "IN_BLOCK"
    FAULT_DRAIN = "FAULT_DRAIN"


class FsmEventKind(str, Enum):
    """Typed events emitted incrementally by the protocol FSM."""

    CELL_SEGMENT_READY = "CELL_SEGMENT_READY"
    TRACK_SEGMENT_READY = "TRACK_SEGMENT_READY"
    BULLETIN_COMPLETE = "BULLETIN_COMPLETE"
    FRAME_FAULT = "FRAME_FAULT"


@dataclass(frozen=True)
class RawCellReading:
    """Single convective radar storm cell parsed from a CELL{...} block."""

    cell_id: str
    az_raw: str
    rng_raw: str
    dbz_raw: str
    vil_raw: str = ""
    top_raw: str = ""
    lat_raw: str = ""
    lon_raw: str = ""
    location: str = ""
    core_dbz_raw: str = ""
    core_rot_raw: str = ""
    start_char: int = 0
    end_char: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize raw storm cell reading."""
        return {
            "cell_id": self.cell_id,
            "az_raw": self.az_raw,
            "rng_raw": self.rng_raw,
            "dbz_raw": self.dbz_raw,
            "vil_raw": self.vil_raw,
            "top_raw": self.top_raw,
            "lat_raw": self.lat_raw,
            "lon_raw": self.lon_raw,
            "location": self.location,
            "core_dbz_raw": self.core_dbz_raw,
            "core_rot_raw": self.core_rot_raw,
            "start_char": self.start_char,
            "end_char": self.end_char,
        }


@dataclass(frozen=True)
class RawTrackReading:
    """Echo movement tracking advisory parsed from a TRACK{...} block."""

    track_id: str
    direction: str
    speed_raw: str
    eta_raw: str = ""
    zone: str = ""
    start_char: int = 0
    end_char: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize raw track advisory."""
        return {
            "track_id": self.track_id,
            "direction": self.direction,
            "speed_raw": self.speed_raw,
            "eta_raw": self.eta_raw,
            "zone": self.zone,
            "start_char": self.start_char,
            "end_char": self.end_char,
        }


@dataclass(frozen=True)
class ParsedBulletin:
    """Complete convective radar bulletin parsed between ZCZC and NNNN."""

    seq_num: str
    wmo_header: str
    bulletin_id: str
    station_code: str
    declared_level: str
    hazard_tags: tuple[str, ...]
    title: str
    notes: tuple[str, ...]
    calib_ver_hint: str
    cells: tuple[RawCellReading, ...] = field(default_factory=tuple)
    tracks: tuple[RawTrackReading, ...] = field(default_factory=tuple)
    start_char: int = 0
    end_char: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize parsed bulletin to dictionary."""
        return {
            "seq_num": self.seq_num,
            "wmo_header": self.wmo_header,
            "bulletin_id": self.bulletin_id,
            "station_code": self.station_code,
            "declared_level": self.declared_level,
            "hazard_tags": list(self.hazard_tags),
            "title": self.title,
            "notes": list(self.notes),
            "calib_ver_hint": self.calib_ver_hint,
            "cells": [c.to_dict() for c in self.cells],
            "tracks": [t.to_dict() for t in self.tracks],
            "start_char": self.start_char,
            "end_char": self.end_char,
        }


@dataclass(frozen=True)
class FsmEvent:
    """Event emitted by the protocol FSM during incremental token processing."""

    kind: FsmEventKind
    start_char: int
    end_char: int
    bulletin: ParsedBulletin | None = None
    cell: RawCellReading | None = None
    track: RawTrackReading | None = None
    header_snapshot: dict[str, Any] = field(default_factory=dict)
    fault_code: str = ""
    detail: str = ""
    raw_excerpt: str = ""
    bulletin_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize FSM event."""
        payload: dict[str, Any] = {
            "kind": self.kind.value,
            "start_char": self.start_char,
            "end_char": self.end_char,
        }
        if self.bulletin is not None:
            payload["bulletin"] = self.bulletin.to_dict()
        if self.cell is not None:
            payload["cell"] = self.cell.to_dict()
        if self.track is not None:
            payload["track"] = self.track.to_dict()
        if self.header_snapshot:
            payload["header_snapshot"] = dict(self.header_snapshot)
        if self.fault_code:
            payload["fault_code"] = self.fault_code
            payload["detail"] = self.detail
            payload["raw_excerpt"] = self.raw_excerpt
        if self.bulletin_id:
            payload["bulletin_id"] = self.bulletin_id
        return payload


@dataclass(frozen=True)
class FsmSnapshot:
    """Diagnostic state summary of the incremental protocol FSM."""

    phase: FsmPhase
    frames_completed: int
    frames_faulted: int
    active_block_kind: str
    open_block_depth: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize FSM snapshot."""
        return {
            "phase": self.phase.value,
            "frames_completed": self.frames_completed,
            "frames_faulted": self.frames_faulted,
            "active_block_kind": self.active_block_kind,
            "open_block_depth": self.open_block_depth,
        }
