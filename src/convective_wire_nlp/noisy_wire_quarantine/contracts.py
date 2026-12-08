"""Contracts and fault taxonomy for noisy radar wire quarantine and resync planning."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class QuarantineReason(str, Enum):
    """Canonical fault categories isolated from normal weather alert dispatch."""

    TRUNCATED_EOF = "TRUNCATED_EOF"
    TRUNCATED_MID_STREAM = "TRUNCATED_MID_STREAM"
    CORRUPT_UTF8_BURST = "CORRUPT_UTF8_BURST"
    PROTOCOL_SYNTAX_FAULT = "PROTOCOL_SYNTAX_FAULT"
    EXCESSIVE_NESTING = "EXCESSIVE_NESTING"
    INVALID_COORDINATES = "INVALID_COORDINATES"
    STALE_CALIBRATION = "STALE_CALIBRATION"
    UNSUBSTANTIATED_ALERT = "UNSUBSTANTIATED_ALERT"


@dataclass(frozen=True)
class QuarantineConfig:
    """Configuration limits for quarantine excerpts and fault burst alarms."""

    burst_window_size: int = 16
    burst_alarm_threshold: int = 5
    max_excerpt_chars: int = 200

    def validate(self) -> None:
        """Verify positive quarantine configuration thresholds."""
        if self.burst_window_size < 1:
            raise ValueError("burst_window_size must be >= 1")
        if self.burst_alarm_threshold < 1 or self.burst_alarm_threshold > self.burst_window_size:
            raise ValueError("burst_alarm_threshold must be between 1 and burst_window_size")
        if self.max_excerpt_chars < 32:
            raise ValueError("max_excerpt_chars must be >= 32")


@dataclass(frozen=True)
class ResyncPlan:
    """Result of scanning corrupted bytes or text to locate the next ZCZC frame marker."""

    found_marker: bool
    start_offset: int
    next_marker_offset: int
    skipped_units: int
    noise_excerpt: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize resync plan into a JSON-safe dictionary."""
        return {
            "found_marker": self.found_marker,
            "start_offset": self.start_offset,
            "next_marker_offset": self.next_marker_offset,
            "skipped_units": self.skipped_units,
            "noise_excerpt": self.noise_excerpt,
        }


@dataclass(frozen=True)
class StationQuarantineHealth:
    """Per-station quarantine statistics and channel quality health status."""

    station_code: str
    total_quarantined: int
    recent_window_faults: int
    burst_alarm_active: bool
    counts_by_code: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize quarantine health summary."""
        return {
            "station_code": self.station_code,
            "total_quarantined": self.total_quarantined,
            "recent_window_faults": self.recent_window_faults,
            "burst_alarm_active": self.burst_alarm_active,
            "counts_by_code": dict(self.counts_by_code),
        }
