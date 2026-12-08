"""Decision contracts for incremental tracking early-emit vs severe red-alert review."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from convective_wire_nlp.radar_alert_wal.contracts import AlertChangeRecord


class SeverityRank(str, Enum):
    """Meteorological convective warning severity hierarchy."""

    INFO = "INFO"
    BLUE = "BLUE"
    YELLOW = "YELLOW"
    ADVISORY_REVIEW = "ADVISORY_REVIEW"
    ORANGE = "ORANGE"
    RED = "RED"


class ReleaseAction(str, Enum):
    """Arbitration verdict returned for an incremental segment or complete bulletin."""

    EARLY_EMIT_TRACKING = "EARLY_EMIT_TRACKING"
    DEFER_TO_WHOLE_BULLETIN = "DEFER_TO_WHOLE_BULLETIN"
    DEFER_PHYSICAL_ESCALATION = "DEFER_PHYSICAL_ESCALATION"
    HOLD_STALE_VERSION = "HOLD_STALE_VERSION"
    RELEASED_BUFFERED = "RELEASED_BUFFERED"
    RELEASED_TRACKING_FINAL = "RELEASED_TRACKING_FINAL"
    DUPLICATE_SUPPRESSED = "DUPLICATE_SUPPRESSED"
    QUARANTINED = "QUARANTINED"
    RETRACT_EARLY_EMISSION = "RETRACT_EARLY_EMISSION"

    # Short/recall vocabulary aliases for the same verdict.
    RETRACT = "RETRACT_EARLY_EMISSION"
    RECALL_EARLY_EMISSION = "RETRACT_EARLY_EMISSION"


@dataclass(frozen=True)
class EarlyEmissionEvent:
    """Incrementally emitted routine echo tracking event before bulletin closure."""

    session_id: str
    station_code: str
    calib_version: str
    bulletin_id: str
    segment_kind: str
    payload: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        """Serialize early emission event."""
        return {
            "session_id": self.session_id,
            "station_code": self.station_code,
            "calib_version": self.calib_version,
            "bulletin_id": self.bulletin_id,
            "segment_kind": self.segment_kind,
            "payload": dict(self.payload),
        }


@dataclass(frozen=True)
class ConflictResolutionResult:
    """Output of multi-rule conflict arbitration across header severity and physical readings."""

    effective_severity: SeverityRank
    declared_severity: SeverityRank
    deduplicated_cells: tuple[dict[str, Any], ...]
    conflict_notes: tuple[str, ...] = field(default_factory=tuple)
    requires_whole_review: bool = False
    should_quarantine: bool = False
    quarantine_detail: str = ""
    quarantine_code: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize conflict resolution audit trail."""
        return {
            "effective_severity": self.effective_severity.value,
            "declared_severity": self.declared_severity.value,
            "deduplicated_cells": list(self.deduplicated_cells),
            "conflict_notes": list(self.conflict_notes),
            "requires_whole_review": self.requires_whole_review,
            "should_quarantine": self.should_quarantine,
            "quarantine_detail": self.quarantine_detail,
            "quarantine_code": self.quarantine_code,
        }


@dataclass(frozen=True)
class ReleaseDecision:
    """Complete release arbitration verdict with optional emitted alert or quarantine ID."""

    action: ReleaseAction
    bulletin_id: str
    station_code: str
    calib_version: str
    effective_severity: str = ""
    dedup_key: str = ""
    quarantine_id: str = ""
    detail: str = ""
    conflict_notes: tuple[str, ...] = field(default_factory=tuple)
    early_event: EarlyEmissionEvent | None = None
    alert_payload: dict[str, Any] | None = None
    changes: tuple[AlertChangeRecord, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize release decision."""
        data: dict[str, Any] = {
            "action": self.action.value,
            "bulletin_id": self.bulletin_id,
            "station_code": self.station_code,
            "calib_version": self.calib_version,
            "effective_severity": self.effective_severity,
            "dedup_key": self.dedup_key,
            "quarantine_id": self.quarantine_id,
            "detail": self.detail,
            "conflict_notes": list(self.conflict_notes),
        }
        if self.early_event is not None:
            data["early_event"] = self.early_event.to_dict()
        if self.alert_payload is not None:
            data["alert_payload"] = dict(self.alert_payload)
        return data
