"""In-run alert change journal tracking provisional early emissions and their recalls.

The journal is the runtime side of the append-only ``alert_change_log`` WAL
table. It keeps, per ``(session_id, bulletin_id)``, the early-emission changes
that are still provisionally in force so that a later tail verdict (red
upgrade, orange/tornado rejection, coordinate quarantine, truncation, or
calibration invalidation) can issue exact ``RETRACT`` changes.
"""

from __future__ import annotations

import threading
import uuid
from typing import Any

from convective_wire_nlp.radar_alert_wal.contracts import (
    AlertChangeKind,
    AlertChangeRecord,
    RetractionReason,
)


def _new_change_id() -> str:
    return f"CHG-{uuid.uuid4().hex[:20]}"


class AlertChangeJournal:
    """Thread-safe ordered factory/registry for alert lifecycle changes."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        # Active (not yet retracted/consolidated) early emits keyed by session+bulletin.
        self._active_emits: dict[tuple[str, str], list[AlertChangeRecord]] = {}

    def emit_early(
        self,
        *,
        session_id: str,
        station_code: str,
        calib_version: str,
        bulletin_id: str,
        segment_kind: str,
        severity: str,
        payload: dict[str, Any],
    ) -> AlertChangeRecord:
        """Record a provisional early emission for a routine weak echo segment."""
        record = AlertChangeRecord(
            change_id=_new_change_id(),
            session_id=session_id,
            station_code=station_code,
            bulletin_id=bulletin_id,
            change_type=AlertChangeKind.EARLY_EMIT.value,
            segment_kind=segment_kind,
            severity=severity,
            calib_version=calib_version,
            payload=payload,
        )
        with self._lock:
            self._active_emits.setdefault((session_id, bulletin_id), []).append(record)
        return record

    def record_final_commit(
        self,
        *,
        session_id: str,
        station_code: str,
        calib_version: str,
        bulletin_id: str,
        severity: str,
        dedup_key: str,
        release_mode: str,
        declared_severity: str = "",
        title: str = "",
    ) -> AlertChangeRecord:
        """Record the authoritative final alert commit change."""
        return AlertChangeRecord(
            change_id=_new_change_id(),
            session_id=session_id,
            station_code=station_code,
            bulletin_id=bulletin_id,
            change_type=AlertChangeKind.FINAL_COMMIT.value,
            severity=severity,
            calib_version=calib_version,
            payload={
                "dedup_key": dedup_key,
                "severity": severity,
                "declared_severity": declared_severity,
                "release_mode": release_mode,
                "title": title,
            },
        )

    def _make_retract(
        self,
        emit: AlertChangeRecord,
        *,
        reason_code: str,
        detail: str = "",
    ) -> AlertChangeRecord:
        segment_id = ""
        payload = dict(emit.payload or {})
        if emit.segment_kind == "CELL":
            segment_id = str(payload.get("cell_id", ""))
        elif emit.segment_kind == "TRACK":
            segment_id = str(payload.get("track_id", ""))
        retract_payload: dict[str, Any] = {
            "segment_kind": emit.segment_kind,
            "segment_id": segment_id,
            "retracted_severity": emit.severity,
        }
        if detail:
            retract_payload["detail"] = detail
        return AlertChangeRecord(
            change_id=_new_change_id(),
            session_id=emit.session_id,
            station_code=emit.station_code,
            bulletin_id=emit.bulletin_id,
            change_type=AlertChangeKind.RETRACT.value,
            segment_kind=emit.segment_kind,
            severity=emit.severity,
            reason_code=reason_code,
            ref_change_id=emit.change_id,
            calib_version=emit.calib_version,
            payload=retract_payload,
        )

    def retract_bulletin(
        self,
        *,
        session_id: str,
        bulletin_id: str,
        reason_code: str,
        detail: str = "",
    ) -> tuple[AlertChangeRecord, ...]:
        """Retract every still-active early emission for one bulletin.

        Returns the ordered RETRACT changes (one per recalled emission).
        """
        key = (session_id, bulletin_id)
        with self._lock:
            active = self._active_emits.pop(key, [])
        if not active:
            return ()
        return tuple(
            self._make_retract(emit, reason_code=reason_code, detail=detail)
            for emit in active
        )

    def consolidate_bulletin(
        self,
        *,
        session_id: str,
        bulletin_id: str,
    ) -> None:
        """Drop provisional emits after a routine final commit consolidates them.

        The authoritative ``FINAL_COMMIT`` change folds the provisional echoes
        into the committed ledger entry, so no explicit RETRACT row is needed
        for ordinary low-severity bulletins that close normally.
        """
        with self._lock:
            self._active_emits.pop((session_id, bulletin_id), None)

    def retract_session(
        self,
        *,
        session_id: str,
        reason_code: str = RetractionReason.QUARANTINED_STALE_CALIBRATION.value,
        detail: str = "",
    ) -> tuple[AlertChangeRecord, ...]:
        """Retract all active early emissions belonging to one session (e.g. calibration switch)."""
        with self._lock:
            keys = [key for key in self._active_emits if key[0] == session_id]
            active: list[AlertChangeRecord] = []
            for key in keys:
                active.extend(self._active_emits.pop(key, []))
        if not active:
            return ()
        return tuple(
            self._make_retract(emit, reason_code=reason_code, detail=detail)
            for emit in active
        )

    def active_bulletins(self, session_id: str | None = None) -> tuple[str, ...]:
        """Return bulletin ids with provisional echoes still in force (diagnostics)."""
        with self._lock:
            return tuple(
                bulletin_id
                for (sid, bulletin_id), emits in self._active_emits.items()
                if emits and (session_id is None or sid == session_id)
            )

    @staticmethod
    def supersession_reason(effective_severity: str) -> str:
        """Pick the recall reason when a completed bulletin consolidates its early echoes."""
        if effective_severity == "RED":
            return RetractionReason.UPGRADED_TO_RED.value
        if effective_severity == "ORANGE":
            return RetractionReason.UPGRADED_TO_ORANGE.value
        return RetractionReason.SUPERSEDED_BY_FINAL.value
