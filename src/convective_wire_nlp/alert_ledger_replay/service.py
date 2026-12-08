"""Replay the alert change journal into the duty-officer alert ledger.

The fold is purely ordered and deterministic: ``EARLY_EMIT`` opens a
provisional echo, ``RETRACT`` removes the recalled echo(es), and
``FINAL_COMMIT`` installs the authoritative committed alert and consolidates
the provisional echoes. Replaying any split of the same wire therefore yields
the same folded ledger and the same ordered alert changes.
"""

from __future__ import annotations

from typing import Any, Iterable

from convective_wire_nlp.alert_ledger_replay.contracts import LedgerReplayReport
from convective_wire_nlp.radar_alert_wal.contracts import (
    AlertChangeKind,
    AlertChangeRecord,
)
from convective_wire_nlp.radar_alert_wal.service import RadarAlertWalStore


def _change_field(change: Any, name: str, default: Any = "") -> Any:
    if isinstance(change, AlertChangeRecord):
        return getattr(change, name, default)
    if isinstance(change, dict):
        return change.get(name, default)
    return getattr(change, name, default)


def _change_payload(change: Any) -> dict[str, Any]:
    payload = _change_field(change, "payload", {})
    return dict(payload) if isinstance(payload, dict) else {}


def fold_alert_changes(changes: Iterable[Any]) -> list[dict[str, Any]]:
    """Fold ordered alert changes into per-bulletin current ledger entries."""
    states: dict[tuple[str, str], dict[str, Any]] = {}
    order: list[tuple[str, str]] = []

    for change in changes:
        station = str(_change_field(change, "station_code", "") or "")
        bulletin_id = str(_change_field(change, "bulletin_id", "") or "")
        change_type = str(_change_field(change, "change_type", "") or "")
        seq = int(_change_field(change, "seq", 0) or 0)
        change_id = str(_change_field(change, "change_id", "") or "")
        segment_kind = str(_change_field(change, "segment_kind", "") or "")
        severity = str(_change_field(change, "severity", "") or "")
        reason = str(_change_field(change, "reason_code", "") or "")
        ref_id = str(_change_field(change, "ref_change_id", "") or "")
        payload = _change_payload(change)

        key = (station, bulletin_id)
        state = states.get(key)
        if state is None:
            state = {
                "station_code": station,
                "bulletin_id": bulletin_id,
                "status": "EMPTY",
                "severity": "",
                "active_echoes": [],
                "retractions": [],
                "final": None,
                "change_seq": [],
            }
            states[key] = state
            order.append(key)
        state["change_seq"].append(seq)

        if change_type == AlertChangeKind.EARLY_EMIT.value:
            segment_id = str(payload.get("cell_id") or payload.get("track_id") or "")
            state["active_echoes"].append(
                {
                    "change_id": change_id,
                    "segment_kind": segment_kind,
                    "segment_id": segment_id,
                    "severity": severity,
                    "payload": payload,
                }
            )
            if state["status"] == "EMPTY":
                state["status"] = "PROVISIONAL"
            if severity and not state["severity"]:
                state["severity"] = severity
            continue

        if change_type == AlertChangeKind.RETRACT.value:
            removed: list[dict[str, Any]] = []
            remaining: list[dict[str, Any]] = []
            for echo in state["active_echoes"]:
                match = False
                if ref_id and echo.get("change_id") == ref_id:
                    match = True
                elif segment_kind and echo.get("segment_kind") == segment_kind:
                    payload_segment = str(
                        (echo.get("payload") or {}).get("cell_id")
                        or (echo.get("payload") or {}).get("track_id")
                        or ""
                    )
                    record_segment = str(
                        payload.get("segment_id")
                        or payload.get("cell_id")
                        or payload.get("track_id")
                        or ""
                    )
                    if not record_segment or payload_segment == record_segment:
                        match = True
                if match:
                    removed.append(echo)
                else:
                    remaining.append(echo)
            if not removed and state["active_echoes"]:
                # Coarse bulletin-level recall: void every provisional echo.
                removed = list(state["active_echoes"])
                remaining = []
            state["active_echoes"] = remaining
            state["retractions"].append(
                {
                    "reason_code": reason,
                    "segment_kind": segment_kind,
                    "retracted": [
                        {
                            "segment_kind": e.get("segment_kind", ""),
                            "segment_id": (e.get("payload") or {}).get("cell_id")
                            or (e.get("payload") or {}).get("track_id", ""),
                            "severity": e.get("severity", ""),
                        }
                        for e in removed
                    ],
                }
            )
            if state["final"] is None and not state["active_echoes"]:
                state["status"] = "RETRACTED"
            continue

        if change_type == AlertChangeKind.FINAL_COMMIT.value:
            state["final"] = {
                "dedup_key": str(payload.get("dedup_key", "") or ""),
                "severity": str(payload.get("severity", severity) or ""),
                "declared_severity": str(payload.get("declared_severity", "") or ""),
                "release_mode": str(payload.get("release_mode", "") or ""),
                "title": str(payload.get("title", "") or ""),
            }
            state["severity"] = state["final"]["severity"] or severity
            # The authoritative commit consolidates the provisional echoes.
            state["active_echoes"] = []
            state["status"] = "COMMITTED"

    return [states[key] for key in order]


class AlertLedgerReplayer:
    """Reads the WAL change journal and reconstructs the duty-officer ledger."""

    def __init__(self, wal_store: RadarAlertWalStore) -> None:
        self._wal = wal_store

    def replay(
        self,
        station_code: str | None = None,
        session_id: str | None = None,
    ) -> LedgerReplayReport:
        """Fold persisted changes and join authoritative committed alert rows."""
        changes = self._wal.list_alert_changes(
            station_code=station_code,
            session_id=session_id,
        )
        ledger = fold_alert_changes(changes)

        alerts = self._wal.list_alerts(station_code=station_code, limit=1_000_000)
        alerts_by_key = {alert.dedup_key: alert.to_dict() for alert in alerts}
        referenced_keys: set[str] = set()
        for entry in ledger:
            final = entry.get("final") or {}
            dedup_key = str(final.get("dedup_key", "") or "")
            if dedup_key and dedup_key in alerts_by_key:
                entry["final_alert"] = alerts_by_key[dedup_key]
                referenced_keys.add(dedup_key)
            else:
                entry["final_alert"] = None

        # Back-compat / direct-commit rows without a change journal entry still
        # belong to the station-wide replayable ledger. The alerts table has no
        # session column, so this merge is only valid for station-wide replay.
        if session_id is None:
            for alert in alerts:
                if alert.dedup_key in referenced_keys:
                    continue
                ledger.append(
                    {
                        "station_code": alert.station_code,
                        "bulletin_id": alert.bulletin_id,
                        "status": "COMMITTED",
                        "severity": alert.severity,
                        "active_echoes": [],
                        "retractions": [],
                        "final": {
                            "dedup_key": alert.dedup_key,
                            "severity": alert.severity,
                            "declared_severity": alert.declared_severity,
                            "release_mode": alert.release_mode,
                            "title": alert.title,
                        },
                        "final_alert": alert.to_dict(),
                        "change_seq": [],
                    }
                )

        quarantined = self._wal.list_quarantined(station_code=station_code, limit=1_000_000)
        if session_id is not None:
            quarantined = [q for q in quarantined if q.session_id == session_id]

        return LedgerReplayReport(
            ok=True,
            change_count=len(changes),
            ledger=tuple(ledger),
            changes=tuple(change.to_dict() for change in changes),
            quarantined=tuple(q.to_dict() for q in quarantined),
            station_code=station_code,
            session_id=session_id,
        )

    def replay_dict(
        self,
        station_code: str | None = None,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Return the replay report as a plain JSON-safe dictionary."""
        return self.replay(station_code=station_code, session_id=session_id).to_dict()
