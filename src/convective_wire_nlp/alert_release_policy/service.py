"""Business arbitration between routine echo early-emit and severe convective buffered verification."""

from __future__ import annotations

import hashlib
import json

from convective_wire_nlp.alert_release_policy.contracts import (
    ConflictResolutionResult,
    EarlyEmissionEvent,
    ReleaseAction,
    ReleaseDecision,
    SeverityRank,
)
from convective_wire_nlp.alert_release_policy.ledger import AlertChangeJournal
from convective_wire_nlp.grid_coord_guard.contracts import RestoredGridCell
from convective_wire_nlp.grid_coord_guard.service import GridCoordGuard
from convective_wire_nlp.noisy_wire_quarantine.contracts import QuarantineReason
from convective_wire_nlp.noisy_wire_quarantine.service import NoisyWireQuarantine
from convective_wire_nlp.radar_alert_wal.contracts import (
    AlertChangeRecord,
    AlertCommitStatus,
    AlertRecord,
    CalibrationProfile,
    RetractionReason,
)
from convective_wire_nlp.radar_alert_wal.service import RadarAlertWalStore
from convective_wire_nlp.weather_bulletin_fsm.contracts import (
    FsmEvent,
    FsmEventKind,
    ParsedBulletin,
)

SEVERE_HAZARD_TAGS = frozenset({"HAIL", "TORNADO", "DOWNBURST", "SUPERCELL", "WATERSPOUT"})
HIGH_SEVERITY_LEVELS = frozenset({SeverityRank.ORANGE, SeverityRank.RED})
SEVERITY_ORDER: dict[SeverityRank, int] = {
    SeverityRank.INFO: 0,
    SeverityRank.BLUE: 1,
    SeverityRank.YELLOW: 2,
    SeverityRank.ADVISORY_REVIEW: 3,
    SeverityRank.ORANGE: 4,
    SeverityRank.RED: 5,
}


def parse_severity(raw: str) -> SeverityRank:
    """Normalize declared warning level into SeverityRank enum."""
    cleaned = (raw or "INFO").strip().upper()
    mapping = {
        "INFO": SeverityRank.INFO,
        "TRACK": SeverityRank.INFO,
        "BLUE": SeverityRank.BLUE,
        "YELLOW": SeverityRank.YELLOW,
        "ORANGE": SeverityRank.ORANGE,
        "RED": SeverityRank.RED,
        "ADVISORY_REVIEW": SeverityRank.ADVISORY_REVIEW,
    }
    return mapping.get(cleaned, SeverityRank.INFO)


class AlertReleasePolicy:
    """Arbitrates incremental early-emit vs whole-bulletin buffered review and WAL commit."""

    def __init__(
        self,
        wal_store: RadarAlertWalStore,
        coord_guard: GridCoordGuard,
        quarantine: NoisyWireQuarantine,
        journal: AlertChangeJournal | None = None,
    ) -> None:
        self._wal = wal_store
        self._guard = coord_guard
        self._quarantine = quarantine
        self._journal = journal or AlertChangeJournal()

    @property
    def journal(self) -> AlertChangeJournal:
        """Runtime alert change registry shared with the coordinating pipeline."""
        return self._journal

    def _retract_for_quarantine(
        self,
        *,
        session_id: str,
        station_code: str,
        calib_version: str,
        bulletin_id: str,
        reason: str,
        detail: str,
    ) -> tuple[AlertChangeRecord, ...]:
        """Recall every provisional early echo bound to a quarantined bulletin."""
        if not bulletin_id:
            return ()
        return self._journal.retract_bulletin(
            session_id=session_id,
            bulletin_id=bulletin_id,
            reason_code=reason,
            detail=detail,
        )

    def build_frame_fault_retraction(
        self,
        session_id: str,
        station_code: str,
        calib_version: str,
        event: FsmEvent,
    ) -> ReleaseDecision | None:
        """Issue a RETTRACT verdict for early echoes invalidated by an FSM frame fault."""
        bulletin_id = getattr(event, "bulletin_id", "") or ""
        if not bulletin_id:
            snapshot = event.header_snapshot or {}
            bulletin_id = str(snapshot.get("bulletin_id", "") or "")
        if not bulletin_id:
            return None
        reason = RetractionReason.QUARANTINED_FRAME_FAULT.value
        records = self._journal.retract_bulletin(
            session_id=session_id,
            bulletin_id=bulletin_id,
            reason_code=reason,
            detail=f"{event.fault_code}:{event.detail}".strip(":"),
        )
        if not records:
            return None
        return ReleaseDecision(
            action=ReleaseAction.RETRACT_EARLY_EMISSION,
            bulletin_id=bulletin_id,
            station_code=station_code,
            calib_version=calib_version,
            effective_severity=tuple(
                r.severity for r in records if r.severity
            )[-1] if any(r.severity for r in records) else "",
            detail=(
                f"Retracted {len(records)} early emission(s) after frame fault "
                f"{event.fault_code}"
            ),
            changes=records,
        )

    def build_session_isolation_retractions(
        self,
        session_id: str,
        station_code: str,
        calib_version: str,
        reason: str = RetractionReason.QUARANTINED_STALE_CALIBRATION.value,
        detail: str = "Session calibration invalidated; partial frame isolated",
    ) -> tuple[ReleaseDecision, ...]:
        """Retract all provisional echoes of a session whose residual frame is isolated."""
        records = self._journal.retract_session(
            session_id=session_id, reason_code=reason, detail=detail
        )
        decisions: list[ReleaseDecision] = []
        by_bulletin: dict[str, list[AlertChangeRecord]] = {}
        for record in records:
            by_bulletin.setdefault(record.bulletin_id, []).append(record)
        for bulletin_id, group in by_bulletin.items():
            decisions.append(
                ReleaseDecision(
                    action=ReleaseAction.RETRACT_EARLY_EMISSION,
                    bulletin_id=bulletin_id,
                    station_code=station_code,
                    calib_version=calib_version,
                    effective_severity=group[-1].severity,
                    detail=f"Retracted {len(group)} early emission(s) during session isolation",
                    changes=tuple(group),
                )
            )
        return tuple(decisions)

    def evaluate_early_segment(
        self,
        session_id: str,
        station_code: str,
        bound_calib_version: str,
        event: FsmEvent,
    ) -> ReleaseDecision:
        """Decide whether a parsed CELL or TRACK segment can early-emit before NNNN."""
        header = event.header_snapshot
        bulletin_id = str(header.get("bulletin_id", ""))
        declared_level = parse_severity(str(header.get("declared_level", "INFO")))
        hazards = {str(h).upper() for h in header.get("hazard_tags", ())}

        active = self._wal.get_active_calibration(station_code)
        if active is None or active.calib_version != bound_calib_version:
            return ReleaseDecision(
                action=ReleaseAction.HOLD_STALE_VERSION,
                bulletin_id=bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                effective_severity=declared_level.value,
                detail="Blocked early emission because session calibration version is stale",
            )

        if declared_level in HIGH_SEVERITY_LEVELS or bool(hazards & SEVERE_HAZARD_TAGS):
            return ReleaseDecision(
                action=ReleaseAction.DEFER_TO_WHOLE_BULLETIN,
                bulletin_id=bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                effective_severity=declared_level.value,
                detail="Severe level or hail/tornado hazard requires full-bulletin verification",
            )

        if event.kind == FsmEventKind.TRACK_SEGMENT_READY and event.track is not None:
            early = EarlyEmissionEvent(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                bulletin_id=bulletin_id,
                segment_kind="TRACK",
                payload=event.track.to_dict(),
            )
            change = self._journal.emit_early(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                bulletin_id=bulletin_id,
                segment_kind="TRACK",
                severity=declared_level.value,
                payload=early.payload,
            )
            return ReleaseDecision(
                action=ReleaseAction.EARLY_EMIT_TRACKING,
                bulletin_id=bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                effective_severity=declared_level.value,
                detail="Routine echo track emitted incrementally before frame close",
                early_event=early,
                changes=(change,),
            )

        if event.kind == FsmEventKind.CELL_SEGMENT_READY and event.cell is not None:
            outcome = self._guard.validate_cell(event.cell, active, bound_calib_version)
            if not outcome.valid or outcome.cell is None:
                return ReleaseDecision(
                    action=ReleaseAction.DEFER_TO_WHOLE_BULLETIN,
                    bulletin_id=bulletin_id,
                    station_code=station_code,
                    calib_version=bound_calib_version,
                    effective_severity=declared_level.value,
                    detail=f"Invalid cell deferred for frame-level quarantine: {outcome.detail}",
                )
            if outcome.cell.is_severe_physical:
                return ReleaseDecision(
                    action=ReleaseAction.DEFER_PHYSICAL_ESCALATION,
                    bulletin_id=bulletin_id,
                    station_code=station_code,
                    calib_version=bound_calib_version,
                    effective_severity=SeverityRank.ORANGE.value,
                    detail=(
                        f"Cell {outcome.cell.cell_id} physically crossed severe threshold "
                        f"({outcome.cell.dbz} dBZ); suppressed early emit for full review"
                    ),
                )
            early = EarlyEmissionEvent(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                bulletin_id=bulletin_id,
                segment_kind="CELL",
                payload=outcome.cell.to_dict(),
            )
            change = self._journal.emit_early(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                bulletin_id=bulletin_id,
                segment_kind="CELL",
                severity=declared_level.value,
                payload=early.payload,
            )
            return ReleaseDecision(
                action=ReleaseAction.EARLY_EMIT_TRACKING,
                bulletin_id=bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                effective_severity=declared_level.value,
                detail="Low-intensity routine echo cell emitted incrementally",
                early_event=early,
                changes=(change,),
            )

        return ReleaseDecision(
            action=ReleaseAction.DEFER_TO_WHOLE_BULLETIN,
            bulletin_id=bulletin_id,
            station_code=station_code,
            calib_version=bound_calib_version,
            detail="Unhandled incremental segment deferred to whole bulletin",
        )

    def resolve_severity_conflicts(
        self,
        bulletin: ParsedBulletin,
        restored_cells: tuple[RestoredGridCell, ...],
        profile: CalibrationProfile,
    ) -> ConflictResolutionResult:
        """Resolve multi-rule conflicts between declared level, duplicate cells, and physical readings."""
        declared = parse_severity(bulletin.declared_level)
        hazards = {tag.upper() for tag in bulletin.hazard_tags}
        notes: list[str] = []

        # Rule 1: Resolve conflicting duplicate cell IDs by keeping the strongest physical reading.
        by_id: dict[str, RestoredGridCell] = {}
        order_ids: list[str] = []
        for cell in restored_cells:
            existing = by_id.get(cell.cell_id)
            if existing is None:
                by_id[cell.cell_id] = cell
                order_ids.append(cell.cell_id)
                continue
            existing_score = (existing.dbz, existing.vil_kgm2 or 0.0, existing.core_rotation or 0.0)
            new_score = (cell.dbz, cell.vil_kgm2 or 0.0, cell.core_rotation or 0.0)
            if new_score > existing_score:
                by_id[cell.cell_id] = cell
            notes.append(
                f"CELL_CONFLICT_RESOLVED:{cell.cell_id}(kept_dbz={by_id[cell.cell_id].dbz:.1f})"
            )

        canonical_cells = [by_id[cid] for cid in order_ids]
        max_dbz = max(
            (max(c.dbz, c.core_dbz or c.dbz) for c in canonical_cells),
            default=-10.0,
        )
        max_vil = max((c.vil_kgm2 or 0.0 for c in canonical_cells), default=0.0)
        max_rot = max((c.core_rotation or 0.0 for c in canonical_cells), default=0.0)
        any_severe_cell = any(c.is_severe_physical for c in canonical_cells)

        # Rule 2: Physical severe hail/tornado readings override weaker declared warning headers.
        physical_rank = SeverityRank.INFO
        if (
            max_dbz >= profile.severe_dbz + 8.0
            or max_vil >= profile.severe_vil_kgm2 + 12.0
            or max_rot >= 18.0
            or ("TORNADO" in hazards and any_severe_cell)
        ):
            physical_rank = SeverityRank.RED
        elif any_severe_cell or ("HAIL" in hazards and max_dbz >= profile.severe_dbz - 5.0):
            physical_rank = SeverityRank.ORANGE
        elif max_dbz >= profile.min_dbz + 25.0:
            physical_rank = SeverityRank.YELLOW
        elif max_dbz >= profile.min_dbz:
            physical_rank = SeverityRank.BLUE

        effective = declared
        if SEVERITY_ORDER[physical_rank] > SEVERITY_ORDER[declared]:
            effective = physical_rank
            notes.append(
                f"PHYSICAL_SEVERITY_ESCALATION:{declared.value}->{effective.value}"
                f"(max_dbz={max_dbz:.1f},max_vil={max_vil:.1f})"
            )

        # Rule 3: Unsubstantiated RED alert guard (header claims RED without severe physical support).
        if declared == SeverityRank.RED and not any_severe_cell:
            if not canonical_cells:
                notes.append("UNSUBSTANTIATED_RED_NO_CELLS")
                return ConflictResolutionResult(
                    effective_severity=SeverityRank.ADVISORY_REVIEW,
                    declared_severity=declared,
                    deduplicated_cells=(),
                    conflict_notes=tuple(notes),
                    requires_whole_review=True,
                    should_quarantine=True,
                    quarantine_code="UNSUBSTANTIATED_RED_NO_CELLS",
                    quarantine_detail="Declared RED alert has zero verified convective cells",
                )
            effective = SeverityRank.ADVISORY_REVIEW
            notes.append(
                f"UNSUBSTANTIATED_RED_DOWNGRADED:RED->ADVISORY_REVIEW"
                f"(max_dbz={max_dbz:.1f}<{profile.severe_dbz:.1f})"
            )

        # Rule 4: An ORANGE alert or any TORNADO report must be backed by at least
        # one restored, coordinate-valid convective cell; empty claims are isolated.
        if not canonical_cells:
            if declared == SeverityRank.ORANGE:
                notes.append("UNSUBSTANTIATED_ORANGE_NO_CELLS")
                return ConflictResolutionResult(
                    effective_severity=SeverityRank.ORANGE,
                    declared_severity=declared,
                    deduplicated_cells=(),
                    conflict_notes=tuple(notes),
                    requires_whole_review=True,
                    should_quarantine=True,
                    quarantine_code="UNSUBSTANTIATED_ORANGE_NO_CELLS",
                    quarantine_detail="Declared ORANGE alert has zero verified convective cells",
                )
            if "TORNADO" in hazards:
                notes.append("TORNADO_WITHOUT_VALID_CELL")
                return ConflictResolutionResult(
                    effective_severity=declared,
                    declared_severity=declared,
                    deduplicated_cells=(),
                    conflict_notes=tuple(notes),
                    requires_whole_review=True,
                    should_quarantine=True,
                    quarantine_code="TORNADO_WITHOUT_VALID_CELL",
                    quarantine_detail="Tornado report has zero verified convective storm cells",
                )

        requires_whole = (
            effective in HIGH_SEVERITY_LEVELS
            or declared in HIGH_SEVERITY_LEVELS
            or bool(hazards & SEVERE_HAZARD_TAGS)
            or any_severe_cell
        )
        return ConflictResolutionResult(
            effective_severity=effective,
            declared_severity=declared,
            deduplicated_cells=tuple(c.to_dict() for c in canonical_cells),
            conflict_notes=tuple(notes),
            requires_whole_review=requires_whole,
            should_quarantine=False,
        )

    @staticmethod
    def build_dedup_key(
        station_code: str,
        bulletin_id: str,
        calib_version: str,
        cells: tuple[dict[str, object], ...],
        tracks: tuple[dict[str, object], ...],
    ) -> str:
        """Compute deterministic content-and-version idempotency key for WAL commits."""
        material = json.dumps(
            {
                "station": station_code,
                "bulletin_id": bulletin_id,
                "calib_version": calib_version,
                "cells": cells,
                "tracks": tracks,
            },
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        return hashlib.sha256(material.encode("utf-8")).hexdigest()[:32]

    def arbitrate_complete_bulletin(
        self,
        session_id: str,
        station_code: str,
        bound_calib_version: str,
        bulletin: ParsedBulletin,
        byte_offset: int = 0,
    ) -> ReleaseDecision:
        """Validate, resolve conflicts, and atomically commit a completed bulletin to WAL."""
        active = self._wal.get_active_calibration(station_code)
        if active is None or active.calib_version != bound_calib_version:
            active_ver = active.calib_version if active is not None else "UNKNOWN"
            qrec = self._quarantine.isolate_frame(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                reason=QuarantineReason.STALE_CALIBRATION,
                fault_code="CALIBRATION_VERSION_DRIFT",
                byte_offset=byte_offset,
                char_offset=bulletin.start_char,
                raw_excerpt=f"{bulletin.bulletin_id}:{bulletin.title}",
                detail=f"Bulletin bound to {bound_calib_version} rejected against active {active_ver}",
                resync_offset=bulletin.end_char,
            )
            retracts = self._retract_for_quarantine(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                bulletin_id=bulletin.bulletin_id,
                reason=RetractionReason.QUARANTINED_STALE_CALIBRATION.value,
                detail=qrec.detail,
            )
            return ReleaseDecision(
                action=ReleaseAction.QUARANTINED,
                bulletin_id=bulletin.bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                quarantine_id=qrec.quarantine_id,
                detail=qrec.detail,
                changes=retracts,
            )

        grid_check = self._guard.validate_bulletin_cells(bulletin, active, bound_calib_version)
        if not grid_check.valid:
            first_cid, first_code, first_detail = grid_check.violations[0]
            qrec = self._quarantine.isolate_frame(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                reason=QuarantineReason.INVALID_COORDINATES,
                fault_code=first_code.value,
                byte_offset=byte_offset,
                char_offset=bulletin.start_char,
                raw_excerpt=f"{bulletin.bulletin_id}:{first_cid}",
                detail=first_detail,
                resync_offset=bulletin.end_char,
            )
            retracts = self._retract_for_quarantine(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                bulletin_id=bulletin.bulletin_id,
                reason=RetractionReason.QUARANTINED_INVALID_COORDINATES.value,
                detail=f"{first_code.value}:{first_detail}",
            )
            return ReleaseDecision(
                action=ReleaseAction.QUARANTINED,
                bulletin_id=bulletin.bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                quarantine_id=qrec.quarantine_id,
                detail=first_detail,
                changes=retracts,
            )

        resolved = self.resolve_severity_conflicts(bulletin, grid_check.restored_cells, active)
        if resolved.should_quarantine:
            fault_code = resolved.quarantine_code or "UNSUBSTANTIATED_ALERT"
            qrec = self._quarantine.isolate_frame(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                reason=QuarantineReason.UNSUBSTANTIATED_ALERT,
                fault_code=fault_code,
                byte_offset=byte_offset,
                char_offset=bulletin.start_char,
                raw_excerpt=f"{bulletin.bulletin_id}:{bulletin.title}",
                detail=resolved.quarantine_detail,
                resync_offset=bulletin.end_char,
            )
            retracts = self._retract_for_quarantine(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                bulletin_id=bulletin.bulletin_id,
                reason=RetractionReason.QUARANTINED_UNSUBSTANTIATED.value,
                detail=resolved.quarantine_detail,
            )
            return ReleaseDecision(
                action=ReleaseAction.QUARANTINED,
                bulletin_id=bulletin.bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                quarantine_id=qrec.quarantine_id,
                detail=resolved.quarantine_detail,
                conflict_notes=resolved.conflict_notes,
                changes=retracts,
            )

        tracks_dicts = tuple(t.to_dict() for t in bulletin.tracks)
        dedup_key = self.build_dedup_key(
            station_code,
            bulletin.bulletin_id,
            bound_calib_version,
            resolved.deduplicated_cells,
            tracks_dicts,
        )
        release_mode = "BUFFERED_VERIFIED" if resolved.requires_whole_review else "EARLY_TRACKING"
        record = AlertRecord(
            dedup_key=dedup_key,
            bulletin_id=bulletin.bulletin_id,
            station_code=station_code,
            calib_version=bound_calib_version,
            severity=resolved.effective_severity.value,
            declared_severity=resolved.declared_severity.value,
            release_mode=release_mode,
            hazard_tags=bulletin.hazard_tags,
            title=bulletin.title,
            cells=resolved.deduplicated_cells,
            tracks=tracks_dicts,
            conflict_notes=resolved.conflict_notes,
        )
        outcome = self._wal.commit_alert_idempotent(record, require_active_version=True)

        if outcome.status == AlertCommitStatus.STALE_VERSION_REJECTED:
            qrec = self._quarantine.isolate_frame(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                reason=QuarantineReason.STALE_CALIBRATION,
                fault_code="COMMIT_RACE_STALE_CALIBRATION",
                byte_offset=byte_offset,
                char_offset=bulletin.start_char,
                raw_excerpt=bulletin.bulletin_id,
                detail=outcome.detail,
                resync_offset=bulletin.end_char,
            )
            retracts = self._retract_for_quarantine(
                session_id=session_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                bulletin_id=bulletin.bulletin_id,
                reason=RetractionReason.QUARANTINED_STALE_CALIBRATION.value,
                detail=outcome.detail,
            )
            return ReleaseDecision(
                action=ReleaseAction.QUARANTINED,
                bulletin_id=bulletin.bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                quarantine_id=qrec.quarantine_id,
                detail=outcome.detail,
                changes=retracts,
            )

        if outcome.status == AlertCommitStatus.DUPLICATE_SUPPRESSED:
            # The authoritative alert already exists in the ledger; any provisional
            # early echoes produced by this replay must not stand alone.
            retracts = self._journal.retract_bulletin(
                session_id=session_id,
                bulletin_id=bulletin.bulletin_id,
                reason_code=RetractionReason.SUPERSEDED_BY_DUPLICATE.value,
                detail=outcome.detail,
            )
            return ReleaseDecision(
                action=ReleaseAction.DUPLICATE_SUPPRESSED,
                bulletin_id=bulletin.bulletin_id,
                station_code=station_code,
                calib_version=bound_calib_version,
                effective_severity=resolved.effective_severity.value,
                dedup_key=dedup_key,
                detail=outcome.detail,
                conflict_notes=resolved.conflict_notes,
                changes=retracts,
            )

        self._quarantine.record_healthy_frame(station_code)
        effective_severity = resolved.effective_severity.value
        # The tail verdict is authoritative. When a low-declared bulletin is
        # upgraded to ORANGE/RED only at the tail, every provisional weak echo
        # emitted earlier for this same bulletin must be explicitly recalled so
        # it cannot keep effect independently. Routine low-severity closures are
        # consolidated by the FINAL_COMMIT change during ledger folding.
        severe_upgrade = (
            resolved.requires_whole_review
            and SEVERITY_ORDER[resolved.effective_severity]
            >= SEVERITY_ORDER[SeverityRank.ORANGE]
        )
        if severe_upgrade:
            retract_reason = AlertChangeJournal.supersession_reason(effective_severity)
            retracts = self._journal.retract_bulletin(
                session_id=session_id,
                bulletin_id=bulletin.bulletin_id,
                reason_code=retract_reason,
                detail=(
                    f"Tail verdict {effective_severity} supersedes incremental early emission(s)"
                ),
            )
        else:
            self._journal.consolidate_bulletin(
                session_id=session_id,
                bulletin_id=bulletin.bulletin_id,
            )
            retracts = ()
        final_change = self._journal.record_final_commit(
            session_id=session_id,
            station_code=station_code,
            calib_version=bound_calib_version,
            bulletin_id=bulletin.bulletin_id,
            severity=effective_severity,
            dedup_key=dedup_key,
            release_mode=release_mode,
            declared_severity=resolved.declared_severity.value,
            title=bulletin.title,
        )
        action = (
            ReleaseAction.RELEASED_BUFFERED
            if resolved.requires_whole_review
            else ReleaseAction.RELEASED_TRACKING_FINAL
        )
        return ReleaseDecision(
            action=action,
            bulletin_id=bulletin.bulletin_id,
            station_code=station_code,
            calib_version=bound_calib_version,
            effective_severity=effective_severity,
            dedup_key=dedup_key,
            detail="Committed to radar alert WAL",
            conflict_notes=resolved.conflict_notes,
            alert_payload=record.to_dict(),
            changes=tuple(retracts) + (final_change,),
        )
