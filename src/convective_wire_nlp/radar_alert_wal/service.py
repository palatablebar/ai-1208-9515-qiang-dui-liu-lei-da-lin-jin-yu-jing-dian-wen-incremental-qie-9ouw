"""SQLite WAL backing store for station calibrations, sessions, alerts, and quarantine."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from convective_wire_nlp.radar_alert_wal.contracts import (
    AlertChangeRecord,
    AlertCommitOutcome,
    AlertCommitStatus,
    AlertRecord,
    CalibrationConflictError,
    CalibrationProfile,
    QuarantineRecord,
    SessionCheckpoint,
    WalStorageError,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


DEFAULT_STATION_CALIBRATIONS: tuple[CalibrationProfile, ...] = (
    CalibrationProfile(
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
        optimistic_rev=1,
    ),
    CalibrationProfile(
        station_code="Z9200",
        calib_version="CAL-2026.12-R1",
        origin_lat=23.0044,
        origin_lon=113.3550,
        az_offset_deg=-0.3,
        max_range_km=230.0,
        min_dbz=15.0,
        severe_dbz=55.0,
        severe_vil_kgm2=45.0,
        max_coord_drift_km=15.0,
        optimistic_rev=1,
    ),
    CalibrationProfile(
        station_code="Z9512",
        calib_version="CAL-2026.12-R1",
        origin_lat=30.6598,
        origin_lon=104.0633,
        az_offset_deg=0.2,
        max_range_km=200.0,
        min_dbz=15.0,
        severe_dbz=53.0,
        severe_vil_kgm2=40.0,
        max_coord_drift_km=15.0,
        optimistic_rev=1,
    ),
)


class RadarAlertWalStore:
    """Thread-safe SQLite WAL repository with optimistic revision locking and idempotent commits."""

    def __init__(self, db_path: str | Path, seed_defaults: bool = True) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=15.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._active_calib_cache: dict[str, CalibrationProfile] = {}
        self._configure_pragmas()
        self._init_schema()
        if seed_defaults:
            self.seed_calibrations(DEFAULT_STATION_CALIBRATIONS)

    def _configure_pragmas(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=5000;")

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS station_calibrations (
                    station_code TEXT NOT NULL,
                    calib_version TEXT NOT NULL,
                    origin_lat REAL NOT NULL,
                    origin_lon REAL NOT NULL,
                    az_offset_deg REAL NOT NULL,
                    max_range_km REAL NOT NULL,
                    min_dbz REAL NOT NULL,
                    severe_dbz REAL NOT NULL,
                    severe_vil_kgm2 REAL NOT NULL,
                    max_coord_drift_km REAL NOT NULL,
                    optimistic_rev INTEGER NOT NULL,
                    is_active INTEGER NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (station_code, calib_version)
                );

                CREATE TABLE IF NOT EXISTS station_head_rev (
                    station_code TEXT PRIMARY KEY,
                    active_calib_version TEXT NOT NULL,
                    optimistic_rev INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS stream_sessions (
                    session_id TEXT PRIMARY KEY,
                    station_code TEXT NOT NULL,
                    bound_calib_version TEXT NOT NULL,
                    consumed_bytes INTEGER NOT NULL,
                    consumed_chars INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    invalidated_reason TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS dispatched_alerts (
                    dedup_key TEXT PRIMARY KEY,
                    bulletin_id TEXT NOT NULL,
                    station_code TEXT NOT NULL,
                    calib_version TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    declared_severity TEXT NOT NULL,
                    release_mode TEXT NOT NULL,
                    hazard_tags_json TEXT NOT NULL,
                    title TEXT NOT NULL,
                    cells_json TEXT NOT NULL,
                    tracks_json TEXT NOT NULL,
                    conflict_notes_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS quarantined_frames (
                    quarantine_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    station_code TEXT NOT NULL,
                    calib_version TEXT NOT NULL,
                    fault_code TEXT NOT NULL,
                    byte_offset INTEGER NOT NULL,
                    char_offset INTEGER NOT NULL,
                    raw_excerpt TEXT NOT NULL,
                    resync_offset INTEGER NOT NULL,
                    detail TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS alert_change_log (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    change_id TEXT NOT NULL UNIQUE,
                    session_id TEXT NOT NULL,
                    station_code TEXT NOT NULL,
                    bulletin_id TEXT NOT NULL,
                    change_type TEXT NOT NULL,
                    segment_kind TEXT NOT NULL DEFAULT '',
                    severity TEXT NOT NULL DEFAULT '',
                    reason_code TEXT NOT NULL DEFAULT '',
                    ref_change_id TEXT NOT NULL DEFAULT '',
                    calib_version TEXT NOT NULL DEFAULT '',
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_alerts_station_time
                    ON dispatched_alerts (station_code, created_at DESC);
                CREATE INDEX IF NOT EXISTS idx_quarantine_station_time
                    ON quarantined_frames (station_code, created_at DESC);
                CREATE INDEX IF NOT EXISTS idx_alert_changes_bulletin_seq
                    ON alert_change_log (station_code, bulletin_id, seq);
                CREATE INDEX IF NOT EXISTS idx_alert_changes_station_seq
                    ON alert_change_log (station_code, seq);
                """
            )

    def close(self) -> None:
        """Close the underlying SQLite connection safely."""
        with self._lock:
            self._conn.close()

    def journal_mode(self) -> str:
        """Return the active SQLite journal mode string (expected 'wal')."""
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def seed_calibrations(self, profiles: Iterable[CalibrationProfile]) -> int:
        """Insert default calibration profiles for stations not yet initialized."""
        inserted = 0
        now = _utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                for profile in profiles:
                    profile.validate()
                    head = self._conn.execute(
                        "SELECT station_code FROM station_head_rev WHERE station_code = ?;",
                        (profile.station_code,),
                    ).fetchone()
                    if head is not None:
                        continue
                    self._conn.execute(
                        """
                        INSERT INTO station_calibrations (
                            station_code, calib_version, origin_lat, origin_lon,
                            az_offset_deg, max_range_km, min_dbz, severe_dbz,
                            severe_vil_kgm2, max_coord_drift_km, optimistic_rev,
                            is_active, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?);
                        """,
                        (
                            profile.station_code,
                            profile.calib_version,
                            profile.origin_lat,
                            profile.origin_lon,
                            profile.az_offset_deg,
                            profile.max_range_km,
                            profile.min_dbz,
                            profile.severe_dbz,
                            profile.severe_vil_kgm2,
                            profile.max_coord_drift_km,
                            profile.optimistic_rev,
                            now,
                        ),
                    )
                    self._conn.execute(
                        """
                        INSERT INTO station_head_rev (
                            station_code, active_calib_version, optimistic_rev, updated_at
                        ) VALUES (?, ?, ?, ?);
                        """,
                        (profile.station_code, profile.calib_version, profile.optimistic_rev, now),
                    )
                    inserted += 1
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
        self._active_calib_cache.clear()
        return inserted

    def _row_to_profile(self, row: sqlite3.Row) -> CalibrationProfile:
        return CalibrationProfile(
            station_code=str(row["station_code"]),
            calib_version=str(row["calib_version"]),
            origin_lat=float(row["origin_lat"]),
            origin_lon=float(row["origin_lon"]),
            az_offset_deg=float(row["az_offset_deg"]),
            max_range_km=float(row["max_range_km"]),
            min_dbz=float(row["min_dbz"]),
            severe_dbz=float(row["severe_dbz"]),
            severe_vil_kgm2=float(row["severe_vil_kgm2"]),
            max_coord_drift_km=float(row["max_coord_drift_km"]),
            optimistic_rev=int(row["optimistic_rev"]),
            is_active=bool(row["is_active"]),
            updated_at=str(row["updated_at"]),
        )

    def invalidate_active_calibration_cache(self, station_code: str | None = None) -> None:
        """Drop cached active calibration profiles after an out-of-band schema/write change."""
        with self._lock:
            if station_code is None:
                self._active_calib_cache.clear()
            else:
                self._active_calib_cache.pop(station_code, None)

    def get_active_calibration(self, station_code: str) -> CalibrationProfile | None:
        """Fetch the currently active calibration profile for a radar station.

        The active profile is immutable and only changes through this store's
        optimistic publish/rollback paths, so a per-station cache avoids
        repeated JOIN queries on the hot ingest/arbitration path.
        """
        with self._lock:
            cached = self._active_calib_cache.get(station_code)
            if cached is not None:
                return cached
            row = self._conn.execute(
                """
                SELECT c.*
                FROM station_calibrations c
                JOIN station_head_rev h
                  ON h.station_code = c.station_code
                 AND h.active_calib_version = c.calib_version
                WHERE c.station_code = ?;
                """,
                (station_code,),
            ).fetchone()
            profile = self._row_to_profile(row) if row is not None else None
            if profile is not None:
                self._active_calib_cache[station_code] = profile
            return profile

    def get_calibration_version(self, station_code: str, calib_version: str) -> CalibrationProfile | None:
        """Fetch a specific historical or active calibration version."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM station_calibrations
                WHERE station_code = ? AND calib_version = ?;
                """,
                (station_code, calib_version),
            ).fetchone()
            return self._row_to_profile(row) if row is not None else None

    def list_calibrations(self, station_code: str | None = None) -> list[CalibrationProfile]:
        """List stored calibration versions, newest revision first."""
        with self._lock:
            if station_code:
                rows = self._conn.execute(
                    """
                    SELECT * FROM station_calibrations
                    WHERE station_code = ?
                    ORDER BY is_active DESC, optimistic_rev DESC;
                    """,
                    (station_code,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT * FROM station_calibrations
                    ORDER BY station_code ASC, is_active DESC, optimistic_rev DESC;
                    """
                ).fetchall()
            return [self._row_to_profile(r) for r in rows]

    def update_calibration_optimistic(
        self,
        profile: CalibrationProfile,
        expected_rev: int,
    ) -> CalibrationProfile:
        """Publish a new calibration version guarded by optimistic revision check."""
        profile.validate()
        now = _utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                head = self._conn.execute(
                    "SELECT active_calib_version, optimistic_rev FROM station_head_rev WHERE station_code = ?;",
                    (profile.station_code,),
                ).fetchone()
                if head is None:
                    if expected_rev != 0:
                        raise CalibrationConflictError(profile.station_code, expected_rev, 0)
                    next_rev = 1
                else:
                    actual_rev = int(head["optimistic_rev"])
                    if actual_rev != expected_rev:
                        raise CalibrationConflictError(profile.station_code, expected_rev, actual_rev)
                    next_rev = actual_rev + 1

                self._conn.execute(
                    "UPDATE station_calibrations SET is_active = 0 WHERE station_code = ?;",
                    (profile.station_code,),
                )
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO station_calibrations (
                        station_code, calib_version, origin_lat, origin_lon,
                        az_offset_deg, max_range_km, min_dbz, severe_dbz,
                        severe_vil_kgm2, max_coord_drift_km, optimistic_rev,
                        is_active, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?);
                    """,
                    (
                        profile.station_code,
                        profile.calib_version,
                        profile.origin_lat,
                        profile.origin_lon,
                        profile.az_offset_deg,
                        profile.max_range_km,
                        profile.min_dbz,
                        profile.severe_dbz,
                        profile.severe_vil_kgm2,
                        profile.max_coord_drift_km,
                        next_rev,
                        now,
                    ),
                )
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO station_head_rev (
                        station_code, active_calib_version, optimistic_rev, updated_at
                    ) VALUES (?, ?, ?, ?);
                    """,
                    (profile.station_code, profile.calib_version, next_rev, now),
                )
                self._conn.execute(
                    """
                    UPDATE stream_sessions
                    SET status = 'VERSION_STALE',
                        invalidated_reason = ?,
                        updated_at = ?
                    WHERE station_code = ?
                      AND bound_calib_version != ?
                      AND status = 'ACTIVE';
                    """,
                    (
                        f"station_switched_to:{profile.calib_version}",
                        now,
                        profile.station_code,
                        profile.calib_version,
                    ),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
        # The head revision changed; drop the cached active profile so the next
        # read observes the new version (the re-query below repopulates it).
        self._active_calib_cache.pop(profile.station_code, None)
        updated = self.get_active_calibration(profile.station_code)
        assert updated is not None
        return updated

    def rollback_calibration(
        self,
        station_code: str,
        target_calib_version: str,
        expected_rev: int,
    ) -> CalibrationProfile:
        """Roll a station back to a previously persisted calibration version with optimistic lock."""
        prior = self.get_calibration_version(station_code, target_calib_version)
        if prior is None:
            raise WalStorageError(
                f"Cannot rollback {station_code} to unknown calibration {target_calib_version}"
            )
        return self.update_calibration_optimistic(prior, expected_rev=expected_rev)

    def upsert_session_checkpoint(self, checkpoint: SessionCheckpoint) -> SessionCheckpoint:
        """Persist or refresh a stream session checkpoint."""
        now = checkpoint.updated_at or _utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO stream_sessions (
                        session_id, station_code, bound_calib_version,
                        consumed_bytes, consumed_chars, status,
                        invalidated_reason, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        checkpoint.session_id,
                        checkpoint.station_code,
                        checkpoint.bound_calib_version,
                        checkpoint.consumed_bytes,
                        checkpoint.consumed_chars,
                        checkpoint.status,
                        checkpoint.invalidated_reason,
                        now,
                    ),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
        return SessionCheckpoint(
            session_id=checkpoint.session_id,
            station_code=checkpoint.station_code,
            bound_calib_version=checkpoint.bound_calib_version,
            consumed_bytes=checkpoint.consumed_bytes,
            consumed_chars=checkpoint.consumed_chars,
            status=checkpoint.status,
            invalidated_reason=checkpoint.invalidated_reason,
            updated_at=now,
        )

    def get_session_checkpoint(self, session_id: str) -> SessionCheckpoint | None:
        """Read a persisted session checkpoint by ID."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM stream_sessions WHERE session_id = ?;",
                (session_id,),
            ).fetchone()
            if row is None:
                return None
            return SessionCheckpoint(
                session_id=str(row["session_id"]),
                station_code=str(row["station_code"]),
                bound_calib_version=str(row["bound_calib_version"]),
                consumed_bytes=int(row["consumed_bytes"]),
                consumed_chars=int(row["consumed_chars"]),
                status=str(row["status"]),
                invalidated_reason=str(row["invalidated_reason"]),
                updated_at=str(row["updated_at"]),
            )

    def list_sessions(self, station_code: str | None = None) -> list[SessionCheckpoint]:
        """List persisted session checkpoints."""
        with self._lock:
            if station_code:
                rows = self._conn.execute(
                    "SELECT * FROM stream_sessions WHERE station_code = ? ORDER BY updated_at DESC;",
                    (station_code,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM stream_sessions ORDER BY updated_at DESC;"
                ).fetchall()
            return [
                SessionCheckpoint(
                    session_id=str(r["session_id"]),
                    station_code=str(r["station_code"]),
                    bound_calib_version=str(r["bound_calib_version"]),
                    consumed_bytes=int(r["consumed_bytes"]),
                    consumed_chars=int(r["consumed_chars"]),
                    status=str(r["status"]),
                    invalidated_reason=str(r["invalidated_reason"]),
                    updated_at=str(r["updated_at"]),
                )
                for r in rows
            ]

    def commit_alert_idempotent(
        self,
        record: AlertRecord,
        require_active_version: bool = True,
    ) -> AlertCommitOutcome:
        """Atomically persist an alert with calibration freshness and dedup-key idempotency."""
        now = record.created_at or _utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                head = self._conn.execute(
                    "SELECT active_calib_version FROM station_head_rev WHERE station_code = ?;",
                    (record.station_code,),
                ).fetchone()
                active_ver = str(head["active_calib_version"]) if head else ""
                if require_active_version and active_ver and active_ver != record.calib_version:
                    self._conn.execute("ROLLBACK;")
                    return AlertCommitOutcome(
                        status=AlertCommitStatus.STALE_VERSION_REJECTED,
                        dedup_key=record.dedup_key,
                        active_calib_version=active_ver,
                        detail=(
                            f"Alert bound to {record.calib_version} rejected because "
                            f"active calibration is {active_ver}"
                        ),
                    )
                existing = self._conn.execute(
                    "SELECT dedup_key FROM dispatched_alerts WHERE dedup_key = ?;",
                    (record.dedup_key,),
                ).fetchone()
                if existing is not None:
                    self._conn.execute("ROLLBACK;")
                    return AlertCommitOutcome(
                        status=AlertCommitStatus.DUPLICATE_SUPPRESSED,
                        dedup_key=record.dedup_key,
                        active_calib_version=active_ver or record.calib_version,
                        detail="Identical alert dedup_key already persisted",
                    )
                self._conn.execute(
                    """
                    INSERT INTO dispatched_alerts (
                        dedup_key, bulletin_id, station_code, calib_version,
                        severity, declared_severity, release_mode,
                        hazard_tags_json, title, cells_json, tracks_json,
                        conflict_notes_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        record.dedup_key,
                        record.bulletin_id,
                        record.station_code,
                        record.calib_version,
                        record.severity,
                        record.declared_severity,
                        record.release_mode,
                        json.dumps(list(record.hazard_tags), ensure_ascii=False),
                        record.title,
                        json.dumps(list(record.cells), ensure_ascii=False),
                        json.dumps(list(record.tracks), ensure_ascii=False),
                        json.dumps(list(record.conflict_notes), ensure_ascii=False),
                        now,
                    ),
                )
                self._conn.execute("COMMIT;")
                return AlertCommitOutcome(
                    status=AlertCommitStatus.COMMITTED,
                    dedup_key=record.dedup_key,
                    active_calib_version=active_ver or record.calib_version,
                    detail="Persisted atomically in WAL",
                )
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def list_alerts(
        self,
        station_code: str | None = None,
        severity: str | None = None,
        limit: int = 100,
    ) -> list[AlertRecord]:
        """Query committed alerts filtered by station and/or severity."""
        clauses: list[str] = []
        params: list[object] = []
        if station_code:
            clauses.append("station_code = ?")
            params.append(station_code)
        if severity:
            clauses.append("severity = ?")
            params.append(severity.upper())
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 1000)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM dispatched_alerts {where_sql} ORDER BY created_at DESC LIMIT ?;",
                params,
            ).fetchall()
            return [
                AlertRecord(
                    dedup_key=str(r["dedup_key"]),
                    bulletin_id=str(r["bulletin_id"]),
                    station_code=str(r["station_code"]),
                    calib_version=str(r["calib_version"]),
                    severity=str(r["severity"]),
                    declared_severity=str(r["declared_severity"]),
                    release_mode=str(r["release_mode"]),
                    hazard_tags=tuple(json.loads(r["hazard_tags_json"])),
                    title=str(r["title"]),
                    cells=tuple(json.loads(r["cells_json"])),
                    tracks=tuple(json.loads(r["tracks_json"])),
                    conflict_notes=tuple(json.loads(r["conflict_notes_json"])),
                    created_at=str(r["created_at"]),
                )
                for r in rows
            ]

    def append_alert_change(self, change: AlertChangeRecord) -> AlertChangeRecord:
        """Append a single alert lifecycle change to the ordered ledger journal."""
        self.append_alert_changes((change,))
        return change

    def append_alert_changes(
        self,
        changes: Iterable[AlertChangeRecord],
    ) -> tuple[AlertChangeRecord, ...]:
        """Atomically append a batch of alert changes in processing order.

        A single transaction per chunk/report keeps the hot path fast while
        preserving ``seq`` ordering for deterministic ledger replay.
        """
        batch = tuple(changes)
        if not batch:
            return ()
        now = _utc_now_iso()
        insert_sql = """
            INSERT INTO alert_change_log (
                change_id, session_id, station_code, bulletin_id,
                change_type, segment_kind, severity, reason_code,
                ref_change_id, calib_version, payload_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
        """
        rows = [
            (
                change.change_id,
                change.session_id,
                change.station_code,
                change.bulletin_id,
                change.change_type,
                change.segment_kind,
                change.severity,
                change.reason_code,
                change.ref_change_id,
                change.calib_version,
                json.dumps(change.payload, ensure_ascii=False, separators=(",", ":")),
                change.created_at or now,
            )
            for change in batch
        ]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.executemany(insert_sql, rows)
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
        return batch

    def list_alert_changes(
        self,
        station_code: str | None = None,
        bulletin_id: str | None = None,
        session_id: str | None = None,
        limit: int = 100000,
    ) -> list[AlertChangeRecord]:
        """Read ordered alert change journal rows for ledger replay."""
        clauses: list[str] = []
        params: list[object] = []
        if station_code:
            clauses.append("station_code = ?")
            params.append(station_code)
        if bulletin_id:
            clauses.append("bulletin_id = ?")
            params.append(bulletin_id)
        if session_id:
            clauses.append("session_id = ?")
            params.append(session_id)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 1_000_000)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM alert_change_log {where_sql} ORDER BY seq ASC LIMIT ?;",
                params,
            ).fetchall()
            return [self._row_to_alert_change(r) for r in rows]

    @staticmethod
    def _row_to_alert_change(row: sqlite3.Row) -> AlertChangeRecord:
        return AlertChangeRecord(
            change_id=str(row["change_id"]),
            seq=int(row["seq"]),
            session_id=str(row["session_id"]),
            station_code=str(row["station_code"]),
            bulletin_id=str(row["bulletin_id"]),
            change_type=str(row["change_type"]),
            segment_kind=str(row["segment_kind"]),
            severity=str(row["severity"]),
            reason_code=str(row["reason_code"]),
            ref_change_id=str(row["ref_change_id"]),
            calib_version=str(row["calib_version"]),
            payload=json.loads(row["payload_json"] or "{}"),
            created_at=str(row["created_at"]),
        )

    def record_quarantine(self, entry: QuarantineRecord) -> QuarantineRecord:
        """Persist a quarantined noisy or stale frame entry."""
        now = entry.created_at or _utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO quarantined_frames (
                        quarantine_id, session_id, station_code, calib_version,
                        fault_code, byte_offset, char_offset, raw_excerpt,
                        resync_offset, detail, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        entry.quarantine_id,
                        entry.session_id,
                        entry.station_code,
                        entry.calib_version,
                        entry.fault_code,
                        entry.byte_offset,
                        entry.char_offset,
                        entry.raw_excerpt[:240],
                        entry.resync_offset,
                        entry.detail,
                        now,
                    ),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise
        return QuarantineRecord(
            quarantine_id=entry.quarantine_id,
            session_id=entry.session_id,
            station_code=entry.station_code,
            calib_version=entry.calib_version,
            fault_code=entry.fault_code,
            byte_offset=entry.byte_offset,
            char_offset=entry.char_offset,
            raw_excerpt=entry.raw_excerpt[:240],
            resync_offset=entry.resync_offset,
            detail=entry.detail,
            created_at=now,
        )

    def list_quarantined(self, station_code: str | None = None, limit: int = 100) -> list[QuarantineRecord]:
        """List persisted quarantine records."""
        params: list[object] = []
        where_sql = ""
        if station_code:
            where_sql = "WHERE station_code = ?"
            params.append(station_code)
        params.append(max(1, min(limit, 1000)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM quarantined_frames {where_sql} ORDER BY created_at DESC LIMIT ?;",
                params,
            ).fetchall()
            return [
                QuarantineRecord(
                    quarantine_id=str(r["quarantine_id"]),
                    session_id=str(r["session_id"]),
                    station_code=str(r["station_code"]),
                    calib_version=str(r["calib_version"]),
                    fault_code=str(r["fault_code"]),
                    byte_offset=int(r["byte_offset"]),
                    char_offset=int(r["char_offset"]),
                    raw_excerpt=str(r["raw_excerpt"]),
                    resync_offset=int(r["resync_offset"]),
                    detail=str(r["detail"]),
                    created_at=str(r["created_at"]),
                )
                for r in rows
            ]

    def summary_counts(self) -> dict[str, int]:
        """Return aggregate row counts across all WAL tables."""
        with self._lock:
            return {
                "stations": int(self._conn.execute("SELECT COUNT(*) FROM station_head_rev;").fetchone()[0]),
                "calibrations": int(self._conn.execute("SELECT COUNT(*) FROM station_calibrations;").fetchone()[0]),
                "sessions": int(self._conn.execute("SELECT COUNT(*) FROM stream_sessions;").fetchone()[0]),
                "alerts": int(self._conn.execute("SELECT COUNT(*) FROM dispatched_alerts;").fetchone()[0]),
                "quarantined": int(self._conn.execute("SELECT COUNT(*) FROM quarantined_frames;").fetchone()[0]),
                "alert_changes": int(self._conn.execute("SELECT COUNT(*) FROM alert_change_log;").fetchone()[0]),
            }

    @staticmethod
    def resolve_db_path(data_dir: str | Path | None = None) -> Path:
        """Resolve WAL database file path cleanly outside source tree."""
        base = data_dir or os.environ.get("DATA_DIR")
        if not base:
            import tempfile
            base = os.path.join(tempfile.gettempdir(), "convective_wire_nlp")
        return Path(base) / "radar_alert_wal.sqlite3"
