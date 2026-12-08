"""Bounded multi-station stream intake isolating sessions and propagating calibration versions."""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field

from convective_wire_nlp.radar_alert_wal.contracts import SessionCheckpoint
from convective_wire_nlp.radar_alert_wal.service import RadarAlertWalStore
from convective_wire_nlp.radar_wire_intake.contracts import (
    BufferBackpressureError,
    IntakeConfig,
    IntakeDrainResult,
    IntakeError,
    SessionLifecycle,
    SessionStatusSnapshot,
)
from convective_wire_nlp.utf8_bulletin_stitch.contracts import DecodeFault
from convective_wire_nlp.utf8_bulletin_stitch.service import Utf8BulletinStitcher


@dataclass
class _StationSessionState:
    session_id: str
    station_code: str
    bound_calib_version: str
    lifecycle: SessionLifecycle = SessionLifecycle.ACTIVE
    chunks: deque[bytes] = field(default_factory=deque)
    queued_bytes: int = 0
    consumed_bytes: int = 0
    consumed_chars: int = 0
    decode_faults: int = 0
    invalidated_reason: str = ""
    stitcher: Utf8BulletinStitcher = field(default_factory=Utf8BulletinStitcher)
    # Last byte/char watermark already persisted in the session checkpoint row.
    checkpoint_bytes: int = 0
    checkpoint_chars: int = 0


# Persist a streaming checkpoint at least once per this many consumed bytes;
# lifecycle transitions and EOF always force an immediate write.
CHECKPOINT_FLUSH_INTERVAL_BYTES = 4096


class RadarWireIntake:
    """Thread-safe bounded intake managing isolated radar station byte queues."""

    def __init__(
        self,
        wal_store: RadarAlertWalStore,
        config: IntakeConfig | None = None,
    ) -> None:
        self._wal = wal_store
        self.config = config or IntakeConfig()
        self.config.validate()
        self._lock = threading.RLock()
        self._sessions: dict[str, _StationSessionState] = {}
        self._global_queued_bytes = 0

    def open_session(
        self,
        session_id: str,
        station_code: str,
        calib_version: str | None = None,
    ) -> SessionStatusSnapshot:
        """Open or return an isolated stream session bound to the station's active calibration."""
        if not session_id or not station_code:
            raise IntakeError("session_id and station_code must be non-empty")
        with self._lock:
            existing = self._sessions.get(session_id)
            if existing is not None:
                if existing.station_code != station_code:
                    raise IntakeError(
                        f"Session {session_id} already bound to station {existing.station_code}"
                    )
                return self._snapshot_locked(existing)

            if len(self._sessions) >= self.config.max_sessions:
                self._evict_closed_sessions_locked()
            if len(self._sessions) >= self.config.max_sessions:
                raise IntakeError(
                    f"Maximum active sessions ({self.config.max_sessions}) reached"
                )

            if calib_version:
                profile = self._wal.get_calibration_version(station_code, calib_version)
                if profile is None:
                    raise IntakeError(
                        f"Unknown calibration {calib_version} for station {station_code}"
                    )
                bound_ver = profile.calib_version
            else:
                active = self._wal.get_active_calibration(station_code)
                if active is None:
                    raise IntakeError(f"No active calibration registered for station {station_code}")
                bound_ver = active.calib_version

            state = _StationSessionState(
                session_id=session_id,
                station_code=station_code,
                bound_calib_version=bound_ver,
            )
            self._sessions[session_id] = state
            self._persist_checkpoint_locked(state)
            return self._snapshot_locked(state)

    def _evict_closed_sessions_locked(self) -> None:
        closed_ids = [
            sid for sid, st in self._sessions.items() if st.lifecycle == SessionLifecycle.CLOSED
        ]
        for sid in closed_ids:
            st = self._sessions.pop(sid)
            self._global_queued_bytes -= st.queued_bytes

    def _persist_checkpoint_locked(self, state: _StationSessionState) -> None:
        self._wal.upsert_session_checkpoint(
            SessionCheckpoint(
                session_id=state.session_id,
                station_code=state.station_code,
                bound_calib_version=state.bound_calib_version,
                consumed_bytes=state.consumed_bytes,
                consumed_chars=state.consumed_chars,
                status=state.lifecycle.value,
                invalidated_reason=state.invalidated_reason,
            )
        )
        state.checkpoint_bytes = state.consumed_bytes
        state.checkpoint_chars = state.consumed_chars

    def _maybe_persist_checkpoint_locked(
        self,
        state: _StationSessionState,
        force: bool = False,
    ) -> None:
        """Persist a checkpoint on lifecycle change, EOF, or every bounded watermark step."""
        if force or state.lifecycle != SessionLifecycle.ACTIVE:
            self._persist_checkpoint_locked(state)
            return
        if state.consumed_bytes - state.checkpoint_bytes >= CHECKPOINT_FLUSH_INTERVAL_BYTES:
            self._persist_checkpoint_locked(state)

    def _snapshot_locked(self, state: _StationSessionState) -> SessionStatusSnapshot:
        return SessionStatusSnapshot(
            session_id=state.session_id,
            station_code=state.station_code,
            bound_calib_version=state.bound_calib_version,
            lifecycle=state.lifecycle,
            queued_bytes=state.queued_bytes,
            consumed_bytes=state.consumed_bytes,
            consumed_chars=state.consumed_chars,
            decode_faults=state.decode_faults,
            invalidated_reason=state.invalidated_reason,
        )

    def _check_calibration_freshness_locked(self, state: _StationSessionState) -> tuple[bool, str]:
        active = self._wal.get_active_calibration(state.station_code)
        active_ver = active.calib_version if active is not None else state.bound_calib_version
        if active_ver != state.bound_calib_version:
            if state.lifecycle != SessionLifecycle.VERSION_STALE:
                state.lifecycle = SessionLifecycle.VERSION_STALE
                state.invalidated_reason = f"calibration_switched:{state.bound_calib_version}->{active_ver}"
                # Drop any unconsumed raw bytes belonging to the superseded calibration epoch.
                self._global_queued_bytes -= state.queued_bytes
                state.chunks.clear()
                state.queued_bytes = 0
                self._persist_checkpoint_locked(state)
            return False, active_ver
        return True, active_ver

    def enqueue_chunk(self, session_id: str, chunk: bytes | bytearray | memoryview) -> SessionStatusSnapshot:
        """Append raw bytes into the session's bounded deque with O(1) queueing and backpressure."""
        raw = bytes(chunk)
        with self._lock:
            state = self._sessions.get(session_id)
            if state is None:
                raise IntakeError(f"Unknown session_id: {session_id}")
            if state.lifecycle == SessionLifecycle.CLOSED:
                raise IntakeError(f"Session {session_id} is closed")

            fresh, _ = self._check_calibration_freshness_locked(state)
            if not fresh:
                return self._snapshot_locked(state)

            if not raw:
                return self._snapshot_locked(state)

            projected_session = state.queued_bytes + len(raw)
            if projected_session > self.config.max_session_buffer_bytes:
                state.lifecycle = SessionLifecycle.BACKPRESSURED
                self._persist_checkpoint_locked(state)
                raise BufferBackpressureError(
                    session_id, projected_session, self.config.max_session_buffer_bytes
                )

            projected_global = self._global_queued_bytes + len(raw)
            if projected_global > self.config.max_global_buffer_bytes:
                state.lifecycle = SessionLifecycle.BACKPRESSURED
                self._persist_checkpoint_locked(state)
                raise BufferBackpressureError(
                    session_id, projected_global, self.config.max_global_buffer_bytes
                )

            state.chunks.append(raw)
            state.queued_bytes += len(raw)
            self._global_queued_bytes += len(raw)
            if state.lifecycle == SessionLifecycle.BACKPRESSURED:
                state.lifecycle = SessionLifecycle.ACTIVE
            return self._snapshot_locked(state)

    def drain_decoded(
        self,
        session_id: str,
        max_bytes: int | None = None,
        eof: bool = False,
    ) -> IntakeDrainResult:
        """Drain queued bytes through the session's isolated UTF-8 stitcher with version guard."""
        with self._lock:
            state = self._sessions.get(session_id)
            if state is None:
                raise IntakeError(f"Unknown session_id: {session_id}")

            fresh, active_ver = self._check_calibration_freshness_locked(state)
            if not fresh:
                return IntakeDrainResult(
                    session_id=state.session_id,
                    station_code=state.station_code,
                    bound_calib_version=state.bound_calib_version,
                    text="",
                    consumed_bytes=0,
                    start_byte_offset=state.consumed_bytes,
                    end_byte_offset=state.consumed_bytes,
                    start_char_offset=state.consumed_chars,
                    end_char_offset=state.consumed_chars,
                    bom_stripped=False,
                    version_invalidated=True,
                    active_calib_version=active_ver,
                    decode_faults=(),
                )

            budget = max_bytes if (max_bytes is not None and max_bytes > 0) else state.queued_bytes
            start_byte = state.consumed_bytes
            start_char = state.consumed_chars
            text_parts: list[str] = []
            faults: list[DecodeFault] = []
            bom_stripped = False
            drained = 0

            while state.chunks and drained < budget:
                head = state.chunks[0]
                remaining = budget - drained
                if len(head) <= remaining:
                    piece = state.chunks.popleft()
                else:
                    piece = head[:remaining]
                    state.chunks[0] = head[remaining:]
                state.queued_bytes -= len(piece)
                self._global_queued_bytes -= len(piece)
                drained += len(piece)
                seg = state.stitcher.feed(piece)
                if seg.text:
                    text_parts.append(seg.text)
                if seg.bom_stripped:
                    bom_stripped = True
                if seg.faults:
                    faults.extend(seg.faults)

            if eof:
                tail = state.stitcher.flush()
                if tail.text:
                    text_parts.append(tail.text)
                if tail.faults:
                    faults.extend(tail.faults)
                state.lifecycle = SessionLifecycle.CLOSED

            metrics = state.stitcher.metrics()
            state.consumed_bytes = metrics.total_bytes_consumed
            state.consumed_chars = metrics.total_chars_emitted
            state.decode_faults = metrics.fault_count
            was_backpressured = state.lifecycle == SessionLifecycle.BACKPRESSURED
            relieved_backpressure = False
            if state.lifecycle == SessionLifecycle.BACKPRESSURED and state.queued_bytes < self.config.max_session_buffer_bytes:
                state.lifecycle = SessionLifecycle.ACTIVE
                relieved_backpressure = True
            self._maybe_persist_checkpoint_locked(
                state,
                force=eof or was_backpressured or relieved_backpressure,
            )

            return IntakeDrainResult(
                session_id=state.session_id,
                station_code=state.station_code,
                bound_calib_version=state.bound_calib_version,
                text="".join(text_parts),
                consumed_bytes=drained,
                start_byte_offset=start_byte,
                end_byte_offset=state.consumed_bytes,
                start_char_offset=start_char,
                end_char_offset=state.consumed_chars,
                bom_stripped=bom_stripped,
                version_invalidated=False,
                active_calib_version=active_ver,
                decode_faults=tuple(faults),
            )

    def rebind_session_to_active_calibration(self, session_id: str) -> SessionStatusSnapshot:
        """Reset a stale session onto the station's newly active calibration with a clean decoder."""
        with self._lock:
            state = self._sessions.get(session_id)
            if state is None:
                raise IntakeError(f"Unknown session_id: {session_id}")
            active = self._wal.get_active_calibration(state.station_code)
            if active is None:
                raise IntakeError(f"No active calibration for station {state.station_code}")
            self._global_queued_bytes -= state.queued_bytes
            state.chunks.clear()
            state.queued_bytes = 0
            state.bound_calib_version = active.calib_version
            state.lifecycle = SessionLifecycle.ACTIVE
            state.invalidated_reason = ""
            state.stitcher.reset()
            self._persist_checkpoint_locked(state)
            return self._snapshot_locked(state)

    def get_session_status(self, session_id: str) -> SessionStatusSnapshot:
        """Inspect live buffer and calibration status of a session."""
        with self._lock:
            state = self._sessions.get(session_id)
            if state is None:
                raise IntakeError(f"Unknown session_id: {session_id}")
            self._check_calibration_freshness_locked(state)
            return self._snapshot_locked(state)

    def list_active_sessions(self) -> list[SessionStatusSnapshot]:
        """Return snapshots for all tracked intake sessions."""
        with self._lock:
            snapshots: list[SessionStatusSnapshot] = []
            for state in self._sessions.values():
                self._check_calibration_freshness_locked(state)
                snapshots.append(self._snapshot_locked(state))
            return snapshots

    def close_session(self, session_id: str) -> SessionStatusSnapshot:
        """Close a session and release any buffered bytes."""
        with self._lock:
            state = self._sessions.get(session_id)
            if state is None:
                raise IntakeError(f"Unknown session_id: {session_id}")
            self._global_queued_bytes -= state.queued_bytes
            state.chunks.clear()
            state.queued_bytes = 0
            state.lifecycle = SessionLifecycle.CLOSED
            self._persist_checkpoint_locked(state)
            return self._snapshot_locked(state)
