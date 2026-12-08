"""Isolates noisy/truncated radar frames in WAL and resynchronizes wire streams to ZCZC."""

from __future__ import annotations

import hashlib
import threading
from collections import deque

from convective_wire_nlp.noisy_wire_quarantine.contracts import (
    QuarantineConfig,
    QuarantineReason,
    ResyncPlan,
    StationQuarantineHealth,
)
from convective_wire_nlp.radar_alert_wal.contracts import QuarantineRecord
from convective_wire_nlp.radar_alert_wal.service import RadarAlertWalStore
from convective_wire_nlp.weather_bulletin_fsm.contracts import FsmEvent

ZCZC_BYTES = b"ZCZC"
ZCZC_TEXT = "ZCZC"
_VALID_BEFORE_MARKER_BYTES = frozenset({ord("\n"), ord("\r"), ord(" "), ord("\t")})
_VALID_AFTER_MARKER_BYTES = frozenset({ord("\n"), ord("\r"), ord(" "), ord("\t")})


def map_fsm_fault_to_reason(fault_code: str) -> QuarantineReason:
    """Translate low-level FSM fault code into canonical quarantine taxonomy."""
    upper = fault_code.upper()
    if "EOF" in upper:
        return QuarantineReason.TRUNCATED_EOF
    if "NEXT_ZCZC" in upper or "UNCLOSED_BLOCK" in upper:
        return QuarantineReason.TRUNCATED_MID_STREAM
    if "EXCESSIVE_NESTING" in upper:
        return QuarantineReason.EXCESSIVE_NESTING
    if "REPLACEMENT_NOISE" in upper or "UTF8" in upper:
        return QuarantineReason.CORRUPT_UTF8_BURST
    if "CALIB" in upper or "STALE" in upper:
        return QuarantineReason.STALE_CALIBRATION
    if "COORD" in upper or "AZIMUTH" in upper or "RANGE" in upper or "DBZ" in upper:
        return QuarantineReason.INVALID_COORDINATES
    return QuarantineReason.PROTOCOL_SYNTAX_FAULT


class NoisyWireQuarantine:
    """Quarantines corrupted radar frames into WAL and provides ZCZC resync scanning."""

    def __init__(
        self,
        wal_store: RadarAlertWalStore,
        config: QuarantineConfig | None = None,
    ) -> None:
        self._wal = wal_store
        self.config = config or QuarantineConfig()
        self.config.validate()
        self._lock = threading.RLock()
        self._station_windows: dict[str, deque[bool]] = {}
        self._station_counts: dict[str, dict[str, int]] = {}
        self._station_totals: dict[str, int] = {}

    def _window_for(self, station_code: str) -> deque[bool]:
        win = self._station_windows.get(station_code)
        if win is None:
            win = deque(maxlen=self.config.burst_window_size)
            self._station_windows[station_code] = win
        return win

    def record_healthy_frame(self, station_code: str) -> None:
        """Record a clean bulletin delivery to decay sliding-window fault burst alarms."""
        with self._lock:
            self._window_for(station_code).append(False)

    def _make_quarantine_id(
        self,
        session_id: str,
        station_code: str,
        fault_code: str,
        char_offset: int,
        raw_excerpt: str,
    ) -> str:
        digest = hashlib.sha256(
            f"{session_id}|{station_code}|{fault_code}|{char_offset}|{raw_excerpt}".encode(
                "utf-8", errors="replace"
            )
        ).hexdigest()[:20]
        return f"QRN-{station_code}-{digest}"

    def isolate_frame(
        self,
        session_id: str,
        station_code: str,
        calib_version: str,
        reason: QuarantineReason,
        fault_code: str,
        byte_offset: int,
        char_offset: int,
        raw_excerpt: str,
        detail: str = "",
        resync_offset: int = -1,
    ) -> QuarantineRecord:
        """Persist a quarantined frame entry into WAL and update station fault telemetry."""
        excerpt = raw_excerpt[: self.config.max_excerpt_chars]
        code_label = f"{reason.value}:{fault_code}" if fault_code else reason.value
        qid = self._make_quarantine_id(
            session_id, station_code, code_label, char_offset, excerpt
        )
        entry = QuarantineRecord(
            quarantine_id=qid,
            session_id=session_id,
            station_code=station_code,
            calib_version=calib_version,
            fault_code=code_label,
            byte_offset=byte_offset,
            char_offset=char_offset,
            raw_excerpt=excerpt,
            resync_offset=resync_offset if resync_offset >= 0 else char_offset,
            detail=detail,
        )
        persisted = self._wal.record_quarantine(entry)
        with self._lock:
            self._window_for(station_code).append(True)
            self._station_totals[station_code] = self._station_totals.get(station_code, 0) + 1
            counts = self._station_counts.setdefault(station_code, {})
            counts[reason.value] = counts.get(reason.value, 0) + 1
        return persisted

    def isolate_fsm_fault(
        self,
        session_id: str,
        station_code: str,
        calib_version: str,
        event: FsmEvent,
        byte_offset: int,
    ) -> QuarantineRecord:
        """Isolate a protocol FSM fault event into WAL with normalized fault taxonomy."""
        reason = map_fsm_fault_to_reason(event.fault_code)
        return self.isolate_frame(
            session_id=session_id,
            station_code=station_code,
            calib_version=calib_version,
            reason=reason,
            fault_code=event.fault_code,
            byte_offset=byte_offset,
            char_offset=event.start_char,
            raw_excerpt=event.raw_excerpt,
            detail=event.detail,
            resync_offset=event.end_char,
        )

    def resync_raw_buffer(self, raw: bytes | bytearray, start_offset: int = 0) -> ResyncPlan:
        """Locate the next valid ZCZC frame start boundary in a raw byte buffer."""
        data = bytes(raw)
        pos = max(0, min(start_offset, len(data)))
        search_from = pos
        while search_from < len(data):
            idx = data.find(ZCZC_BYTES, search_from)
            if idx == -1:
                noise = data[pos : min(len(data), pos + 64)].hex()
                return ResyncPlan(
                    found_marker=False,
                    start_offset=pos,
                    next_marker_offset=len(data),
                    skipped_units=len(data) - pos,
                    noise_excerpt=noise,
                )
            before_ok = (
                idx == 0
                or data[idx - 1] in _VALID_BEFORE_MARKER_BYTES
                or data[idx - 1] >= 0x80
                or data[idx - 1] < 0x20
            )
            after_pos = idx + len(ZCZC_BYTES)
            after_ok = after_pos == len(data) or data[after_pos] in _VALID_AFTER_MARKER_BYTES
            if before_ok and after_ok:
                noise = data[pos : min(idx, pos + 64)].hex()
                return ResyncPlan(
                    found_marker=True,
                    start_offset=pos,
                    next_marker_offset=idx,
                    skipped_units=idx - pos,
                    noise_excerpt=noise,
                )
            search_from = idx + 1

        noise = data[pos : min(len(data), pos + 64)].hex()
        return ResyncPlan(
            found_marker=False,
            start_offset=pos,
            next_marker_offset=len(data),
            skipped_units=len(data) - pos,
            noise_excerpt=noise,
        )

    def resync_text_stream(self, text: str, start_offset: int = 0) -> ResyncPlan:
        """Locate the next clean ZCZC marker inside a decoded Unicode stream."""
        pos = max(0, min(start_offset, len(text)))
        search_from = pos
        while search_from < len(text):
            idx = text.find(ZCZC_TEXT, search_from)
            if idx == -1:
                excerpt = text[pos : min(len(text), pos + self.config.max_excerpt_chars)]
                return ResyncPlan(
                    found_marker=False,
                    start_offset=pos,
                    next_marker_offset=len(text),
                    skipped_units=len(text) - pos,
                    noise_excerpt=excerpt,
                )
            before_ch = text[idx - 1] if idx > 0 else "\n"
            after_ch = text[idx + 4] if idx + 4 < len(text) else "\n"
            before_ok = before_ch in {"\n", "\r", " ", "\t", "\ufffd"} or ord(before_ch) < 0x20
            after_ok = after_ch in {"\n", "\r", " ", "\t"}
            if before_ok and after_ok:
                excerpt = text[pos : min(idx, pos + self.config.max_excerpt_chars)]
                return ResyncPlan(
                    found_marker=True,
                    start_offset=pos,
                    next_marker_offset=idx,
                    skipped_units=idx - pos,
                    noise_excerpt=excerpt,
                )
            search_from = idx + 1

        excerpt = text[pos : min(len(text), pos + self.config.max_excerpt_chars)]
        return ResyncPlan(
            found_marker=False,
            start_offset=pos,
            next_marker_offset=len(text),
            skipped_units=len(text) - pos,
            noise_excerpt=excerpt,
        )

    def station_health(self, station_code: str) -> StationQuarantineHealth:
        """Return station quarantine counters and burst alarm status."""
        with self._lock:
            win = self._window_for(station_code)
            recent_faults = sum(1 for item in win if item)
            return StationQuarantineHealth(
                station_code=station_code,
                total_quarantined=self._station_totals.get(station_code, 0),
                recent_window_faults=recent_faults,
                burst_alarm_active=recent_faults >= self.config.burst_alarm_threshold,
                counts_by_code=dict(self._station_counts.get(station_code, {})),
            )
