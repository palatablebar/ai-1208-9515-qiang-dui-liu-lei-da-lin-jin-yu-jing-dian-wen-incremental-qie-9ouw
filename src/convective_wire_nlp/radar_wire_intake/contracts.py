"""Contracts, quotas, and typed errors for multi-station radar wire intake."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from convective_wire_nlp.utf8_bulletin_stitch.contracts import DecodeFault


class IntakeError(RuntimeError):
    """Base error for radar wire intake failures."""


class BufferBackpressureError(IntakeError):
    """Raised when a session or global buffer quota is exceeded."""

    def __init__(self, session_id: str, queued_bytes: int, limit_bytes: int) -> None:
        self.session_id = session_id
        self.queued_bytes = queued_bytes
        self.limit_bytes = limit_bytes
        super().__init__(
            f"Session {session_id} exceeded intake buffer quota: "
            f"{queued_bytes} > {limit_bytes} bytes"
        )


class StaleCalibrationError(IntakeError):
    """Raised when a session bound to an outdated calibration attempts to continue."""

    def __init__(self, session_id: str, bound_version: str, active_version: str) -> None:
        self.session_id = session_id
        self.bound_version = bound_version
        self.active_version = active_version
        super().__init__(
            f"Session {session_id} bound to stale calibration {bound_version} "
            f"(active is {active_version})"
        )


class SessionLifecycle(str, Enum):
    """Lifecycle states of an isolated radar station stream session."""

    ACTIVE = "ACTIVE"
    BACKPRESSURED = "BACKPRESSURED"
    VERSION_STALE = "VERSION_STALE"
    CLOSED = "CLOSED"


@dataclass(frozen=True)
class IntakeConfig:
    """Bounded buffering limits across radar station sessions."""

    max_session_buffer_bytes: int = 32768
    max_global_buffer_bytes: int = 262144
    max_sessions: int = 128

    def validate(self) -> None:
        """Validate positive intake buffer quotas."""
        if self.max_session_buffer_bytes < 64:
            raise ValueError("max_session_buffer_bytes must be >= 64")
        if self.max_global_buffer_bytes < self.max_session_buffer_bytes:
            raise ValueError("max_global_buffer_bytes must be >= max_session_buffer_bytes")
        if self.max_sessions < 1:
            raise ValueError("max_sessions must be >= 1")


@dataclass(frozen=True)
class IntakeDrainResult:
    """Decoded text slice produced when draining queued raw bytes from a session."""

    session_id: str
    station_code: str
    bound_calib_version: str
    text: str
    consumed_bytes: int
    start_byte_offset: int
    end_byte_offset: int
    start_char_offset: int
    end_char_offset: int
    bom_stripped: bool = False
    version_invalidated: bool = False
    active_calib_version: str = ""
    decode_faults: tuple[DecodeFault, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize drain result into a JSON-safe dictionary."""
        return {
            "session_id": self.session_id,
            "station_code": self.station_code,
            "bound_calib_version": self.bound_calib_version,
            "text_len": len(self.text),
            "consumed_bytes": self.consumed_bytes,
            "start_byte_offset": self.start_byte_offset,
            "end_byte_offset": self.end_byte_offset,
            "start_char_offset": self.start_char_offset,
            "end_char_offset": self.end_char_offset,
            "bom_stripped": self.bom_stripped,
            "version_invalidated": self.version_invalidated,
            "active_calib_version": self.active_calib_version,
            "decode_faults": [f.to_dict() for f in self.decode_faults],
        }


@dataclass(frozen=True)
class SessionStatusSnapshot:
    """Runtime status summary for a single radar station intake session."""

    session_id: str
    station_code: str
    bound_calib_version: str
    lifecycle: SessionLifecycle
    queued_bytes: int
    consumed_bytes: int
    consumed_chars: int
    decode_faults: int
    invalidated_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize session snapshot."""
        return {
            "session_id": self.session_id,
            "station_code": self.station_code,
            "bound_calib_version": self.bound_calib_version,
            "lifecycle": self.lifecycle.value,
            "queued_bytes": self.queued_bytes,
            "consumed_bytes": self.consumed_bytes,
            "consumed_chars": self.consumed_chars,
            "decode_faults": self.decode_faults,
            "invalidated_reason": self.invalidated_reason,
        }
