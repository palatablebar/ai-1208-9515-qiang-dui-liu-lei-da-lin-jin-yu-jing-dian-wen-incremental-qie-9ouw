"""Contracts for incremental UTF-8 bulletin stitching and byte/char offset alignment."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class DecodeFaultKind(str, Enum):
    """Classification of wire byte-decoding anomalies."""

    STRAY_CONTINUATION = "STRAY_CONTINUATION"
    INVALID_LEAD_BYTE = "INVALID_LEAD_BYTE"
    OVERLONG_SEQUENCE = "OVERLONG_SEQUENCE"
    SURROGATE_CODEPOINT = "SURROGATE_CODEPOINT"
    OUT_OF_RANGE_CODEPOINT = "OUT_OF_RANGE_CODEPOINT"
    TRUNCATED_SEQUENCE = "TRUNCATED_SEQUENCE"
    TRUNCATED_AT_EOF = "TRUNCATED_AT_EOF"


@dataclass(frozen=True)
class DecodeFault:
    """Exact byte and character location of a recovered invalid UTF-8 sequence."""

    kind: DecodeFaultKind
    byte_offset: int
    char_offset: int
    bad_bytes_hex: str
    replacement: str = "\ufffd"

    def to_dict(self) -> dict[str, Any]:
        """Serialize decode fault into a JSON-friendly dictionary."""
        return {
            "kind": self.kind.value,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "bad_bytes_hex": self.bad_bytes_hex,
            "replacement": self.replacement,
        }


@dataclass(frozen=True)
class StitchedSegment:
    """One incremental output slice from feeding raw bytes to the UTF-8 stitcher."""

    text: str
    start_char_offset: int
    end_char_offset: int
    start_byte_offset: int
    end_byte_offset: int
    grapheme_count: int
    bom_stripped: bool = False
    faults: tuple[DecodeFault, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize stitched output metadata."""
        return {
            "text": self.text,
            "start_char_offset": self.start_char_offset,
            "end_char_offset": self.end_char_offset,
            "start_byte_offset": self.start_byte_offset,
            "end_byte_offset": self.end_byte_offset,
            "grapheme_count": self.grapheme_count,
            "bom_stripped": self.bom_stripped,
            "faults": [f.to_dict() for f in self.faults],
        }


@dataclass(frozen=True)
class StitcherMetrics:
    """Cumulative counters tracked by an active UTF-8 bulletin stitcher."""

    total_bytes_consumed: int
    total_chars_emitted: int
    total_graphemes_emitted: int
    pending_raw_bytes: int
    pending_cluster_chars: int
    bom_stripped: bool
    fault_count: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize stitcher counters."""
        return {
            "total_bytes_consumed": self.total_bytes_consumed,
            "total_chars_emitted": self.total_chars_emitted,
            "total_graphemes_emitted": self.total_graphemes_emitted,
            "pending_raw_bytes": self.pending_raw_bytes,
            "pending_cluster_chars": self.pending_cluster_chars,
            "bom_stripped": self.bom_stripped,
            "fault_count": self.fault_count,
        }
