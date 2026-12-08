"""RFC 3629 byte-level incremental UTF-8 decoder with BOM handling and cluster alignment."""

from __future__ import annotations

import unicodedata

from convective_wire_nlp.utf8_bulletin_stitch.contracts import (
    DecodeFault,
    DecodeFaultKind,
    StitchedSegment,
    StitcherMetrics,
)

REPLACEMENT_CHAR = "\ufffd"
MAX_CLUSTER_CODEPOINTS = 16
ZWJ_CHAR = "\u200d"
VARIATION_SELECTORS = frozenset({"\ufe0e", "\ufe0f"})


def _is_combining_or_modifier(ch: str) -> bool:
    if ch in VARIATION_SELECTORS or ch == ZWJ_CHAR:
        return True
    cp = ord(ch)
    if 0x1F3FB <= cp <= 0x1F3FF:
        return True
    return unicodedata.category(ch) in {"Mn", "Mc", "Me"}


class Utf8BulletinStitcher:
    """Stateful byte-by-byte UTF-8 decoder preserving chunk-split equivalence and offsets."""

    def __init__(self, strip_leading_bom: bool = True, max_cluster_len: int = MAX_CLUSTER_CODEPOINTS) -> None:
        self.strip_leading_bom = strip_leading_bom
        self.max_cluster_len = max(2, max_cluster_len)
        self._pending = bytearray()
        self._expected_len = 0
        self._seq_start_byte = 0
        self._bytes_seen = 0
        self._chars_emitted = 0
        self._graphemes_emitted = 0
        self._bom_checked = False
        self._bom_stripped = False
        self._fault_count = 0
        self._pending_cluster: list[str] = []
        self._pending_zwj = False
        self._last_emitted_non_combining = False

    def reset(self) -> None:
        """Reset all streaming decoder state back to byte offset zero."""
        self._pending.clear()
        self._expected_len = 0
        self._seq_start_byte = 0
        self._bytes_seen = 0
        self._chars_emitted = 0
        self._graphemes_emitted = 0
        self._bom_checked = False
        self._bom_stripped = False
        self._fault_count = 0
        self._pending_cluster.clear()
        self._pending_zwj = False
        self._last_emitted_non_combining = False

    def metrics(self) -> StitcherMetrics:
        """Return snapshot of cumulative bytes, chars, graphemes, and faults."""
        return StitcherMetrics(
            total_bytes_consumed=self._bytes_seen,
            total_chars_emitted=self._chars_emitted,
            total_graphemes_emitted=self._graphemes_emitted,
            pending_raw_bytes=len(self._pending),
            pending_cluster_chars=len(self._pending_cluster),
            bom_stripped=self._bom_stripped,
            fault_count=self._fault_count,
        )

    def _flush_cluster_into(self, out_chars: list[str]) -> int:
        if not self._pending_cluster:
            return 0
        cluster_text = "".join(self._pending_cluster)
        out_chars.append(cluster_text)
        self._chars_emitted += len(self._pending_cluster)
        self._graphemes_emitted += 1
        self._pending_cluster.clear()
        self._pending_zwj = False
        self._last_emitted_non_combining = True
        return 1

    def _accept_codepoint(self, ch: str, out_chars: list[str]) -> int:
        if not self._bom_checked:
            self._bom_checked = True
            if self.strip_leading_bom and ch == "\ufeff":
                self._bom_stripped = True
                return 0

        graphemes_added = 0
        if self._pending_cluster:
            if len(self._pending_cluster) < self.max_cluster_len and (
                _is_combining_or_modifier(ch) or self._pending_zwj
            ):
                self._pending_cluster.append(ch)
                self._pending_zwj = ch == ZWJ_CHAR
                return 0
            graphemes_added += self._flush_cluster_into(out_chars)

        cp = ord(ch)
        if cp < 0x80:
            out_chars.append(ch)
            self._chars_emitted += 1
            self._graphemes_emitted += 1
            self._last_emitted_non_combining = True
            return graphemes_added + 1

        if _is_combining_or_modifier(ch):
            out_chars.append(ch)
            self._chars_emitted += 1
            if not self._last_emitted_non_combining:
                self._graphemes_emitted += 1
                graphemes_added += 1
            return graphemes_added

        self._pending_cluster.append(ch)
        self._pending_zwj = False
        return graphemes_added

    def _emit_fault(
        self,
        kind: DecodeFaultKind,
        byte_offset: int,
        raw_slice: bytes,
        out_chars: list[str],
        faults: list[DecodeFault],
    ) -> int:
        graphemes_added = self._flush_cluster_into(out_chars)
        if not self._bom_checked:
            self._bom_checked = True
        fault = DecodeFault(
            kind=kind,
            byte_offset=byte_offset,
            char_offset=self._chars_emitted,
            bad_bytes_hex=raw_slice.hex(),
            replacement=REPLACEMENT_CHAR,
        )
        faults.append(fault)
        self._fault_count += 1
        out_chars.append(REPLACEMENT_CHAR)
        self._chars_emitted += 1
        self._graphemes_emitted += 1
        self._last_emitted_non_combining = True
        return graphemes_added + 1

    def _decode_pending_complete(self, out_chars: list[str], faults: list[DecodeFault]) -> int:
        raw = bytes(self._pending)
        start_offset = self._seq_start_byte
        self._pending.clear()
        self._expected_len = 0

        if len(raw) == 2:
            cp = ((raw[0] & 0x1F) << 6) | (raw[1] & 0x3F)
            if cp < 0x80:
                return self._emit_fault(
                    DecodeFaultKind.OVERLONG_SEQUENCE, start_offset, raw, out_chars, faults
                )
        elif len(raw) == 3:
            cp = ((raw[0] & 0x0F) << 12) | ((raw[1] & 0x3F) << 6) | (raw[2] & 0x3F)
            if cp < 0x800:
                return self._emit_fault(
                    DecodeFaultKind.OVERLONG_SEQUENCE, start_offset, raw, out_chars, faults
                )
            if 0xD800 <= cp <= 0xDFFF:
                return self._emit_fault(
                    DecodeFaultKind.SURROGATE_CODEPOINT, start_offset, raw, out_chars, faults
                )
        elif len(raw) == 4:
            cp = (
                ((raw[0] & 0x07) << 18)
                | ((raw[1] & 0x3F) << 12)
                | ((raw[2] & 0x3F) << 6)
                | (raw[3] & 0x3F)
            )
            if cp < 0x10000:
                return self._emit_fault(
                    DecodeFaultKind.OVERLONG_SEQUENCE, start_offset, raw, out_chars, faults
                )
            if cp > 0x10FFFF:
                return self._emit_fault(
                    DecodeFaultKind.OUT_OF_RANGE_CODEPOINT, start_offset, raw, out_chars, faults
                )
        else:
            return self._emit_fault(
                DecodeFaultKind.INVALID_LEAD_BYTE, start_offset, raw, out_chars, faults
            )

        return self._accept_codepoint(chr(cp), out_chars)

    def _process_byte(self, b: int, byte_pos: int, out_chars: list[str], faults: list[DecodeFault]) -> int:
        graphemes_added = 0

        if self._expected_len > 0:
            if 0x80 <= b <= 0xBF:
                # Validate second-byte RFC 3629 constraints immediately for early recovery.
                if len(self._pending) == 1:
                    lead = self._pending[0]
                    if (
                        (lead == 0xE0 and b < 0xA0)
                        or (lead == 0xED and b > 0x9F)
                        or (lead == 0xF0 and b < 0x90)
                        or (lead == 0xF4 and b > 0x8F)
                    ):
                        kind = (
                            DecodeFaultKind.SURROGATE_CODEPOINT
                            if lead == 0xED
                            else (
                                DecodeFaultKind.OUT_OF_RANGE_CODEPOINT
                                if lead == 0xF4
                                else DecodeFaultKind.OVERLONG_SEQUENCE
                            )
                        )
                        bad_lead = bytes(self._pending)
                        self._pending.clear()
                        self._expected_len = 0
                        graphemes_added += self._emit_fault(
                            kind, self._seq_start_byte, bad_lead, out_chars, faults
                        )
                        # Re-process current byte as a stray continuation byte.
                        graphemes_added += self._emit_fault(
                            DecodeFaultKind.STRAY_CONTINUATION, byte_pos, bytes([b]), out_chars, faults
                        )
                        return graphemes_added

                self._pending.append(b)
                if len(self._pending) == self._expected_len:
                    graphemes_added += self._decode_pending_complete(out_chars, faults)
                return graphemes_added

            # Interrupted multi-byte sequence: flush incomplete prefix as fault, then reprocess byte.
            truncated = bytes(self._pending)
            start_off = self._seq_start_byte
            self._pending.clear()
            self._expected_len = 0
            graphemes_added += self._emit_fault(
                DecodeFaultKind.TRUNCATED_SEQUENCE, start_off, truncated, out_chars, faults
            )

        if b < 0x80:
            graphemes_added += self._accept_codepoint(chr(b), out_chars)
        elif 0x80 <= b <= 0xBF:
            graphemes_added += self._emit_fault(
                DecodeFaultKind.STRAY_CONTINUATION, byte_pos, bytes([b]), out_chars, faults
            )
        elif 0xC2 <= b <= 0xDF:
            self._pending.append(b)
            self._expected_len = 2
            self._seq_start_byte = byte_pos
        elif 0xE0 <= b <= 0xEF:
            self._pending.append(b)
            self._expected_len = 3
            self._seq_start_byte = byte_pos
        elif 0xF0 <= b <= 0xF4:
            self._pending.append(b)
            self._expected_len = 4
            self._seq_start_byte = byte_pos
        else:
            kind = (
                DecodeFaultKind.OVERLONG_SEQUENCE
                if b in (0xC0, 0xC1)
                else DecodeFaultKind.INVALID_LEAD_BYTE
            )
            graphemes_added += self._emit_fault(kind, byte_pos, bytes([b]), out_chars, faults)
        return graphemes_added

    def feed(self, chunk: bytes | bytearray | memoryview) -> StitchedSegment:
        """Incrementally decode an arbitrary raw byte chunk without losing split codepoints."""
        if isinstance(chunk, (bytes, bytearray)):
            data: bytes | bytearray | memoryview = chunk
        else:
            data = memoryview(chunk).cast("B")
        start_byte = self._bytes_seen
        start_char = self._chars_emitted
        had_bom_before = self._bom_stripped
        out_chars: list[str] = []
        faults: list[DecodeFault] = []
        graphemes = 0

        for byte_val in data:
            graphemes += self._process_byte(int(byte_val), self._bytes_seen, out_chars, faults)
            self._bytes_seen += 1

        return StitchedSegment(
            text="".join(out_chars),
            start_char_offset=start_char,
            end_char_offset=self._chars_emitted,
            start_byte_offset=start_byte,
            end_byte_offset=self._bytes_seen,
            grapheme_count=graphemes,
            bom_stripped=(not had_bom_before and self._bom_stripped),
            faults=tuple(faults),
        )

    def flush(self) -> StitchedSegment:
        """Finalize at stream EOF, flushing pending grapheme cluster or truncated byte tail."""
        start_byte = self._bytes_seen
        start_char = self._chars_emitted
        out_chars: list[str] = []
        faults: list[DecodeFault] = []
        graphemes = 0

        if self._pending:
            truncated = bytes(self._pending)
            start_off = self._seq_start_byte
            self._pending.clear()
            self._expected_len = 0
            graphemes += self._emit_fault(
                DecodeFaultKind.TRUNCATED_AT_EOF, start_off, truncated, out_chars, faults
            )

        graphemes += self._flush_cluster_into(out_chars)

        return StitchedSegment(
            text="".join(out_chars),
            start_char_offset=start_char,
            end_char_offset=self._chars_emitted,
            start_byte_offset=start_byte,
            end_byte_offset=self._bytes_seen,
            grapheme_count=graphemes,
            bom_stripped=False,
            faults=tuple(faults),
        )
