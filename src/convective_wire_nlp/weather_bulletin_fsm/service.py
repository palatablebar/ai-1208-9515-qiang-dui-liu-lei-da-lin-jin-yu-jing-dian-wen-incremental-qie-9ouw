"""Incremental ZCZC/NNNN weather radar bulletin protocol state machine."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable

from convective_wire_nlp.bulletin_token_lexer.contracts import WireToken, WireTokenKind
from convective_wire_nlp.weather_bulletin_fsm.contracts import (
    FsmEvent,
    FsmEventKind,
    FsmPhase,
    FsmSnapshot,
    ParsedBulletin,
    RawCellReading,
    RawTrackReading,
)

HEADER_KEYS = frozenset(
    {"MSG_ID", "STATION", "LEVEL", "HAZARD", "TITLE", "NOTE", "CALIB_VER", "ISSUED_AT"}
)
BLOCK_TAGS = frozenset({"CELL", "TRACK"})
VALUE_TOKEN_KINDS = frozenset(
    {WireTokenKind.IDENT, WireTokenKind.QUANTITY, WireTokenKind.STRING}
)
SEGMENT_EVENT_KINDS = frozenset(
    {FsmEventKind.CELL_SEGMENT_READY, FsmEventKind.TRACK_SEGMENT_READY}
)


@dataclass
class _FrameAccumulator:
    start_char: int
    seq_num: str = ""
    wmo_tokens: list[str] = field(default_factory=list)
    fields: dict[str, str] = field(default_factory=dict)
    hazards: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    cells: list[RawCellReading] = field(default_factory=list)
    tracks: list[RawTrackReading] = field(default_factory=list)
    excerpt_parts: list[str] = field(default_factory=list)
    line_index: int = 0

    def append_excerpt(self, val: str) -> None:
        if len(self.excerpt_parts) < 32:
            self.excerpt_parts.append(val)

    def excerpt(self) -> str:
        return " ".join(self.excerpt_parts)[:220]

    def header_snapshot(self) -> dict[str, Any]:
        return {
            "bulletin_id": self.fields.get("MSG_ID", ""),
            "station_code": self.fields.get("STATION", ""),
            "declared_level": self.fields.get("LEVEL", "INFO").upper(),
            "hazard_tags": list(self.hazards),
            "title": self.fields.get("TITLE", ""),
            "calib_ver_hint": self.fields.get("CALIB_VER", ""),
        }

    def build(self, end_char: int) -> ParsedBulletin:
        return ParsedBulletin(
            seq_num=self.seq_num,
            wmo_header=" ".join(self.wmo_tokens),
            bulletin_id=self.fields.get("MSG_ID", ""),
            station_code=self.fields.get("STATION", ""),
            declared_level=self.fields.get("LEVEL", "INFO").upper(),
            hazard_tags=tuple(self.hazards),
            title=self.fields.get("TITLE", ""),
            notes=tuple(self.notes),
            calib_ver_hint=self.fields.get("CALIB_VER", ""),
            cells=tuple(self.cells),
            tracks=tuple(self.tracks),
            start_char=self.start_char,
            end_char=end_char,
        )


class WeatherBulletinFsm:
    """Chunk-invariant incremental protocol FSM enforcing valid transitions and recovery."""

    def __init__(self, max_cells_per_bulletin: int = 64, max_tracks_per_bulletin: int = 32) -> None:
        self.max_cells_per_bulletin = max(1, max_cells_per_bulletin)
        self.max_tracks_per_bulletin = max(1, max_tracks_per_bulletin)
        self._phase = FsmPhase.IDLE
        self._frame: _FrameAccumulator | None = None
        self._pending_key: str = ""
        self._awaiting_equals: bool = False
        self._expecting_value: bool = False
        self._collecting_hazard_list: bool = False
        self._pending_block_tag: str = ""
        self._block_start_char: int = 0
        self._block_stack: list[tuple[str, dict[str, Any]]] = []
        self._block_key: str = ""
        self._block_expect_eq: bool = False
        self._block_expect_val: bool = False
        self._frames_completed: int = 0
        self._frames_faulted: int = 0

    def reset(self) -> None:
        """Reset FSM back to IDLE state."""
        self._phase = FsmPhase.IDLE
        self._clear_frame_state()

    def _clear_frame_state(self) -> None:
        self._frame = None
        self._pending_key = ""
        self._awaiting_equals = False
        self._expecting_value = False
        self._collecting_hazard_list = False
        self._pending_block_tag = ""
        self._block_start_char = 0
        self._block_stack.clear()
        self._block_key = ""
        self._block_expect_eq = False
        self._block_expect_val = False

    def snapshot(self) -> FsmSnapshot:
        """Return diagnostic FSM counters and state."""
        return FsmSnapshot(
            phase=self._phase,
            frames_completed=self._frames_completed,
            frames_faulted=self._frames_faulted,
            active_block_kind=self._pending_block_tag if self._phase == FsmPhase.IN_BLOCK else "",
            open_block_depth=len(self._block_stack),
        )

    def _enter_fault(
        self,
        out: list[FsmEvent],
        fault_code: str,
        detail: str,
        start_char: int,
        end_char: int,
        excerpt: str,
        enter_drain: bool = True,
    ) -> None:
        self._frames_faulted += 1
        fault_bulletin_id = ""
        if self._frame is not None:
            fault_bulletin_id = self._frame.fields.get("MSG_ID", "")
        out.append(
            FsmEvent(
                kind=FsmEventKind.FRAME_FAULT,
                start_char=start_char,
                end_char=end_char,
                fault_code=fault_code,
                detail=detail,
                raw_excerpt=excerpt[:220],
                bulletin_id=fault_bulletin_id,
            )
        )
        self._clear_frame_state()
        self._phase = FsmPhase.FAULT_DRAIN if enter_drain else FsmPhase.IDLE

    def _begin_frame(self, tok: WireToken) -> None:
        self._clear_frame_state()
        self._frame = _FrameAccumulator(start_char=tok.start_char)
        self._frame.append_excerpt(tok.value)
        self._phase = FsmPhase.IN_HEADER

    def _assign_header_value(self, key: str, value: str) -> None:
        assert self._frame is not None
        if key == "HAZARD":
            for item in value.split(","):
                cleaned = item.strip().upper()
                if cleaned and cleaned not in self._frame.hazards:
                    self._frame.hazards.append(cleaned)
        elif key == "NOTE":
            self._frame.notes.append(value)
        else:
            self._frame.fields[key] = value

    def _finalize_block(self, block_kind: str, fields: dict[str, Any], end_char: int, out: list[FsmEvent]) -> None:
        assert self._frame is not None
        if block_kind == "CELL":
            if len(self._frame.cells) >= self.max_cells_per_bulletin:
                self._enter_fault(
                    out,
                    "CELL_QUOTA_EXCEEDED",
                    f"Bulletin exceeded max {self.max_cells_per_bulletin} CELL blocks",
                    self._frame.start_char,
                    end_char,
                    self._frame.excerpt(),
                )
                return
            core = fields.get("core") if isinstance(fields.get("core"), dict) else {}
            cell = RawCellReading(
                cell_id=str(fields.get("id", f"C{len(self._frame.cells) + 1:02d}")),
                az_raw=str(fields.get("az", "")),
                rng_raw=str(fields.get("rng", "")),
                dbz_raw=str(fields.get("dbz", "")),
                vil_raw=str(fields.get("vil", "")),
                top_raw=str(fields.get("top", "")),
                lat_raw=str(fields.get("lat", "")),
                lon_raw=str(fields.get("lon", "")),
                location=str(fields.get("loc", "")),
                core_dbz_raw=str(core.get("dbz", "")),
                core_rot_raw=str(core.get("rot", "")),
                start_char=self._block_start_char,
                end_char=end_char,
            )
            self._frame.cells.append(cell)
            self._phase = FsmPhase.IN_BODY
            out.append(
                FsmEvent(
                    kind=FsmEventKind.CELL_SEGMENT_READY,
                    start_char=self._block_start_char,
                    end_char=end_char,
                    cell=cell,
                    header_snapshot=self._frame.header_snapshot(),
                )
            )
            return

        if block_kind == "TRACK":
            if len(self._frame.tracks) >= self.max_tracks_per_bulletin:
                self._enter_fault(
                    out,
                    "TRACK_QUOTA_EXCEEDED",
                    f"Bulletin exceeded max {self.max_tracks_per_bulletin} TRACK blocks",
                    self._frame.start_char,
                    end_char,
                    self._frame.excerpt(),
                )
                return
            track = RawTrackReading(
                track_id=str(fields.get("id", f"T{len(self._frame.tracks) + 1:02d}")),
                direction=str(fields.get("dir", "")),
                speed_raw=str(fields.get("spd", "")),
                eta_raw=str(fields.get("eta", "")),
                zone=str(fields.get("zone", "")),
                start_char=self._block_start_char,
                end_char=end_char,
            )
            self._frame.tracks.append(track)
            self._phase = FsmPhase.IN_BODY
            out.append(
                FsmEvent(
                    kind=FsmEventKind.TRACK_SEGMENT_READY,
                    start_char=self._block_start_char,
                    end_char=end_char,
                    track=track,
                    header_snapshot=self._frame.header_snapshot(),
                )
            )

    def _step_in_block(self, tok: WireToken, out: list[FsmEvent]) -> None:
        assert self._frame is not None
        if tok.kind == WireTokenKind.NEWLINE:
            return
        if tok.kind == WireTokenKind.COMMA or tok.kind == WireTokenKind.SEMI:
            if self._block_expect_eq or self._block_expect_val:
                self._enter_fault(
                    out,
                    "MALFORMED_BLOCK_SEPARATOR",
                    f"Unexpected {tok.value} while parsing block field {self._block_key}",
                    self._frame.start_char,
                    tok.end_char,
                    self._frame.excerpt(),
                )
            return
        if tok.kind == WireTokenKind.LBRACE:
            if self._block_expect_val and self._block_key:
                nested: dict[str, Any] = {}
                self._block_stack[-1][1][self._block_key] = nested
                self._block_stack.append((self._block_key, nested))
                self._block_key = ""
                self._block_expect_val = False
                return
            self._enter_fault(
                out,
                "UNEXPECTED_NESTED_BRACE",
                "Opening brace without preceding nested field key",
                self._frame.start_char,
                tok.end_char,
                self._frame.excerpt(),
            )
            return
        if tok.kind == WireTokenKind.RBRACE:
            if self._block_expect_eq or self._block_expect_val:
                self._enter_fault(
                    out,
                    "INCOMPLETE_BLOCK_FIELD",
                    f"Closing brace before completing field {self._block_key}",
                    self._frame.start_char,
                    tok.end_char,
                    self._frame.excerpt(),
                )
                return
            tag, completed = self._block_stack.pop()
            if not self._block_stack:
                self._pending_block_tag = ""
                self._finalize_block(tag, completed, tok.end_char, out)
            return
        if tok.kind == WireTokenKind.EQUALS:
            if self._block_expect_eq:
                self._block_expect_eq = False
                self._block_expect_val = True
                return
            self._enter_fault(
                out,
                "UNEXPECTED_EQUALS_IN_BLOCK",
                "Unexpected '=' inside structured block",
                self._frame.start_char,
                tok.end_char,
                self._frame.excerpt(),
            )
            return
        if tok.kind in VALUE_TOKEN_KINDS:
            if not self._block_key and not self._block_expect_eq and not self._block_expect_val:
                if tok.kind != WireTokenKind.IDENT:
                    self._enter_fault(
                        out,
                        "INVALID_BLOCK_KEY",
                        f"Expected field identifier inside block, got {tok.value}",
                        self._frame.start_char,
                        tok.end_char,
                        self._frame.excerpt(),
                    )
                    return
                self._block_key = tok.value.lower()
                self._block_expect_eq = True
                return
            if self._block_expect_val:
                self._block_stack[-1][1][self._block_key] = tok.value
                self._block_key = ""
                self._block_expect_val = False
                return
        self._enter_fault(
            out,
            "ILLEGAL_BLOCK_TOKEN",
            f"Unexpected token {tok.kind.value}({tok.value}) inside block",
            self._frame.start_char,
            tok.end_char,
            self._frame.excerpt(),
        )

    def _step_header_or_body(self, tok: WireToken, out: list[FsmEvent]) -> None:
        assert self._frame is not None
        if tok.kind == WireTokenKind.NEWLINE:
            self._frame.line_index += 1
            self._collecting_hazard_list = False
            if self._awaiting_equals or self._expecting_value:
                self._enter_fault(
                    out,
                    "INCOMPLETE_HEADER_ASSIGNMENT",
                    f"Line ended before value for header key {self._pending_key}",
                    self._frame.start_char,
                    tok.end_char,
                    self._frame.excerpt(),
                )
            return
        if tok.kind == WireTokenKind.SEMI:
            self._collecting_hazard_list = False
            self._pending_key = ""
            self._awaiting_equals = False
            self._expecting_value = False
            return
        if tok.kind == WireTokenKind.COMMA:
            if self._collecting_hazard_list:
                self._expecting_value = True
                return
            self._enter_fault(
                out,
                "UNEXPECTED_HEADER_COMMA",
                "Comma outside HAZARD list in bulletin header",
                self._frame.start_char,
                tok.end_char,
                self._frame.excerpt(),
            )
            return
        if tok.kind == WireTokenKind.EQUALS:
            if self._awaiting_equals:
                self._awaiting_equals = False
                self._expecting_value = True
                return
            self._enter_fault(
                out,
                "UNEXPECTED_HEADER_EQUALS",
                "Unexpected '=' in bulletin header",
                self._frame.start_char,
                tok.end_char,
                self._frame.excerpt(),
            )
            return
        if tok.kind == WireTokenKind.LBRACE:
            if self._pending_block_tag in BLOCK_TAGS:
                self._phase = FsmPhase.IN_BLOCK
                self._block_stack = [(self._pending_block_tag, {})]
                self._block_key = ""
                self._block_expect_eq = False
                self._block_expect_val = False
                return
            self._enter_fault(
                out,
                "UNEXPECTED_BLOCK_BRACE",
                "Encountered '{' without CELL or TRACK block tag",
                self._frame.start_char,
                tok.end_char,
                self._frame.excerpt(),
            )
            return
        if tok.kind == WireTokenKind.RBRACE:
            self._enter_fault(
                out,
                "UNMATCHED_CLOSING_BRACE",
                "Encountered '}' outside structured block",
                self._frame.start_char,
                tok.end_char,
                self._frame.excerpt(),
            )
            return

        if self._expecting_value and tok.kind in VALUE_TOKEN_KINDS:
            self._assign_header_value(self._pending_key, tok.value)
            self._expecting_value = False
            if self._pending_key == "HAZARD":
                self._collecting_hazard_list = True
            else:
                self._pending_key = ""
                self._collecting_hazard_list = False
            return

        if self._frame.line_index == 0 and tok.kind == WireTokenKind.QUANTITY and not self._frame.seq_num:
            self._frame.seq_num = tok.value
            return

        if tok.kind == WireTokenKind.IDENT:
            upper = tok.value.upper()
            if upper in BLOCK_TAGS:
                self._pending_block_tag = upper
                self._block_start_char = tok.start_char
                self._collecting_hazard_list = False
                return
            if upper in HEADER_KEYS:
                self._pending_key = upper
                self._awaiting_equals = True
                self._collecting_hazard_list = False
                return
            if self._phase == FsmPhase.IN_HEADER and self._frame.line_index <= 1:
                self._frame.wmo_tokens.append(tok.value)
                return

        if (
            self._phase == FsmPhase.IN_HEADER
            and self._frame.line_index <= 1
            and tok.kind == WireTokenKind.QUANTITY
        ):
            self._frame.wmo_tokens.append(tok.value)
            return

        self._enter_fault(
            out,
            "UNEXPECTED_PROTOCOL_TOKEN",
            f"Unexpected token {tok.kind.value}({tok.value}) in phase {self._phase.value}",
            self._frame.start_char,
            tok.end_char,
            self._frame.excerpt(),
        )

    def _step_token(self, tok: WireToken, out: list[FsmEvent]) -> None:
        if self._phase == FsmPhase.FAULT_DRAIN:
            if tok.kind == WireTokenKind.FRAME_END:
                self._phase = FsmPhase.IDLE
                return
            if tok.kind == WireTokenKind.FRAME_START:
                self._begin_frame(tok)
                return
            return

        if self._phase == FsmPhase.IDLE:
            if tok.kind == WireTokenKind.FRAME_START:
                self._begin_frame(tok)
                return
            if tok.kind == WireTokenKind.NEWLINE:
                return
            if tok.kind == WireTokenKind.FRAME_END:
                self._enter_fault(
                    out,
                    "STRAY_FRAME_END",
                    "Encountered NNNN while no bulletin frame was open",
                    tok.start_char,
                    tok.end_char,
                    tok.value,
                    enter_drain=False,
                )
                return
            if tok.kind == WireTokenKind.IDENT and tok.value.upper() in BLOCK_TAGS:
                self._enter_fault(
                    out,
                    "BLOCK_OUTSIDE_FRAME",
                    f"Encountered {tok.value} block outside ZCZC...NNNN envelope",
                    tok.start_char,
                    tok.end_char,
                    tok.value,
                    enter_drain=True,
                )
                return
            if tok.kind == WireTokenKind.LEX_ERROR:
                self._enter_fault(
                    out,
                    f"NOISE_{tok.error_code.value if tok.error_code else 'LEX'}",
                    f"Channel noise outside frame: {tok.value}",
                    tok.start_char,
                    tok.end_char,
                    tok.value,
                    enter_drain=False,
                )
            return

        assert self._frame is not None
        self._frame.append_excerpt(tok.value)

        if tok.kind == WireTokenKind.LEX_ERROR:
            code = tok.error_code.value if tok.error_code else "LEX_ERROR"
            self._enter_fault(
                out,
                f"FRAME_{code}",
                f"Lexical fault inside bulletin: {code}",
                self._frame.start_char,
                tok.end_char,
                self._frame.excerpt(),
                enter_drain=True,
            )
            return

        if tok.kind == WireTokenKind.FRAME_START:
            self._enter_fault(
                out,
                "TRUNCATED_BEFORE_NEXT_ZCZC",
                "New ZCZC frame started before previous bulletin closed with NNNN",
                self._frame.start_char,
                tok.start_char,
                self._frame.excerpt(),
                enter_drain=False,
            )
            self._begin_frame(tok)
            return

        if tok.kind == WireTokenKind.FRAME_END:
            if self._phase == FsmPhase.IN_BLOCK:
                self._enter_fault(
                    out,
                    "UNCLOSED_BLOCK_AT_NNNN",
                    "Reached NNNN while structured CELL/TRACK block was still open",
                    self._frame.start_char,
                    tok.end_char,
                    self._frame.excerpt(),
                    enter_drain=False,
                )
                return
            bulletin = self._frame.build(end_char=tok.end_char)
            if not bulletin.bulletin_id or not bulletin.station_code:
                self._enter_fault(
                    out,
                    "MISSING_REQUIRED_HEADER",
                    "Bulletin missing required MSG_ID or STATION header",
                    self._frame.start_char,
                    tok.end_char,
                    self._frame.excerpt(),
                    enter_drain=False,
                )
                return
            self._frames_completed += 1
            self._clear_frame_state()
            self._phase = FsmPhase.IDLE
            out.append(
                FsmEvent(
                    kind=FsmEventKind.BULLETIN_COMPLETE,
                    start_char=bulletin.start_char,
                    end_char=bulletin.end_char,
                    bulletin=bulletin,
                )
            )
            return

        if self._phase == FsmPhase.IN_BLOCK:
            self._step_in_block(tok, out)
        else:
            self._step_header_or_body(tok, out)

    def feed_tokens(self, tokens: Iterable[WireToken]) -> list[FsmEvent]:
        """Advance the protocol state machine incrementally over a batch of tokens."""
        events: list[FsmEvent] = []
        for tok in tokens:
            self._step_token(tok, events)
        return events

    def flush_eof(self, eof_char_offset: int) -> list[FsmEvent]:
        """Handle stream EOF, isolating any unclosed bulletin frame without releasing it."""
        events: list[FsmEvent] = []
        if self._phase in {FsmPhase.IN_HEADER, FsmPhase.IN_BODY, FsmPhase.IN_BLOCK} and self._frame is not None:
            self._enter_fault(
                events,
                "TRUNCATED_EOF_FRAME",
                f"Stream ended at EOF while bulletin was in phase {self._phase.value} without NNNN",
                self._frame.start_char,
                eof_char_offset,
                self._frame.excerpt(),
                enter_drain=False,
            )
        elif self._phase == FsmPhase.FAULT_DRAIN:
            self._phase = FsmPhase.IDLE
        return events
