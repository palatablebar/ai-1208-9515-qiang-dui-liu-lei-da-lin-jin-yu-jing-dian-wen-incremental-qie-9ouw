"""Chunk-invariant character-level incremental lexer for convective radar bulletins."""

from __future__ import annotations

from enum import Enum

from convective_wire_nlp.bulletin_token_lexer.contracts import (
    LexErrorCode,
    LexerConfig,
    LexerSnapshot,
    WireToken,
    WireTokenKind,
)

DMS_SYMBOLS = frozenset({"°", "′", "″", "'"})
UNIT_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ/%°′″'"
)
_INLINE_WHITESPACE = frozenset((" ", "\t"))
_LINE_ENDINGS = frozenset(("\n", "\r"))


class _ScanState(str, Enum):
    GROUND = "GROUND"
    IDENT = "IDENT"
    QUANTITY = "QUANTITY"
    QUANTITY_COMMA = "QUANTITY_COMMA"
    PENDING_MINUS = "PENDING_MINUS"
    STRING = "STRING"
    STRING_ESCAPE = "STRING_ESCAPE"
    PENDING_CR = "PENDING_CR"


def _is_ident_start(ch: str) -> bool:
    return ch.isalpha() or ch == "_"


def _is_ident_part(ch: str) -> bool:
    return ch.isalnum() or ch in {"_", "-", ".", ":", "/"}


class BulletinTokenLexer:
    """Stateful incremental scanner guaranteeing identical tokens under arbitrary chunking."""

    def __init__(self, config: LexerConfig | None = None) -> None:
        self.config = config or LexerConfig()
        self.config.validate()
        self._state = _ScanState.GROUND
        self._buf: list[str] = []
        self._token_start = 0
        self._comma_pos = 0
        self._char_offset = 0
        self._brace_depth = 0
        self._tokens_emitted = 0
        self._errors_emitted = 0

    def reset(self, preserve_offset: bool = False) -> None:
        """Reset scanner buffers and brace depth, optionally preserving stream char offset."""
        self._state = _ScanState.GROUND
        self._buf.clear()
        self._brace_depth = 0
        if not preserve_offset:
            self._char_offset = 0
            self._tokens_emitted = 0
            self._errors_emitted = 0
        self._token_start = self._char_offset

    def reset_nesting(self) -> None:
        """Reset tracked brace depth after an upstream frame resynchronization."""
        self._brace_depth = 0

    def snapshot(self) -> LexerSnapshot:
        """Return diagnostic state snapshot."""
        return LexerSnapshot(
            state=self._state.value,
            char_offset=self._char_offset,
            brace_depth=self._brace_depth,
            pending_token_chars=len(self._buf),
            tokens_emitted=self._tokens_emitted,
            errors_emitted=self._errors_emitted,
        )

    def _emit(
        self,
        out: list[WireToken],
        kind: WireTokenKind,
        value: str,
        start: int,
        end: int,
        error_code: LexErrorCode | None = None,
    ) -> None:
        out.append(
            WireToken(
                kind=kind,
                value=value,
                start_char=start,
                end_char=end,
                error_code=error_code,
            )
        )
        self._tokens_emitted += 1
        if kind == WireTokenKind.LEX_ERROR:
            self._errors_emitted += 1

    def _flush_ident(self, out: list[WireToken], end_pos: int) -> None:
        text = "".join(self._buf)
        self._buf.clear()
        self._state = _ScanState.GROUND
        if text == "ZCZC":
            kind = WireTokenKind.FRAME_START
            self._brace_depth = 0
        elif text == "NNNN":
            kind = WireTokenKind.FRAME_END
            self._brace_depth = 0
        else:
            kind = WireTokenKind.IDENT
        self._emit(out, kind, text, self._token_start, end_pos)

    def _flush_quantity(self, out: list[WireToken], end_pos: int) -> None:
        text = "".join(self._buf)
        self._buf.clear()
        self._state = _ScanState.GROUND
        self._emit(out, WireTokenKind.QUANTITY, text, self._token_start, end_pos)

    def _check_overflow(self, out: list[WireToken], pos: int) -> bool:
        if len(self._buf) < self.config.max_token_chars:
            return False
        snippet = "".join(self._buf[:64])
        self._buf.clear()
        self._state = _ScanState.GROUND
        self._emit(
            out,
            WireTokenKind.LEX_ERROR,
            snippet,
            self._token_start,
            pos,
            LexErrorCode.TOKEN_OVERFLOW,
        )
        return True

    def _handle_ground(self, ch: str, pos: int, out: list[WireToken]) -> None:
        if ch in _INLINE_WHITESPACE:
            return
        if ch == "\r":
            self._state = _ScanState.PENDING_CR
            self._token_start = pos
            return
        if ch == "\n":
            self._emit(out, WireTokenKind.NEWLINE, "\n", pos, pos + 1)
            return
        if ch == "{":
            self._brace_depth += 1
            if self._brace_depth > self.config.max_nesting_depth:
                self._emit(
                    out,
                    WireTokenKind.LEX_ERROR,
                    "{",
                    pos,
                    pos + 1,
                    LexErrorCode.EXCESSIVE_NESTING,
                )
            else:
                self._emit(out, WireTokenKind.LBRACE, "{", pos, pos + 1)
            return
        if ch == "}":
            if self._brace_depth <= 0:
                self._emit(
                    out,
                    WireTokenKind.LEX_ERROR,
                    "}",
                    pos,
                    pos + 1,
                    LexErrorCode.UNMATCHED_RBRACE,
                )
            else:
                self._brace_depth -= 1
                self._emit(out, WireTokenKind.RBRACE, "}", pos, pos + 1)
            return
        if ch == "=":
            self._emit(out, WireTokenKind.EQUALS, "=", pos, pos + 1)
            return
        if ch == ",":
            self._emit(out, WireTokenKind.COMMA, ",", pos, pos + 1)
            return
        if ch == ";":
            self._emit(out, WireTokenKind.SEMI, ";", pos, pos + 1)
            return
        if ch == '"':
            self._state = _ScanState.STRING
            self._token_start = pos
            self._buf.clear()
            return
        if ch == "-":
            self._state = _ScanState.PENDING_MINUS
            self._token_start = pos
            self._buf = ["-"]
            return
        if ch.isdigit():
            self._state = _ScanState.QUANTITY
            self._token_start = pos
            self._buf = [ch]
            return
        if _is_ident_start(ch):
            self._state = _ScanState.IDENT
            self._token_start = pos
            self._buf = [ch]
            return
        if ch == "\ufffd":
            self._emit(
                out,
                WireTokenKind.LEX_ERROR,
                ch,
                pos,
                pos + 1,
                LexErrorCode.REPLACEMENT_NOISE,
            )
            return
        if ord(ch) < 0x20:
            self._emit(
                out,
                WireTokenKind.LEX_ERROR,
                repr(ch),
                pos,
                pos + 1,
                LexErrorCode.CONTROL_NOISE,
            )
            return
        self._emit(
            out,
            WireTokenKind.LEX_ERROR,
            ch,
            pos,
            pos + 1,
            LexErrorCode.UNEXPECTED_CHAR,
        )

    def _step_char(self, ch: str, pos: int, out: list[WireToken]) -> None:
        if self._state == _ScanState.PENDING_CR:
            self._state = _ScanState.GROUND
            if ch == "\n":
                self._emit(out, WireTokenKind.NEWLINE, "\n", self._token_start, pos + 1)
                return
            self._emit(out, WireTokenKind.NEWLINE, "\n", self._token_start, pos)
            self._handle_ground(ch, pos, out)
            return

        if self._state == _ScanState.GROUND:
            self._handle_ground(ch, pos, out)
            return

        if self._state == _ScanState.PENDING_MINUS:
            if ch.isdigit():
                self._buf.append(ch)
                self._state = _ScanState.QUANTITY
                return
            self._buf.clear()
            self._state = _ScanState.GROUND
            self._emit(
                out,
                WireTokenKind.LEX_ERROR,
                "-",
                self._token_start,
                pos,
                LexErrorCode.UNEXPECTED_CHAR,
            )
            self._handle_ground(ch, pos, out)
            return

        if self._state == _ScanState.IDENT:
            if _is_ident_part(ch):
                self._buf.append(ch)
                self._check_overflow(out, pos + 1)
                return
            self._flush_ident(out, pos)
            self._handle_ground(ch, pos, out)
            return

        if self._state == _ScanState.QUANTITY:
            if ch.isdigit() or ch == "." or ch in DMS_SYMBOLS or ch in UNIT_CHARS:
                self._buf.append(ch)
                self._check_overflow(out, pos + 1)
                return
            if ch == ",":
                self._state = _ScanState.QUANTITY_COMMA
                self._comma_pos = pos
                return
            self._flush_quantity(out, pos)
            self._handle_ground(ch, pos, out)
            return

        if self._state == _ScanState.QUANTITY_COMMA:
            if ch.isdigit():
                self._buf.append(",")
                self._buf.append(ch)
                self._state = _ScanState.QUANTITY
                self._check_overflow(out, pos + 1)
                return
            self._flush_quantity(out, self._comma_pos)
            self._emit(out, WireTokenKind.COMMA, ",", self._comma_pos, self._comma_pos + 1)
            self._handle_ground(ch, pos, out)
            return

        if self._state == _ScanState.STRING:
            if ch == "\\":
                self._state = _ScanState.STRING_ESCAPE
                return
            if ch == '"':
                val = "".join(self._buf)
                self._buf.clear()
                self._state = _ScanState.GROUND
                self._emit(out, WireTokenKind.STRING, val, self._token_start, pos + 1)
                return
            if ch in _LINE_ENDINGS:
                partial = "".join(self._buf)
                self._buf.clear()
                self._state = _ScanState.GROUND
                self._emit(
                    out,
                    WireTokenKind.LEX_ERROR,
                    partial,
                    self._token_start,
                    pos,
                    LexErrorCode.UNCLOSED_STRING,
                )
                self._handle_ground(ch, pos, out)
                return
            if ch == "\ufffd":
                self._buf.append(ch)
                self._check_overflow(out, pos + 1)
                return
            self._buf.append(ch)
            self._check_overflow(out, pos + 1)
            return

        if self._state == _ScanState.STRING_ESCAPE:
            escape_map = {"n": "\n", "t": "\t", "r": "\r", '"': '"', "\\": "\\"}
            self._buf.append(escape_map.get(ch, ch))
            self._state = _ScanState.STRING
            self._check_overflow(out, pos + 1)

    def feed(self, text: str) -> list[WireToken]:
        """Incrementally lex a Unicode text chunk and return newly completed tokens."""
        out: list[WireToken] = []
        step_char = self._step_char
        offset = self._char_offset
        for ch in text:
            step_char(ch, offset, out)
            offset += 1
        self._char_offset = offset
        return out

    def flush(self) -> list[WireToken]:
        """Flush any buffered token or error at EOF."""
        out: list[WireToken] = []
        end = self._char_offset
        if self._state == _ScanState.IDENT:
            self._flush_ident(out, end)
        elif self._state == _ScanState.QUANTITY:
            self._flush_quantity(out, end)
        elif self._state == _ScanState.QUANTITY_COMMA:
            self._flush_quantity(out, self._comma_pos)
            self._emit(out, WireTokenKind.COMMA, ",", self._comma_pos, self._comma_pos + 1)
        elif self._state == _ScanState.PENDING_MINUS:
            self._buf.clear()
            self._state = _ScanState.GROUND
            self._emit(
                out,
                WireTokenKind.LEX_ERROR,
                "-",
                self._token_start,
                end,
                LexErrorCode.UNEXPECTED_CHAR,
            )
        elif self._state in {_ScanState.STRING, _ScanState.STRING_ESCAPE}:
            partial = "".join(self._buf)
            self._buf.clear()
            self._state = _ScanState.GROUND
            self._emit(
                out,
                WireTokenKind.LEX_ERROR,
                partial,
                self._token_start,
                end,
                LexErrorCode.UNCLOSED_STRING,
            )
        elif self._state == _ScanState.PENDING_CR:
            self._state = _ScanState.GROUND
            self._emit(out, WireTokenKind.NEWLINE, "\n", self._token_start, end)
        return out
