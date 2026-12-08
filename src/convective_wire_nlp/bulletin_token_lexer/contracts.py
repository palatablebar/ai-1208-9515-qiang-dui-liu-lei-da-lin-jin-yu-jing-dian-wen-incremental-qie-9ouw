"""Token types, error taxonomy, and configuration for incremental bulletin lexing."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class WireTokenKind(str, Enum):
    """Lexical token kinds emitted by the incremental wire scanner."""

    FRAME_START = "FRAME_START"
    FRAME_END = "FRAME_END"
    IDENT = "IDENT"
    QUANTITY = "QUANTITY"
    STRING = "STRING"
    LBRACE = "LBRACE"
    RBRACE = "RBRACE"
    EQUALS = "EQUALS"
    COMMA = "COMMA"
    SEMI = "SEMI"
    NEWLINE = "NEWLINE"
    LEX_ERROR = "LEX_ERROR"


class LexErrorCode(str, Enum):
    """Deterministic lexical anomaly codes."""

    UNCLOSED_STRING = "UNCLOSED_STRING"
    EXCESSIVE_NESTING = "EXCESSIVE_NESTING"
    UNMATCHED_RBRACE = "UNMATCHED_RBRACE"
    TOKEN_OVERFLOW = "TOKEN_OVERFLOW"
    REPLACEMENT_NOISE = "REPLACEMENT_NOISE"
    CONTROL_NOISE = "CONTROL_NOISE"
    UNEXPECTED_CHAR = "UNEXPECTED_CHAR"


@dataclass(frozen=True)
class LexerConfig:
    """Bounded resource limits for the incremental lexical scanner."""

    max_token_chars: int = 512
    max_nesting_depth: int = 4

    def validate(self) -> None:
        """Ensure configured token and nesting caps are sane."""
        if self.max_token_chars < 16:
            raise ValueError("max_token_chars must be >= 16")
        if self.max_nesting_depth < 1 or self.max_nesting_depth > 16:
            raise ValueError("max_nesting_depth must be between 1 and 16")


@dataclass(frozen=True)
class WireToken:
    """Single lexed token with exact character span in the stitched bulletin stream."""

    kind: WireTokenKind
    value: str
    start_char: int
    end_char: int
    error_code: LexErrorCode | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize token into a JSON-compatible dictionary."""
        payload: dict[str, Any] = {
            "kind": self.kind.value,
            "value": self.value,
            "start_char": self.start_char,
            "end_char": self.end_char,
        }
        if self.error_code is not None:
            payload["error_code"] = self.error_code.value
        return payload


@dataclass(frozen=True)
class LexerSnapshot:
    """Diagnostic snapshot of current incremental lexer state."""

    state: str
    char_offset: int
    brace_depth: int
    pending_token_chars: int
    tokens_emitted: int
    errors_emitted: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize lexer snapshot."""
        return {
            "state": self.state,
            "char_offset": self.char_offset,
            "brace_depth": self.brace_depth,
            "pending_token_chars": self.pending_token_chars,
            "tokens_emitted": self.tokens_emitted,
            "errors_emitted": self.errors_emitted,
        }
