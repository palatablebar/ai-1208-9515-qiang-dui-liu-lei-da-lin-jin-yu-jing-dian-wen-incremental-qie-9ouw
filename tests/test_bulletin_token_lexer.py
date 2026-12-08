"""Unit tests for the incremental radar bulletin lexical scanner."""

from __future__ import annotations

import random
import unittest

from convective_wire_nlp.bulletin_token_lexer import (
    BulletinTokenLexer,
    LexErrorCode,
    LexerConfig,
    WireToken,
    WireTokenKind,
)


def _lex_with_steps(text: str, steps: list[int], config: LexerConfig | None = None) -> list[WireToken]:
    lexer = BulletinTokenLexer(config=config)
    tokens: list[WireToken] = []
    pos = 0
    idx = 0
    while pos < len(text):
        step = steps[idx % len(steps)]
        tokens.extend(lexer.feed(text[pos : pos + step]))
        pos += step
        idx += 1
    tokens.extend(lexer.flush())
    return tokens


class TestBulletinTokenLexer(unittest.TestCase):
    """Verify token scanning, split invariance, escapes, DMS units, and nesting guards."""

    def test_full_bulletin_single_char_and_whole_lex_equivalence(self) -> None:
        text = (
            "ZCZC 104\r\n"
            'MSG_ID=CN-Z9371-001;STATION=Z9371;LEVEL=RED;TITLE="新密 \\"强对流\\" ⛈️"\r\n'
            'CELL{id=C01,az=128.5°,rng=1,250.5m,dbz=66.5,lat=34°31′12″N,lon=113°23′06″E}\r\n'
            "NNNN\r\n"
        )
        whole = _lex_with_steps(text, [len(text)])
        single = _lex_with_steps(text, [1])
        rng = random.Random(104)
        random_steps = [rng.randint(1, 9) for _ in range(len(text))]
        rand_toks = _lex_with_steps(text, random_steps)
        self.assertEqual(whole, single)
        self.assertEqual(whole, rand_toks)
        self.assertEqual(whole[0].kind, WireTokenKind.FRAME_START)
        self.assertEqual(whole[-2].kind, WireTokenKind.FRAME_END)

    def test_thousand_separator_distinguished_from_field_comma(self) -> None:
        text = "CELL{rng=1,250.5m,dbz=64.0,vil=52.0}"
        tokens = _lex_with_steps(text, [1])
        quantities = [t.value for t in tokens if t.kind == WireTokenKind.QUANTITY]
        commas = [t for t in tokens if t.kind == WireTokenKind.COMMA]
        self.assertEqual(quantities, ["1,250.5m", "64.0", "52.0"])
        self.assertEqual(len(commas), 2)

    def test_crlf_split_across_chunks_produces_single_newline_span(self) -> None:
        text = "ZCZC\r\nNNNN\r\n"
        whole = _lex_with_steps(text, [len(text)])
        split_crlf = _lex_with_steps(text, [5, 1, 6])
        self.assertEqual(whole, split_crlf)
        newlines = [t for t in whole if t.kind == WireTokenKind.NEWLINE]
        self.assertEqual(len(newlines), 2)
        self.assertEqual((newlines[0].start_char, newlines[0].end_char), (4, 6))

    def test_escaped_quotes_and_unclosed_string_recovery(self) -> None:
        text = 'NOTE="阵风 \\"11级\\"\\\\冰雹"\nTITLE="未闭合标题\nNNNN\n'
        tokens = _lex_with_steps(text, [1])
        strings = [t for t in tokens if t.kind == WireTokenKind.STRING]
        errors = [t for t in tokens if t.kind == WireTokenKind.LEX_ERROR]
        self.assertEqual(len(strings), 1)
        self.assertEqual(strings[0].value, '阵风 "11级"\\冰雹')
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].error_code, LexErrorCode.UNCLOSED_STRING)
        self.assertEqual(tokens[-2].kind, WireTokenKind.FRAME_END)

    def test_excessive_nesting_depth_flagged_and_reset_on_next_zczc(self) -> None:
        cfg = LexerConfig(max_token_chars=256, max_nesting_depth=3)
        text = "ZCZC\nCELL{a={b={c={d=1}}}}\nZCZC\nCELL{id=C01,dbz=40.0}\nNNNN\n"
        tokens = _lex_with_steps(text, [2], config=cfg)
        nesting_errs = [t for t in tokens if t.error_code == LexErrorCode.EXCESSIVE_NESTING]
        self.assertEqual(len(nesting_errs), 1)
        # Ensure second frame's CELL brace is NOT poisoned by earlier nesting fault.
        zczc_indices = [i for i, t in enumerate(tokens) if t.kind == WireTokenKind.FRAME_START]
        self.assertEqual(len(zczc_indices), 2)
        second_frame_errs = [
            t for t in tokens[zczc_indices[1] :] if t.kind == WireTokenKind.LEX_ERROR
        ]
        self.assertEqual(second_frame_errs, [])

    def test_token_overflow_enforces_bounded_buffer(self) -> None:
        cfg = LexerConfig(max_token_chars=24, max_nesting_depth=4)
        text = 'TITLE="' + ("A" * 80) + '"\nNNNN'
        tokens = _lex_with_steps(text, [5], config=cfg)
        overflow = [t for t in tokens if t.error_code == LexErrorCode.TOKEN_OVERFLOW]
        self.assertGreaterEqual(len(overflow), 1)


if __name__ == "__main__":
    unittest.main()
