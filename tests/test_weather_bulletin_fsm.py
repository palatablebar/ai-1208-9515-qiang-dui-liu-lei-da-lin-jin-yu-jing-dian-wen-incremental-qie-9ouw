"""Unit tests for the incremental weather radar bulletin protocol state machine."""

from __future__ import annotations

import random
import unittest

from convective_wire_nlp.bulletin_token_lexer import BulletinTokenLexer, LexerConfig
from convective_wire_nlp.utf8_bulletin_stitch import Utf8BulletinStitcher
from convective_wire_nlp.weather_bulletin_fsm import (
    FsmEvent,
    FsmEventKind,
    FsmPhase,
    WeatherBulletinFsm,
)


def _run_pipeline_fsm(raw: bytes, steps: list[int], max_depth: int = 4) -> list[dict[str, object]]:
    stitcher = Utf8BulletinStitcher()
    lexer = BulletinTokenLexer(LexerConfig(max_nesting_depth=max_depth))
    fsm = WeatherBulletinFsm()
    events: list[FsmEvent] = []
    pos = 0
    idx = 0
    while pos < len(raw):
        step = steps[idx % len(steps)]
        seg = stitcher.feed(raw[pos : pos + step])
        if seg.text:
            toks = lexer.feed(seg.text)
            events.extend(fsm.feed_tokens(toks))
        pos += step
        idx += 1
    tail = stitcher.flush()
    toks = lexer.feed(tail.text) if tail.text else []
    toks.extend(lexer.flush())
    events.extend(fsm.feed_tokens(toks))
    events.extend(fsm.flush_eof(stitcher.metrics().total_chars_emitted))
    return [e.to_dict() for e in events]


class TestWeatherBulletinFsm(unittest.TestCase):
    """Verify protocol transitions, early segment events, truncation, and split invariance."""

    def test_single_byte_random_chunk_and_whole_stream_equivalence(self) -> None:
        raw = (
            b"\xef\xbb\xbf"
            + (
                "ZCZC 101\r\n"
                "WSCI40 ZBAA 080900\r\n"
                'MSG_ID=CN-Z9371-EQ1;STATION=Z9371;LEVEL=RED;HAZARD=HAIL,TORNADO;TITLE="郑州新密 34°31′N ⛈️"\r\n'
                'CELL{id=C01,az=128.5°,rng=42.8km,dbz=66.5,vil=58.0,core={dbz=68.0,rot=19.5},loc="伏羲山"}\r\n'
                'TRACK{id=T01,dir=NE,spd=48.5km/h,eta=15min,zone="郑州西南"}\r\n'
                "NNNN\r\n"
            ).encode("utf-8")
        )
        whole = _run_pipeline_fsm(raw, [len(raw)])
        single = _run_pipeline_fsm(raw, [1])
        rng = random.Random(2026)
        rand_steps = [rng.randint(1, 17) for _ in range(len(raw))]
        random_split = _run_pipeline_fsm(raw, rand_steps)
        self.assertEqual(whole, single)
        self.assertEqual(whole, random_split)
        kinds = [e["kind"] for e in whole]
        self.assertEqual(
            kinds,
            [
                FsmEventKind.CELL_SEGMENT_READY.value,
                FsmEventKind.TRACK_SEGMENT_READY.value,
                FsmEventKind.BULLETIN_COMPLETE.value,
            ],
        )

    def test_incremental_cell_and_track_segments_emit_before_nnnn(self) -> None:
        stitcher = Utf8BulletinStitcher()
        lexer = BulletinTokenLexer()
        fsm = WeatherBulletinFsm()
        first_half = (
            "ZCZC 102\n"
            'MSG_ID=CN-Z9371-INC;STATION=Z9371;LEVEL=BLUE;TITLE="常规回波"\n'
            'TRACK{id=T01,dir=E,spd=30.0km/h,eta=20min,zone="中牟"}\n'
        ).encode("utf-8")
        seg = stitcher.feed(first_half)
        events = fsm.feed_tokens(lexer.feed(seg.text))
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].kind, FsmEventKind.TRACK_SEGMENT_READY)
        self.assertEqual(fsm.snapshot().phase, FsmPhase.IN_BODY)

        seg2 = stitcher.feed(b"NNNN\n")
        events2 = fsm.feed_tokens(lexer.feed(seg2.text))
        self.assertEqual(len(events2), 1)
        self.assertEqual(events2[0].kind, FsmEventKind.BULLETIN_COMPLETE)
        self.assertEqual(fsm.snapshot().phase, FsmPhase.IDLE)

    def test_truncated_eof_frame_quarantined_without_release(self) -> None:
        raw = (
            "ZCZC 105\n"
            'MSG_ID=CN-Z9371-EOF;STATION=Z9371;LEVEL=RED;HAZARD=HAIL\n'
            "CELL{id=C01,az=90.0°,rng=25.0km,dbz=63.0}\n"
        ).encode("utf-8")
        events = _run_pipeline_fsm(raw, [7])
        kinds = [e["kind"] for e in events]
        self.assertNotIn(FsmEventKind.BULLETIN_COMPLETE.value, kinds)
        faults = [e for e in events if e["kind"] == FsmEventKind.FRAME_FAULT.value]
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0]["fault_code"], "TRUNCATED_EOF_FRAME")

    def test_illegal_transition_and_excessive_nesting_quarantined(self) -> None:
        raw = (
            "NNNN\n"
            "ZCZC 106\n"
            "MSG_ID=BAD-NEST;STATION=Z9371;LEVEL=BLUE\n"
            "CELL{a={b={c={d={e=1}}}}}\n"
            "NNNN\n"
            "ZCZC 107\n"
            'MSG_ID=GOOD-AFTER;STATION=Z9371;LEVEL=BLUE;TITLE="恢复正常"\n'
            "CELL{id=C02,az=45.0°,rng=20.0km,dbz=35.0}\n"
            "NNNN\n"
        ).encode("utf-8")
        events = _run_pipeline_fsm(raw, [3], max_depth=3)
        fault_codes = [e["fault_code"] for e in events if e["kind"] == FsmEventKind.FRAME_FAULT.value]
        self.assertIn("STRAY_FRAME_END", fault_codes)
        self.assertIn("FRAME_EXCESSIVE_NESTING", fault_codes)
        completed = [e for e in events if e["kind"] == FsmEventKind.BULLETIN_COMPLETE.value]
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0]["bulletin"]["bulletin_id"], "GOOD-AFTER")

    def test_duplicate_zczc_marks_previous_frame_truncated_and_parses_next(self) -> None:
        raw = (
            "ZCZC 201\n"
            "MSG_ID=TRUNC-PREV;STATION=Z9371;LEVEL=ORANGE\n"
            "CELL{id=C01,az=100.0°,rng=30.0km,dbz=58.0}\n"
            "ZCZC 202\n"
            "MSG_ID=FRESH-NEXT;STATION=Z9371;LEVEL=BLUE\n"
            "CELL{id=C02,az=110.0°,rng=28.0km,dbz=39.0}\n"
            "NNNN\n"
        ).encode("utf-8")
        events = _run_pipeline_fsm(raw, [5])
        faults = [e["fault_code"] for e in events if e["kind"] == FsmEventKind.FRAME_FAULT.value]
        completed = [e for e in events if e["kind"] == FsmEventKind.BULLETIN_COMPLETE.value]
        self.assertIn("TRUNCATED_BEFORE_NEXT_ZCZC", faults)
        self.assertEqual(len(completed), 1)
        self.assertEqual(completed[0]["bulletin"]["bulletin_id"], "FRESH-NEXT")

    def test_missing_required_header_fields_emits_fault(self) -> None:
        raw = "ZCZC 203\nLEVEL=BLUE\nCELL{id=C01,az=120°,rng=20km,dbz=32}\nNNNN\n".encode("utf-8")
        events = _run_pipeline_fsm(raw, [len(raw)])
        faults = [e["fault_code"] for e in events if e["kind"] == FsmEventKind.FRAME_FAULT.value]
        self.assertIn("MISSING_REQUIRED_HEADER", faults)
        completed = [e for e in events if e["kind"] == FsmEventKind.BULLETIN_COMPLETE.value]
        self.assertEqual(completed, [])


if __name__ == "__main__":
    unittest.main()
