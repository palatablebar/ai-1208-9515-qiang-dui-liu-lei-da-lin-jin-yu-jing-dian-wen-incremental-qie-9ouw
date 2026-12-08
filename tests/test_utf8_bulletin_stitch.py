"""Unit tests for incremental UTF-8 BOM stripping, multi-byte stitching, and fault recovery."""

from __future__ import annotations

import random
import unittest

from convective_wire_nlp.utf8_bulletin_stitch import (
    DecodeFaultKind,
    Utf8BulletinStitcher,
)


def _feed_all(raw: bytes, chunk_sizes: list[int]) -> tuple[str, list[str], int, int, bool]:
    stitcher = Utf8BulletinStitcher()
    parts: list[str] = []
    faults: list[str] = []
    bom_seen = False
    pos = 0
    idx = 0
    while pos < len(raw):
        step = chunk_sizes[idx % len(chunk_sizes)]
        seg = stitcher.feed(raw[pos : pos + step])
        if seg.text:
            parts.append(seg.text)
        if seg.bom_stripped:
            bom_seen = True
        faults.extend(f"{f.kind.value}@{f.byte_offset}:{f.char_offset}" for f in seg.faults)
        pos += step
        idx += 1
    tail = stitcher.flush()
    if tail.text:
        parts.append(tail.text)
    faults.extend(f"{f.kind.value}@{f.byte_offset}:{f.char_offset}" for f in tail.faults)
    m = stitcher.metrics()
    return "".join(parts), faults, m.total_chars_emitted, m.total_graphemes_emitted, bom_seen


class TestUtf8BulletinStitch(unittest.TestCase):
    """Verify RFC 3629 byte-boundary invariance, BOM stripping, and bad-byte recovery."""

    def test_multibyte_cjk_dms_emoji_split_byte_by_byte(self) -> None:
        sample = 'ZCZC 104\nTITLE="郑州新密冰雹预警 34°31′12″N 113°23′06″E ⛈️🌪️🧊"\nNNNN\n'
        raw = sample.encode("utf-8")
        whole = _feed_all(raw, [len(raw)])
        one_byte = _feed_all(raw, [1])
        two_byte = _feed_all(raw, [2, 3, 1, 5])
        self.assertEqual(whole[0], sample)
        self.assertEqual(whole, one_byte)
        self.assertEqual(whole, two_byte)
        self.assertEqual(whole[1], [])

    def test_utf8_bom_split_across_chunks_stripped_cleanly(self) -> None:
        raw = b"\xef\xbb\xbfZCZC 101\nSTATION=Z9371\nNNNN\n"
        whole = _feed_all(raw, [len(raw)])
        split_bom = _feed_all(raw, [1, 1, 1, 4])
        self.assertEqual(whole[0], "ZCZC 101\nSTATION=Z9371\nNNNN\n")
        self.assertTrue(whole[4])
        self.assertEqual(whole, split_bom)

    def test_combining_sequence_char_offset_consistency(self) -> None:
        # Weather emoji with VS16 + combining acute accent + ZWJ sequence split at every byte.
        sample = "站点A: ⛈\ufe0f + e\u0301 + 🌪\ufe0f 郑州"
        raw = sample.encode("utf-8")
        rng = random.Random(9515)
        rand_steps = [rng.randint(1, 5) for _ in range(len(raw))]
        whole = _feed_all(raw, [len(raw)])
        single = _feed_all(raw, [1])
        random_split = _feed_all(raw, rand_steps)
        self.assertEqual(whole, single)
        self.assertEqual(whole, random_split)
        self.assertLess(whole[3], whole[2])

    def test_invalid_utf8_continuation_bytes_recovered(self) -> None:
        raw = b"ZCZC\n\x80\xbf\xff\xc0\xaf\xed\xa0\x80" + "新密".encode("utf-8") + b"\nNNNN"
        whole = _feed_all(raw, [len(raw)])
        single = _feed_all(raw, [1])
        self.assertEqual(whole, single)
        self.assertIn("新密", whole[0])
        self.assertIn("NNNN", whole[0])
        self.assertTrue(any("STRAY_CONTINUATION" in f for f in whole[1]))
        self.assertTrue(any("OVERLONG_SEQUENCE" in f for f in whole[1]))
        self.assertTrue(any("SURROGATE_CODEPOINT" in f for f in whole[1]))

    def test_truncated_multibyte_sequence_interrupted_by_ascii(self) -> None:
        # First 2 bytes of 3-byte '郑' (\xe9\x83\x91) followed immediately by 'ZCZC'.
        raw = b"\xe9\x83ZCZC 200"
        whole = _feed_all(raw, [len(raw)])
        single = _feed_all(raw, [1])
        self.assertEqual(whole, single)
        self.assertEqual(whole[0], "\ufffdZCZC 200")
        self.assertEqual(len(whole[1]), 1)
        self.assertIn(DecodeFaultKind.TRUNCATED_SEQUENCE.value, whole[1][0])

    def test_truncated_sequence_at_eof_emits_replacement_fault(self) -> None:
        stitcher = Utf8BulletinStitcher()
        seg = stitcher.feed("郑州".encode("utf-8") + b"\xf0\x9f\x8c")
        self.assertEqual(seg.faults, ())
        tail = stitcher.flush()
        self.assertEqual(len(tail.faults), 1)
        self.assertEqual(tail.faults[0].kind, DecodeFaultKind.TRUNCATED_AT_EOF)
        self.assertTrue((seg.text + tail.text).endswith("\ufffd"))


if __name__ == "__main__":
    unittest.main()
