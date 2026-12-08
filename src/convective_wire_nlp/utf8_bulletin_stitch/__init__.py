"""Incremental UTF-8 byte stitcher with BOM stripping, cluster safety, and fault recovery."""

from convective_wire_nlp.utf8_bulletin_stitch.contracts import (
    DecodeFault,
    DecodeFaultKind,
    StitchedSegment,
    StitcherMetrics,
)
from convective_wire_nlp.utf8_bulletin_stitch.service import Utf8BulletinStitcher

__all__ = [
    "DecodeFault",
    "DecodeFaultKind",
    "StitchedSegment",
    "StitcherMetrics",
    "Utf8BulletinStitcher",
]
