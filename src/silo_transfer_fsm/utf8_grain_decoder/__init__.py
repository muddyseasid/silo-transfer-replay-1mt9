"""Public facade for incremental UTF-8 grain decoding and offset alignment."""

from silo_transfer_fsm.utf8_grain_decoder.contracts import (
    DecodedCharSpan,
    DecodedSegment,
    DecoderCursorStats,
    Utf8AnomalyKind,
    Utf8DecodeAnomaly,
)
from silo_transfer_fsm.utf8_grain_decoder.service import (
    REPLACEMENT_CHAR,
    UTF8_BOM_BYTES,
    IncrementalUtf8GrainDecoder,
    normalize_grain_label,
)

__all__ = [
    "DecodedCharSpan",
    "DecodedSegment",
    "DecoderCursorStats",
    "IncrementalUtf8GrainDecoder",
    "REPLACEMENT_CHAR",
    "UTF8_BOM_BYTES",
    "Utf8AnomalyKind",
    "Utf8DecodeAnomaly",
    "normalize_grain_label",
]
