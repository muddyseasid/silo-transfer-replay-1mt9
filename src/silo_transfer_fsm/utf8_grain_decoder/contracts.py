"""Contracts for incremental UTF-8 grain name decoding, BOM handling, and offset tracking."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class Utf8AnomalyKind(str, Enum):
    INVALID_LEADING_BYTE = "UTF8_INVALID_LEADING_BYTE"
    UNEXPECTED_CONTINUATION = "UTF8_UNEXPECTED_CONTINUATION"
    OVERLONG_ENCODING = "UTF8_OVERLONG_ENCODING"
    SURROGATE_CODEPOINT = "UTF8_SURROGATE_CODEPOINT"
    OUT_OF_RANGE = "UTF8_OUT_OF_RANGE"
    TRUNCATED_EOF = "UTF8_TRUNCATED_EOF"


@dataclass(frozen=True, slots=True)
class DecodedCharSpan:
    """Single decoded Unicode codepoint paired with its exact source byte and char offsets."""

    char: str
    byte_start: int
    byte_end: int
    char_offset: int
    is_combining: bool = False
    is_replacement: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "char": self.char,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "char_offset": self.char_offset,
            "is_combining": self.is_combining,
            "is_replacement": self.is_replacement,
        }


@dataclass(frozen=True, slots=True)
class Utf8DecodeAnomaly:
    """Diagnostic record emitted whenever malformed UTF-8 bytes are recovered."""

    kind: Utf8AnomalyKind
    byte_start: int
    byte_end: int
    raw_hex: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "raw_hex": self.raw_hex,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class DecodedSegment:
    """Incremental output from feeding a raw byte slice into the UTF-8 grain decoder."""

    text: str
    spans: tuple[DecodedCharSpan, ...]
    anomalies: tuple[Utf8DecodeAnomaly, ...] = ()
    bom_stripped: int = 0
    bytes_consumed: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "text": self.text,
            "span_count": len(self.spans),
            "anomalies": [item.to_dict() for item in self.anomalies],
            "bom_stripped": self.bom_stripped,
            "bytes_consumed": self.bytes_consumed,
        }


@dataclass(frozen=True)
class DecoderCursorStats:
    total_bytes: int
    total_chars: int
    pending_bytes: int
    bom_stripped_count: int
    anomaly_count: int
    combining_marks_seen: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_bytes": self.total_bytes,
            "total_chars": self.total_chars,
            "pending_bytes": self.pending_bytes,
            "bom_stripped_count": self.bom_stripped_count,
            "anomaly_count": self.anomaly_count,
            "combining_marks_seen": self.combining_marks_seen,
        }
