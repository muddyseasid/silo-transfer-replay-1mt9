"""Byte-exact incremental RFC 3629 UTF-8 decoder with split-BOM stripping and offset tracking."""

from __future__ import annotations

import unicodedata

from silo_transfer_fsm.utf8_grain_decoder.contracts import (
    DecodedCharSpan,
    DecodedSegment,
    DecoderCursorStats,
    Utf8AnomalyKind,
    Utf8DecodeAnomaly,
)

REPLACEMENT_CHAR = "\ufffd"
UTF8_BOM_BYTES = (0xEF, 0xBB, 0xBF)


class IncrementalUtf8GrainDecoder:
    """Deterministic byte-by-byte UTF-8 state machine invariant to arbitrary chunk splits."""

    def __init__(self, *, strip_inline_bom: bool = True) -> None:
        self._strip_inline_bom = strip_inline_bom
        self._pending = bytearray()
        self._pending_start_byte: int = 0
        self._expected_len: int = 0
        self._at_stream_start: bool = True
        self._at_line_start: bool = True
        self._byte_cursor: int = 0
        self._char_cursor: int = 0
        self._bom_stripped_count: int = 0
        self._anomaly_count: int = 0
        self._combining_marks_seen: int = 0

    def reset(self) -> None:
        self._pending.clear()
        self._pending_start_byte = 0
        self._expected_len = 0
        self._at_stream_start = True
        self._at_line_start = True
        self._byte_cursor = 0
        self._char_cursor = 0
        self._bom_stripped_count = 0
        self._anomaly_count = 0
        self._combining_marks_seen = 0

    def stats(self) -> DecoderCursorStats:
        return DecoderCursorStats(
            total_bytes=self._byte_cursor,
            total_chars=self._char_cursor,
            pending_bytes=len(self._pending),
            bom_stripped_count=self._bom_stripped_count,
            anomaly_count=self._anomaly_count,
            combining_marks_seen=self._combining_marks_seen,
        )

    def feed(self, chunk: bytes | bytearray | memoryview) -> DecodedSegment:
        """Consume arbitrary bytes and emit all complete codepoints with exact source spans."""
        spans: list[DecodedCharSpan] = []
        anomalies: list[Utf8DecodeAnomaly] = []
        bom_here = 0
        # Iterate the input directly: bytes/bytearray/memoryview all yield ints and the
        # state machine never retains the chunk, so a defensive copy is pure hot-path cost.
        for byte in chunk:
            bom_delta = self._step_byte(byte, spans, anomalies)
            bom_here += bom_delta
        text = "".join(span.char for span in spans)
        return DecodedSegment(
            text=text,
            spans=tuple(spans),
            anomalies=tuple(anomalies),
            bom_stripped=bom_here,
            bytes_consumed=len(chunk),
        )

    def finish(self) -> DecodedSegment:
        """Flush any incomplete trailing UTF-8 sequence at EOF into a replacement span."""
        spans: list[DecodedCharSpan] = []
        anomalies: list[Utf8DecodeAnomaly] = []
        if self._pending:
            bad = bytes(self._pending)
            start = self._pending_start_byte
            end = self._byte_cursor
            self._pending.clear()
            self._expected_len = 0
            self._emit_anomaly(
                Utf8AnomalyKind.TRUNCATED_EOF,
                start,
                end,
                bad,
                "Truncated multi-byte UTF-8 sequence at stream EOF",
                spans,
                anomalies,
            )
        return DecodedSegment(
            text="".join(s.char for s in spans),
            spans=tuple(spans),
            anomalies=tuple(anomalies),
            bom_stripped=0,
            bytes_consumed=0,
        )

    def _step_byte(
        self,
        byte: int,
        spans: list[DecodedCharSpan],
        anomalies: list[Utf8DecodeAnomaly],
    ) -> int:
        pos = self._byte_cursor
        self._byte_cursor += 1
        if self._expected_len == 0:
            if byte <= 0x7F:
                # Fast path for ASCII (the vast majority of directive bytes): no pending
                # sequence state and no Unicode combining lookup. Mirrors the generic
                # _start_sequence -> _emit_valid_char transition exactly.
                self._at_stream_start = False
                ch = chr(byte)
                spans.append(
                    DecodedCharSpan(
                        char=ch,
                        byte_start=pos,
                        byte_end=pos + 1,
                        char_offset=self._char_cursor,
                        is_combining=False,
                        is_replacement=False,
                    )
                )
                self._char_cursor += 1
                self._at_line_start = byte == 0x0A or byte == 0x0D
                return 0
            return self._start_sequence(byte, pos, spans, anomalies)

        if not self._is_valid_continuation(byte):
            bad = bytes(self._pending)
            start = self._pending_start_byte
            kind = self._classify_bad_continuation(self._pending, byte)
            self._pending.clear()
            self._expected_len = 0
            self._emit_anomaly(
                kind,
                start,
                pos,
                bad,
                f"Ill-formed UTF-8 sequence terminated early before byte 0x{byte:02x}",
                spans,
                anomalies,
            )
            return self._start_sequence(byte, pos, spans, anomalies)

        self._pending.append(byte)
        if len(self._pending) < self._expected_len:
            return 0

        seq = bytes(self._pending)
        start = self._pending_start_byte
        end = self._byte_cursor
        self._pending.clear()
        self._expected_len = 0

        if seq == bytes(UTF8_BOM_BYTES) and (
            self._at_stream_start or (self._strip_inline_bom and self._at_line_start)
        ):
            self._bom_stripped_count += 1
            self._at_stream_start = False
            return 1

        self._at_stream_start = False
        codepoint = self._decode_validated_sequence(seq)
        ch = chr(codepoint)
        self._emit_valid_char(ch, start, end, spans)
        return 0

    def _start_sequence(
        self,
        byte: int,
        pos: int,
        spans: list[DecodedCharSpan],
        anomalies: list[Utf8DecodeAnomaly],
    ) -> int:
        if byte <= 0x7F:
            self._at_stream_start = False
            self._emit_valid_char(chr(byte), pos, pos + 1, spans)
            return 0
        if 0xC2 <= byte <= 0xDF:
            self._pending.append(byte)
            self._pending_start_byte = pos
            self._expected_len = 2
            return 0
        if 0xE0 <= byte <= 0xEF:
            self._pending.append(byte)
            self._pending_start_byte = pos
            self._expected_len = 3
            return 0
        if 0xF0 <= byte <= 0xF4:
            self._pending.append(byte)
            self._pending_start_byte = pos
            self._expected_len = 4
            return 0

        self._at_stream_start = False
        if 0x80 <= byte <= 0xBF:
            kind = Utf8AnomalyKind.UNEXPECTED_CONTINUATION
            detail = f"Stray UTF-8 continuation byte 0x{byte:02x}"
        elif byte in (0xC0, 0xC1):
            kind = Utf8AnomalyKind.OVERLONG_ENCODING
            detail = f"Overlong UTF-8 lead byte 0x{byte:02x}"
        else:
            kind = Utf8AnomalyKind.OUT_OF_RANGE
            detail = f"Out-of-range UTF-8 lead byte 0x{byte:02x}"
        self._emit_anomaly(kind, pos, pos + 1, bytes([byte]), detail, spans, anomalies)
        return 0

    def _is_valid_continuation(self, byte: int) -> bool:
        if not (0x80 <= byte <= 0xBF):
            return False
        if len(self._pending) == 1:
            lead = self._pending[0]
            if lead == 0xE0 and byte < 0xA0:
                return False
            if lead == 0xED and byte > 0x9F:
                return False
            if lead == 0xF0 and byte < 0x90:
                return False
            if lead == 0xF4 and byte > 0x8F:
                return False
        return True

    def _classify_bad_continuation(self, pending: bytearray, next_byte: int) -> Utf8AnomalyKind:
        if len(pending) == 1:
            lead = pending[0]
            if lead == 0xED and 0xA0 <= next_byte <= 0xBF:
                return Utf8AnomalyKind.SURROGATE_CODEPOINT
            if (lead == 0xE0 and 0x80 <= next_byte < 0xA0) or (lead == 0xF0 and 0x80 <= next_byte < 0x90):
                return Utf8AnomalyKind.OVERLONG_ENCODING
            if lead == 0xF4 and 0x90 <= next_byte <= 0xBF:
                return Utf8AnomalyKind.OUT_OF_RANGE
        return Utf8AnomalyKind.INVALID_LEADING_BYTE

    @staticmethod
    def _decode_validated_sequence(seq: bytes) -> int:
        if len(seq) == 2:
            return ((seq[0] & 0x1F) << 6) | (seq[1] & 0x3F)
        if len(seq) == 3:
            return ((seq[0] & 0x0F) << 12) | ((seq[1] & 0x3F) << 6) | (seq[2] & 0x3F)
        return (
            ((seq[0] & 0x07) << 18)
            | ((seq[1] & 0x3F) << 12)
            | ((seq[2] & 0x3F) << 6)
            | (seq[3] & 0x3F)
        )

    def _emit_valid_char(
        self,
        ch: str,
        byte_start: int,
        byte_end: int,
        spans: list[DecodedCharSpan],
    ) -> None:
        # Combining marks and ZWJ (U+200D) are non-ASCII; skip the unicodedata lookup
        # for the overwhelmingly common ASCII characters.
        if ord(ch) > 0x7F and (unicodedata.combining(ch) != 0 or ch == chr(0x200D)):
            is_comb = True
            self._combining_marks_seen += 1
        else:
            is_comb = False
        spans.append(
            DecodedCharSpan(
                char=ch,
                byte_start=byte_start,
                byte_end=byte_end,
                char_offset=self._char_cursor,
                is_combining=is_comb,
                is_replacement=False,
            )
        )
        self._char_cursor += 1
        self._at_line_start = ch in ("\n", "\r")

    def _emit_anomaly(
        self,
        kind: Utf8AnomalyKind,
        byte_start: int,
        byte_end: int,
        raw: bytes,
        detail: str,
        spans: list[DecodedCharSpan],
        anomalies: list[Utf8DecodeAnomaly],
    ) -> None:
        self._anomaly_count += 1
        anomalies.append(
            Utf8DecodeAnomaly(
                kind=kind,
                byte_start=byte_start,
                byte_end=byte_end,
                raw_hex=raw.hex(),
                detail=detail,
            )
        )
        spans.append(
            DecodedCharSpan(
                char=REPLACEMENT_CHAR,
                byte_start=byte_start,
                byte_end=byte_end,
                char_offset=self._char_cursor,
                is_combining=False,
                is_replacement=True,
            )
        )
        self._char_cursor += 1
        self._at_line_start = False


def normalize_grain_label(raw_label: str) -> str:
    """Normalize NFC grain names while preserving CJK/Emoji identifiers for mix checks."""
    cleaned = unicodedata.normalize("NFC", raw_label).strip()
    return " ".join(cleaned.split())
