"""Unit tests for incremental UTF-8 grain decoding, split BOM stripping, and offset mapping."""

from __future__ import annotations

import unittest

from silo_transfer_fsm.utf8_grain_decoder import (
    REPLACEMENT_CHAR,
    IncrementalUtf8GrainDecoder,
    Utf8AnomalyKind,
    normalize_grain_label,
)


class TestUtf8GrainDecoder(unittest.TestCase):
    def _decode_by_step(self, raw: bytes, step: int) -> tuple[str, list[tuple[str, int, int, int]], list[str], int]:
        dec = IncrementalUtf8GrainDecoder(strip_inline_bom=True)
        chars: list[str] = []
        spans: list[tuple[str, int, int, int]] = []
        anomalies: list[str] = []
        boms = 0
        for i in range(0, len(raw), step):
            seg = dec.feed(raw[i : i + step])
            chars.append(seg.text)
            spans.extend((s.char, s.byte_start, s.byte_end, s.char_offset) for s in seg.spans)
            anomalies.extend(a.kind.value for a in seg.anomalies)
            boms += seg.bom_stripped
        tail = dec.finish()
        chars.append(tail.text)
        spans.extend((s.char, s.byte_start, s.byte_end, s.char_offset) for s in tail.spans)
        anomalies.extend(a.kind.value for a in tail.anomalies)
        return "".join(chars), spans, anomalies, boms

    def test_cjk_emoji_combining_split_single_byte_matches_whole(self) -> None:
        sample = 'GRAIN_TYPE="优质白小麦🌾e\u0301"\nNOTE="港口一号筒仓🚢\u200d🔥"\n'.encode("utf-8")
        whole = self._decode_by_step(sample, len(sample))
        byte_by_byte = self._decode_by_step(sample, 1)
        three_by_three = self._decode_by_step(sample, 3)
        self.assertEqual(whole, byte_by_byte)
        self.assertEqual(whole, three_by_three)
        self.assertEqual(whole[2], [])
        self.assertIn("优质白小麦🌾e\u0301", whole[0])

    def test_leading_and_inline_bom_stripped_across_single_byte_splits(self) -> None:
        raw = b"\xef\xbb\xbfBEGIN_TRANSFER\n\xef\xbb\xbfEND_TRANSFER\n"
        whole = self._decode_by_step(raw, len(raw))
        single = self._decode_by_step(raw, 1)
        self.assertEqual(whole, single)
        self.assertEqual(single[0], "BEGIN_TRANSFER\nEND_TRANSFER\n")
        self.assertEqual(single[3], 2)
        # First visible char 'B' must start at byte 3 (after 3-byte BOM)
        self.assertEqual(single[1][0], ("B", 3, 4, 0))

    def test_non_bom_ef_prefix_fullwidth_punctuation_preserved(self) -> None:
        raw = "，优质白小麦".encode("utf-8")
        self.assertEqual(raw[0], 0xEF)
        single = self._decode_by_step(raw, 1)
        self.assertEqual(single[0], "，优质白小麦")
        self.assertEqual(single[3], 0)
        self.assertEqual(single[2], [])

    def test_invalid_utf8_surrogate_overlong_and_stray_bytes_recover_cleanly(self) -> None:
        raw = b"A\x80\xc0\xaf\xed\xa0\x80\xff" + "小麦".encode("utf-8")
        whole = self._decode_by_step(raw, len(raw))
        single = self._decode_by_step(raw, 1)
        self.assertEqual(whole, single)
        self.assertTrue(single[0].startswith("A"))
        self.assertTrue(single[0].endswith("小麦"))
        self.assertIn(REPLACEMENT_CHAR, single[0])
        self.assertIn(Utf8AnomalyKind.UNEXPECTED_CONTINUATION.value, single[2])
        self.assertIn(Utf8AnomalyKind.OVERLONG_ENCODING.value, single[2])
        self.assertIn(Utf8AnomalyKind.SURROGATE_CODEPOINT.value, single[2])
        self.assertIn(Utf8AnomalyKind.OUT_OF_RANGE.value, single[2])

    def test_truncated_multibyte_sequence_at_eof_emits_anomaly(self) -> None:
        dec = IncrementalUtf8GrainDecoder()
        seg = dec.feed(b"SILO=\xe5\xb0")  # incomplete 3-byte CJK character
        self.assertEqual(seg.text, "SILO=")
        self.assertEqual(dec.stats().pending_bytes, 2)
        tail = dec.finish()
        self.assertEqual(tail.text, REPLACEMENT_CHAR)
        self.assertEqual(len(tail.anomalies), 1)
        self.assertEqual(tail.anomalies[0].kind, Utf8AnomalyKind.TRUNCATED_EOF)

    def test_exact_byte_and_char_offsets_remain_aligned_after_bom_and_cjk(self) -> None:
        raw = b"\xef\xbb\xbf" + "仓A🌾B".encode("utf-8")
        dec = IncrementalUtf8GrainDecoder()
        seg = dec.feed(raw)
        spans = seg.spans
        # BOM: bytes 0..3; '仓': 3..6 char 0; 'A': 6..7 char 1; '🌾': 7..11 char 2; 'B': 11..12 char 3
        self.assertEqual((spans[0].char, spans[0].byte_start, spans[0].byte_end, spans[0].char_offset), ("仓", 3, 6, 0))
        self.assertEqual((spans[1].char, spans[1].byte_start, spans[1].byte_end, spans[1].char_offset), ("A", 6, 7, 1))
        self.assertEqual((spans[2].char, spans[2].byte_start, spans[2].byte_end, spans[2].char_offset), ("🌾", 7, 11, 2))
        self.assertEqual((spans[3].char, spans[3].byte_start, spans[3].byte_end, spans[3].char_offset), ("B", 11, 12, 3))

    def test_normalize_grain_label_nfc_collapses_whitespace(self) -> None:
        raw = "  优质白小麦   e\u0301  "
        self.assertEqual(normalize_grain_label(raw), "优质白小麦 \u00e9")
