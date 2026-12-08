"""Unit tests for incremental KV directive and nested PAYLOAD{...} lexical scanning."""

from __future__ import annotations

import random
import unittest

from silo_transfer_fsm.kv_block_scanner import (
    IncrementalKvBlockScanner,
    LexErrorCode,
    LexerConfig,
    LexTokenKind,
    parse_formatted_tonnage,
)
from silo_transfer_fsm.utf8_grain_decoder import IncrementalUtf8GrainDecoder


class TestKvBlockScanner(unittest.TestCase):
    def _lex_stream(self, raw: bytes, chunk_sizes: list[int], max_depth: int = 8) -> list[dict]:
        dec = IncrementalUtf8GrainDecoder()
        lex = IncrementalKvBlockScanner(LexerConfig(max_nesting_depth=max_depth))
        tokens = []
        pos = 0
        idx = 0
        while pos < len(raw):
            step = chunk_sizes[idx % len(chunk_sizes)]
            seg = dec.feed(raw[pos : pos + step])
            tokens.extend(lex.feed_segment(seg))
            pos += step
            idx += 1
        tokens.extend(lex.feed_segment(dec.finish()))
        tokens.extend(lex.finish())
        return [tok.to_dict() for tok in tokens]

    def test_single_byte_random_chunk_and_whole_lexing_strictly_identical(self) -> None:
        stream = (
            "\ufeffBEGIN_TRANSFER\r\n"
            "# shift header comment\r\n"
            "CMD=TRANSFER_GRAIN\r\n"
            'GRAIN_TYPE="优质白小麦🌾\\n等级A"\r\n'
            "TONNAGE=1,250.75\r\n"
            'PAYLOAD{route={belt="BELT-01", gates=["G1","G2"]}, ok=true, note="a\\u5c0f}b"}\r\n'
            "END_TRANSFER\r\n"
        ).encode("utf-8")
        whole = self._lex_stream(stream, [len(stream)])
        single = self._lex_stream(stream, [1])
        rng = random.Random(2026)
        rand_plan = [rng.randint(1, 17) for _ in range(24)]
        rand_toks = self._lex_stream(stream, rand_plan)
        self.assertEqual(whole, single)
        self.assertEqual(whole, rand_toks)
        self.assertEqual([t["kind"] for t in whole], [
            LexTokenKind.BEGIN_MARKER.value,
            LexTokenKind.KV_PAIR.value,
            LexTokenKind.KV_PAIR.value,
            LexTokenKind.KV_PAIR.value,
            LexTokenKind.PAYLOAD_OPEN.value,
            LexTokenKind.PAYLOAD_BLOCK.value,
            LexTokenKind.END_MARKER.value,
        ])

    def test_crlf_split_across_chunk_boundary_parses_identically(self) -> None:
        raw = b"BEGIN_TRANSFER\r\nCMD=QUERY_LEVEL\r\nSILO_ID=S-01\r\nEND_TRANSFER\r\n"
        # Cut directly between \r (index 14) and \n (index 15)
        split_tokens = self._lex_stream(raw, [15, 1, 16, 1, 50])
        whole_tokens = self._lex_stream(raw, [len(raw)])
        self.assertEqual(split_tokens, whole_tokens)
        self.assertEqual(len(split_tokens), 4)

    def test_quoted_escapes_and_unicode_hex_across_byte_splits(self) -> None:
        raw = b'GRAIN_TYPE="\\u4f18\\u8d28\\"\\\\\\t\\n\\u5c0f\\u9ea6"\n'
        tokens = self._lex_stream(raw, [1])
        self.assertEqual(len(tokens), 1)
        self.assertEqual(tokens[0]["key"], "GRAIN_TYPE")
        self.assertEqual(tokens[0]["value"], '优质"\\\t\n小麦')

    def test_nested_payload_braces_and_arrays_parsed_accurately(self) -> None:
        raw = (
            b'PAYLOAD{\n'
            b'  route_chain={elevator="ELEV-N1", gate_valves=["V-1","V-2"], active=true},\n'
            b'  ton_check=1,500.5,\n'
            b'  empty_obj={}\n'
            b'}\n'
        )
        tokens = self._lex_stream(raw, [2, 3, 1, 5])
        block = next(t for t in tokens if t["kind"] == LexTokenKind.PAYLOAD_BLOCK.value)
        self.assertEqual(block["payload"]["route_chain"]["elevator"], "ELEV-N1")
        self.assertEqual(block["payload"]["route_chain"]["gate_valves"], ["V-1", "V-2"])
        self.assertTrue(block["payload"]["route_chain"]["active"])
        self.assertAlmostEqual(block["payload"]["ton_check"], 1500.5)

    def test_excessive_payload_nesting_emits_overflow_and_recovers(self) -> None:
        raw = (
            b"BEGIN_TRANSFER\n"
            b"PAYLOAD{a={b={c={d={e={f=1}}}}}}\n"
            b"END_TRANSFER\n"
            b"BEGIN_TRANSFER\nCMD=QUERY_LEVEL\nEND_TRANSFER\n"
        )
        tokens = self._lex_stream(raw, [1], max_depth=4)
        errors = [t for t in tokens if t["kind"] == LexTokenKind.LEX_ERROR.value]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0]["error_code"], LexErrorCode.NESTING_OVERFLOW.value)
        kv_after = [t for t in tokens if t["kind"] == LexTokenKind.KV_PAIR.value]
        self.assertEqual(len(kv_after), 1)
        self.assertEqual(kv_after[0]["value"], "QUERY_LEVEL")

    def test_unclosed_quote_and_eof_payload_emit_explicit_lex_errors(self) -> None:
        raw_quote = b'GRAIN_TYPE="unterminated\nEND_TRANSFER\n'
        toks_q = self._lex_stream(raw_quote, [1])
        self.assertEqual(toks_q[0]["error_code"], LexErrorCode.UNCLOSED_QUOTE.value)
        self.assertEqual(toks_q[1]["kind"], LexTokenKind.END_MARKER.value)

        raw_eof_payload = b'PAYLOAD{valve="V-1"'
        toks_p = self._lex_stream(raw_eof_payload, [1])
        self.assertEqual(toks_p[-1]["error_code"], LexErrorCode.UNCLOSED_PAYLOAD.value)

    def test_thousands_separated_tonnage_parsing_and_rejection(self) -> None:
        self.assertEqual(parse_formatted_tonnage("1,250.50"), 1250.5)
        self.assertEqual(parse_formatted_tonnage("400"), 400.0)
        for bad in ("0", "-10.5", "1,25.00", "NaN", "inf", "abc"):
            with self.assertRaises(ValueError):
                parse_formatted_tonnage(bad)
