"""Character-by-character incremental lexer for segmented KV and nested PAYLOAD{...} streams."""

from __future__ import annotations

import math
import re
from enum import Enum
from typing import Any

from silo_transfer_fsm.kv_block_scanner.contracts import (
    LexErrorCode,
    LexerConfig,
    LexToken,
    LexTokenKind,
)
from silo_transfer_fsm.utf8_grain_decoder.contracts import DecodedCharSpan, DecodedSegment

_THOUSANDS_RE = re.compile(r"^[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?$")
_PLAIN_NUM_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?$")
_IDENT_CHAR_RE = re.compile(r"[A-Za-z0-9_.\-]")


class _LexState(str, Enum):
    LINE_START = "LINE_START"
    IN_COMMENT = "IN_COMMENT"
    KEY_OR_MARKER = "KEY_OR_MARKER"
    VALUE_START = "VALUE_START"
    VALUE_UNQUOTED = "VALUE_UNQUOTED"
    VALUE_QUOTED = "VALUE_QUOTED"
    VALUE_ESCAPE = "VALUE_ESCAPE"
    VALUE_UNICODE = "VALUE_UNICODE"
    AFTER_QUOTED = "AFTER_QUOTED"
    IN_PAYLOAD = "IN_PAYLOAD"
    PAYLOAD_STRING = "PAYLOAD_STRING"
    PAYLOAD_ESCAPE = "PAYLOAD_ESCAPE"
    PAYLOAD_UNICODE = "PAYLOAD_UNICODE"
    SKIP_LINE = "SKIP_LINE"


_PAYLOAD_STATES = frozenset(
    {
        _LexState.IN_PAYLOAD,
        _LexState.PAYLOAD_STRING,
        _LexState.PAYLOAD_ESCAPE,
        _LexState.PAYLOAD_UNICODE,
    }
)


def parse_formatted_tonnage(raw_value: str) -> float:
    """Parse optional thousands-separated decimal tonnage (e.g. '1,250.50') strictly."""
    cleaned = raw_value.strip()
    if not cleaned or not _THOUSANDS_RE.match(cleaned):
        raise ValueError(f"Invalid numeric tonnage format: '{raw_value}'")
    value = float(cleaned.replace(",", ""))
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"Tonnage must be a positive finite number: '{raw_value}'")
    return round(value, 4)


class _PayloadObjectParser:
    """Recursive-descent parser for PAYLOAD{key=val, nested={...}, arr=[...]} blocks."""

    def __init__(self, text: str, max_depth: int) -> None:
        self._text = text
        self._n = len(text)
        self._i = 0
        self._max_depth = max_depth

    def parse(self) -> dict[str, Any]:
        self._skip_ws()
        obj = self._parse_object(depth=1)
        self._skip_ws()
        if self._i != self._n:
            raise ValueError(f"Unexpected trailing character at offset {self._i}")
        return obj

    def _skip_ws(self) -> None:
        while self._i < self._n and self._text[self._i] in " \t\r\n":
            self._i += 1

    def _parse_object(self, depth: int) -> dict[str, Any]:
        if depth > self._max_depth:
            raise ValueError(f"Nesting depth {depth} exceeds limit {self._max_depth}")
        self._expect("{")
        result: dict[str, Any] = {}
        self._skip_ws()
        if self._peek() == "}":
            self._i += 1
            return result
        while True:
            self._skip_ws()
            key = self._parse_key()
            self._skip_ws()
            if self._peek() in ("=", ":"):
                self._i += 1
            else:
                raise ValueError(f"Expected '=' or ':' after payload key '{key}'")
            self._skip_ws()
            result[key] = self._parse_value(depth, in_array=False)
            self._skip_ws()
            nxt = self._peek()
            if nxt in (",", ";"):
                self._i += 1
                self._skip_ws()
                if self._peek() == "}":
                    self._i += 1
                    return result
                continue
            if nxt == "}":
                self._i += 1
                return result
            raise ValueError(f"Expected ',' or '}}' in payload object at offset {self._i}")

    def _parse_array(self, depth: int) -> list[Any]:
        if depth > self._max_depth:
            raise ValueError(f"Nesting depth {depth} exceeds limit {self._max_depth}")
        self._expect("[")
        items: list[Any] = []
        self._skip_ws()
        if self._peek() == "]":
            self._i += 1
            return items
        while True:
            self._skip_ws()
            items.append(self._parse_value(depth, in_array=True))
            self._skip_ws()
            nxt = self._peek()
            if nxt == ",":
                self._i += 1
                self._skip_ws()
                if self._peek() == "]":
                    self._i += 1
                    return items
                continue
            if nxt == "]":
                self._i += 1
                return items
            raise ValueError(f"Expected ',' or ']' in payload array at offset {self._i}")

    def _parse_value(self, depth: int, *, in_array: bool = False) -> Any:
        ch = self._peek()
        if ch == "{":
            return self._parse_object(depth + 1)
        if ch == "[":
            return self._parse_array(depth + 1)
        if ch == '"':
            return self._parse_string()
        start = self._i
        while self._i < self._n:
            cur = self._text[self._i]
            if cur == "," and not in_array and self._is_thousands_comma(start, self._i):
                self._i += 1
                continue
            if cur in ",;]}\r\n":
                break
            self._i += 1
        token = self._text[start : self._i].strip()
        if not token:
            raise ValueError(f"Empty payload value at offset {start}")
        low = token.lower()
        if low == "true":
            return True
        if low == "false":
            return False
        if low == "null":
            return None
        if _THOUSANDS_RE.match(token) or _PLAIN_NUM_RE.match(token):
            num_text = token.replace(",", "")
            return float(num_text) if "." in num_text else int(num_text)
        return token

    def _is_thousands_comma(self, start: int, comma_pos: int) -> bool:
        prefix = self._text[start:comma_pos].strip()
        if not re.match(r"^[+-]?(?:\d{1,3}(?:,\d{3})*)$", prefix):
            return False
        after = self._text[comma_pos + 1 : comma_pos + 4]
        if len(after) < 3 or not after.isdigit():
            return False
        nxt_idx = comma_pos + 4
        if nxt_idx < self._n and (self._text[nxt_idx].isdigit() or self._text[nxt_idx] in ("=", ":")):
            return False
        return True

    def _parse_key(self) -> str:
        if self._peek() == '"':
            return self._parse_string()
        start = self._i
        while self._i < self._n and _IDENT_CHAR_RE.match(self._text[self._i]):
            self._i += 1
        key = self._text[start : self._i]
        if not key:
            raise ValueError(f"Expected identifier key at offset {start}")
        return key

    def _parse_string(self) -> str:
        self._expect('"')
        out: list[str] = []
        while self._i < self._n:
            ch = self._text[self._i]
            self._i += 1
            if ch == '"':
                return "".join(out)
            if ch == "\\":
                if self._i >= self._n:
                    raise ValueError("Unterminated escape in payload string")
                esc = self._text[self._i]
                self._i += 1
                if esc in ('"', "\\", "/"):
                    out.append(esc)
                elif esc == "n":
                    out.append("\n")
                elif esc == "r":
                    out.append("\r")
                elif esc == "t":
                    out.append("\t")
                elif esc == "u":
                    hex_part = self._text[self._i : self._i + 4]
                    if len(hex_part) < 4:
                        raise ValueError("Short unicode escape in payload string")
                    code = int(hex_part, 16)
                    if 0xD800 <= code <= 0xDFFF:
                        raise ValueError("Surrogate codepoint in payload escape")
                    out.append(chr(code))
                    self._i += 4
                else:
                    raise ValueError(f"Unsupported escape '\\{esc}' in payload string")
            else:
                out.append(ch)
        raise ValueError("Unterminated payload string literal")

    def _peek(self) -> str:
        return self._text[self._i] if self._i < self._n else ""

    def _expect(self, expected: str) -> None:
        if self._peek() != expected:
            raise ValueError(f"Expected '{expected}' at offset {self._i}")
        self._i += 1


class IncrementalKvBlockScanner:
    """Chunk-invariant character-by-character lexer emitting markers, KV pairs, and payloads."""

    def __init__(self, config: LexerConfig | None = None) -> None:
        self._cfg = config or LexerConfig()
        self._state = _LexState.LINE_START
        self._last_was_cr = False
        self._ident_buf: list[str] = []
        self._current_key = ""
        self._val_buf: list[str] = []
        self._raw_buf: list[str] = []
        self._unicode_hex: list[str] = []
        self._payload_buf: list[str] = []
        self._brace_depth = 0
        self._bracket_depth = 0
        self._max_depth_seen = 0
        self._tok_start_byte = 0
        self._tok_start_char = 0
        self._last_byte_end = 0
        self._last_char_end = 0

    def reset(self) -> None:
        self._state = _LexState.LINE_START
        self._last_was_cr = False
        self._ident_buf.clear()
        self._current_key = ""
        self._val_buf.clear()
        self._raw_buf.clear()
        self._unicode_hex.clear()
        self._payload_buf.clear()
        self._brace_depth = 0
        self._bracket_depth = 0
        self._max_depth_seen = 0

    def feed_segment(self, segment: DecodedSegment) -> list[LexToken]:
        tokens: list[LexToken] = []
        step_span = self._step_span
        for span in segment.spans:
            step_span(span, tokens)
        return tokens

    def finish(self) -> list[LexToken]:
        tokens: list[LexToken] = []
        end_b = self._last_byte_end
        end_c = self._last_char_end
        st = self._state
        if st == _LexState.KEY_OR_MARKER:
            self._flush_key_or_marker(end_b, end_c, tokens)
        elif st in (_LexState.VALUE_START, _LexState.VALUE_UNQUOTED):
            self._emit_kv(quoted=False, end_b=end_b, end_c=end_c, tokens=tokens)
        elif st == _LexState.AFTER_QUOTED:
            self._emit_kv(quoted=True, end_b=end_b, end_c=end_c, tokens=tokens)
        elif st in (_LexState.VALUE_QUOTED, _LexState.VALUE_ESCAPE, _LexState.VALUE_UNICODE):
            tokens.append(self._make_error(LexErrorCode.UNCLOSED_QUOTE, "Unterminated quoted value at EOF", end_b, end_c))
        elif st in (_LexState.IN_PAYLOAD, _LexState.PAYLOAD_STRING, _LexState.PAYLOAD_ESCAPE, _LexState.PAYLOAD_UNICODE):
            tokens.append(
                self._make_error(LexErrorCode.UNCLOSED_PAYLOAD, "Unterminated PAYLOAD{...} block at EOF", end_b, end_c)
            )
        self.reset()
        return tokens

    def _step_span(self, span: DecodedCharSpan, tokens: list[LexToken]) -> None:
        ch = span.char
        self._last_byte_end = span.byte_end
        self._last_char_end = span.char_offset + 1

        if self._last_was_cr:
            self._last_was_cr = False
            if ch == "\n":
                return
        if ch == "\r":
            self._last_was_cr = True
            ch = "\n"

        st = self._state
        # Fast dispatch for the nested PAYLOAD state family: these characters otherwise
        # traverse every KV state branch before reaching the payload handler.
        if st in _PAYLOAD_STATES:
            self._step_payload_char(ch, span, tokens)
            return
        if st == _LexState.LINE_START:
            if ch in (" ", "\t", "\n"):
                return
            if ch == "#":
                self._state = _LexState.IN_COMMENT
                return
            self._tok_start_byte = span.byte_start
            self._tok_start_char = span.char_offset
            self._ident_buf = [ch]
            self._state = _LexState.KEY_OR_MARKER
            return

        if st == _LexState.IN_COMMENT or st == _LexState.SKIP_LINE:
            if ch == "\n":
                self._state = _LexState.LINE_START
            return

        if st == _LexState.KEY_OR_MARKER:
            if ch == "=":
                key = "".join(self._ident_buf).strip()
                self._ident_buf.clear()
                if not key:
                    tokens.append(self._make_error(LexErrorCode.MALFORMED_LINE, "Empty key before '='", span.byte_end, span.char_offset + 1))
                    self._state = _LexState.SKIP_LINE
                    return
                self._current_key = key.upper()
                self._val_buf.clear()
                self._raw_buf.clear()
                self._state = _LexState.VALUE_START
                return
            if ch == "{":
                word = "".join(self._ident_buf).strip().upper()
                self._ident_buf.clear()
                if word == "PAYLOAD":
                    tokens.append(
                        LexToken(
                            kind=LexTokenKind.PAYLOAD_OPEN,
                            key="PAYLOAD",
                            start_byte=self._tok_start_byte,
                            end_byte=span.byte_end,
                            start_char=self._tok_start_char,
                            end_char=span.char_offset + 1,
                        )
                    )
                    self._payload_buf = ["{"]
                    self._brace_depth = 1
                    self._bracket_depth = 0
                    self._max_depth_seen = 1
                    self._state = _LexState.IN_PAYLOAD
                else:
                    tokens.append(
                        self._make_error(
                            LexErrorCode.UNEXPECTED_BRACE,
                            f"Unexpected '{{' after identifier '{word}'",
                            span.byte_end,
                            span.char_offset + 1,
                        )
                    )
                    self._state = _LexState.SKIP_LINE
                return
            if ch == "\n":
                self._flush_key_or_marker(span.byte_start, span.char_offset, tokens)
                self._state = _LexState.LINE_START
                return
            self._ident_buf.append(ch)
            if len(self._ident_buf) > self._cfg.max_token_length:
                self._ident_buf.clear()
                tokens.append(self._make_error(LexErrorCode.TOKEN_TOO_LONG, "Key token exceeded length cap", span.byte_end, span.char_offset + 1))
                self._state = _LexState.SKIP_LINE
            return

        if st == _LexState.VALUE_START:
            if ch in (" ", "\t"):
                return
            if ch == "\n":
                self._emit_kv(quoted=False, end_b=span.byte_start, end_c=span.char_offset, tokens=tokens)
                self._state = _LexState.LINE_START
                return
            if ch == '"':
                self._val_buf = []
                self._raw_buf = ['"']
                self._state = _LexState.VALUE_QUOTED
                return
            self._val_buf = [ch]
            self._raw_buf = [ch]
            self._state = _LexState.VALUE_UNQUOTED
            return

        if st == _LexState.VALUE_UNQUOTED:
            if ch == "\n":
                self._emit_kv(quoted=False, end_b=span.byte_start, end_c=span.char_offset, tokens=tokens)
                self._state = _LexState.LINE_START
                return
            self._val_buf.append(ch)
            self._raw_buf.append(ch)
            if len(self._val_buf) > self._cfg.max_token_length:
                self._val_buf.clear()
                tokens.append(self._make_error(LexErrorCode.TOKEN_TOO_LONG, "Value token exceeded length cap", span.byte_end, span.char_offset + 1))
                self._state = _LexState.SKIP_LINE
            return

        if st == _LexState.VALUE_QUOTED:
            if ch == "\\":
                self._raw_buf.append(ch)
                self._state = _LexState.VALUE_ESCAPE
                return
            if ch == '"':
                self._raw_buf.append(ch)
                self._state = _LexState.AFTER_QUOTED
                return
            if ch == "\n":
                tokens.append(self._make_error(LexErrorCode.UNCLOSED_QUOTE, "Newline inside quoted KV string", span.byte_start, span.char_offset))
                self._val_buf.clear()
                self._state = _LexState.LINE_START
                return
            self._val_buf.append(ch)
            self._raw_buf.append(ch)
            if len(self._val_buf) > self._cfg.max_token_length:
                self._val_buf.clear()
                tokens.append(self._make_error(LexErrorCode.TOKEN_TOO_LONG, "Quoted value exceeded length cap", span.byte_end, span.char_offset + 1))
                self._state = _LexState.SKIP_LINE
            return

        if st == _LexState.VALUE_ESCAPE:
            self._raw_buf.append(ch)
            if ch in ('"', "\\", "/"):
                self._val_buf.append(ch)
                self._state = _LexState.VALUE_QUOTED
            elif ch == "n":
                self._val_buf.append("\n")
                self._state = _LexState.VALUE_QUOTED
            elif ch == "r":
                self._val_buf.append("\r")
                self._state = _LexState.VALUE_QUOTED
            elif ch == "t":
                self._val_buf.append("\t")
                self._state = _LexState.VALUE_QUOTED
            elif ch == "u":
                self._unicode_hex = []
                self._state = _LexState.VALUE_UNICODE
            elif ch == "\n":
                tokens.append(self._make_error(LexErrorCode.UNCLOSED_QUOTE, "Unclosed quote after backslash", span.byte_start, span.char_offset))
                self._state = _LexState.LINE_START
            else:
                tokens.append(self._make_error(LexErrorCode.INVALID_ESCAPE, f"Unknown escape sequence '\\{ch}'", span.byte_end, span.char_offset + 1))
                self._state = _LexState.SKIP_LINE
            return

        if st == _LexState.VALUE_UNICODE:
            if ch in "0123456789abcdefABCDEF":
                self._unicode_hex.append(ch)
                self._raw_buf.append(ch)
                if len(self._unicode_hex) == 4:
                    code = int("".join(self._unicode_hex), 16)
                    self._unicode_hex.clear()
                    if 0xD800 <= code <= 0xDFFF:
                        tokens.append(self._make_error(LexErrorCode.INVALID_ESCAPE, "Surrogate unicode escape rejected", span.byte_end, span.char_offset + 1))
                        self._state = _LexState.SKIP_LINE
                    else:
                        self._val_buf.append(chr(code))
                        self._state = _LexState.VALUE_QUOTED
                return
            tokens.append(self._make_error(LexErrorCode.INVALID_ESCAPE, "Invalid hex digit in \\uXXXX escape", span.byte_end, span.char_offset + 1))
            self._state = _LexState.LINE_START if ch == "\n" else _LexState.SKIP_LINE
            return

        if st == _LexState.AFTER_QUOTED:
            if ch in (" ", "\t"):
                return
            if ch == "\n":
                self._emit_kv(quoted=True, end_b=span.byte_start, end_c=span.char_offset, tokens=tokens)
                self._state = _LexState.LINE_START
                return
            if ch == "#":
                self._emit_kv(quoted=True, end_b=span.byte_start, end_c=span.char_offset, tokens=tokens)
                self._state = _LexState.IN_COMMENT
                return
            tokens.append(self._make_error(LexErrorCode.TRAILING_GARBAGE, f"Trailing character '{ch}' after quoted value", span.byte_end, span.char_offset + 1))
            self._state = _LexState.SKIP_LINE
            return

        self._step_payload_char(ch, span, tokens)

    def _step_payload_char(self, ch: str, span: DecodedCharSpan, tokens: list[LexToken]) -> None:
        self._payload_buf.append(ch)
        if len(self._payload_buf) > self._cfg.max_payload_chars:
            self._clear_payload()
            tokens.append(self._make_error(LexErrorCode.TOKEN_TOO_LONG, "PAYLOAD block exceeded size cap", span.byte_end, span.char_offset + 1))
            self._state = _LexState.SKIP_LINE
            return

        st = self._state
        if st == _LexState.PAYLOAD_STRING:
            if ch == "\\":
                self._state = _LexState.PAYLOAD_ESCAPE
            elif ch == '"':
                self._state = _LexState.IN_PAYLOAD
            elif ch == "\n":
                self._clear_payload()
                tokens.append(self._make_error(LexErrorCode.UNCLOSED_QUOTE, "Newline inside PAYLOAD string", span.byte_start, span.char_offset))
                self._state = _LexState.LINE_START
            return

        if st == _LexState.PAYLOAD_ESCAPE:
            if ch == "u":
                self._unicode_hex = []
                self._state = _LexState.PAYLOAD_UNICODE
            elif ch in ('"', "\\", "/", "n", "r", "t"):
                self._state = _LexState.PAYLOAD_STRING
            else:
                self._clear_payload()
                tokens.append(self._make_error(LexErrorCode.INVALID_ESCAPE, f"Invalid escape '\\{ch}' in PAYLOAD", span.byte_end, span.char_offset + 1))
                self._state = _LexState.LINE_START if ch == "\n" else _LexState.SKIP_LINE
            return

        if st == _LexState.PAYLOAD_UNICODE:
            if ch in "0123456789abcdefABCDEF":
                self._unicode_hex.append(ch)
                if len(self._unicode_hex) == 4:
                    self._unicode_hex.clear()
                    self._state = _LexState.PAYLOAD_STRING
                return
            self._clear_payload()
            tokens.append(self._make_error(LexErrorCode.INVALID_ESCAPE, "Invalid \\uXXXX escape in PAYLOAD", span.byte_end, span.char_offset + 1))
            self._state = _LexState.LINE_START if ch == "\n" else _LexState.SKIP_LINE
            return

        if ch == '"':
            self._state = _LexState.PAYLOAD_STRING
            return
        if ch == "{":
            self._brace_depth += 1
            total_depth = self._brace_depth + self._bracket_depth
            if total_depth > self._max_depth_seen:
                self._max_depth_seen = total_depth
            if total_depth > self._cfg.max_nesting_depth:
                self._clear_payload()
                tokens.append(
                    self._make_error(
                        LexErrorCode.NESTING_OVERFLOW,
                        f"PAYLOAD nesting depth {total_depth} exceeds max {self._cfg.max_nesting_depth}",
                        span.byte_end,
                        span.char_offset + 1,
                    )
                )
                self._state = _LexState.SKIP_LINE
            return
        if ch == "[":
            self._bracket_depth += 1
            total_depth = self._brace_depth + self._bracket_depth
            if total_depth > self._max_depth_seen:
                self._max_depth_seen = total_depth
            if total_depth > self._cfg.max_nesting_depth:
                self._clear_payload()
                tokens.append(
                    self._make_error(
                        LexErrorCode.NESTING_OVERFLOW,
                        f"PAYLOAD nesting depth {total_depth} exceeds max {self._cfg.max_nesting_depth}",
                        span.byte_end,
                        span.char_offset + 1,
                    )
                )
                self._state = _LexState.SKIP_LINE
            return
        if ch == "]":
            if self._bracket_depth <= 0:
                self._clear_payload()
                tokens.append(self._make_error(LexErrorCode.UNBALANCED_BRACKET, "Unmatched ']' in PAYLOAD", span.byte_end, span.char_offset + 1))
                self._state = _LexState.SKIP_LINE
                return
            self._bracket_depth -= 1
            return
        if ch == "}":
            self._brace_depth -= 1
            if self._brace_depth == 0:
                if self._bracket_depth != 0:
                    self._clear_payload()
                    tokens.append(self._make_error(LexErrorCode.UNBALANCED_BRACKET, "Unclosed '[' before '}' in PAYLOAD", span.byte_end, span.char_offset + 1))
                    self._state = _LexState.LINE_START
                    return
                raw_payload = "".join(self._payload_buf)
                depth_seen = self._max_depth_seen
                self._clear_payload()
                self._state = _LexState.LINE_START
                try:
                    parsed = _PayloadObjectParser(raw_payload, self._cfg.max_nesting_depth).parse()
                except ValueError as exc:
                    tokens.append(
                        self._make_error(LexErrorCode.MALFORMED_PAYLOAD, str(exc), span.byte_end, span.char_offset + 1)
                    )
                    return
                tokens.append(
                    LexToken(
                        kind=LexTokenKind.PAYLOAD_BLOCK,
                        key="PAYLOAD",
                        raw_value=raw_payload,
                        payload=parsed,
                        nesting_depth=depth_seen,
                        start_byte=self._tok_start_byte,
                        end_byte=span.byte_end,
                        start_char=self._tok_start_char,
                        end_char=span.char_offset + 1,
                    )
                )

    def _clear_payload(self) -> None:
        self._payload_buf.clear()
        self._brace_depth = 0
        self._bracket_depth = 0
        self._max_depth_seen = 0

    def _flush_key_or_marker(self, end_b: int, end_c: int, tokens: list[LexToken]) -> None:
        word = "".join(self._ident_buf).strip()
        self._ident_buf.clear()
        if not word:
            return
        upper = word.upper()
        if upper == "BEGIN_TRANSFER":
            tokens.append(
                LexToken(
                    kind=LexTokenKind.BEGIN_MARKER,
                    value=upper,
                    raw_value=word,
                    start_byte=self._tok_start_byte,
                    end_byte=end_b,
                    start_char=self._tok_start_char,
                    end_char=end_c,
                )
            )
        elif upper == "END_TRANSFER":
            tokens.append(
                LexToken(
                    kind=LexTokenKind.END_MARKER,
                    value=upper,
                    raw_value=word,
                    start_byte=self._tok_start_byte,
                    end_byte=end_b,
                    start_char=self._tok_start_char,
                    end_char=end_c,
                )
            )
        else:
            tokens.append(
                self._make_error(
                    LexErrorCode.MALFORMED_LINE,
                    f"Malformed directive line without '=': '{word[:48]}'",
                    end_b,
                    end_c,
                )
            )

    def _emit_kv(self, *, quoted: bool, end_b: int, end_c: int, tokens: list[LexToken]) -> None:
        raw_val = "".join(self._raw_buf)
        val = "".join(self._val_buf)
        if not quoted:
            val = val.strip()
            raw_val = raw_val.strip()
        tokens.append(
            LexToken(
                kind=LexTokenKind.KV_PAIR,
                key=self._current_key,
                value=val,
                raw_value=raw_val,
                quoted=quoted,
                start_byte=self._tok_start_byte,
                end_byte=end_b,
                start_char=self._tok_start_char,
                end_char=end_c,
            )
        )
        self._current_key = ""
        self._val_buf.clear()
        self._raw_buf.clear()

    def _make_error(self, code: LexErrorCode, detail: str, end_b: int, end_c: int) -> LexToken:
        return LexToken(
            kind=LexTokenKind.LEX_ERROR,
            error_code=code.value,
            error_detail=detail,
            start_byte=self._tok_start_byte,
            end_byte=end_b,
            start_char=self._tok_start_char,
            end_char=end_c,
        )
