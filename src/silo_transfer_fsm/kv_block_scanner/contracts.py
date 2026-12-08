"""Contracts for incremental KV directive and nested brace payload lexical scanning."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class LexTokenKind(str, Enum):
    BEGIN_MARKER = "BEGIN_MARKER"
    END_MARKER = "END_MARKER"
    KV_PAIR = "KV_PAIR"
    PAYLOAD_OPEN = "PAYLOAD_OPEN"
    PAYLOAD_BLOCK = "PAYLOAD_BLOCK"
    LEX_ERROR = "LEX_ERROR"


class LexErrorCode(str, Enum):
    UNCLOSED_QUOTE = "LEX_UNCLOSED_QUOTE"
    INVALID_ESCAPE = "LEX_INVALID_ESCAPE"
    NESTING_OVERFLOW = "LEX_NESTING_OVERFLOW"
    UNCLOSED_PAYLOAD = "LEX_UNCLOSED_PAYLOAD"
    UNBALANCED_BRACKET = "LEX_UNBALANCED_BRACKET"
    MALFORMED_LINE = "LEX_MALFORMED_LINE"
    MALFORMED_PAYLOAD = "LEX_MALFORMED_PAYLOAD"
    TOKEN_TOO_LONG = "LEX_TOKEN_TOO_LONG"
    TRAILING_GARBAGE = "LEX_TRAILING_GARBAGE"
    UNEXPECTED_BRACE = "LEX_UNEXPECTED_BRACE"


@dataclass(frozen=True, slots=True)
class LexToken:
    kind: LexTokenKind
    key: str = ""
    value: str = ""
    raw_value: str = ""
    quoted: bool = False
    payload: dict[str, Any] = field(default_factory=dict)
    nesting_depth: int = 0
    error_code: str = ""
    error_detail: str = ""
    start_byte: int = 0
    end_byte: int = 0
    start_char: int = 0
    end_char: int = 0

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "kind": self.kind.value,
            "start_byte": self.start_byte,
            "end_byte": self.end_byte,
            "start_char": self.start_char,
            "end_char": self.end_char,
        }
        if self.key:
            out["key"] = self.key
        if self.value or self.kind == LexTokenKind.KV_PAIR:
            out["value"] = self.value
            out["quoted"] = self.quoted
        if self.payload:
            out["payload"] = self.payload
            out["nesting_depth"] = self.nesting_depth
        if self.error_code:
            out["error_code"] = self.error_code
            out["error_detail"] = self.error_detail
        return out


@dataclass(frozen=True)
class LexerConfig:
    max_nesting_depth: int = 8
    max_token_length: int = 4096
    max_payload_chars: int = 32768
