"""Data contracts for incremental UTF-8 and line boundary decoding."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class DecodeIssueCode(str, Enum):
    """Typed fault codes emitted during byte-to-line decoding."""

    INVALID_UTF8 = "ERR_INVALID_UTF8"
    TRUNCATED_UTF8_EOF = "ERR_TRUNCATED_UTF8_EOF"
    LINE_TOO_LONG = "ERR_LINE_TOO_LONG"
    NUL_BYTE_REJECTED = "ERR_NUL_BYTE"


class EolKind(str, Enum):
    """Line ending variant observed on wire."""

    LF = "LF"
    CRLF = "CRLF"
    CR = "CR"
    EOF = "EOF"


@dataclass(frozen=True)
class DecoderConfig:
    """Configuration limits for IncrementalUtf8LineDecoder."""

    max_line_bytes: int = 8192
    strip_leading_bom: bool = True
    reject_nul_bytes: bool = True

    def validate(self) -> None:
        if self.max_line_bytes < 64:
            raise ValueError("max_line_bytes must be >= 64")


@dataclass(frozen=True)
class DecodeIssue:
    """Diagnostic record emitted when byte stream contains invalid UTF-8 or overlong lines."""

    code: DecodeIssueCode
    detail: str
    byte_offset: int
    raw_hex: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "detail": self.detail,
            "byte_offset": self.byte_offset,
            "raw_hex": self.raw_hex,
        }


@dataclass(frozen=True)
class DecodedLine:
    """Single decoded UTF-8 line with boundary metadata."""

    text: str
    line_number: int
    byte_length: int
    eol_kind: EolKind
    truncated: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "text": self.text,
            "line_number": self.line_number,
            "byte_length": self.byte_length,
            "eol_kind": self.eol_kind.value,
            "truncated": self.truncated,
        }


@dataclass(frozen=True)
class LineFeedBatch:
    """Output produced from feeding a byte chunk or flushing EOF."""

    lines: tuple[DecodedLine, ...] = field(default_factory=tuple)
    issues: tuple[DecodeIssue, ...] = field(default_factory=tuple)
    bom_stripped: bool = False


@dataclass(frozen=True)
class DecoderStats:
    """Cumulative statistics for an IncrementalUtf8LineDecoder instance."""

    bytes_in: int
    lines_out: int
    issues_count: int
    bom_stripped: bool
    pending_utf8_bytes: int
    pending_line_bytes: int
    pending_cr: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "bytes_in": self.bytes_in,
            "lines_out": self.lines_out,
            "issues_count": self.issues_count,
            "bom_stripped": self.bom_stripped,
            "pending_utf8_bytes": self.pending_utf8_bytes,
            "pending_line_bytes": self.pending_line_bytes,
            "pending_cr": self.pending_cr,
        }
