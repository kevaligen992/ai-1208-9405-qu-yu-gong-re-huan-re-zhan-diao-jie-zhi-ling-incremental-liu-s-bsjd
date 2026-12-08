"""Incremental UTF-8, BOM, and CRLF/LF boundary decoder."""

from district_heat_parser.multibyte_guard.contracts import (
    DecodeIssue,
    DecodeIssueCode,
    DecodedLine,
    DecoderConfig,
    DecoderStats,
    EolKind,
    LineFeedBatch,
)
from district_heat_parser.multibyte_guard.service import IncrementalUtf8LineDecoder

__all__ = [
    "DecodeIssue",
    "DecodeIssueCode",
    "DecodedLine",
    "DecoderConfig",
    "DecoderStats",
    "EolKind",
    "IncrementalUtf8LineDecoder",
    "LineFeedBatch",
]
