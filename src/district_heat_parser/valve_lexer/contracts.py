"""Data contracts for incremental SSE field lexing and frame assembly."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class LexerIssueCode(str, Enum):
    """Typed diagnostic codes emitted during SSE frame scanning."""

    FRAME_TOO_LARGE = "LEX_FRAME_TOO_LARGE"
    TOO_MANY_LINES = "LEX_TOO_MANY_LINES"
    TRUNCATED_LINE = "LEX_TRUNCATED_LINE"
    TRUNCATED_FRAME_EOF = "LEX_TRUNCATED_FRAME_EOF"
    INVALID_RETRY_VALUE = "LEX_INVALID_RETRY_VALUE"


@dataclass(frozen=True)
class LexerConfig:
    """Bounds governing SSE frame accumulation."""

    max_event_lines: int = 64
    max_frame_data_bytes: int = 32768
    default_event_type: str = "valve_cmd"

    def validate(self) -> None:
        if self.max_event_lines < 4:
            raise ValueError("max_event_lines must be >= 4")
        if self.max_frame_data_bytes < 256:
            raise ValueError("max_frame_data_bytes must be >= 256")
        if not self.default_event_type:
            raise ValueError("default_event_type must be non-empty")


@dataclass(frozen=True)
class SseFrame:
    """Completed SSE frame delimited by a blank line on the wire."""

    frame_index: int
    event_type: str
    event_id: str
    has_explicit_id: bool
    data: str
    retry_ms: int | None
    line_count: int
    start_line: int
    end_line: int
    comments: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_index": self.frame_index,
            "event_type": self.event_type,
            "event_id": self.event_id,
            "has_explicit_id": self.has_explicit_id,
            "data": self.data,
            "retry_ms": self.retry_ms,
            "line_count": self.line_count,
            "start_line": self.start_line,
            "end_line": self.end_line,
            "comments": list(self.comments),
        }


@dataclass(frozen=True)
class LexerIssue:
    """Fault recorded when an SSE frame violates framing bounds or truncates at EOF."""

    code: LexerIssueCode
    detail: str
    line_number: int
    raw_excerpt: str = ""
    event_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "detail": self.detail,
            "line_number": self.line_number,
            "raw_excerpt": self.raw_excerpt,
            "event_id": self.event_id,
        }


@dataclass(frozen=True)
class SseScanResult:
    """Batch of completed SSE frames and lexer faults produced from input lines."""

    frames: tuple[SseFrame, ...] = field(default_factory=tuple)
    issues: tuple[LexerIssue, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class LexerStats:
    """Cumulative SSE lexer telemetry."""

    lines_consumed: int
    frames_emitted: int
    comments_seen: int
    issues_count: int
    in_flight_lines: int
    in_flight_data_bytes: int
    last_event_id: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "lines_consumed": self.lines_consumed,
            "frames_emitted": self.frames_emitted,
            "comments_seen": self.comments_seen,
            "issues_count": self.issues_count,
            "in_flight_lines": self.in_flight_lines,
            "in_flight_data_bytes": self.in_flight_data_bytes,
            "last_event_id": self.last_event_id,
        }
