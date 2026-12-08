"""Incremental SSE field scanner invariant to arbitrary byte/line segmentation."""

from __future__ import annotations

from typing import Iterable

from district_heat_parser.multibyte_guard.contracts import DecodedLine
from district_heat_parser.valve_lexer.contracts import (
    LexerConfig,
    LexerIssue,
    LexerIssueCode,
    LexerStats,
    SseFrame,
    SseScanResult,
)


class IncrementalSseLexer:
    """Scans decoded lines into bounded SSE frames delimited by blank lines.

    Follows WHATWG SSE field splitting rules:
    - Lines starting with ':' are comment/heartbeat lines.
    - 'field:value' splits on the first ':', stripping at most one leading ASCII space
      from value.
    - Multiple 'data:' lines within a frame are joined with '\\n'.
    - Blank line dispatches accumulated frame if at least one 'data:' field was seen.
    - Unterminated frames at EOF are never silently emitted as valid commands; they are
      quarantined via LexerIssueCode.TRUNCATED_FRAME_EOF.
    """

    def __init__(self, config: LexerConfig | None = None) -> None:
        self._config = config or LexerConfig()
        self._config.validate()

        self._lines_consumed = 0
        self._frames_emitted = 0
        self._comments_seen = 0
        self._issues_count = 0
        self._last_event_id = ""

        self._event_type: str = ""
        self._event_id: str = ""
        self._has_explicit_id: bool = False
        self._data_lines: list[str] = []
        self._data_bytes: int = 0
        self._retry_ms: int | None = None
        self._comments: list[str] = []
        self._frame_line_count: int = 0
        self._frame_start_line: int = 0
        self._poisoned: bool = False
        self._poison_emitted: bool = False

    def feed_lines(self, lines: Iterable[DecodedLine]) -> SseScanResult:
        """Consume a sequence of decoded lines and return completed frames plus issues."""
        frames: list[SseFrame] = []
        issues: list[LexerIssue] = []

        for line in lines:
            self._lines_consumed += 1
            text = line.text

            if text == "":
                self._dispatch_on_blank_line(line.line_number, frames)
                continue

            if self._frame_line_count == 0:
                self._frame_start_line = line.line_number
            self._frame_line_count += 1

            if line.truncated:
                self._mark_poisoned(
                    code=LexerIssueCode.TRUNCATED_LINE,
                    detail=f"Overlong truncated wire line at line {line.line_number}",
                    line_number=line.line_number,
                    raw_excerpt=text[:120],
                    issues=issues,
                )
                continue

            if self._poisoned:
                continue

            if self._frame_line_count > self._config.max_event_lines:
                self._mark_poisoned(
                    code=LexerIssueCode.TOO_MANY_LINES,
                    detail=f"SSE frame exceeded max_event_lines={self._config.max_event_lines}",
                    line_number=line.line_number,
                    raw_excerpt=text[:120],
                    issues=issues,
                )
                continue

            if text.startswith(":"):
                self._comments_seen += 1
                comment_body = text[1:].lstrip(" ")
                if len(self._comments) < 16:
                    self._comments.append(comment_body[:160])
                continue

            field_name, field_value = self._split_field(text)
            self._apply_field(field_name, field_value, line.line_number, issues)

        return SseScanResult(frames=tuple(frames), issues=tuple(issues))

    def flush_eof(self) -> SseScanResult:
        """Finalize stream at EOF, isolating any unclosed partial frame as truncated."""
        issues: list[LexerIssue] = []
        has_active_fields = bool(
            self._data_lines or self._event_type or self._has_explicit_id or self._retry_ms is not None
        )
        if has_active_fields and not self._poisoned:
            excerpt = "\n".join(self._data_lines)[:180] or f"event:{self._event_type}"
            self._issues_count += 1
            issues.append(
                LexerIssue(
                    code=LexerIssueCode.TRUNCATED_FRAME_EOF,
                    detail="Stream ended before blank-line SSE frame delimiter",
                    line_number=self._frame_start_line,
                    raw_excerpt=excerpt,
                    event_id=self._event_id or self._last_event_id,
                )
            )
        self._reset_current_frame()
        return SseScanResult(frames=(), issues=tuple(issues))

    def has_pending_frame(self) -> bool:
        """Return True if an unclosed SSE frame is currently buffered."""
        return bool(
            self._data_lines or self._event_type or self._has_explicit_id or self._poisoned
        )

    def stats(self) -> LexerStats:
        """Return snapshot of cumulative lexer counters."""
        return LexerStats(
            lines_consumed=self._lines_consumed,
            frames_emitted=self._frames_emitted,
            comments_seen=self._comments_seen,
            issues_count=self._issues_count,
            in_flight_lines=self._frame_line_count,
            in_flight_data_bytes=self._data_bytes,
            last_event_id=self._last_event_id,
        )

    def reset(self) -> None:
        """Reset all lexer state including last_event_id."""
        self._lines_consumed = 0
        self._frames_emitted = 0
        self._comments_seen = 0
        self._issues_count = 0
        self._last_event_id = ""
        self._reset_current_frame()

    def _apply_field(
        self,
        field_name: str,
        field_value: str,
        line_number: int,
        issues: list[LexerIssue],
    ) -> None:
        if field_name == "event":
            self._event_type = field_value.strip()
            return

        if field_name == "id":
            if "\x00" not in field_value:
                self._event_id = field_value.strip()
                self._has_explicit_id = True
            return

        if field_name == "data":
            added_bytes = len(field_value.encode("utf-8")) + (1 if self._data_lines else 0)
            if self._data_bytes + added_bytes > self._config.max_frame_data_bytes:
                self._mark_poisoned(
                    code=LexerIssueCode.FRAME_TOO_LARGE,
                    detail=f"Frame data payload exceeded max_frame_data_bytes={self._config.max_frame_data_bytes}",
                    line_number=line_number,
                    raw_excerpt=field_value[:120],
                    issues=issues,
                )
                return
            self._data_lines.append(field_value)
            self._data_bytes += added_bytes
            return

        if field_name == "retry":
            cleaned = field_value.strip()
            if cleaned.isdigit():
                self._retry_ms = int(cleaned)
            else:
                self._issues_count += 1
                issues.append(
                    LexerIssue(
                        code=LexerIssueCode.INVALID_RETRY_VALUE,
                        detail=f"Non-integer retry field '{cleaned}' ignored",
                        line_number=line_number,
                        raw_excerpt=cleaned[:64],
                        event_id=self._event_id,
                    )
                )
            return
        # Unknown SSE fields are ignored per specification without breaking framing.

    def _dispatch_on_blank_line(self, line_number: int, frames: list[SseFrame]) -> None:
        if self._poisoned:
            self._reset_current_frame()
            return

        if not self._data_lines:
            # Comment-only or empty-separator blocks do not emit frames.
            if self._has_explicit_id:
                self._last_event_id = self._event_id
            self._reset_current_frame()
            return

        if self._has_explicit_id:
            self._last_event_id = self._event_id
        resolved_id = self._event_id if self._has_explicit_id else self._last_event_id
        resolved_event = self._event_type or self._config.default_event_type

        self._frames_emitted += 1
        frame = SseFrame(
            frame_index=self._frames_emitted,
            event_type=resolved_event,
            event_id=resolved_id,
            has_explicit_id=self._has_explicit_id,
            data="\n".join(self._data_lines),
            retry_ms=self._retry_ms,
            line_count=self._frame_line_count,
            start_line=self._frame_start_line,
            end_line=line_number,
            comments=tuple(self._comments),
        )
        frames.append(frame)
        self._reset_current_frame()

    def _mark_poisoned(
        self,
        code: LexerIssueCode,
        detail: str,
        line_number: int,
        raw_excerpt: str,
        issues: list[LexerIssue],
    ) -> None:
        self._poisoned = True
        if not self._poison_emitted:
            self._poison_emitted = True
            self._issues_count += 1
            issues.append(
                LexerIssue(
                    code=code,
                    detail=detail,
                    line_number=line_number,
                    raw_excerpt=raw_excerpt,
                    event_id=self._event_id or self._last_event_id,
                )
            )

    def _reset_current_frame(self) -> None:
        self._event_type = ""
        self._event_id = ""
        self._has_explicit_id = False
        self._data_lines.clear()
        self._data_bytes = 0
        self._retry_ms = None
        self._comments.clear()
        self._frame_line_count = 0
        self._frame_start_line = 0
        self._poisoned = False
        self._poison_emitted = False

    @staticmethod
    def _split_field(line: str) -> tuple[str, str]:
        colon_idx = line.find(":")
        if colon_idx == -1:
            return line.strip(), ""
        name = line[:colon_idx]
        value = line[colon_idx + 1 :]
        if value.startswith(" "):
            value = value[1:]
        return name, value
