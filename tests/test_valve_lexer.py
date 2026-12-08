"""Unit tests for valve_lexer incremental SSE field scanner."""

from __future__ import annotations

import unittest

from district_heat_parser.multibyte_guard import DecodedLine, EolKind
from district_heat_parser.valve_lexer import (
    IncrementalSseLexer,
    LexerConfig,
    LexerIssueCode,
)


def _lines(*texts: str) -> list[DecodedLine]:
    return [
        DecodedLine(text=t, line_number=i + 1, byte_length=len(t.encode("utf-8")), eol_kind=EolKind.LF)
        for i, t in enumerate(texts)
    ]


class TestValveLexer(unittest.TestCase):
    """Verify multi-line SSE framing, comments, space stripping, bounds, and EOF truncation."""

    def test_multiline_data_and_comment_handling(self) -> None:
        lexer = IncrementalSseLexer()
        res = lexer.feed_lines(
            _lines(
                ": heartbeat-1",
                "event: valve_cmd",
                "id: cmd-001",
                "retry: 2500",
                "data: {\"a\": 1,",
                "data: \"b\": 2}",
                "",
            )
        )
        self.assertEqual(len(res.issues), 0)
        self.assertEqual(len(res.frames), 1)
        frame = res.frames[0]
        self.assertEqual(frame.event_type, "valve_cmd")
        self.assertEqual(frame.event_id, "cmd-001")
        self.assertEqual(frame.retry_ms, 2500)
        self.assertEqual(frame.data, "{\"a\": 1,\n\"b\": 2}")
        self.assertEqual(frame.comments, ("heartbeat-1",))

    def test_single_leading_space_stripping_after_colon(self) -> None:
        lexer = IncrementalSseLexer()
        res = lexer.feed_lines(
            _lines(
                "data:  two_spaces",
                "data:no_space",
                "",
            )
        )
        self.assertEqual(len(res.frames), 1)
        self.assertEqual(res.frames[0].data, " two_spaces\nno_space")
        self.assertEqual(res.frames[0].event_type, "valve_cmd")

    def test_last_event_id_persists_when_next_frame_omits_id(self) -> None:
        lexer = IncrementalSseLexer()
        res = lexer.feed_lines(
            _lines(
                "id: keep-77",
                "data: first",
                "",
                "event: telemetry",
                "data: second",
                "",
            )
        )
        self.assertEqual(len(res.frames), 2)
        self.assertTrue(res.frames[0].has_explicit_id)
        self.assertFalse(res.frames[1].has_explicit_id)
        self.assertEqual(res.frames[1].event_id, "keep-77")

    def test_unclosed_frame_at_eof_quarantined_not_emitted(self) -> None:
        lexer = IncrementalSseLexer()
        r1 = lexer.feed_lines(_lines("event: valve_cmd", "id: half-1", "data: {\"seq\": 1"))
        self.assertEqual(len(r1.frames), 0)
        self.assertTrue(lexer.has_pending_frame())

        eof = lexer.flush_eof()
        self.assertEqual(len(eof.frames), 0)
        self.assertEqual(len(eof.issues), 1)
        self.assertEqual(eof.issues[0].code, LexerIssueCode.TRUNCATED_FRAME_EOF)
        self.assertFalse(lexer.has_pending_frame())

    def test_frame_too_many_lines_poisoned_then_recovers_on_blank_line(self) -> None:
        lexer = IncrementalSseLexer(LexerConfig(max_event_lines=4))
        res = lexer.feed_lines(
            _lines(
                "event: valve_cmd",
                "data: l1",
                "data: l2",
                "data: l3",
                "data: l4_overflow",
                "",
                "event: telemetry",
                "data: recovered",
                "",
            )
        )
        self.assertEqual(len(res.issues), 1)
        self.assertEqual(res.issues[0].code, LexerIssueCode.TOO_MANY_LINES)
        self.assertEqual(len(res.frames), 1)
        self.assertEqual(res.frames[0].data, "recovered")

    def test_truncated_wire_line_and_invalid_retry_diagnostics(self) -> None:
        lexer = IncrementalSseLexer()
        bad_line = DecodedLine(
            text="data: partial",
            line_number=1,
            byte_length=13,
            eol_kind=EolKind.LF,
            truncated=True,
        )
        blank = DecodedLine(text="", line_number=2, byte_length=0, eol_kind=EolKind.LF)
        r1 = lexer.feed_lines([bad_line, blank])
        self.assertEqual(len(r1.frames), 0)
        self.assertEqual(r1.issues[0].code, LexerIssueCode.TRUNCATED_LINE)

        r2 = lexer.feed_lines(_lines("retry: abc", "data: ok", ""))
        self.assertEqual(len(r2.frames), 1)
        self.assertEqual(r2.issues[0].code, LexerIssueCode.INVALID_RETRY_VALUE)
        self.assertEqual(lexer.stats().frames_emitted, 1)


if __name__ == "__main__":
    unittest.main()
