"""Unit tests for multibyte_guard incremental UTF-8, BOM, and CRLF decoder."""

from __future__ import annotations

import unittest

from district_heat_parser.multibyte_guard import (
    DecodeIssueCode,
    DecoderConfig,
    EolKind,
    IncrementalUtf8LineDecoder,
)


class TestMultibyteGuard(unittest.TestCase):
    """Verify arbitrary-byte UTF-8 splitting, BOM strip, CRLF split, and error isolation."""

    def test_one_byte_split_chinese_labels_and_bom_strip(self) -> None:
        raw = b"\xef\xbb\xbf" + "event: valve_cmd\r\ndata: 城北一号换热站\n\n".encode("utf-8")
        dec = IncrementalUtf8LineDecoder()
        lines = []
        bom_hits = 0
        for i in range(len(raw)):
            batch = dec.feed(raw[i : i + 1])
            lines.extend(batch.lines)
            if batch.bom_stripped:
                bom_hits += 1
        flush = dec.flush()
        lines.extend(flush.lines)

        self.assertEqual(bom_hits, 1)
        self.assertEqual([ln.text for ln in lines], ["event: valve_cmd", "data: 城北一号换热站", ""])
        self.assertEqual(lines[0].eol_kind, EolKind.CRLF)
        self.assertEqual(lines[1].eol_kind, EolKind.LF)

    def test_crlf_split_across_chunk_boundary(self) -> None:
        dec = IncrementalUtf8LineDecoder()
        b1 = dec.feed(b"id: cmd-01\r")
        self.assertEqual(len(b1.lines), 0)
        b2 = dec.feed(b"\ndata: ok\r\n")
        self.assertEqual([ln.text for ln in b2.lines], ["id: cmd-01", "data: ok"])
        self.assertEqual(b2.lines[0].eol_kind, EolKind.CRLF)
        self.assertEqual(b2.lines[1].eol_kind, EolKind.CRLF)

    def test_invalid_utf8_isolated_without_corrupting_next_line(self) -> None:
        raw = b"data: \xe5\x9f\xffbroken\ndata: \xe4\xb8\x9c\xe5\x8c\xba\n"
        dec = IncrementalUtf8LineDecoder()
        batch = dec.feed(raw)
        self.assertGreaterEqual(len(batch.issues), 1)
        self.assertEqual(batch.issues[0].code, DecodeIssueCode.INVALID_UTF8)
        self.assertEqual(len(batch.lines), 2)
        self.assertEqual(batch.lines[1].text, "data: 东区")

    def test_truncated_utf8_at_eof_emits_issue(self) -> None:
        dec = IncrementalUtf8LineDecoder()
        dec.feed(b"data: \xe5\x9f")
        flush = dec.flush()
        self.assertEqual(len(flush.issues), 1)
        self.assertEqual(flush.issues[0].code, DecodeIssueCode.TRUNCATED_UTF8_EOF)
        self.assertEqual(len(flush.lines), 1)
        self.assertEqual(flush.lines[0].text, "data: ")

    def test_overlong_line_marked_truncated_and_next_line_recovers(self) -> None:
        dec = IncrementalUtf8LineDecoder(DecoderConfig(max_line_bytes=64))
        payload = b"data: " + (b"a" * 100) + b"\ndata: recovered\n"
        batch = dec.feed(payload)
        self.assertEqual(len(batch.issues), 1)
        self.assertEqual(batch.issues[0].code, DecodeIssueCode.LINE_TOO_LONG)
        self.assertEqual(len(batch.lines), 2)
        self.assertTrue(batch.lines[0].truncated)
        self.assertFalse(batch.lines[1].truncated)
        self.assertEqual(batch.lines[1].text, "data: recovered")

    def test_nul_byte_rejected_and_reset_clears_stats(self) -> None:
        dec = IncrementalUtf8LineDecoder()
        batch = dec.feed(b"id: a\x00b\n")
        self.assertEqual(len(batch.issues), 1)
        self.assertEqual(batch.issues[0].code, DecodeIssueCode.NUL_BYTE_REJECTED)
        self.assertEqual(batch.lines[0].text, "id: ab")
        self.assertEqual(dec.stats().lines_out, 1)
        dec.reset()
        self.assertEqual(dec.stats().lines_out, 0)
        self.assertEqual(dec.stats().bytes_in, 0)


if __name__ == "__main__":
    unittest.main()
