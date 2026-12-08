"""Incremental byte-exact UTF-8, BOM, and CRLF/LF line boundary decoder."""

from __future__ import annotations

from district_heat_parser.multibyte_guard.contracts import (
    DecodeIssue,
    DecodeIssueCode,
    DecodedLine,
    DecoderConfig,
    DecoderStats,
    EolKind,
    LineFeedBatch,
)

_UTF8_BOM = b"\xef\xbb\xbf"


class IncrementalUtf8LineDecoder:
    """Split-invariant UTF-8 stream decoder with BOM strip and CRLF/LF normalization.

    Guarantees identical line output regardless of chunk boundaries (1-byte, random,
    burst, or whole-buffer), while isolating invalid UTF-8 sequences and overlong lines
    without losing synchronization on subsequent lines.
    """

    def __init__(self, config: DecoderConfig | None = None) -> None:
        self._config = config or DecoderConfig()
        self._config.validate()

        self._bytes_in = 0
        self._lines_out = 0
        self._issues_count = 0

        self._bom_checked = not self._config.strip_leading_bom
        self._bom_stripped = False
        self._bom_buf = bytearray()

        self._utf8_buf = bytearray()
        self._expected_utf8_len = 0

        self._line_chars: list[str] = []
        self._line_bytes = 0
        self._discarding_overlong = False
        self._pending_cr = False

    def feed(self, chunk: bytes) -> LineFeedBatch:
        """Feed arbitrary byte chunk and return completed lines plus decode issues."""
        if not chunk:
            return LineFeedBatch()

        lines: list[DecodedLine] = []
        issues: list[DecodeIssue] = []
        bom_stripped_now = False

        data = bytes(chunk)
        if not self._bom_checked:
            data, bom_stripped_now = self._consume_bom_prefix(data)
            if not data:
                self._bytes_in += len(chunk)
                return LineFeedBatch(lines=tuple(lines), issues=tuple(issues), bom_stripped=bom_stripped_now)

        base_offset = self._bytes_in
        self._bytes_in += len(chunk)

        for idx, byte_val in enumerate(data):
            abs_offset = base_offset + idx
            if self._config.reject_nul_bytes and byte_val == 0x00:
                self._issues_count += 1
                issues.append(
                    DecodeIssue(
                        code=DecodeIssueCode.NUL_BYTE_REJECTED,
                        detail="Rejected NUL byte in SSE text stream",
                        byte_offset=abs_offset,
                        raw_hex="00",
                    )
                )
                continue

            if self._expected_utf8_len == 0:
                if byte_val < 0x80:
                    self._consume_char(chr(byte_val), 1, abs_offset, lines, issues)
                else:
                    seq_len = self._leading_utf8_length(byte_val)
                    if seq_len == 0:
                        self._issues_count += 1
                        issues.append(
                            DecodeIssue(
                                code=DecodeIssueCode.INVALID_UTF8,
                                detail=f"Invalid UTF-8 leading byte 0x{byte_val:02x}",
                                byte_offset=abs_offset,
                                raw_hex=f"{byte_val:02x}",
                            )
                        )
                    else:
                        self._utf8_buf.clear()
                        self._utf8_buf.append(byte_val)
                        self._expected_utf8_len = seq_len
            else:
                if (byte_val & 0xC0) == 0x80:
                    self._utf8_buf.append(byte_val)
                    if len(self._utf8_buf) == self._expected_utf8_len:
                        raw_seq = bytes(self._utf8_buf)
                        self._utf8_buf.clear()
                        self._expected_utf8_len = 0
                        try:
                            char = raw_seq.decode("utf-8", errors="strict")
                        except UnicodeDecodeError:
                            self._issues_count += 1
                            issues.append(
                                DecodeIssue(
                                    code=DecodeIssueCode.INVALID_UTF8,
                                    detail="Overlong or surrogate UTF-8 sequence rejected",
                                    byte_offset=abs_offset,
                                    raw_hex=raw_seq.hex(),
                                )
                            )
                        else:
                            self._consume_char(char, len(raw_seq), abs_offset, lines, issues)
                else:
                    bad_hex = bytes(self._utf8_buf).hex()
                    self._utf8_buf.clear()
                    self._expected_utf8_len = 0
                    self._issues_count += 1
                    issues.append(
                        DecodeIssue(
                            code=DecodeIssueCode.INVALID_UTF8,
                            detail="Incomplete multi-byte UTF-8 sequence interrupted by non-continuation byte",
                            byte_offset=abs_offset,
                            raw_hex=bad_hex,
                        )
                    )
                    # Reprocess current byte immediately so valid ASCII/UTF-8 delimiters are never lost.
                    if byte_val < 0x80:
                        self._consume_char(chr(byte_val), 1, abs_offset, lines, issues)
                    else:
                        seq_len = self._leading_utf8_length(byte_val)
                        if seq_len > 0:
                            self._utf8_buf.append(byte_val)
                            self._expected_utf8_len = seq_len
                        else:
                            self._issues_count += 1
                            issues.append(
                                DecodeIssue(
                                    code=DecodeIssueCode.INVALID_UTF8,
                                    detail=f"Invalid UTF-8 byte 0x{byte_val:02x} following interrupted sequence",
                                    byte_offset=abs_offset,
                                    raw_hex=f"{byte_val:02x}",
                                )
                            )

        return LineFeedBatch(lines=tuple(lines), issues=tuple(issues), bom_stripped=bom_stripped_now)

    def flush(self) -> LineFeedBatch:
        """Flush buffered BOM/CR/UTF-8 bytes at EOF and emit any trailing partial line."""
        lines: list[DecodedLine] = []
        issues: list[DecodeIssue] = []

        if not self._bom_checked and self._bom_buf:
            leftover = bytes(self._bom_buf)
            self._bom_buf.clear()
            self._bom_checked = True
            res = self.feed(leftover)
            lines.extend(res.lines)
            issues.extend(res.issues)
        else:
            self._bom_checked = True

        if self._utf8_buf:
            bad_hex = bytes(self._utf8_buf).hex()
            self._utf8_buf.clear()
            self._expected_utf8_len = 0
            self._issues_count += 1
            issues.append(
                DecodeIssue(
                    code=DecodeIssueCode.TRUNCATED_UTF8_EOF,
                    detail="Stream ended mid multi-byte UTF-8 sequence",
                    byte_offset=self._bytes_in,
                    raw_hex=bad_hex,
                )
            )

        if self._pending_cr:
            self._pending_cr = False
            self._emit_current_line(EolKind.CR, lines)

        if self._line_chars or self._discarding_overlong:
            self._emit_current_line(EolKind.EOF, lines)

        return LineFeedBatch(lines=tuple(lines), issues=tuple(issues), bom_stripped=False)

    def stats(self) -> DecoderStats:
        """Return snapshot of cumulative decoder metrics."""
        return DecoderStats(
            bytes_in=self._bytes_in,
            lines_out=self._lines_out,
            issues_count=self._issues_count,
            bom_stripped=self._bom_stripped,
            pending_utf8_bytes=len(self._utf8_buf),
            pending_line_bytes=self._line_bytes,
            pending_cr=self._pending_cr,
        )

    def reset(self) -> None:
        """Reset decoder internal state for a fresh stream."""
        self._bytes_in = 0
        self._lines_out = 0
        self._issues_count = 0
        self._bom_checked = not self._config.strip_leading_bom
        self._bom_stripped = False
        self._bom_buf.clear()
        self._utf8_buf.clear()
        self._expected_utf8_len = 0
        self._line_chars.clear()
        self._line_bytes = 0
        self._discarding_overlong = False
        self._pending_cr = False

    def _consume_bom_prefix(self, data: bytes) -> tuple[bytes, bool]:
        idx = 0
        while idx < len(data) and not self._bom_checked:
            self._bom_buf.append(data[idx])
            idx += 1
            buf_len = len(self._bom_buf)
            if self._bom_buf != _UTF8_BOM[:buf_len]:
                self._bom_checked = True
                combined = bytes(self._bom_buf) + data[idx:]
                self._bom_buf.clear()
                return combined, False
            if buf_len == len(_UTF8_BOM):
                self._bom_checked = True
                self._bom_stripped = True
                self._bom_buf.clear()
                return data[idx:], True
        return b"", False

    def _consume_char(
        self,
        char: str,
        byte_width: int,
        abs_offset: int,
        lines: list[DecodedLine],
        issues: list[DecodeIssue],
    ) -> None:
        if self._pending_cr:
            self._pending_cr = False
            if char == "\n":
                self._emit_current_line(EolKind.CRLF, lines)
                return
            self._emit_current_line(EolKind.CR, lines)

        if char == "\r":
            self._pending_cr = True
            return

        if char == "\n":
            self._emit_current_line(EolKind.LF, lines)
            return

        if self._discarding_overlong:
            return

        if self._line_bytes + byte_width > self._config.max_line_bytes:
            self._discarding_overlong = True
            self._issues_count += 1
            issues.append(
                DecodeIssue(
                    code=DecodeIssueCode.LINE_TOO_LONG,
                    detail=f"Line exceeded max_line_bytes={self._config.max_line_bytes}",
                    byte_offset=abs_offset,
                    raw_hex="",
                )
            )
            return

        self._line_chars.append(char)
        self._line_bytes += byte_width

    def _emit_current_line(self, eol_kind: EolKind, lines: list[DecodedLine]) -> None:
        self._lines_out += 1
        text = "".join(self._line_chars)
        byte_len = self._line_bytes
        truncated = self._discarding_overlong
        self._line_chars.clear()
        self._line_bytes = 0
        self._discarding_overlong = False
        lines.append(
            DecodedLine(
                text=text,
                line_number=self._lines_out,
                byte_length=byte_len,
                eol_kind=eol_kind,
                truncated=truncated,
            )
        )

    @staticmethod
    def _leading_utf8_length(byte_val: int) -> int:
        if 0xC2 <= byte_val <= 0xDF:
            return 2
        if 0xE0 <= byte_val <= 0xEF:
            return 3
        if 0xF0 <= byte_val <= 0xF4:
            return 4
        return 0
