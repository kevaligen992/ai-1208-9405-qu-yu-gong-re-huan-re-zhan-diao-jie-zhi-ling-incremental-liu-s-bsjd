"""Unit tests for station_ingest bounded buffers and watermark backpressure."""

from __future__ import annotations

import unittest

from district_heat_parser.corrupt_sink import FaultCode
from district_heat_parser.station_ingest import (
    BackpressureState,
    IngestConfig,
    IngestError,
    StationIngestManager,
)


class TestStationIngest(unittest.TestCase):
    """Verify multi-station isolation, watermark hysteresis, and overflow rejection."""

    def test_open_and_feed_multiple_substations_isolated(self) -> None:
        mgr = StationIngestManager()
        mgr.open_station("hx-01", "城北一号")
        mgr.open_station("hx-02", "东区四号")

        b1 = mgr.feed_bytes("hx-01", "data: 城北\n".encode("utf-8"))
        b2 = mgr.feed_bytes("hx-02", "data: 东区\n".encode("utf-8"))
        self.assertEqual(b1.lines[0].text, "data: 城北")
        self.assertEqual(b2.lines[0].text, "data: 东区")
        self.assertEqual(len(mgr.list_metrics()), 2)

    def test_feed_unopened_station_raises_error(self) -> None:
        mgr = StationIngestManager()
        with self.assertRaises(IngestError):
            mgr.feed_bytes("hx-missing", b"data: x\n")

    def test_backpressure_hysteresis_transitions_on_queued_lines(self) -> None:
        cfg = IngestConfig(
            max_station_buffer_bytes=512,
            max_line_bytes=256,
            max_pending_lines=64,
            high_water_ratio=0.70,
            low_water_ratio=0.30,
            max_chunk_bytes=512,
        )
        mgr = StationIngestManager(cfg)
        mgr.open_station("hx-bp")

        # Queue ~400 bytes (> 70% of 512) without draining.
        line_payload = (b"data: " + b"x" * 74 + b"\n") * 5
        batch = mgr.feed_bytes("hx-bp", line_payload, drain_immediately=False)
        self.assertEqual(batch.backpressure, BackpressureState.BACKPRESSURE)
        self.assertEqual(mgr.metrics("hx-bp").pending_lines, 5)

        # Drain 1 line -> still above 30% low watermark -> remains BACKPRESSURE.
        mgr.drain_lines("hx-bp", max_lines=1)
        self.assertEqual(mgr.metrics("hx-bp").backpressure, BackpressureState.BACKPRESSURE)

        # Drain remaining lines -> drops below 30% -> returns to NORMAL.
        drained = mgr.drain_lines("hx-bp", max_lines=10)
        self.assertEqual(len(drained), 4)
        self.assertEqual(mgr.metrics("hx-bp").backpressure, BackpressureState.NORMAL)

    def test_buffer_overflow_truncates_and_emits_fault_notice(self) -> None:
        cfg = IngestConfig(
            max_station_buffer_bytes=512,
            max_line_bytes=256,
            max_pending_lines=16,
            max_chunk_bytes=512,
        )
        mgr = StationIngestManager(cfg)
        mgr.open_station("hx-ovf")

        oversize = b"data: " + (b"z" * 700)
        batch = mgr.feed_bytes("hx-ovf", oversize, drain_immediately=False)
        self.assertGreater(batch.rejected_bytes, 0)
        self.assertTrue(any(f.code == FaultCode.BUFFER_OVERFLOW for f in batch.faults))

    def test_flush_station_emits_trailing_partial_line_and_utf8_fault(self) -> None:
        mgr = StationIngestManager()
        mgr.open_station("hx-fl")
        mgr.feed_bytes("hx-fl", b"data: partial\xe5\x9f")
        flushed = mgr.flush_station("hx-fl")
        self.assertEqual(len(flushed.lines), 1)
        self.assertEqual(flushed.lines[0].text, "data: partial")
        self.assertTrue(any(f.code == FaultCode.INVALID_UTF8 for f in flushed.faults))

    def test_invalid_config_and_close_station(self) -> None:
        with self.assertRaises(IngestError):
            StationIngestManager(IngestConfig(max_station_buffer_bytes=100))
        mgr = StationIngestManager()
        mgr.open_station("hx-tmp")
        self.assertTrue(mgr.has_station("hx-tmp"))
        mgr.close_station("hx-tmp")
        self.assertFalse(mgr.has_station("hx-tmp"))


if __name__ == "__main__":
    unittest.main()
