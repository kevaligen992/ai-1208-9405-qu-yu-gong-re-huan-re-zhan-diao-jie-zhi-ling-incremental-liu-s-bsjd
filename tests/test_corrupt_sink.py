"""Unit tests for corrupt_sink quarantine ring buffers and SSE resynchronization."""

from __future__ import annotations

import unittest

from district_heat_parser.corrupt_sink import (
    CorruptSinkService,
    FaultCode,
    FaultSeverity,
    SinkConfig,
)


class TestCorruptSink(unittest.TestCase):
    """Verify quarantine bounding, stale-version logging, and byte-level resync."""

    def test_record_fault_and_default_severities(self) -> None:
        sink = CorruptSinkService()
        e1 = sink.record_fault("hx-01", FaultCode.OVERPRESSURE_LOCK, "supply > 1.25", "raw1", "v1")
        e2 = sink.record_fault("hx-01", FaultCode.INVALID_UTF8, "bad byte", "raw2", "v1")
        e3 = sink.record_fault("hx-01", FaultCode.MALFORMED_JSON, "broken json", "raw3", "v1")

        self.assertEqual(e1.severity, FaultSeverity.LOCKOUT)
        self.assertEqual(e2.severity, FaultSeverity.WARN)
        self.assertEqual(e3.severity, FaultSeverity.ISOLATE)
        st = sink.stats("hx-01")
        self.assertEqual(st.total_recorded, 3)
        self.assertEqual(st.lockout_count, 1)

    def test_ring_buffer_bounds_memory_and_counts_evictions(self) -> None:
        sink = CorruptSinkService(SinkConfig(max_entries_per_station=10))
        for i in range(25):
            sink.record_fault("hx-01", FaultCode.MALFORMED_JSON, f"err-{i}", f"raw-{i}", "v1")
        entries = sink.list_entries("hx-01", limit=100)
        st = sink.stats("hx-01")
        self.assertEqual(len(entries), 10)
        self.assertEqual(st.total_recorded, 25)
        self.assertEqual(st.retained_in_memory, 10)
        self.assertEqual(st.evicted_count, 15)
        self.assertEqual(entries[-1].detail, "err-24")

    def test_stale_version_rejection_populates_metadata(self) -> None:
        sink = CorruptSinkService()
        entry = sink.record_stale_version_rejection(
            substation_id="hx-02",
            frame_limit_version="v2026.winter.01",
            active_limit_version="v2026.winter.02",
            active_revision=2,
            frame_id="cmd-9",
            seq=9,
            raw_excerpt="data: {...}",
        )
        self.assertEqual(entry.code, FaultCode.STALE_LIMIT_VERSION)
        self.assertEqual(entry.metadata["active_revision"], 2)
        self.assertEqual(entry.metadata["frame_limit_version"], "v2026.winter.01")

    def test_resync_sse_bytes_recovers_after_lf_or_crlf_boundary(self) -> None:
        sink = CorruptSinkService()
        damaged = b"event: bad\ndata: {broken\r\n\r\nevent: telemetry\ndata: {\"ok\": 1}\n\n"
        res = sink.resync_sse_bytes(damaged)
        self.assertTrue(res.resynced)
        self.assertGreater(res.discarded_bytes, 0)
        self.assertTrue(res.remaining_bytes.startswith(b"event: telemetry"))

    def test_resync_without_delimiter_discards_damaged_tail(self) -> None:
        sink = CorruptSinkService()
        res = sink.resync_sse_bytes(b"event: valve_cmd\ndata: truncated_no_blank")
        self.assertFalse(res.resynced)
        self.assertEqual(res.remaining_bytes, b"")
        self.assertGreater(res.discarded_bytes, 0)

    def test_multi_station_aggregation_and_clear(self) -> None:
        sink = CorruptSinkService()
        sink.record_fault("hx-01", FaultCode.RAMP_EXCEEDED, "ramp", "r1", "v1")
        sink.record_fault("hx-02", FaultCode.TRUNCATED_FRAME, "eof", "r2", "v1")
        global_stats = sink.stats()
        self.assertEqual(global_stats.total_recorded, 2)
        self.assertEqual(len(sink.list_entries(limit=10)), 2)

        sink.clear_station("hx-01")
        self.assertEqual(sink.stats("hx-01").total_recorded, 0)
        self.assertEqual(sink.stats().total_recorded, 1)


if __name__ == "__main__":
    unittest.main()
