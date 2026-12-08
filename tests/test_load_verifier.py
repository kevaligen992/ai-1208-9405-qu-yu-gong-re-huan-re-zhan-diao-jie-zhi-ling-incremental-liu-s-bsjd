"""Unit tests for load_verifier split equivalence, tracemalloc benchmark, and fuzz harness."""

from __future__ import annotations

import unittest

from district_heat_parser.load_verifier import (
    LoadVerifierService,
    SplitPattern,
    build_synthetic_stream,
    slice_bytes_by_pattern,
)


class TestLoadVerifier(unittest.TestCase):
    """Verify arbitrary-split invariance, bounded memory benchmark, and adversarial fuzzing."""

    def test_slice_bytes_by_pattern_preserves_exact_byte_stream(self) -> None:
        raw = build_synthetic_stream(6, include_bom=True, mixed_eol=True)
        for pattern in SplitPattern:
            chunks = slice_bytes_by_pattern(raw, pattern, seed=1234)
            self.assertEqual(b"".join(chunks), raw)
            if pattern == SplitPattern.ONE_BYTE:
                self.assertEqual(len(chunks), len(raw))

    def test_split_equivalence_across_whole_one_byte_burst_and_random(self) -> None:
        verifier = LoadVerifierService()
        report = verifier.verify_split_equivalence(seed=2026)
        self.assertTrue(report.all_equivalent)
        self.assertEqual(len(report.modes), 4)
        self.assertEqual(len(report.mismatched_patterns), 0)
        digests = {m.canonical_digest for m in report.modes}
        self.assertEqual(len(digests), 1)
        self.assertGreater(report.modes[0].command_count, 0)
        self.assertGreater(report.modes[0].telemetry_count, 0)

    def test_split_equivalence_with_embedded_faults_and_chinese_labels(self) -> None:
        raw = (
            b"\xef\xbb\xbf"
            + "event: telemetry\r\nid: t1\r\ndata: {\"station\": \"城北一号换热站\", \"seq\": 1, \"ts\": 100.0, \"supply_mpa\": 0.9, \"return_mpa\": 0.4, \"valve_pct\": 42.0, \"pump_hz\": 32.0}\r\n\r\n".encode("utf-8")
            + b"event: valve_cmd\nid: bad-1\ndata: {broken_json\n\n"
            + "event: valve_cmd\nid: c2\ndata: {\"station\": \"东区四号换热站\", \"seq\": 2, \"ts\": 105.0, \"limit_version\": \"v2026.winter.01\", \"mode\": \"AUTO\", \"supply_mpa\": 0.95, \"return_mpa\": 0.45, \"target_valve_pct\": 46.0, \"target_pump_hz\": 34.0}\n\n".encode("utf-8")
        )
        verifier = LoadVerifierService()
        report = verifier.verify_split_equivalence(raw_stream=raw, seed=99)
        self.assertTrue(report.all_equivalent)
        self.assertEqual(report.modes[0].fault_count, 1)
        self.assertEqual(report.modes[0].command_count, 1)

    def test_benchmark_reports_latency_quantiles_and_bounded_memory(self) -> None:
        verifier = LoadVerifierService()
        bench = verifier.run_benchmark(chunks=450, seed=2026)
        self.assertGreaterEqual(bench.chunks_processed, 300)
        self.assertGreater(bench.frames_parsed, 100)
        self.assertGreater(bench.throughput_chunks_per_sec, 0.0)
        self.assertLessEqual(bench.p50_chunk_us, bench.p95_chunk_us)
        self.assertLessEqual(bench.p95_chunk_us, bench.p99_chunk_us)
        self.assertTrue(bench.bounded_memory_ok)
        self.assertGreater(bench.peak_memory_bytes, 0)

    def test_fuzz_fault_harness_isolates_all_fault_classes(self) -> None:
        verifier = LoadVerifierService()
        fuzz = verifier.run_fuzz_harness(cases=24, seed=2026)
        self.assertEqual(fuzz.total_cases, 24)
        self.assertEqual(fuzz.passed_cases, 24)
        self.assertTrue(fuzz.split_equivalence_ok)
        self.assertGreaterEqual(fuzz.total_quarantined, 24)
        self.assertIn("ERR_OVERPRESSURE_LOCK", fuzz.error_code_counts)
        self.assertIn("ERR_MALFORMED_JSON", fuzz.error_code_counts)
        self.assertIn("ERR_STALE_LIMIT_VERSION", fuzz.error_code_counts)

    def test_fuzz_harness_is_deterministic_for_fixed_seed(self) -> None:
        verifier = LoadVerifierService()
        r1 = verifier.run_fuzz_harness(cases=16, seed=777)
        r2 = verifier.run_fuzz_harness(cases=16, seed=777)
        self.assertEqual(r1.error_code_counts, r2.error_code_counts)
        self.assertEqual(r1.total_quarantined, r2.total_quarantined)


if __name__ == "__main__":
    unittest.main()
