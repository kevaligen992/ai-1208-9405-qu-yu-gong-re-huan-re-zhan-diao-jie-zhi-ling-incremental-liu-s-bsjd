"""Split-equivalence verification, tracemalloc benchmark, and adversarial fuzz harness."""

from __future__ import annotations

import hashlib
import json
import random
import time
import tracemalloc
from collections import Counter
from typing import Any

from district_heat_parser.corrupt_sink import CorruptSinkService, FaultCode
from district_heat_parser.heat_state_db import LimitVersion
from district_heat_parser.load_verifier.contracts import (
    BenchmarkReport,
    EquivalenceReport,
    FuzzCaseOutcome,
    FuzzReport,
    SplitModeSummary,
    SplitPattern,
)
from district_heat_parser.pressure_lock import (
    GateAction,
    PressureInterlockGate,
    PriorActuatorState,
)
from district_heat_parser.setpoint_fsm import FrameKind, SetpointProtocolFsm
from district_heat_parser.station_ingest import IngestConfig, StationIngestManager
from district_heat_parser.valve_lexer import IncrementalSseLexer, LexerIssueCode


def build_synthetic_stream(
    frame_count: int,
    limit_version_id: str = "v2026.winter.01",
    include_bom: bool = True,
    mixed_eol: bool = True,
) -> bytes:
    """Build a realistic SSE stream containing Chinese station labels and multi-line JSON."""
    parts: list[bytes] = []
    if include_bom:
        parts.append(b"\xef\xbb\xbf")

    valve_pct = 42.0
    pump_hz = 32.0
    base_ts = 1733640000.0

    for idx in range(1, frame_count + 1):
        eol = "\r\n" if (mixed_eol and idx % 2 == 0) else "\n"
        ts = base_ts + idx * 4.0
        if idx % 3 == 1:
            block = (
                f": heartbeat-{idx}{eol}"
                f"event: telemetry{eol}"
                f"id: tel-{idx:05d}{eol}"
                f"data: {{\"station\": \"城北一号换热站\", \"seq\": {idx}, \"ts\": {ts:.1f},{eol}"
                f"data: \"supply_mpa\": 0.92, \"return_mpa\": 0.44, \"valve_pct\": {valve_pct:.1f}, \"pump_hz\": {pump_hz:.1f}}}{eol}"
                f"{eol}"
            )
            parts.append(block.encode("utf-8"))
        else:
            step_v = 2.0 if (idx % 4 == 0) else -1.5
            step_p = 1.0 if (idx % 4 == 0) else -0.5
            valve_pct = max(20.0, min(80.0, valve_pct + step_v))
            pump_hz = max(24.0, min(46.0, pump_hz + step_p))
            block = (
                f"event: valve_cmd{eol}"
                f"id: cmd-{idx:05d}{eol}"
                f"data: {{\"station\": \"城北一号换热站\", \"seq\": {idx}, \"ts\": {ts:.1f},{eol}"
                f"data: \"limit_version\": \"{limit_version_id}\", \"mode\": \"AUTO\",{eol}"
                f"data: \"supply_mpa\": 0.96, \"return_mpa\": 0.45,{eol}"
                f"data: \"target_valve_pct\": {valve_pct:.2f}, \"target_pump_hz\": {pump_hz:.2f}}}{eol}"
                f"{eol}"
            )
            parts.append(block.encode("utf-8"))

    return b"".join(parts)


def slice_bytes_by_pattern(raw: bytes, pattern: SplitPattern, seed: int = 2026) -> list[bytes]:
    """Segment a raw byte stream into chunks according to `pattern`."""
    if not raw:
        return []
    if pattern == SplitPattern.WHOLE:
        return [raw]
    if pattern == SplitPattern.ONE_BYTE:
        return [raw[i : i + 1] for i in range(len(raw))]
    if pattern == SplitPattern.BURST:
        chunks: list[bytes] = []
        sizes = (1, 2, 3, 7, 19, 64, 5, 11)
        pos = 0
        turn = 0
        while pos < len(raw):
            step = sizes[turn % len(sizes)]
            chunks.append(raw[pos : pos + step])
            pos += step
            turn += 1
        return chunks
    rng = random.Random(seed)
    chunks = []
    pos = 0
    while pos < len(raw):
        step = rng.randint(1, 29)
        chunks.append(raw[pos : pos + step])
        pos += step
    return chunks


class LoadVerifierService:
    """Runs split-equivalence checks, bounded-memory benchmarks, and adversarial fuzzing."""

    def __init__(self, active_limit: LimitVersion | None = None) -> None:
        self._limit = active_limit or LimitVersion(
            version_id="v2026.winter.01",
            revision=1,
            max_supply_pressure_mpa=1.25,
            min_return_pressure_mpa=0.20,
            max_diff_pressure_mpa=0.65,
            max_valve_step_pct=18.0,
            max_valve_ramp_pct_per_sec=6.0,
            max_pump_freq_hz=50.0,
            min_pump_freq_hz=18.0,
            max_pump_ramp_hz_per_sec=4.5,
            reason="verifier_default",
            created_at=time.time(),
        )

    def verify_split_equivalence(
        self,
        raw_stream: bytes | None = None,
        seed: int = 2026,
    ) -> EquivalenceReport:
        """Prove identical outputs across WHOLE, ONE_BYTE, BURST, and RANDOM_CUT splits."""
        payload = raw_stream if raw_stream is not None else build_synthetic_stream(18, self._limit.version_id)
        summaries: list[SplitModeSummary] = []

        for pattern in (
            SplitPattern.WHOLE,
            SplitPattern.ONE_BYTE,
            SplitPattern.BURST,
            SplitPattern.RANDOM_CUT,
        ):
            chunks = slice_bytes_by_pattern(payload, pattern, seed=seed)
            out = self._run_isolated_pipeline(chunks, self._limit)
            canonical = json.dumps(out, ensure_ascii=False, sort_keys=True)
            digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            summaries.append(
                SplitModeSummary(
                    pattern=pattern,
                    chunk_count=len(chunks),
                    telemetry_count=len(out["telemetry"]),
                    command_count=len(out["commands"]),
                    fault_count=len(out["faults"]),
                    canonical_digest=digest,
                )
            )

        ref_digest = summaries[0].canonical_digest
        mismatched = tuple(s.pattern.value for s in summaries[1:] if s.canonical_digest != ref_digest)
        return EquivalenceReport(
            all_equivalent=(len(mismatched) == 0),
            input_bytes=len(payload),
            reference_digest=ref_digest,
            modes=tuple(summaries),
            mismatched_patterns=mismatched,
        )

    def run_benchmark(
        self,
        chunks: int = 1500,
        seed: int = 2026,
        memory_cap_bytes: int = 12 * 1024 * 1024,
    ) -> BenchmarkReport:
        """Measure latency quantiles, throughput, and peak heap via tracemalloc."""
        target_chunks = max(60, int(chunks))
        frame_count = max(120, target_chunks // 3)
        raw_stream = build_synthetic_stream(frame_count, self._limit.version_id, include_bom=True, mixed_eol=True)
        chunk_size = max(1, len(raw_stream) // target_chunks)
        segmented = [raw_stream[i : i + chunk_size] for i in range(0, len(raw_stream), chunk_size)]

        ingest = StationIngestManager(IngestConfig(max_station_buffer_bytes=65536, max_chunk_bytes=65536))
        ingest.open_station("bench-hx-01", "城北基准站")
        lexer = IncrementalSseLexer()
        fsm = SetpointProtocolFsm("bench-hx-01", "城北基准站", self._limit)
        gate = PressureInterlockGate()
        prior = PriorActuatorState(valve_pct=42.0, pump_hz=32.0, event_ts=1733640000.0, has_prior_commit=False)

        frames_parsed = 0
        setpoints_approved = 0
        chunk_latencies_us: list[float] = []

        tracemalloc.start()
        t_start = time.perf_counter()
        try:
            for chunk in segmented:
                c0 = time.perf_counter()
                batch = ingest.feed_bytes("bench-hx-01", chunk, drain_immediately=True)
                scanned = lexer.feed_lines(batch.lines)
                for frame in scanned.frames:
                    frames_parsed += 1
                    tr = fsm.process_frame(frame, self._limit)
                    if tr.kind == FrameKind.TELEMETRY and tr.telemetry is not None:
                        gate.evaluate_telemetry(tr.telemetry, self._limit)
                    elif tr.kind == FrameKind.VALVE_CMD and tr.command is not None:
                        dec = gate.evaluate_valve_command(
                            tr.command,
                            self._limit,
                            prior,
                            fsm.snapshot().interlock_latched,
                        )
                        if dec.allowed and dec.package is not None:
                            setpoints_approved += 1
                            fsm.commit_mode_transition(dec.package.mode, cleared_interlock=dec.clear_interlock)
                            prior = PriorActuatorState(
                                valve_pct=dec.package.target_valve_pct,
                                pump_hz=dec.package.target_pump_hz,
                                event_ts=dec.package.event_ts,
                                has_prior_commit=True,
                            )
                chunk_latencies_us.append((time.perf_counter() - c0) * 1_000_000.0)

            flush_batch = ingest.flush_station("bench-hx-01")
            if flush_batch.lines:
                lexer.feed_lines(flush_batch.lines)
            lexer.flush_eof()
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        elapsed_s = max(time.perf_counter() - t_start, 1e-6)
        elapsed_ms = elapsed_s * 1000.0
        chunk_latencies_us.sort()
        p50 = self._percentile(chunk_latencies_us, 0.50)
        p95 = self._percentile(chunk_latencies_us, 0.95)
        p99 = self._percentile(chunk_latencies_us, 0.99)
        _ = seed

        return BenchmarkReport(
            chunks_processed=len(segmented),
            frames_parsed=frames_parsed,
            setpoints_approved=setpoints_approved,
            bytes_processed=len(raw_stream),
            elapsed_ms=elapsed_ms,
            throughput_chunks_per_sec=len(segmented) / elapsed_s,
            throughput_frames_per_sec=frames_parsed / elapsed_s,
            p50_chunk_us=p50,
            p95_chunk_us=p95,
            p99_chunk_us=p99,
            peak_memory_bytes=int(peak_bytes),
            bounded_memory_ok=(peak_bytes <= memory_cap_bytes),
        )

    def run_fuzz_harness(self, cases: int = 40, seed: int = 2026) -> FuzzReport:
        """Execute adversarial fault-injection and random split fuzzing cases."""
        rng = random.Random(seed)
        eq_report = self.verify_split_equivalence(seed=seed)

        scenarios = [
            "invalid_utf8_mid_chinese",
            "broken_json_resync",
            "truncated_frame_eof",
            "overpressure_trip_and_latch",
            "stale_limit_version_reject",
            "ramp_rate_exceeded",
            "overlong_line_isolated",
            "sequence_regression",
        ]

        code_counts: Counter[str] = Counter()
        outcomes: list[FuzzCaseOutcome] = []
        passed_cases = 0
        total_quarantined = 0
        total_cases = max(len(scenarios), int(cases))

        for idx in range(total_cases):
            scenario = scenarios[idx % len(scenarios)]
            case_seed = rng.randint(1, 10_000_000)
            outcome = self._execute_fuzz_case(f"{scenario}#{idx + 1}", scenario, case_seed)
            if outcome.passed:
                passed_cases += 1
            total_quarantined += outcome.quarantine_count
            for code in outcome.observed_codes:
                code_counts[code] += 1
            if len(outcomes) < 12:
                outcomes.append(outcome)

        return FuzzReport(
            seed=seed,
            total_cases=total_cases,
            passed_cases=passed_cases,
            total_quarantined=total_quarantined,
            split_equivalence_ok=eq_report.all_equivalent,
            error_code_counts=dict(code_counts),
            samples=tuple(outcomes),
        )

    def _execute_fuzz_case(self, case_name: str, scenario: str, seed: int) -> FuzzCaseOutcome:
        valid_tail = (
            "event: telemetry\n"
            "id: rec-tail\n"
            "data: {\"station\": \"东区四号换热站\", \"seq\": 99, \"ts\": 1733640900.0, "
            "\"supply_mpa\": 0.90, \"return_mpa\": 0.42, \"valve_pct\": 45.0, \"pump_hz\": 33.0}\n\n"
        ).encode("utf-8")

        if scenario == "invalid_utf8_mid_chinese":
            raw = b"event: telemetry\nid: bad-u\ndata: {\"station\": \"\xe5\x9f" + b"\xffbad\"}\n\n" + valid_tail
            expected = FaultCode.INVALID_UTF8.value
        elif scenario == "broken_json_resync":
            raw = b"event: valve_cmd\nid: bad-j\ndata: {\"station\": \"broken\", \"seq\": \n\n" + valid_tail
            expected = FaultCode.MALFORMED_JSON.value
        elif scenario == "truncated_frame_eof":
            raw = (
                valid_tail
                + b"event: valve_cmd\nid: trunc-1\ndata: {\"station\": \"half\", \"seq\": 100"
            )
            expected = FaultCode.TRUNCATED_FRAME.value
        elif scenario == "overpressure_trip_and_latch":
            trip = (
                "event: valve_cmd\n"
                "id: over-1\n"
                f"data: {{\"station\": \"城北一号换热站\", \"seq\": 1, \"ts\": 1733640010.0, "
                f"\"limit_version\": \"{self._limit.version_id}\", \"mode\": \"AUTO\", "
                "\"supply_mpa\": 1.55, \"return_mpa\": 0.45, \"target_valve_pct\": 48.0, \"target_pump_hz\": 34.0}\n\n"
            ).encode("utf-8")
            blocked = (
                "event: valve_cmd\n"
                "id: after-trip\n"
                f"data: {{\"station\": \"城北一号换热站\", \"seq\": 2, \"ts\": 1733640020.0, "
                f"\"limit_version\": \"{self._limit.version_id}\", \"mode\": \"AUTO\", "
                "\"supply_mpa\": 0.92, \"return_mpa\": 0.45, \"target_valve_pct\": 45.0, \"target_pump_hz\": 33.0}\n\n"
            ).encode("utf-8")
            raw = trip + blocked + valid_tail
            expected = FaultCode.OVERPRESSURE_LOCK.value
        elif scenario == "stale_limit_version_reject":
            stale = (
                "event: valve_cmd\n"
                "id: stale-1\n"
                "data: {\"station\": \"城北一号换热站\", \"seq\": 1, \"ts\": 1733640010.0, "
                "\"limit_version\": \"v2025.old.00\", \"mode\": \"AUTO\", "
                "\"supply_mpa\": 0.95, \"return_mpa\": 0.44, \"target_valve_pct\": 45.0, \"target_pump_hz\": 33.0}\n\n"
            ).encode("utf-8")
            raw = stale + valid_tail
            expected = FaultCode.STALE_LIMIT_VERSION.value
        elif scenario == "ramp_rate_exceeded":
            jump = (
                "event: valve_cmd\n"
                "id: ramp-1\n"
                f"data: {{\"station\": \"城北一号换热站\", \"seq\": 1, \"ts\": 1733640010.0, "
                f"\"limit_version\": \"{self._limit.version_id}\", \"mode\": \"AUTO\", "
                "\"supply_mpa\": 0.95, \"return_mpa\": 0.44, \"target_valve_pct\": 92.0, \"target_pump_hz\": 34.0}\n\n"
            ).encode("utf-8")
            raw = jump + valid_tail
            expected = FaultCode.RAMP_EXCEEDED.value
        elif scenario == "overlong_line_isolated":
            long_line = b"event: valve_cmd\nid: big-1\ndata: " + (b"x" * 1024) + b"\n\n"
            raw = long_line + valid_tail
            expected = FaultCode.LINE_TOO_LONG.value
        else:
            first = (
                "event: telemetry\n"
                "id: seq-10\n"
                "data: {\"station\": \"城北一号换热站\", \"seq\": 10, \"ts\": 1733640010.0, "
                "\"supply_mpa\": 0.91, \"return_mpa\": 0.44, \"valve_pct\": 42.0, \"pump_hz\": 32.0}\n\n"
            ).encode("utf-8")
            regress = (
                "event: telemetry\n"
                "id: seq-05\n"
                "data: {\"station\": \"城北一号换热站\", \"seq\": 5, \"ts\": 1733640012.0, "
                "\"supply_mpa\": 0.91, \"return_mpa\": 0.44, \"valve_pct\": 42.0, \"pump_hz\": 32.0}\n\n"
            ).encode("utf-8")
            raw = first + regress + valid_tail
            expected = FaultCode.SEQUENCE_REGRESSION.value

        chunks = slice_bytes_by_pattern(raw, SplitPattern.RANDOM_CUT, seed=seed)
        out = self._run_isolated_pipeline(chunks, self._limit, max_line_bytes=512)
        codes = tuple(f["code"] for f in out["faults"])
        recovered = len(out["telemetry"]) + len(out["commands"])
        passed = expected in codes and recovered >= 1
        return FuzzCaseOutcome(
            case_name=case_name,
            passed=passed,
            quarantine_count=len(codes),
            recovered_valid_frames=recovered,
            observed_codes=codes,
        )

    def _run_isolated_pipeline(
        self,
        chunks: list[bytes],
        limit: LimitVersion,
        max_line_bytes: int = 8192,
    ) -> dict[str, Any]:
        ingest = StationIngestManager(
            IngestConfig(
                max_station_buffer_bytes=65536,
                max_line_bytes=max_line_bytes,
                max_chunk_bytes=65536,
            )
        )
        ingest.open_station("verify-hx", "城北一号换热站")
        lexer = IncrementalSseLexer()
        fsm = SetpointProtocolFsm("verify-hx", "城北一号换热站", limit)
        gate = PressureInterlockGate()
        sink = CorruptSinkService()
        prior = PriorActuatorState(valve_pct=42.0, pump_hz=32.0, event_ts=1733640000.0, has_prior_commit=False)

        telemetry_out: list[dict[str, Any]] = []
        commands_out: list[dict[str, Any]] = []

        def handle_lines(lines: tuple[Any, ...]) -> None:
            nonlocal prior
            scanned = lexer.feed_lines(lines)
            for issue in scanned.issues:
                code = self._map_lexer_issue(issue.code)
                sink.record_fault("verify-hx", code, issue.detail, issue.raw_excerpt, limit.version_id, frame_id=issue.event_id)
            for frame in scanned.frames:
                tr = fsm.process_frame(frame, limit)
                if tr.kind == FrameKind.FAULT and tr.fault is not None:
                    sink.record_fault(
                        "verify-hx",
                        tr.fault.code,
                        tr.fault.detail,
                        tr.fault.raw_excerpt,
                        limit.version_id,
                        frame_id=tr.fault.frame_id,
                        seq=tr.fault.seq,
                    )
                elif tr.kind == FrameKind.TELEMETRY and tr.telemetry is not None:
                    dec = gate.evaluate_telemetry(tr.telemetry, limit)
                    if dec.allowed:
                        telemetry_out.append(tr.telemetry.to_dict())
                    else:
                        if dec.latch_interlock:
                            fsm.latch_overpressure_lock(dec.reason)
                        sink.record_fault(
                            "verify-hx",
                            dec.fault_code or FaultCode.OVERPRESSURE_LOCK,
                            dec.reason,
                            frame.data[:120],
                            limit.version_id,
                            frame_id=tr.telemetry.frame_id,
                            seq=tr.telemetry.seq,
                        )
                elif tr.kind == FrameKind.VALVE_CMD and tr.command is not None:
                    dec = gate.evaluate_valve_command(
                        tr.command,
                        limit,
                        prior,
                        fsm.snapshot().interlock_latched,
                    )
                    if dec.allowed and dec.package is not None:
                        fsm.commit_mode_transition(dec.package.mode, cleared_interlock=dec.clear_interlock)
                        prior = PriorActuatorState(
                            valve_pct=dec.package.target_valve_pct,
                            pump_hz=dec.package.target_pump_hz,
                            event_ts=dec.package.event_ts,
                            has_prior_commit=True,
                        )
                        commands_out.append(dec.package.to_dict())
                    elif dec.action != GateAction.DEDUPLICATED_PASS:
                        if dec.latch_interlock:
                            fsm.latch_overpressure_lock(dec.reason)
                        sink.record_fault(
                            "verify-hx",
                            dec.fault_code or FaultCode.OVERPRESSURE_LOCK,
                            dec.reason,
                            frame.data[:120],
                            limit.version_id,
                            frame_id=tr.command.command_id,
                            seq=tr.command.seq,
                        )

        for chunk in chunks:
            batch = ingest.feed_bytes("verify-hx", chunk, drain_immediately=True)
            for fault in batch.faults:
                sink.record_fault("verify-hx", fault.code, fault.detail, fault.raw_excerpt, limit.version_id)
            if batch.lines:
                handle_lines(batch.lines)

        flush_batch = ingest.flush_station("verify-hx")
        for fault in flush_batch.faults:
            sink.record_fault("verify-hx", fault.code, fault.detail, fault.raw_excerpt, limit.version_id)
        if flush_batch.lines:
            handle_lines(flush_batch.lines)

        eof_scan = lexer.flush_eof()
        for issue in eof_scan.issues:
            sink.record_fault(
                "verify-hx",
                self._map_lexer_issue(issue.code),
                issue.detail,
                issue.raw_excerpt,
                limit.version_id,
                frame_id=issue.event_id,
            )

        faults_out = [
            {"code": e.code.value, "frame_id": e.frame_id, "seq": e.seq}
            for e in sink.list_entries("verify-hx", limit=500)
        ]
        return {
            "telemetry": telemetry_out,
            "commands": commands_out,
            "faults": faults_out,
        }

    @staticmethod
    def _map_lexer_issue(code: LexerIssueCode) -> FaultCode:
        if code == LexerIssueCode.TRUNCATED_FRAME_EOF:
            return FaultCode.TRUNCATED_FRAME
        if code == LexerIssueCode.TRUNCATED_LINE:
            return FaultCode.LINE_TOO_LONG
        return FaultCode.FRAME_TOO_LARGE

    @staticmethod
    def _percentile(sorted_vals: list[float], ratio: float) -> float:
        if not sorted_vals:
            return 0.0
        idx = min(len(sorted_vals) - 1, max(0, int(len(sorted_vals) * ratio)))
        return sorted_vals[idx]
