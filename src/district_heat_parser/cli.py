"""Command-line entry point supporting demo, bench, fuzz, and serve subcommands."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

from district_heat_parser.load_verifier import SplitPattern, slice_bytes_by_pattern
from district_heat_parser.runtime import DistrictHeatRuntime
from district_heat_parser.server import run_server


def run_demo_workflow(data_dir: str | None = None) -> dict[str, Any]:
    """Execute end-to-end substation stream demo including over-pressure lock & limit bump."""
    temp_ctx = tempfile.TemporaryDirectory(prefix="dhp_demo_") if data_dir is None else None
    target_dir = Path(temp_ctx.name) if temp_ctx is not None else Path(data_dir or "")
    runtime = DistrictHeatRuntime(data_dir=target_dir)
    try:
        opened = runtime.open_substation(
            substation_id="hx-north-01",
            display_name="城北一号换热站",
            initial_valve_pct=42.0,
            initial_pump_hz=32.0,
        )
        base_ver = opened.active_limit_version

        # Stream 1: UTF-8 BOM + Chinese station label + multi-line valve_cmd + over-pressure spike
        raw_phase1 = (
            b"\xef\xbb\xbf"
            + (
                ": substation-heartbeat\r\n"
                "event: telemetry\r\n"
                "id: tel-001\r\n"
                "data: {\"station\": \"城北一号换热站\", \"seq\": 1, \"ts\": 1733640000.0,\r\n"
                "data: \"supply_mpa\": 0.90, \"return_mpa\": 0.42, \"valve_pct\": 42.0, \"pump_hz\": 32.0}\r\n"
                "\r\n"
                "event: valve_cmd\n"
                "id: cmd-001\n"
                f"data: {{\"station\": \"城北一号换热站\", \"seq\": 2, \"ts\": 1733640005.0,\n"
                f"data: \"limit_version\": \"{base_ver}\", \"mode\": \"AUTO\",\n"
                "data: \"supply_mpa\": 0.96, \"return_mpa\": 0.44, \"target_valve_pct\": 50.0, \"target_pump_hz\": 35.0}\n"
                "\n"
                "event: valve_cmd\n"
                "id: cmd-002-trip\n"
                f"data: {{\"station\": \"城北一号换热站\", \"seq\": 3, \"ts\": 1733640010.0,\n"
                f"data: \"limit_version\": \"{base_ver}\", \"mode\": \"AUTO\",\n"
                "data: \"supply_mpa\": 1.44, \"return_mpa\": 0.44, \"target_valve_pct\": 56.0, \"target_pump_hz\": 38.0}\n"
                "\n"
            ).encode("utf-8")
        )

        # Feed in small adversarial chunks splitting multi-byte UTF-8 and CRLF boundaries.
        phase1_chunks = slice_bytes_by_pattern(raw_phase1, SplitPattern.BURST, seed=2026)
        phase1_telemetry = 0
        phase1_committed = 0
        phase1_faults = 0
        for chunk in phase1_chunks:
            out = runtime.feed_bytes("hx-north-01", chunk)
            phase1_telemetry += len(out.telemetry_emitted)
            phase1_committed += len(out.setpoints_committed)
            phase1_faults += len(out.faults_quarantined)

        # Emergency winter limit tightening (revision 1 -> 2).
        new_limit = runtime.publish_limit_version(
            expected_revision=opened.active_limit_revision,
            version_id="v2026.winter.02-coldsnap",
            max_supply_pressure_mpa=1.15,
            min_return_pressure_mpa=0.22,
            max_diff_pressure_mpa=0.58,
            max_valve_step_pct=15.0,
            max_valve_ramp_pct_per_sec=5.0,
            max_pump_freq_hz=48.0,
            min_pump_freq_hz=20.0,
            max_pump_ramp_hz_per_sec=4.0,
            reason="cold_snap_emergency_ceiling",
        )

        # Phase 2: stale-version command rejected + safe MAINTENANCE reset under new version accepted.
        raw_phase2 = (
            "event: valve_cmd\n"
            "id: cmd-003-stale\n"
            f"data: {{\"station\": \"城北一号换热站\", \"seq\": 4, \"ts\": 1733640015.0,\n"
            f"data: \"limit_version\": \"{base_ver}\", \"mode\": \"MAINTENANCE\", \"reset_interlock\": true,\n"
            "data: \"supply_mpa\": 0.88, \"return_mpa\": 0.44, \"target_valve_pct\": 46.0, \"target_pump_hz\": 32.0}\n"
            "\n"
            "event: valve_cmd\n"
            "id: cmd-004-reset\n"
            f"data: {{\"station\": \"城北一号换热站\", \"seq\": 5, \"ts\": 1733640020.0,\n"
            f"data: \"limit_version\": \"{new_limit.version_id}\", \"mode\": \"MAINTENANCE\", \"reset_interlock\": true,\n"
            "data: \"supply_mpa\": 0.88, \"return_mpa\": 0.44, \"target_valve_pct\": 46.0, \"target_pump_hz\": 32.0}\n"
            "\n"
        ).encode("utf-8")
        phase2_out = runtime.feed_bytes("hx-north-01", raw_phase2, flush_eof=True)
        eq = runtime.run_verification_suite(seed=2026)
        station_summary = runtime.get_substation_setpoints("hx-north-01")

        return {
            "command": "demo",
            "substation_id": "hx-north-01",
            "active_limit_version": new_limit.version_id,
            "active_limit_revision": new_limit.revision,
            "phase1_summary": {
                "chunks_fed": len(phase1_chunks),
                "telemetry_emitted": phase1_telemetry,
                "setpoints_committed": phase1_committed,
                "faults_quarantined": phase1_faults,
            },
            "phase2_outcome": phase2_out.to_dict(),
            "committed_total": len(station_summary["setpoints"]),
            "quarantine_total": station_summary["quarantine_count"],
            "split_equivalence_ok": eq.all_equivalent,
            "health": runtime.health_status(),
        }
    finally:
        runtime.close()
        if temp_ctx is not None:
            temp_ctx.cleanup()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="district-heat-parser",
        description="Incremental SSE parser and over-pressure interlock protection CLI",
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end substation stream and interlock demo")
    p_demo.add_argument("--data-dir", default=None, help="Optional persistent SQLite directory")

    p_bench = sub.add_parser("bench", help="Run scaled throughput, latency, and tracemalloc benchmark")
    p_bench.add_argument("--chunks", type=int, default=1500, help="Target chunk count to stream")
    p_bench.add_argument("--items", type=int, default=None, help="Alias for --chunks")
    p_bench.add_argument("--seed", type=int, default=2026, help="Deterministic RNG seed")

    p_fuzz = sub.add_parser("fuzz", help="Run adversarial chunking and fault-injection fuzz harness")
    p_fuzz.add_argument("--cases", type=int, default=40, help="Number of adversarial cases")
    p_fuzz.add_argument("--seed", type=int, default=2026, help="Deterministic RNG seed")

    p_serve = sub.add_parser("serve", help="Start HTTP API server")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host address")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind TCP port")
    p_serve.add_argument("--data-dir", default=None, help="SQLite WAL data directory")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.subcommand == "demo":
        result = run_demo_workflow(data_dir=args.data_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    if args.subcommand == "bench":
        target_chunks = args.items if args.items is not None else args.chunks
        with tempfile.TemporaryDirectory(prefix="dhp_bench_") as tmp_dir:
            runtime = DistrictHeatRuntime(data_dir=tmp_dir)
            try:
                report = runtime.run_benchmark(chunks=target_chunks, seed=args.seed)
                payload = {"command": "bench", **report.to_dict()}
                print(json.dumps(payload, ensure_ascii=False, indent=2))
                return 0 if report.bounded_memory_ok else 1
            finally:
                runtime.close()

    if args.subcommand == "fuzz":
        with tempfile.TemporaryDirectory(prefix="dhp_fuzz_") as tmp_dir:
            runtime = DistrictHeatRuntime(data_dir=tmp_dir)
            try:
                report = runtime.run_fuzz(cases=args.cases, seed=args.seed)
                payload = {"command": "fuzz", **report.to_dict()}
                print(json.dumps(payload, ensure_ascii=False, indent=2))
                return 0 if (report.passed_cases == report.total_cases and report.split_equivalence_ok) else 1
            finally:
                runtime.close()

    if args.subcommand == "serve":
        run_server(host=args.host, port=args.port, data_dir=args.data_dir)
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
