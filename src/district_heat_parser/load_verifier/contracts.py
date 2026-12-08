"""Data contracts for split-equivalence checks, benchmarks, and fuzz fault reports."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class SplitPattern(str, Enum):
    """Chunk segmentation strategies for split-invariance testing."""

    WHOLE = "whole"
    ONE_BYTE = "one_byte"
    BURST = "burst"
    RANDOM_CUT = "random_cut"


@dataclass(frozen=True)
class SplitModeSummary:
    """Pipeline execution digest for one byte-splitting strategy."""

    pattern: SplitPattern
    chunk_count: int
    telemetry_count: int
    command_count: int
    fault_count: int
    canonical_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "pattern": self.pattern.value,
            "chunk_count": self.chunk_count,
            "telemetry_count": self.telemetry_count,
            "command_count": self.command_count,
            "fault_count": self.fault_count,
            "canonical_digest": self.canonical_digest,
        }


@dataclass(frozen=True)
class EquivalenceReport:
    """Result comparing whole-buffer parsing against 1-byte, burst, and random splits."""

    all_equivalent: bool
    input_bytes: int
    reference_digest: str
    modes: tuple[SplitModeSummary, ...] = field(default_factory=tuple)
    mismatched_patterns: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "all_equivalent": self.all_equivalent,
            "input_bytes": self.input_bytes,
            "reference_digest": self.reference_digest,
            "modes": [m.to_dict() for m in self.modes],
            "mismatched_patterns": list(self.mismatched_patterns),
        }


@dataclass(frozen=True)
class BenchmarkReport:
    """Latency, throughput, and tracemalloc peak memory metrics for scaled workloads."""

    chunks_processed: int
    frames_parsed: int
    setpoints_approved: int
    bytes_processed: int
    elapsed_ms: float
    throughput_chunks_per_sec: float
    throughput_frames_per_sec: float
    p50_chunk_us: float
    p95_chunk_us: float
    p99_chunk_us: float
    peak_memory_bytes: int
    bounded_memory_ok: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunks_processed": self.chunks_processed,
            "frames_parsed": self.frames_parsed,
            "setpoints_approved": self.setpoints_approved,
            "bytes_processed": self.bytes_processed,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "throughput_chunks_per_sec": round(self.throughput_chunks_per_sec, 2),
            "throughput_frames_per_sec": round(self.throughput_frames_per_sec, 2),
            "p50_chunk_us": round(self.p50_chunk_us, 3),
            "p95_chunk_us": round(self.p95_chunk_us, 3),
            "p99_chunk_us": round(self.p99_chunk_us, 3),
            "peak_memory_bytes": self.peak_memory_bytes,
            "bounded_memory_ok": self.bounded_memory_ok,
        }


@dataclass(frozen=True)
class FuzzCaseOutcome:
    """Execution outcome of a single adversarial fuzz or fault-injection case."""

    case_name: str
    passed: bool
    quarantine_count: int
    recovered_valid_frames: int
    observed_codes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "case_name": self.case_name,
            "passed": self.passed,
            "quarantine_count": self.quarantine_count,
            "recovered_valid_frames": self.recovered_valid_frames,
            "observed_codes": list(self.observed_codes),
        }


@dataclass(frozen=True)
class FuzzReport:
    """Aggregate report from running adversarial chunking and malformed stream cases."""

    seed: int
    total_cases: int
    passed_cases: int
    total_quarantined: int
    split_equivalence_ok: bool
    error_code_counts: dict[str, int] = field(default_factory=dict)
    samples: tuple[FuzzCaseOutcome, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "total_cases": self.total_cases,
            "passed_cases": self.passed_cases,
            "total_quarantined": self.total_quarantined,
            "split_equivalence_ok": self.split_equivalence_ok,
            "error_code_counts": dict(self.error_code_counts),
            "samples": [s.to_dict() for s in self.samples],
        }
