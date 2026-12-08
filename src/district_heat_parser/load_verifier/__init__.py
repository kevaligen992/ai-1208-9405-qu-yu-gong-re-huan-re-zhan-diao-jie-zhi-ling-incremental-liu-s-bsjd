"""Split-equivalence verifier, latency/tracemalloc benchmark, and fuzz fault harness."""

from district_heat_parser.load_verifier.contracts import (
    BenchmarkReport,
    EquivalenceReport,
    FuzzCaseOutcome,
    FuzzReport,
    SplitModeSummary,
    SplitPattern,
)
from district_heat_parser.load_verifier.service import (
    LoadVerifierService,
    build_synthetic_stream,
    slice_bytes_by_pattern,
)

__all__ = [
    "BenchmarkReport",
    "EquivalenceReport",
    "FuzzCaseOutcome",
    "FuzzReport",
    "LoadVerifierService",
    "SplitModeSummary",
    "SplitPattern",
    "build_synthetic_stream",
    "slice_bytes_by_pattern",
]
