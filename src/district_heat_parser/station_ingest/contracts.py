"""Contracts for multi-substation bounded stream intake and backpressure control."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from district_heat_parser.corrupt_sink.contracts import FaultCode
from district_heat_parser.multibyte_guard.contracts import DecodedLine


class BackpressureState(str, Enum):
    """Watermark hysteresis states for substation intake channels."""

    NORMAL = "NORMAL"
    BACKPRESSURE = "BACKPRESSURE"
    SATURATED = "SATURATED"


class IngestErrorCode(str, Enum):
    """Typed intake validation and capacity error codes."""

    STATION_NOT_OPEN = "INGEST_STATION_NOT_OPEN"
    INVALID_CONFIG = "INGEST_INVALID_CONFIG"
    BUFFER_SATURATED = "INGEST_BUFFER_SATURATED"


class IngestError(Exception):
    """Raised when intake channel state or limits are violated."""

    def __init__(self, code: IngestErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class IngestConfig:
    """Bounded memory and watermark settings for station intake channels."""

    max_station_buffer_bytes: int = 65536
    max_line_bytes: int = 8192
    max_pending_lines: int = 256
    high_water_ratio: float = 0.75
    low_water_ratio: float = 0.40
    max_chunk_bytes: int = 32768

    def validate(self) -> None:
        if self.max_station_buffer_bytes < 512:
            raise IngestError(IngestErrorCode.INVALID_CONFIG, "max_station_buffer_bytes must be >= 512")
        if self.max_line_bytes < 64 or self.max_line_bytes > self.max_station_buffer_bytes:
            raise IngestError(
                IngestErrorCode.INVALID_CONFIG,
                "max_line_bytes must be within [64, max_station_buffer_bytes]",
            )
        if self.max_pending_lines < 8:
            raise IngestError(IngestErrorCode.INVALID_CONFIG, "max_pending_lines must be >= 8")
        if not (0.1 <= self.low_water_ratio < self.high_water_ratio <= 0.98):
            raise IngestError(
                IngestErrorCode.INVALID_CONFIG,
                "watermark ratios must satisfy 0.1 <= low < high <= 0.98",
            )
        if self.max_chunk_bytes < 64:
            raise IngestError(IngestErrorCode.INVALID_CONFIG, "max_chunk_bytes must be >= 64")


@dataclass(frozen=True)
class IngestFaultNotice:
    """Fault notice emitted at the intake/decode layer."""

    code: FaultCode
    detail: str
    byte_offset: int
    raw_excerpt: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "detail": self.detail,
            "byte_offset": self.byte_offset,
            "raw_excerpt": self.raw_excerpt,
        }


@dataclass(frozen=True)
class IngestBatch:
    """Result of ingesting a raw byte chunk or flushing EOF for a substation."""

    substation_id: str
    accepted_bytes: int
    rejected_bytes: int
    lines: tuple[DecodedLine, ...] = field(default_factory=tuple)
    faults: tuple[IngestFaultNotice, ...] = field(default_factory=tuple)
    backpressure: BackpressureState = BackpressureState.NORMAL
    bom_stripped: bool = False


@dataclass(frozen=True)
class StationBufferMetrics:
    """Point-in-time intake memory and watermark metrics for a substation."""

    substation_id: str
    display_name: str
    buffered_bytes: int
    pending_lines: int
    total_bytes_in: int
    total_bytes_rejected: int
    total_lines_emitted: int
    backpressure: BackpressureState
    backpressure_transitions: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "substation_id": self.substation_id,
            "display_name": self.display_name,
            "buffered_bytes": self.buffered_bytes,
            "pending_lines": self.pending_lines,
            "total_bytes_in": self.total_bytes_in,
            "total_bytes_rejected": self.total_bytes_rejected,
            "total_lines_emitted": self.total_lines_emitted,
            "backpressure": self.backpressure.value,
            "backpressure_transitions": self.backpressure_transitions,
        }
