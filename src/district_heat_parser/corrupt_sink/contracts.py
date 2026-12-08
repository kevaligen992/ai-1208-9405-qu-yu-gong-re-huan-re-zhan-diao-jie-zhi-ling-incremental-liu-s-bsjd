"""Data contracts and typed fault taxonomy for corrupt_sink."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class FaultCode(str, Enum):
    """Canonical error taxonomy across stream decoding, framing, FSM, and interlock."""

    INVALID_UTF8 = "ERR_INVALID_UTF8"
    LINE_TOO_LONG = "ERR_LINE_TOO_LONG"
    BUFFER_OVERFLOW = "ERR_BUFFER_OVERFLOW"
    FRAME_TOO_LARGE = "ERR_FRAME_TOO_LARGE"
    MALFORMED_JSON = "ERR_MALFORMED_JSON"
    TRUNCATED_FRAME = "ERR_TRUNCATED_FRAME"
    MISSING_FIELD = "ERR_MISSING_FIELD"
    SEQUENCE_REGRESSION = "ERR_SEQUENCE_REGRESSION"
    ILLEGAL_TRANSITION = "ERR_ILLEGAL_TRANSITION"
    STALE_LIMIT_VERSION = "ERR_STALE_LIMIT_VERSION"
    OVERPRESSURE_LOCK = "ERR_OVERPRESSURE_LOCK"
    RAMP_EXCEEDED = "ERR_RAMP_EXCEEDED"
    PUMP_OUT_OF_RANGE = "ERR_PUMP_OUT_OF_RANGE"
    INTERLOCK_ACTIVE = "ERR_INTERLOCK_ACTIVE"
    COMMAND_CONFLICT = "ERR_COMMAND_CONFLICT"
    REJECTED_REPLAY = "ERR_REJECTED_REPLAY"


class FaultSeverity(str, Enum):
    """Operational severity of a quarantined event."""

    WARN = "WARN"
    ISOLATE = "ISOLATE"
    LOCKOUT = "LOCKOUT"


@dataclass(frozen=True)
class SinkConfig:
    """Bounded capacity settings for quarantine ring buffers."""

    max_entries_per_station: int = 256
    max_raw_excerpt_chars: int = 240

    def validate(self) -> None:
        if self.max_entries_per_station < 8:
            raise ValueError("max_entries_per_station must be >= 8")
        if self.max_raw_excerpt_chars < 32:
            raise ValueError("max_raw_excerpt_chars must be >= 32")


@dataclass(frozen=True)
class QuarantineEntry:
    """Isolated faulty frame or rejected safety directive."""

    entry_id: int
    substation_id: str
    code: FaultCode
    severity: FaultSeverity
    detail: str
    limit_version_id: str
    raw_excerpt: str
    timestamp: float
    frame_id: str = ""
    seq: int | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_id": self.entry_id,
            "substation_id": self.substation_id,
            "code": self.code.value,
            "severity": self.severity.value,
            "detail": self.detail,
            "limit_version_id": self.limit_version_id,
            "raw_excerpt": self.raw_excerpt,
            "timestamp": self.timestamp,
            "frame_id": self.frame_id,
            "seq": self.seq,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class ResyncResult:
    """Outcome of resynchronizing a damaged byte stream to the next SSE frame delimiter."""

    resynced: bool
    discarded_bytes: int
    remaining_bytes: bytes
    discarded_excerpt: str


@dataclass(frozen=True)
class QuarantineStats:
    """Per-substation or global quarantine counters."""

    total_recorded: int
    retained_in_memory: int
    evicted_count: int
    lockout_count: int
    by_code: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_recorded": self.total_recorded,
            "retained_in_memory": self.retained_in_memory,
            "evicted_count": self.evicted_count,
            "lockout_count": self.lockout_count,
            "by_code": dict(self.by_code),
        }
