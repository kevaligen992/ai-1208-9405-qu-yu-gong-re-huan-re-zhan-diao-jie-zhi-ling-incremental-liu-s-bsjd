"""Data contracts and typed errors for heat_state_db persistence layer."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class DbErrorCode(str, Enum):
    """Typed storage failure codes."""

    VERSION_CONFLICT = "DB_VERSION_CONFLICT"
    INVALID_LIMIT_PROFILE = "DB_INVALID_LIMIT_PROFILE"
    NOT_FOUND = "DB_NOT_FOUND"
    INTEGRITY_VIOLATION = "DB_INTEGRITY_VIOLATION"


class CommandLedgerState(str, Enum):
    """Adjudication status of a command id in the durable command ledger."""

    COMMITTED = "COMMITTED"
    REJECTED = "REJECTED"


class DbStorageError(Exception):
    """Base error raised by HeatStateStore operations."""

    def __init__(self, code: DbErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class VersionConflictError(DbStorageError):
    """Raised when optimistic compare-and-swap revision does not match."""

    def __init__(self, expected_revision: int, actual_revision: int) -> None:
        self.expected_revision = expected_revision
        self.actual_revision = actual_revision
        super().__init__(
            DbErrorCode.VERSION_CONFLICT,
            f"Limit version revision mismatch: expected {expected_revision}, actual {actual_revision}",
        )


@dataclass(frozen=True)
class LimitVersion:
    """Immutable hydraulic safety limit policy version."""

    version_id: str
    revision: int
    max_supply_pressure_mpa: float
    min_return_pressure_mpa: float
    max_diff_pressure_mpa: float
    max_valve_step_pct: float
    max_valve_ramp_pct_per_sec: float
    max_pump_freq_hz: float
    min_pump_freq_hz: float
    max_pump_ramp_hz_per_sec: float
    reason: str = "baseline"
    created_at: float = 0.0

    def validate(self) -> None:
        """Validate physical consistency of hydraulic safety limits."""
        if not self.version_id or not self.version_id.strip():
            raise DbStorageError(DbErrorCode.INVALID_LIMIT_PROFILE, "version_id must be non-empty")
        if self.revision < 1:
            raise DbStorageError(DbErrorCode.INVALID_LIMIT_PROFILE, "revision must be >= 1")
        if self.max_supply_pressure_mpa <= 0.0:
            raise DbStorageError(DbErrorCode.INVALID_LIMIT_PROFILE, "max_supply_pressure_mpa must be positive")
        if self.min_return_pressure_mpa < 0.0 or self.min_return_pressure_mpa >= self.max_supply_pressure_mpa:
            raise DbStorageError(
                DbErrorCode.INVALID_LIMIT_PROFILE,
                "min_return_pressure_mpa must be in [0, max_supply_pressure_mpa)",
            )
        if self.max_diff_pressure_mpa <= 0.0 or self.max_diff_pressure_mpa > self.max_supply_pressure_mpa:
            raise DbStorageError(
                DbErrorCode.INVALID_LIMIT_PROFILE,
                "max_diff_pressure_mpa must be within (0, max_supply_pressure_mpa]",
            )
        if self.max_valve_step_pct <= 0.0 or self.max_valve_step_pct > 100.0:
            raise DbStorageError(DbErrorCode.INVALID_LIMIT_PROFILE, "max_valve_step_pct must be in (0, 100]")
        if self.max_valve_ramp_pct_per_sec <= 0.0:
            raise DbStorageError(DbErrorCode.INVALID_LIMIT_PROFILE, "max_valve_ramp_pct_per_sec must be positive")
        if self.min_pump_freq_hz < 0.0 or self.max_pump_freq_hz <= self.min_pump_freq_hz:
            raise DbStorageError(
                DbErrorCode.INVALID_LIMIT_PROFILE,
                "pump frequency range must satisfy 0 <= min_pump_freq_hz < max_pump_freq_hz",
            )
        if self.max_pump_ramp_hz_per_sec <= 0.0:
            raise DbStorageError(DbErrorCode.INVALID_LIMIT_PROFILE, "max_pump_ramp_hz_per_sec must be positive")

    def to_dict(self) -> dict[str, Any]:
        return {
            "version_id": self.version_id,
            "revision": self.revision,
            "max_supply_pressure_mpa": self.max_supply_pressure_mpa,
            "min_return_pressure_mpa": self.min_return_pressure_mpa,
            "max_diff_pressure_mpa": self.max_diff_pressure_mpa,
            "max_valve_step_pct": self.max_valve_step_pct,
            "max_valve_ramp_pct_per_sec": self.max_valve_ramp_pct_per_sec,
            "max_pump_freq_hz": self.max_pump_freq_hz,
            "min_pump_freq_hz": self.min_pump_freq_hz,
            "max_pump_ramp_hz_per_sec": self.max_pump_ramp_hz_per_sec,
            "reason": self.reason,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class CommittedSetpoint:
    """Persisted substation setpoint package committed idempotently."""

    substation_id: str
    command_id: str
    seq: int
    station_name: str
    mode: str
    limit_version_id: str
    limit_revision: int
    supply_mpa: float
    return_mpa: float
    diff_mpa: float
    valve_pct: float
    pump_hz: float
    event_ts: float
    committed_at: float
    payload_sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "substation_id": self.substation_id,
            "command_id": self.command_id,
            "seq": self.seq,
            "station_name": self.station_name,
            "mode": self.mode,
            "limit_version_id": self.limit_version_id,
            "limit_revision": self.limit_revision,
            "supply_mpa": round(self.supply_mpa, 4),
            "return_mpa": round(self.return_mpa, 4),
            "diff_mpa": round(self.diff_mpa, 4),
            "valve_pct": round(self.valve_pct, 3),
            "pump_hz": round(self.pump_hz, 3),
            "event_ts": self.event_ts,
            "committed_at": self.committed_at,
            "payload_sha256": self.payload_sha256,
        }


@dataclass(frozen=True)
class CommitOutcome:
    """Result of an idempotent setpoint commit."""

    record: CommittedSetpoint
    deduplicated: bool


@dataclass(frozen=True)
class CommandLedgerEntry:
    """Durable adjudication record keyed by (substation_id, command_id).

    The ledger is the single source of truth for idempotent retransmission
    arbitration: it survives restarts and limit-version changes and records
    both committed packages and safety-rejected directives together with the
    canonical fingerprint of their original payload.
    """

    substation_id: str
    command_id: str
    seq: int
    state: CommandLedgerState
    payload_sha256: str
    fault_code: str
    detail: str
    limit_version_id: str
    limit_revision: int
    created_at: float
    updated_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "substation_id": self.substation_id,
            "command_id": self.command_id,
            "seq": self.seq,
            "state": self.state.value,
            "payload_sha256": self.payload_sha256,
            "fault_code": self.fault_code,
            "detail": self.detail,
            "limit_version_id": self.limit_version_id,
            "limit_revision": self.limit_revision,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class SessionCheckpoint:
    """Persistent checkpoint tracking substation stream progress and lock status."""

    substation_id: str
    display_name: str
    control_mode: str
    last_seq: int
    last_command_id: str
    last_valve_pct: float
    last_pump_hz: float
    last_event_ts: float
    bound_limit_version: str
    bound_limit_revision: int
    interlock_latched: bool
    bytes_processed: int
    updated_at: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "substation_id": self.substation_id,
            "display_name": self.display_name,
            "control_mode": self.control_mode,
            "last_seq": self.last_seq,
            "last_command_id": self.last_command_id,
            "last_valve_pct": self.last_valve_pct,
            "last_pump_hz": self.last_pump_hz,
            "last_event_ts": self.last_event_ts,
            "bound_limit_version": self.bound_limit_version,
            "bound_limit_revision": self.bound_limit_revision,
            "interlock_latched": self.interlock_latched,
            "bytes_processed": self.bytes_processed,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class QuarantineAuditRecord:
    """Persistent quarantine event summary stored for incident auditing."""

    record_id: int
    substation_id: str
    error_code: str
    detail: str
    limit_version_id: str
    raw_excerpt: str
    created_at: float
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "substation_id": self.substation_id,
            "error_code": self.error_code,
            "detail": self.detail,
            "limit_version_id": self.limit_version_id,
            "raw_excerpt": self.raw_excerpt,
            "created_at": self.created_at,
            "metadata": dict(self.metadata),
        }
