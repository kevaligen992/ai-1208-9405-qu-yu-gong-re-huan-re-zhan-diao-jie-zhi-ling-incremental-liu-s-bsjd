"""Data contracts for hydraulic pressure interlock and ramp-rate arbitration."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from district_heat_parser.corrupt_sink.contracts import FaultCode
from district_heat_parser.setpoint_fsm.contracts import ControlMode


class EmitPolicy(str, Enum):
    """Stream release policy distinguishing telemetry from atomic control directives."""

    EARLY_TELEMETRY = "EARLY_TELEMETRY"
    BUFFER_UNTIL_CLOSED = "BUFFER_UNTIL_CLOSED"


class GateAction(str, Enum):
    """Arbitration verdict returned by PressureInterlockGate."""

    ALLOW_EARLY_TELEMETRY = "ALLOW_EARLY_TELEMETRY"
    ALLOW_COMMIT = "ALLOW_COMMIT"
    # Retained for wire compatibility; idempotent retransmission is now
    # adjudicated by the durable command ledger before reaching the gate.
    DEDUPLICATED_PASS = "DEDUPLICATED_PASS"
    TRIP_OVERPRESSURE_LOCK = "TRIP_OVERPRESSURE_LOCK"
    REJECT_RAMP_EXCEEDED = "REJECT_RAMP_EXCEEDED"
    REJECT_ACTUATOR_BOUNDS = "REJECT_ACTUATOR_BOUNDS"
    REJECT_STALE_VERSION = "REJECT_STALE_VERSION"
    REJECT_INTERLOCK_ACTIVE = "REJECT_INTERLOCK_ACTIVE"


@dataclass(frozen=True)
class PriorActuatorState:
    """Last applied valve/pump position used to compute step and ramp rates."""

    valve_pct: float
    pump_hz: float
    event_ts: float
    has_prior_commit: bool = False


@dataclass(frozen=True)
class SetpointPackage:
    """Validated substation control setpoint package cleared for dispatch."""

    substation_id: str
    command_id: str
    seq: int
    station_name: str
    mode: ControlMode
    limit_version_id: str
    limit_revision: int
    supply_mpa: float
    return_mpa: float
    diff_mpa: float
    target_valve_pct: float
    target_pump_hz: float
    valve_ramp_pct_per_sec: float
    pump_ramp_hz_per_sec: float
    event_ts: float
    interlock_cleared: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "substation_id": self.substation_id,
            "command_id": self.command_id,
            "seq": self.seq,
            "station_name": self.station_name,
            "mode": self.mode.value,
            "limit_version_id": self.limit_version_id,
            "limit_revision": self.limit_revision,
            "supply_mpa": round(self.supply_mpa, 4),
            "return_mpa": round(self.return_mpa, 4),
            "diff_mpa": round(self.diff_mpa, 4),
            "target_valve_pct": round(self.target_valve_pct, 3),
            "target_pump_hz": round(self.target_pump_hz, 3),
            "valve_ramp_pct_per_sec": round(self.valve_ramp_pct_per_sec, 4),
            "pump_ramp_hz_per_sec": round(self.pump_ramp_hz_per_sec, 4),
            "event_ts": self.event_ts,
            "interlock_cleared": self.interlock_cleared,
        }


@dataclass(frozen=True)
class GateDecision:
    """Structured safety gate decision with optional setpoint package or fault code."""

    action: GateAction
    allowed: bool
    reason: str
    fault_code: FaultCode | None = None
    latch_interlock: bool = False
    clear_interlock: bool = False
    package: SetpointPackage | None = None
    metrics_detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action.value,
            "allowed": self.allowed,
            "reason": self.reason,
            "fault_code": self.fault_code.value if self.fault_code else None,
            "latch_interlock": self.latch_interlock,
            "clear_interlock": self.clear_interlock,
            "package": self.package.to_dict() if self.package else None,
            "metrics_detail": dict(self.metrics_detail),
        }


@dataclass(frozen=True)
class GateMetrics:
    """Cumulative counters for safety gate evaluations."""

    telemetry_allowed: int
    commands_allowed: int
    overpressure_trips: int
    ramp_rejections: int
    stale_version_rejections: int
    interlock_blocks: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "telemetry_allowed": self.telemetry_allowed,
            "commands_allowed": self.commands_allowed,
            "overpressure_trips": self.overpressure_trips,
            "ramp_rejections": self.ramp_rejections,
            "stale_version_rejections": self.stale_version_rejections,
            "interlock_blocks": self.interlock_blocks,
        }
