"""Data contracts for substation control mode FSM and parsed protocol frames."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from district_heat_parser.corrupt_sink.contracts import FaultCode


class ControlMode(str, Enum):
    """Substation hydraulic dispatch control modes."""

    IDLE = "IDLE"
    AUTO = "AUTO"
    MANUAL = "MANUAL"
    OVERPRESSURE_LOCKED = "OVERPRESSURE_LOCKED"
    MAINTENANCE = "MAINTENANCE"


class FrameKind(str, Enum):
    """Typed protocol frame categories."""

    TELEMETRY = "telemetry"
    VALVE_CMD = "valve_cmd"
    LIMIT_NOTICE = "limit_notice"
    FAULT = "fault"


@dataclass(frozen=True)
class TelemetryFrame:
    """Validated secondary-loop sensor telemetry sample."""

    substation_id: str
    frame_id: str
    station_name: str
    seq: int
    event_ts: float
    supply_mpa: float
    return_mpa: float
    valve_pct: float
    pump_hz: float

    @property
    def diff_mpa(self) -> float:
        return round(self.supply_mpa - self.return_mpa, 6)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": FrameKind.TELEMETRY.value,
            "substation_id": self.substation_id,
            "frame_id": self.frame_id,
            "station_name": self.station_name,
            "seq": self.seq,
            "event_ts": self.event_ts,
            "supply_mpa": round(self.supply_mpa, 4),
            "return_mpa": round(self.return_mpa, 4),
            "diff_mpa": round(self.diff_mpa, 4),
            "valve_pct": round(self.valve_pct, 3),
            "pump_hz": round(self.pump_hz, 3),
        }


@dataclass(frozen=True)
class ValveCommandFrame:
    """Validated multi-line SSE valve and pump setpoint adjustment directive."""

    substation_id: str
    command_id: str
    station_name: str
    seq: int
    event_ts: float
    limit_version_id: str
    requested_mode: ControlMode
    supply_mpa: float
    return_mpa: float
    target_valve_pct: float
    target_pump_hz: float
    reset_interlock: bool = False
    is_retransmission: bool = False

    @property
    def diff_mpa(self) -> float:
        return round(self.supply_mpa - self.return_mpa, 6)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": FrameKind.VALVE_CMD.value,
            "substation_id": self.substation_id,
            "command_id": self.command_id,
            "station_name": self.station_name,
            "seq": self.seq,
            "event_ts": self.event_ts,
            "limit_version_id": self.limit_version_id,
            "requested_mode": self.requested_mode.value,
            "supply_mpa": round(self.supply_mpa, 4),
            "return_mpa": round(self.return_mpa, 4),
            "diff_mpa": round(self.diff_mpa, 4),
            "target_valve_pct": round(self.target_valve_pct, 3),
            "target_pump_hz": round(self.target_pump_hz, 3),
            "reset_interlock": self.reset_interlock,
            "is_retransmission": self.is_retransmission,
        }


@dataclass(frozen=True)
class LimitNoticeFrame:
    """Control-plane notice informing a substation of a limit policy change."""

    substation_id: str
    frame_id: str
    version_id: str
    revision: int
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": FrameKind.LIMIT_NOTICE.value,
            "substation_id": self.substation_id,
            "frame_id": self.frame_id,
            "version_id": self.version_id,
            "revision": self.revision,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class FsmFault:
    """Protocol validation or state transition fault emitted by SetpointProtocolFsm."""

    code: FaultCode
    detail: str
    frame_id: str
    seq: int | None = None
    raw_excerpt: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "detail": self.detail,
            "frame_id": self.frame_id,
            "seq": self.seq,
            "raw_excerpt": self.raw_excerpt,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class FsmTransitionResult:
    """Outcome of processing a single completed SseFrame through the protocol FSM."""

    kind: FrameKind
    telemetry: TelemetryFrame | None = None
    command: ValveCommandFrame | None = None
    limit_notice: LimitNoticeFrame | None = None
    fault: FsmFault | None = None
    mode_before: ControlMode = ControlMode.IDLE
    mode_after: ControlMode = ControlMode.IDLE


@dataclass(frozen=True)
class FsmSnapshot:
    """Exportable state snapshot for checkpoint persistence."""

    substation_id: str
    display_name: str
    mode: ControlMode
    last_seq: int
    last_command_id: str
    bound_limit_version: str
    bound_limit_revision: int
    interlock_latched: bool
    frames_accepted: int
    faults_emitted: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "substation_id": self.substation_id,
            "display_name": self.display_name,
            "mode": self.mode.value,
            "last_seq": self.last_seq,
            "last_command_id": self.last_command_id,
            "bound_limit_version": self.bound_limit_version,
            "bound_limit_revision": self.bound_limit_revision,
            "interlock_latched": self.interlock_latched,
            "frames_accepted": self.frames_accepted,
            "faults_emitted": self.faults_emitted,
        }
