"""Secondary-loop over-pressure interlock and ramp-rate safety gate service."""

from __future__ import annotations

import threading

from district_heat_parser.corrupt_sink.contracts import FaultCode
from district_heat_parser.heat_state_db.contracts import LimitVersion
from district_heat_parser.pressure_lock.contracts import (
    EmitPolicy,
    GateAction,
    GateDecision,
    GateMetrics,
    PriorActuatorState,
    SetpointPackage,
)
from district_heat_parser.setpoint_fsm.contracts import (
    ControlMode,
    TelemetryFrame,
    ValveCommandFrame,
)


class PressureInterlockGate:
    """Arbitrates telemetry release and atomic valve/pump setpoint safety clearance.

    Enforces secondary-loop supply pressure ceilings, return pressure floors,
    supply-return differential pressure limits, valve step and ramp limits,
    circulation pump frequency bounds/ramps, and strict limit-version alignment.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._telemetry_allowed = 0
        self._commands_allowed = 0
        self._deduplicated_passes = 0
        self._overpressure_trips = 0
        self._ramp_rejections = 0
        self._stale_version_rejections = 0
        self._interlock_blocks = 0

    def emit_policy_for(self, event_type: str) -> EmitPolicy:
        """Determine whether an event type may emit early or must buffer until closed."""
        if event_type.strip().lower() == "telemetry":
            return EmitPolicy.EARLY_TELEMETRY
        return EmitPolicy.BUFFER_UNTIL_CLOSED

    def evaluate_telemetry(
        self,
        telemetry: TelemetryFrame,
        active_limit: LimitVersion,
    ) -> GateDecision:
        """Evaluate sensor telemetry for early emission or immediate over-pressure latch."""
        breach = self._check_pressure_envelope(
            supply_mpa=telemetry.supply_mpa,
            return_mpa=telemetry.return_mpa,
            active_limit=active_limit,
        )
        with self._lock:
            if breach is not None:
                self._overpressure_trips += 1
                return GateDecision(
                    action=GateAction.TRIP_OVERPRESSURE_LOCK,
                    allowed=False,
                    reason=breach,
                    fault_code=FaultCode.OVERPRESSURE_LOCK,
                    latch_interlock=True,
                    metrics_detail={
                        "supply_mpa": telemetry.supply_mpa,
                        "return_mpa": telemetry.return_mpa,
                        "diff_mpa": telemetry.diff_mpa,
                        "limit_version_id": active_limit.version_id,
                    },
                )
            self._telemetry_allowed += 1
            return GateDecision(
                action=GateAction.ALLOW_EARLY_TELEMETRY,
                allowed=True,
                reason="Telemetry within hydraulic safety envelope",
                metrics_detail={
                    "supply_mpa": telemetry.supply_mpa,
                    "return_mpa": telemetry.return_mpa,
                    "diff_mpa": telemetry.diff_mpa,
                    "limit_version_id": active_limit.version_id,
                },
            )

    def evaluate_valve_command(
        self,
        command: ValveCommandFrame,
        active_limit: LimitVersion,
        prior: PriorActuatorState,
        interlock_latched: bool,
    ) -> GateDecision:
        """Validate a complete multi-line valve command against version, pressure, and ramp rules."""
        with self._lock:
            if command.is_retransmission:
                self._deduplicated_passes += 1
                return GateDecision(
                    action=GateAction.DEDUPLICATED_PASS,
                    allowed=True,
                    reason=f"Idempotent retransmission for command '{command.command_id}'",
                    metrics_detail={"command_id": command.command_id, "seq": command.seq},
                )

            # Re-verify limit version right before commit to reject stale in-flight directives.
            if command.limit_version_id != active_limit.version_id:
                self._stale_version_rejections += 1
                return GateDecision(
                    action=GateAction.REJECT_STALE_VERSION,
                    allowed=False,
                    reason=(
                        f"Command limit version '{command.limit_version_id}' superseded by "
                        f"active '{active_limit.version_id}' (rev={active_limit.revision})"
                    ),
                    fault_code=FaultCode.STALE_LIMIT_VERSION,
                    metrics_detail={
                        "command_limit_version": command.limit_version_id,
                        "active_limit_version": active_limit.version_id,
                        "active_revision": active_limit.revision,
                    },
                )

            # Evaluate secondary-loop hydraulic pressures first.
            breach = self._check_pressure_envelope(
                supply_mpa=command.supply_mpa,
                return_mpa=command.return_mpa,
                active_limit=active_limit,
            )
            if breach is not None:
                self._overpressure_trips += 1
                return GateDecision(
                    action=GateAction.TRIP_OVERPRESSURE_LOCK,
                    allowed=False,
                    reason=breach,
                    fault_code=FaultCode.OVERPRESSURE_LOCK,
                    latch_interlock=True,
                    metrics_detail={
                        "supply_mpa": command.supply_mpa,
                        "return_mpa": command.return_mpa,
                        "diff_mpa": command.diff_mpa,
                        "max_supply_pressure_mpa": active_limit.max_supply_pressure_mpa,
                        "min_return_pressure_mpa": active_limit.min_return_pressure_mpa,
                        "max_diff_pressure_mpa": active_limit.max_diff_pressure_mpa,
                    },
                )

            # Interlock latch enforcement: require explicit safe MAINTENANCE reset.
            clear_interlock = False
            if interlock_latched:
                if command.requested_mode == ControlMode.MAINTENANCE and command.reset_interlock:
                    clear_interlock = True
                else:
                    self._interlock_blocks += 1
                    return GateDecision(
                        action=GateAction.REJECT_INTERLOCK_ACTIVE,
                        allowed=False,
                        reason="Over-pressure interlock latched; requires MAINTENANCE with reset_interlock=true",
                        fault_code=FaultCode.INTERLOCK_ACTIVE,
                        metrics_detail={"requested_mode": command.requested_mode.value},
                    )

            # Validate static actuator range bounds.
            if not (0.0 <= command.target_valve_pct <= 100.0):
                self._ramp_rejections += 1
                return GateDecision(
                    action=GateAction.REJECT_ACTUATOR_BOUNDS,
                    allowed=False,
                    reason=f"target_valve_pct={command.target_valve_pct} outside [0.0, 100.0]",
                    fault_code=FaultCode.PUMP_OUT_OF_RANGE,
                    metrics_detail={"target_valve_pct": command.target_valve_pct},
                )

            if not (active_limit.min_pump_freq_hz <= command.target_pump_hz <= active_limit.max_pump_freq_hz):
                self._ramp_rejections += 1
                return GateDecision(
                    action=GateAction.REJECT_ACTUATOR_BOUNDS,
                    allowed=False,
                    reason=(
                        f"target_pump_hz={command.target_pump_hz} outside "
                        f"[{active_limit.min_pump_freq_hz}, {active_limit.max_pump_freq_hz}]"
                    ),
                    fault_code=FaultCode.PUMP_OUT_OF_RANGE,
                    metrics_detail={
                        "target_pump_hz": command.target_pump_hz,
                        "min_pump_freq_hz": active_limit.min_pump_freq_hz,
                        "max_pump_freq_hz": active_limit.max_pump_freq_hz,
                    },
                )

            # Compute step & ramp rates relative to prior applied actuator state.
            dt_sec = max(command.event_ts - prior.event_ts, 1.0) if prior.has_prior_commit else 1.0
            delta_valve = abs(command.target_valve_pct - prior.valve_pct)
            delta_pump = abs(command.target_pump_hz - prior.pump_hz)
            valve_ramp = delta_valve / dt_sec
            pump_ramp = delta_pump / dt_sec

            if delta_valve > active_limit.max_valve_step_pct + 1e-9:
                self._ramp_rejections += 1
                return GateDecision(
                    action=GateAction.REJECT_RAMP_EXCEEDED,
                    allowed=False,
                    reason=(
                        f"Valve step {delta_valve:.2f}% exceeds max_valve_step_pct="
                        f"{active_limit.max_valve_step_pct:.2f}%"
                    ),
                    fault_code=FaultCode.RAMP_EXCEEDED,
                    metrics_detail={
                        "delta_valve_pct": round(delta_valve, 3),
                        "max_valve_step_pct": active_limit.max_valve_step_pct,
                    },
                )

            if prior.has_prior_commit and valve_ramp > active_limit.max_valve_ramp_pct_per_sec + 1e-9:
                self._ramp_rejections += 1
                return GateDecision(
                    action=GateAction.REJECT_RAMP_EXCEEDED,
                    allowed=False,
                    reason=(
                        f"Valve ramp {valve_ramp:.2f}%/s exceeds max_valve_ramp_pct_per_sec="
                        f"{active_limit.max_valve_ramp_pct_per_sec:.2f}%/s"
                    ),
                    fault_code=FaultCode.RAMP_EXCEEDED,
                    metrics_detail={
                        "valve_ramp_pct_per_sec": round(valve_ramp, 4),
                        "max_valve_ramp_pct_per_sec": active_limit.max_valve_ramp_pct_per_sec,
                        "dt_sec": dt_sec,
                    },
                )

            if prior.has_prior_commit and pump_ramp > active_limit.max_pump_ramp_hz_per_sec + 1e-9:
                self._ramp_rejections += 1
                return GateDecision(
                    action=GateAction.REJECT_RAMP_EXCEEDED,
                    allowed=False,
                    reason=(
                        f"Pump ramp {pump_ramp:.2f}Hz/s exceeds max_pump_ramp_hz_per_sec="
                        f"{active_limit.max_pump_ramp_hz_per_sec:.2f}Hz/s"
                    ),
                    fault_code=FaultCode.RAMP_EXCEEDED,
                    metrics_detail={
                        "pump_ramp_hz_per_sec": round(pump_ramp, 4),
                        "max_pump_ramp_hz_per_sec": active_limit.max_pump_ramp_hz_per_sec,
                        "dt_sec": dt_sec,
                    },
                )

            pkg = SetpointPackage(
                substation_id=command.substation_id,
                command_id=command.command_id,
                seq=command.seq,
                station_name=command.station_name,
                mode=command.requested_mode,
                limit_version_id=active_limit.version_id,
                limit_revision=active_limit.revision,
                supply_mpa=command.supply_mpa,
                return_mpa=command.return_mpa,
                diff_mpa=command.diff_mpa,
                target_valve_pct=command.target_valve_pct,
                target_pump_hz=command.target_pump_hz,
                valve_ramp_pct_per_sec=valve_ramp,
                pump_ramp_hz_per_sec=pump_ramp,
                event_ts=command.event_ts,
                interlock_cleared=clear_interlock,
            )
            self._commands_allowed += 1
            return GateDecision(
                action=GateAction.ALLOW_COMMIT,
                allowed=True,
                reason="Command cleared hydraulic pressure and actuator ramp constraints",
                clear_interlock=clear_interlock,
                package=pkg,
                metrics_detail={
                    "valve_ramp_pct_per_sec": round(valve_ramp, 4),
                    "pump_ramp_hz_per_sec": round(pump_ramp, 4),
                    "diff_mpa": round(command.diff_mpa, 4),
                },
            )

    def metrics(self) -> GateMetrics:
        """Return cumulative safety gate evaluation counters."""
        with self._lock:
            return GateMetrics(
                telemetry_allowed=self._telemetry_allowed,
                commands_allowed=self._commands_allowed,
                deduplicated_passes=self._deduplicated_passes,
                overpressure_trips=self._overpressure_trips,
                ramp_rejections=self._ramp_rejections,
                stale_version_rejections=self._stale_version_rejections,
                interlock_blocks=self._interlock_blocks,
            )

    @staticmethod
    def _check_pressure_envelope(
        supply_mpa: float,
        return_mpa: float,
        active_limit: LimitVersion,
    ) -> str | None:
        if supply_mpa <= 0.0:
            return f"Invalid non-positive supply_mpa={supply_mpa:.4f}"
        if supply_mpa > active_limit.max_supply_pressure_mpa + 1e-9:
            return (
                f"Supply pressure {supply_mpa:.3f} MPa exceeds ceiling "
                f"{active_limit.max_supply_pressure_mpa:.3f} MPa ({active_limit.version_id})"
            )
        if return_mpa < active_limit.min_return_pressure_mpa - 1e-9:
            return (
                f"Return pressure {return_mpa:.3f} MPa below floor "
                f"{active_limit.min_return_pressure_mpa:.3f} MPa ({active_limit.version_id})"
            )
        if return_mpa >= supply_mpa:
            return f"Return pressure {return_mpa:.3f} MPa >= supply pressure {supply_mpa:.3f} MPa"
        diff_mpa = supply_mpa - return_mpa
        if diff_mpa > active_limit.max_diff_pressure_mpa + 1e-9:
            return (
                f"Differential pressure {diff_mpa:.3f} MPa exceeds max_diff_pressure_mpa "
                f"{active_limit.max_diff_pressure_mpa:.3f} MPa ({active_limit.version_id})"
            )
        return None
