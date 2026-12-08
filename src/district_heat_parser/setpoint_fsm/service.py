"""Stateful substation protocol parser, sequence guard, and control mode FSM."""

from __future__ import annotations

import json
import math
from typing import Any

from district_heat_parser.corrupt_sink.contracts import FaultCode
from district_heat_parser.heat_state_db.contracts import LimitVersion
from district_heat_parser.setpoint_fsm.contracts import (
    ControlMode,
    FrameKind,
    FsmFault,
    FsmSnapshot,
    FsmTransitionResult,
    LimitNoticeFrame,
    TelemetryFrame,
    ValveCommandFrame,
)
from district_heat_parser.valve_lexer.contracts import SseFrame

_LEGAL_TRANSITIONS: dict[ControlMode, frozenset[ControlMode]] = {
    ControlMode.IDLE: frozenset({ControlMode.IDLE, ControlMode.AUTO, ControlMode.MANUAL, ControlMode.MAINTENANCE}),
    ControlMode.AUTO: frozenset({ControlMode.AUTO, ControlMode.MANUAL, ControlMode.MAINTENANCE, ControlMode.IDLE}),
    ControlMode.MANUAL: frozenset({ControlMode.MANUAL, ControlMode.AUTO, ControlMode.MAINTENANCE, ControlMode.IDLE}),
    ControlMode.MAINTENANCE: frozenset({ControlMode.MAINTENANCE, ControlMode.IDLE, ControlMode.AUTO, ControlMode.MANUAL}),
    ControlMode.OVERPRESSURE_LOCKED: frozenset({ControlMode.MAINTENANCE}),
}


class SetpointProtocolFsm:
    """Assembles multi-line SSE payloads and enforces substation protocol state transitions.

    Tracks per-substation sequence monotonicity, duplicate command detection,
    active safety limit version binding, and over-pressure interlock latch rules.
    """

    def __init__(
        self,
        substation_id: str,
        display_name: str,
        active_limit: LimitVersion,
        initial_mode: ControlMode = ControlMode.IDLE,
        last_seq: int = 0,
        last_command_id: str = "",
        interlock_latched: bool = False,
    ) -> None:
        self._substation_id = substation_id
        self._display_name = display_name or substation_id
        self._mode = ControlMode.OVERPRESSURE_LOCKED if interlock_latched else initial_mode
        self._last_seq = int(last_seq)
        self._last_command_id = last_command_id
        self._bound_limit_version = active_limit.version_id
        self._bound_limit_revision = active_limit.revision
        self._interlock_latched = interlock_latched
        self._seen_commands: dict[str, int] = {}
        if last_command_id and last_seq > 0:
            self._seen_commands[last_command_id] = last_seq
        self._frames_accepted = 0
        self._faults_emitted = 0

    def sync_limit_version(self, active_limit: LimitVersion) -> None:
        """Bind FSM to the latest active hydraulic limit policy version."""
        self._bound_limit_version = active_limit.version_id
        self._bound_limit_revision = active_limit.revision

    def latch_overpressure_lock(self, reason: str = "") -> None:
        """Transition FSM into OVERPRESSURE_LOCKED state upon safety gate trip."""
        self._mode = ControlMode.OVERPRESSURE_LOCKED
        self._interlock_latched = True
        _ = reason

    def commit_mode_transition(self, target_mode: ControlMode, cleared_interlock: bool = False) -> None:
        """Finalize control mode transition after pressure_lock approves a command."""
        if cleared_interlock:
            self._interlock_latched = False
        self._mode = target_mode

    def process_frame(self, frame: SseFrame, active_limit: LimitVersion) -> FsmTransitionResult:
        """Parse and validate a single completed SseFrame under `active_limit`."""
        mode_before = self._mode
        self._bound_limit_version = active_limit.version_id
        self._bound_limit_revision = active_limit.revision

        payload, parse_fault = self._parse_json_object(frame)
        if parse_fault is not None:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=parse_fault,
                mode_before=mode_before,
                mode_after=self._mode,
            )

        assert payload is not None
        event_name = frame.event_type.lower().strip()
        if event_name == FrameKind.TELEMETRY.value:
            return self._handle_telemetry(frame, payload, mode_before)
        if event_name == FrameKind.LIMIT_NOTICE.value:
            return self._handle_limit_notice(frame, payload, mode_before)
        if event_name == FrameKind.VALVE_CMD.value:
            return self._handle_valve_cmd(frame, payload, active_limit, mode_before)

        self._faults_emitted += 1
        return FsmTransitionResult(
            kind=FrameKind.FAULT,
            fault=FsmFault(
                code=FaultCode.MISSING_FIELD,
                detail=f"Unsupported SSE event type '{frame.event_type}'",
                frame_id=frame.event_id,
                raw_excerpt=frame.data[:160],
            ),
            mode_before=mode_before,
            mode_after=self._mode,
        )

    def snapshot(self) -> FsmSnapshot:
        """Export current FSM state for checkpoints and API reporting."""
        return FsmSnapshot(
            substation_id=self._substation_id,
            display_name=self._display_name,
            mode=self._mode,
            last_seq=self._last_seq,
            last_command_id=self._last_command_id,
            bound_limit_version=self._bound_limit_version,
            bound_limit_revision=self._bound_limit_revision,
            interlock_latched=self._interlock_latched,
            frames_accepted=self._frames_accepted,
            faults_emitted=self._faults_emitted,
        )

    def _handle_telemetry(
        self,
        frame: SseFrame,
        payload: dict[str, Any],
        mode_before: ControlMode,
    ) -> FsmTransitionResult:
        try:
            seq = self._require_int(payload, "seq", minimum=1)
            event_ts = self._require_float(payload, "ts")
            supply_mpa = self._require_float(payload, "supply_mpa")
            return_mpa = self._require_float(payload, "return_mpa")
            valve_pct = self._require_float(payload, "valve_pct")
            pump_hz = self._require_float(payload, "pump_hz")
            station_name = str(payload.get("station") or self._display_name).strip() or self._display_name
        except ValueError as exc:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=FsmFault(
                    code=FaultCode.MISSING_FIELD,
                    detail=str(exc),
                    frame_id=frame.event_id,
                    raw_excerpt=frame.data[:160],
                ),
                mode_before=mode_before,
                mode_after=self._mode,
            )

        if seq < self._last_seq:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=FsmFault(
                    code=FaultCode.SEQUENCE_REGRESSION,
                    detail=f"Telemetry seq {seq} regressed behind last_seq {self._last_seq}",
                    frame_id=frame.event_id,
                    seq=seq,
                    raw_excerpt=frame.data[:160],
                ),
                mode_before=mode_before,
                mode_after=self._mode,
            )

        self._last_seq = max(self._last_seq, seq)
        self._display_name = station_name
        self._frames_accepted += 1
        telemetry = TelemetryFrame(
            substation_id=self._substation_id,
            frame_id=frame.event_id or f"tel-{seq}",
            station_name=station_name,
            seq=seq,
            event_ts=event_ts,
            supply_mpa=supply_mpa,
            return_mpa=return_mpa,
            valve_pct=valve_pct,
            pump_hz=pump_hz,
        )
        return FsmTransitionResult(
            kind=FrameKind.TELEMETRY,
            telemetry=telemetry,
            mode_before=mode_before,
            mode_after=self._mode,
        )

    def _handle_limit_notice(
        self,
        frame: SseFrame,
        payload: dict[str, Any],
        mode_before: ControlMode,
    ) -> FsmTransitionResult:
        version_id = str(payload.get("version_id") or "").strip()
        if not version_id:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=FsmFault(
                    code=FaultCode.MISSING_FIELD,
                    detail="limit_notice requires non-empty 'version_id'",
                    frame_id=frame.event_id,
                    raw_excerpt=frame.data[:160],
                ),
                mode_before=mode_before,
                mode_after=self._mode,
            )
        try:
            revision = self._require_int(payload, "revision", minimum=1)
        except ValueError as exc:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=FsmFault(
                    code=FaultCode.MISSING_FIELD,
                    detail=str(exc),
                    frame_id=frame.event_id,
                    raw_excerpt=frame.data[:160],
                ),
                mode_before=mode_before,
                mode_after=self._mode,
            )
        notice = LimitNoticeFrame(
            substation_id=self._substation_id,
            frame_id=frame.event_id or f"notice-{revision}",
            version_id=version_id,
            revision=revision,
            reason=str(payload.get("reason") or "policy_notice"),
        )
        self._frames_accepted += 1
        return FsmTransitionResult(
            kind=FrameKind.LIMIT_NOTICE,
            limit_notice=notice,
            mode_before=mode_before,
            mode_after=self._mode,
        )

    def _handle_valve_cmd(
        self,
        frame: SseFrame,
        payload: dict[str, Any],
        active_limit: LimitVersion,
        mode_before: ControlMode,
    ) -> FsmTransitionResult:
        try:
            seq = self._require_int(payload, "seq", minimum=1)
            event_ts = self._require_float(payload, "ts")
            supply_mpa = self._require_float(payload, "supply_mpa")
            return_mpa = self._require_float(payload, "return_mpa")
            target_valve_pct = self._require_float(payload, "target_valve_pct")
            target_pump_hz = self._require_float(payload, "target_pump_hz")
            mode_raw = str(payload.get("mode") or "AUTO").strip().upper()
            if mode_raw not in {m.value for m in ControlMode}:
                raise ValueError(f"Unknown control mode '{mode_raw}'")
            requested_mode = ControlMode(mode_raw)
        except ValueError as exc:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=FsmFault(
                    code=FaultCode.MISSING_FIELD,
                    detail=str(exc),
                    frame_id=frame.event_id,
                    raw_excerpt=frame.data[:160],
                ),
                mode_before=mode_before,
                mode_after=self._mode,
            )

        station_name = str(payload.get("station") or self._display_name).strip() or self._display_name
        command_id = (frame.event_id or str(payload.get("command_id") or "")).strip() or f"cmd-{seq}"
        limit_version_id = str(payload.get("limit_version") or "").strip()
        reset_interlock = bool(payload.get("reset_interlock", False))

        # Check idempotent retransmission of an already accepted command_id.
        if command_id in self._seen_commands and self._seen_commands[command_id] == seq:
            retransmitted = ValveCommandFrame(
                substation_id=self._substation_id,
                command_id=command_id,
                station_name=station_name,
                seq=seq,
                event_ts=event_ts,
                limit_version_id=limit_version_id or active_limit.version_id,
                requested_mode=requested_mode,
                supply_mpa=supply_mpa,
                return_mpa=return_mpa,
                target_valve_pct=target_valve_pct,
                target_pump_hz=target_pump_hz,
                reset_interlock=reset_interlock,
                is_retransmission=True,
            )
            return FsmTransitionResult(
                kind=FrameKind.VALVE_CMD,
                command=retransmitted,
                mode_before=mode_before,
                mode_after=self._mode,
            )

        if seq <= self._last_seq:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=FsmFault(
                    code=FaultCode.SEQUENCE_REGRESSION,
                    detail=f"Command seq {seq} is not strictly greater than last_seq {self._last_seq}",
                    frame_id=command_id,
                    seq=seq,
                    raw_excerpt=frame.data[:160],
                ),
                mode_before=mode_before,
                mode_after=self._mode,
            )

        if not limit_version_id or limit_version_id != active_limit.version_id:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=FsmFault(
                    code=FaultCode.STALE_LIMIT_VERSION,
                    detail=(
                        f"Command '{command_id}' carries limit_version '{limit_version_id or '<missing>'}', "
                        f"expected active '{active_limit.version_id}' (rev={active_limit.revision})"
                    ),
                    frame_id=command_id,
                    seq=seq,
                    raw_excerpt=frame.data[:160],
                    metadata={
                        "frame_limit_version": limit_version_id,
                        "active_limit_version": active_limit.version_id,
                        "active_revision": active_limit.revision,
                    },
                ),
                mode_before=mode_before,
                mode_after=self._mode,
            )

        # Enforce control mode state transition rules.
        if self._mode == ControlMode.OVERPRESSURE_LOCKED:
            if requested_mode != ControlMode.MAINTENANCE or not reset_interlock:
                self._faults_emitted += 1
                return FsmTransitionResult(
                    kind=FrameKind.FAULT,
                    fault=FsmFault(
                        code=FaultCode.INTERLOCK_ACTIVE,
                        detail=(
                            f"Substation is in OVERPRESSURE_LOCKED; command '{command_id}' "
                            f"mode={requested_mode.value} reset_interlock={reset_interlock} blocked"
                        ),
                        frame_id=command_id,
                        seq=seq,
                        raw_excerpt=frame.data[:160],
                    ),
                    mode_before=mode_before,
                    mode_after=self._mode,
                )
        elif requested_mode not in _LEGAL_TRANSITIONS[self._mode]:
            self._faults_emitted += 1
            return FsmTransitionResult(
                kind=FrameKind.FAULT,
                fault=FsmFault(
                    code=FaultCode.ILLEGAL_TRANSITION,
                    detail=f"Illegal control transition {self._mode.value} -> {requested_mode.value}",
                    frame_id=command_id,
                    seq=seq,
                    raw_excerpt=frame.data[:160],
                ),
                mode_before=mode_before,
                mode_after=self._mode,
            )

        self._last_seq = seq
        self._last_command_id = command_id
        self._display_name = station_name
        self._seen_commands[command_id] = seq
        self._frames_accepted += 1

        cmd = ValveCommandFrame(
            substation_id=self._substation_id,
            command_id=command_id,
            station_name=station_name,
            seq=seq,
            event_ts=event_ts,
            limit_version_id=limit_version_id,
            requested_mode=requested_mode,
            supply_mpa=supply_mpa,
            return_mpa=return_mpa,
            target_valve_pct=target_valve_pct,
            target_pump_hz=target_pump_hz,
            reset_interlock=reset_interlock,
            is_retransmission=False,
        )
        return FsmTransitionResult(
            kind=FrameKind.VALVE_CMD,
            command=cmd,
            mode_before=mode_before,
            mode_after=self._mode,
        )

    @staticmethod
    def _parse_json_object(frame: SseFrame) -> tuple[dict[str, Any] | None, FsmFault | None]:
        try:
            obj = json.loads(frame.data)
        except json.JSONDecodeError as exc:
            return None, FsmFault(
                code=FaultCode.MALFORMED_JSON,
                detail=f"Invalid JSON in SSE data block: {exc.msg} (line {exc.lineno}, col {exc.colno})",
                frame_id=frame.event_id,
                raw_excerpt=frame.data[:160],
            )
        if not isinstance(obj, dict):
            return None, FsmFault(
                code=FaultCode.MALFORMED_JSON,
                detail="SSE data payload must decode to a JSON object",
                frame_id=frame.event_id,
                raw_excerpt=frame.data[:160],
            )
        return obj, None

    @staticmethod
    def _require_float(payload: dict[str, Any], key: str) -> float:
        if key not in payload or isinstance(payload[key], bool):
            raise ValueError(f"Missing or invalid numeric field '{key}'")
        try:
            val = float(payload[key])
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Field '{key}' must be numeric") from exc
        if not math.isfinite(val):
            raise ValueError(f"Field '{key}' must be finite")
        return val

    @staticmethod
    def _require_int(payload: dict[str, Any], key: str, minimum: int = 0) -> int:
        if key not in payload or isinstance(payload[key], bool):
            raise ValueError(f"Missing or invalid integer field '{key}'")
        raw = payload[key]
        if not isinstance(raw, int):
            raise ValueError(f"Field '{key}' must be an integer")
        if raw < minimum:
            raise ValueError(f"Field '{key}' must be >= {minimum}")
        return raw
