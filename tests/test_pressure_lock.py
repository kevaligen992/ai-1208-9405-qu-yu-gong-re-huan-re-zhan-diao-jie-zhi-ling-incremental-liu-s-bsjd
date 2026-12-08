"""Unit tests for pressure_lock hydraulic envelope, ramp rates, and emit policies."""

from __future__ import annotations

import unittest

from district_heat_parser.corrupt_sink import FaultCode
from district_heat_parser.heat_state_db import LimitVersion
from district_heat_parser.pressure_lock import (
    EmitPolicy,
    GateAction,
    PressureInterlockGate,
    PriorActuatorState,
)
from district_heat_parser.setpoint_fsm import (
    ControlMode,
    TelemetryFrame,
    ValveCommandFrame,
)


def _limit(max_supply: float = 1.25, version_id: str = "v2026.winter.01", rev: int = 1) -> LimitVersion:
    return LimitVersion(
        version_id=version_id,
        revision=rev,
        max_supply_pressure_mpa=max_supply,
        min_return_pressure_mpa=0.20,
        max_diff_pressure_mpa=0.65,
        max_valve_step_pct=18.0,
        max_valve_ramp_pct_per_sec=6.0,
        max_pump_freq_hz=50.0,
        min_pump_freq_hz=18.0,
        max_pump_ramp_hz_per_sec=4.5,
    )


def _cmd(**overrides: object) -> ValveCommandFrame:
    base: dict[str, object] = {
        "substation_id": "hx-01",
        "command_id": "cmd-1",
        "station_name": "城北一号换热站",
        "seq": 2,
        "event_ts": 1005.0,
        "limit_version_id": "v2026.winter.01",
        "requested_mode": ControlMode.AUTO,
        "supply_mpa": 0.95,
        "return_mpa": 0.45,
        "target_valve_pct": 50.0,
        "target_pump_hz": 35.0,
        "reset_interlock": False,
        "is_retransmission": False,
    }
    base.update(overrides)
    return ValveCommandFrame(**base)  # type: ignore[arg-type]


class TestPressureLock(unittest.TestCase):
    """Verify early telemetry emit vs full buffering, pressure ceilings, ramp rates, and version guards."""

    def test_emit_policy_distinguishes_telemetry_and_valve_cmd(self) -> None:
        gate = PressureInterlockGate()
        self.assertEqual(gate.emit_policy_for("telemetry"), EmitPolicy.EARLY_TELEMETRY)
        self.assertEqual(gate.emit_policy_for("valve_cmd"), EmitPolicy.BUFFER_UNTIL_CLOSED)

    def test_telemetry_early_allow_and_overpressure_trip(self) -> None:
        gate = PressureInterlockGate()
        lim = _limit()
        ok_tel = TelemetryFrame("hx-01", "t1", "城北一号", 1, 1000.0, 0.92, 0.44, 42.0, 32.0)
        d_ok = gate.evaluate_telemetry(ok_tel, lim)
        self.assertEqual(d_ok.action, GateAction.ALLOW_EARLY_TELEMETRY)
        self.assertTrue(d_ok.allowed)

        bad_tel = TelemetryFrame("hx-01", "t2", "城北一号", 2, 1002.0, 1.38, 0.44, 42.0, 32.0)
        d_bad = gate.evaluate_telemetry(bad_tel, lim)
        self.assertEqual(d_bad.action, GateAction.TRIP_OVERPRESSURE_LOCK)
        self.assertTrue(d_bad.latch_interlock)
        self.assertEqual(d_bad.fault_code, FaultCode.OVERPRESSURE_LOCK)

    def test_valid_valve_command_clears_and_produces_setpoint_package(self) -> None:
        gate = PressureInterlockGate()
        lim = _limit()
        prior = PriorActuatorState(valve_pct=42.0, pump_hz=32.0, event_ts=1000.0, has_prior_commit=True)
        dec = gate.evaluate_valve_command(_cmd(), lim, prior, interlock_latched=False)
        self.assertTrue(dec.allowed)
        self.assertEqual(dec.action, GateAction.ALLOW_COMMIT)
        self.assertIsNotNone(dec.package)
        assert dec.package is not None
        self.assertAlmostEqual(dec.package.diff_mpa, 0.50, places=4)
        self.assertAlmostEqual(dec.package.valve_ramp_pct_per_sec, 1.6, places=4)

    def test_differential_pressure_and_return_floor_trip_interlock(self) -> None:
        gate = PressureInterlockGate()
        lim = _limit()
        prior = PriorActuatorState(valve_pct=42.0, pump_hz=32.0, event_ts=1000.0, has_prior_commit=True)

        # diff_mpa = 1.20 - 0.30 = 0.90 > max_diff_pressure_mpa (0.65)
        dec_diff = gate.evaluate_valve_command(
            _cmd(supply_mpa=1.20, return_mpa=0.30),
            lim,
            prior,
            interlock_latched=False,
        )
        self.assertEqual(dec_diff.action, GateAction.TRIP_OVERPRESSURE_LOCK)
        self.assertTrue(dec_diff.latch_interlock)

        # return_mpa = 0.12 < min_return_pressure_mpa (0.20)
        dec_ret = gate.evaluate_valve_command(
            _cmd(supply_mpa=0.70, return_mpa=0.12),
            lim,
            prior,
            interlock_latched=False,
        )
        self.assertEqual(dec_ret.action, GateAction.TRIP_OVERPRESSURE_LOCK)
        self.assertTrue(dec_ret.latch_interlock)

    def test_valve_step_and_pump_ramp_rate_rejections(self) -> None:
        gate = PressureInterlockGate()
        lim = _limit()
        prior = PriorActuatorState(valve_pct=42.0, pump_hz=32.0, event_ts=1000.0, has_prior_commit=True)

        # Step = 25% > 18%
        d_step = gate.evaluate_valve_command(
            _cmd(target_valve_pct=67.0, event_ts=1010.0),
            lim,
            prior,
            interlock_latched=False,
        )
        self.assertEqual(d_step.action, GateAction.REJECT_RAMP_EXCEEDED)
        self.assertEqual(d_step.fault_code, FaultCode.RAMP_EXCEEDED)

        # Pump ramp = 10 Hz / 1s > 4.5 Hz/s
        d_pump = gate.evaluate_valve_command(
            _cmd(target_valve_pct=44.0, target_pump_hz=42.0, event_ts=1001.0),
            lim,
            prior,
            interlock_latched=False,
        )
        self.assertEqual(d_pump.action, GateAction.REJECT_RAMP_EXCEEDED)
        self.assertEqual(d_pump.fault_code, FaultCode.RAMP_EXCEEDED)

    def test_stale_version_and_interlock_reset_arbitration(self) -> None:
        gate = PressureInterlockGate()
        lim2 = _limit(max_supply=1.15, version_id="v2026.winter.02", rev=2)
        prior = PriorActuatorState(valve_pct=42.0, pump_hz=32.0, event_ts=1000.0, has_prior_commit=True)

        d_stale = gate.evaluate_valve_command(_cmd(limit_version_id="v2026.winter.01"), lim2, prior, False)
        self.assertEqual(d_stale.action, GateAction.REJECT_STALE_VERSION)
        self.assertEqual(d_stale.fault_code, FaultCode.STALE_LIMIT_VERSION)

        d_locked = gate.evaluate_valve_command(_cmd(limit_version_id="v2026.winter.02"), lim2, prior, True)
        self.assertEqual(d_locked.action, GateAction.REJECT_INTERLOCK_ACTIVE)

        d_clear = gate.evaluate_valve_command(
            _cmd(
                limit_version_id="v2026.winter.02",
                requested_mode=ControlMode.MAINTENANCE,
                reset_interlock=True,
                target_valve_pct=44.0,
                target_pump_hz=33.0,
            ),
            lim2,
            prior,
            True,
        )
        self.assertTrue(d_clear.allowed)
        self.assertTrue(d_clear.clear_interlock)
        self.assertEqual(gate.metrics().commands_allowed, 1)


if __name__ == "__main__":
    unittest.main()
