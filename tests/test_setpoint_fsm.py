"""Unit tests for setpoint_fsm protocol assembly, sequence guard, and mode transitions."""

from __future__ import annotations

import json
import unittest

from district_heat_parser.corrupt_sink import FaultCode
from district_heat_parser.heat_state_db import LimitVersion
from district_heat_parser.setpoint_fsm import (
    ControlMode,
    FrameKind,
    SetpointProtocolFsm,
)
from district_heat_parser.valve_lexer import SseFrame


def _make_limit(version_id: str = "v2026.winter.01", revision: int = 1) -> LimitVersion:
    return LimitVersion(
        version_id=version_id,
        revision=revision,
        max_supply_pressure_mpa=1.25,
        min_return_pressure_mpa=0.20,
        max_diff_pressure_mpa=0.65,
        max_valve_step_pct=18.0,
        max_valve_ramp_pct_per_sec=6.0,
        max_pump_freq_hz=50.0,
        min_pump_freq_hz=18.0,
        max_pump_ramp_hz_per_sec=4.5,
    )


def _frame(event_type: str, event_id: str, payload: dict[str, object] | str) -> SseFrame:
    data = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False)
    return SseFrame(
        frame_index=1,
        event_type=event_type,
        event_id=event_id,
        has_explicit_id=True,
        data=data,
        retry_ms=None,
        line_count=3,
        start_line=1,
        end_line=4,
    )


class TestSetpointFsm(unittest.TestCase):
    """Verify multi-line JSON validation, sequence monotonicity, version check, and lock latch."""

    def test_valid_telemetry_and_valve_cmd_transitions(self) -> None:
        lim = _make_limit()
        fsm = SetpointProtocolFsm("hx-01", "城北一号", lim)

        r1 = fsm.process_frame(
            _frame(
                "telemetry",
                "tel-1",
                {
                    "station": "城北一号换热站",
                    "seq": 1,
                    "ts": 100.0,
                    "supply_mpa": 0.90,
                    "return_mpa": 0.42,
                    "valve_pct": 42.0,
                    "pump_hz": 32.0,
                },
            ),
            lim,
        )
        self.assertEqual(r1.kind, FrameKind.TELEMETRY)
        assert r1.telemetry is not None
        self.assertEqual(r1.telemetry.station_name, "城北一号换热站")

        r2 = fsm.process_frame(
            _frame(
                "valve_cmd",
                "cmd-2",
                {
                    "station": "城北一号换热站",
                    "seq": 2,
                    "ts": 105.0,
                    "limit_version": "v2026.winter.01",
                    "mode": "AUTO",
                    "supply_mpa": 0.95,
                    "return_mpa": 0.44,
                    "target_valve_pct": 48.0,
                    "target_pump_hz": 34.0,
                },
            ),
            lim,
        )
        self.assertEqual(r2.kind, FrameKind.VALVE_CMD)
        assert r2.command is not None
        self.assertEqual(r2.command.requested_mode, ControlMode.AUTO)
        fsm.commit_mode_transition(ControlMode.AUTO)
        self.assertEqual(fsm.snapshot().mode, ControlMode.AUTO)

    def test_malformed_json_and_non_finite_number_rejected(self) -> None:
        lim = _make_limit()
        fsm = SetpointProtocolFsm("hx-01", "城北一号", lim)

        r_bad = fsm.process_frame(_frame("valve_cmd", "cmd-x", "{\"seq\": "), lim)
        self.assertEqual(r_bad.kind, FrameKind.FAULT)
        assert r_bad.fault is not None
        self.assertEqual(r_bad.fault.code, FaultCode.MALFORMED_JSON)

        r_nan = fsm.process_frame(
            _frame(
                "telemetry",
                "tel-nan",
                '{"seq": 1, "ts": 10.0, "supply_mpa": NaN, "return_mpa": 0.4, "valve_pct": 40, "pump_hz": 30}',
            ),
            lim,
        )
        self.assertEqual(r_nan.kind, FrameKind.FAULT)
        assert r_nan.fault is not None
        self.assertEqual(r_nan.fault.code, FaultCode.MISSING_FIELD)

    def test_sequence_regression_and_no_in_memory_retransmission_shortcut(self) -> None:
        lim = _make_limit()
        fsm = SetpointProtocolFsm("hx-01", "城北一号", lim)

        payload = {
            "seq": 5,
            "ts": 100.0,
            "limit_version": "v2026.winter.01",
            "mode": "AUTO",
            "supply_mpa": 0.94,
            "return_mpa": 0.44,
            "target_valve_pct": 45.0,
            "target_pump_hz": 33.0,
        }
        r1 = fsm.process_frame(_frame("valve_cmd", "cmd-5", payload), lim)
        self.assertEqual(r1.kind, FrameKind.VALVE_CMD)
        assert r1.command is not None
        self.assertFalse(r1.command.is_retransmission)

        # The FSM no longer keeps an in-memory retransmission shortcut and does
        # not advance the sequence cursor until a durable commit is confirmed.
        # A second frame with the same seq is therefore still parseable here;
        # the runtime either intercepts it via the durable ledger (committed
        # replay echo / sticky rejection) or, after a real commit, the cursor
        # advances explicitly through advance_committed_cursor.
        r_dup = fsm.process_frame(_frame("valve_cmd", "cmd-5", payload), lim)
        self.assertEqual(r_dup.kind, FrameKind.VALVE_CMD)

        # Once the commit is confirmed the cursor moves to seq 5, after which a
        # lower seq is a deterministic sequence regression.
        fsm.advance_committed_cursor(5, "cmd-5")
        r_reg = fsm.process_frame(_frame("valve_cmd", "cmd-4", {**payload, "seq": 4}), lim)
        self.assertEqual(r_reg.kind, FrameKind.FAULT)
        assert r_reg.fault is not None
        self.assertEqual(r_reg.fault.code, FaultCode.SEQUENCE_REGRESSION)

    def test_rejected_frame_does_not_consume_sequence_number(self) -> None:
        lim = _make_limit()
        fsm = SetpointProtocolFsm("hx-01", "城北一号", lim)
        payload = {
            "seq": 5,
            "ts": 100.0,
            "limit_version": "v2026.winter.01",
            "mode": "AUTO",
            "supply_mpa": 0.94,
            "return_mpa": 0.44,
            "target_valve_pct": 45.0,
            "target_pump_hz": 33.0,
        }
        fsm.process_frame(_frame("valve_cmd", "cmd-a", payload), lim)
        # No commit happened: cursor stays at 0 and seq 5 remains reusable.
        self.assertEqual(fsm.snapshot().last_seq, 0)
        r_reuse = fsm.process_frame(_frame("valve_cmd", "cmd-b", payload), lim)
        self.assertEqual(r_reuse.kind, FrameKind.VALVE_CMD)

    def test_stale_limit_version_rejected_after_policy_bump(self) -> None:
        lim1 = _make_limit("v2026.winter.01", 1)
        lim2 = _make_limit("v2026.winter.02", 2)
        fsm = SetpointProtocolFsm("hx-01", "城北一号", lim1)

        res = fsm.process_frame(
            _frame(
                "valve_cmd",
                "cmd-old",
                {
                    "seq": 1,
                    "ts": 100.0,
                    "limit_version": "v2026.winter.01",
                    "mode": "AUTO",
                    "supply_mpa": 0.92,
                    "return_mpa": 0.44,
                    "target_valve_pct": 44.0,
                    "target_pump_hz": 32.0,
                },
            ),
            lim2,
        )
        self.assertEqual(res.kind, FrameKind.FAULT)
        assert res.fault is not None
        self.assertEqual(res.fault.code, FaultCode.STALE_LIMIT_VERSION)

    def test_overpressure_lock_blocks_auto_until_maintenance_reset(self) -> None:
        lim = _make_limit()
        fsm = SetpointProtocolFsm("hx-01", "城北一号", lim)
        fsm.latch_overpressure_lock("supply ceiling trip")
        self.assertTrue(fsm.snapshot().interlock_latched)

        blocked = fsm.process_frame(
            _frame(
                "valve_cmd",
                "cmd-auto",
                {
                    "seq": 2,
                    "ts": 110.0,
                    "limit_version": "v2026.winter.01",
                    "mode": "AUTO",
                    "supply_mpa": 0.90,
                    "return_mpa": 0.44,
                    "target_valve_pct": 44.0,
                    "target_pump_hz": 32.0,
                },
            ),
            lim,
        )
        self.assertEqual(blocked.kind, FrameKind.FAULT)
        assert blocked.fault is not None
        self.assertEqual(blocked.fault.code, FaultCode.INTERLOCK_ACTIVE)

        reset_ok = fsm.process_frame(
            _frame(
                "valve_cmd",
                "cmd-reset",
                {
                    "seq": 3,
                    "ts": 115.0,
                    "limit_version": "v2026.winter.01",
                    "mode": "MAINTENANCE",
                    "reset_interlock": True,
                    "supply_mpa": 0.88,
                    "return_mpa": 0.44,
                    "target_valve_pct": 44.0,
                    "target_pump_hz": 32.0,
                },
            ),
            lim,
        )
        self.assertEqual(reset_ok.kind, FrameKind.VALVE_CMD)
        fsm.commit_mode_transition(ControlMode.MAINTENANCE, cleared_interlock=True)
        self.assertFalse(fsm.snapshot().interlock_latched)
        self.assertEqual(fsm.snapshot().mode, ControlMode.MAINTENANCE)

    def test_limit_notice_and_unsupported_event_type(self) -> None:
        lim = _make_limit()
        fsm = SetpointProtocolFsm("hx-01", "城北一号", lim)

        n_res = fsm.process_frame(
            _frame("limit_notice", "n-2", {"version_id": "v2026.winter.02", "revision": 2, "reason": "freeze"}),
            lim,
        )
        self.assertEqual(n_res.kind, FrameKind.LIMIT_NOTICE)
        assert n_res.limit_notice is not None
        self.assertEqual(n_res.limit_notice.revision, 2)

        bad_ev = fsm.process_frame(_frame("unknown_event", "u-1", {"seq": 1}), lim)
        self.assertEqual(bad_ev.kind, FrameKind.FAULT)
        assert bad_ev.fault is not None
        self.assertEqual(bad_ev.fault.code, FaultCode.MISSING_FIELD)


if __name__ == "__main__":
    unittest.main()
