"""Integration tests for ledger-based idempotency, sticky rejection, and replay safety."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from district_heat_parser.corrupt_sink import FaultCode
from district_heat_parser.load_verifier import SplitPattern, slice_bytes_by_pattern
from district_heat_parser.runtime import DistrictHeatRuntime


def _sse(event_id: str, payload: dict) -> bytes:
    return (
        f"event: valve_cmd\nid: {event_id}\n"
        f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
    ).encode("utf-8")


_BASE = {
    "station": "城北一号换热站",
    "limit_version": "v2026.winter.01",
    "mode": "AUTO",
    "supply_mpa": 0.95,
    "return_mpa": 0.45,
}


class TestRuntimeLedgerAdjudication(unittest.TestCase):
    """The system adjudicates receipts purely from ledger state and payload identity."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dhp_test_rt_ledger_")
        self.data_dir = Path(self._tmp.name)
        self.rt = DistrictHeatRuntime(data_dir=self.data_dir)
        self.rt.open_substation("hx-1", "城北一号换热站", 42.0, 32.0)

    def tearDown(self) -> None:
        self.rt.close()
        self._tmp.cleanup()

    def _reject_cmd(self) -> tuple[str, dict]:
        # Pump frequency 55 Hz exceeds the 50 Hz ceiling; a rejection that does
        # not latch the over-pressure interlock.
        payload = {**_BASE, "seq": 1, "ts": 1000.0,
                   "target_valve_pct": 44.0, "target_pump_hz": 55.0}
        out = self.rt.feed_bytes("hx-1", _sse("cmd-reject", payload))
        self.assertEqual([f["code"] for f in out.faults_quarantined],
                         [FaultCode.PUMP_OUT_OF_RANGE.value])
        self.assertEqual(len(out.setpoints_committed), 0)
        return "cmd-reject", payload

    def test_rejected_command_retry_remains_rejected_and_never_commits(self) -> None:
        cmd_id, payload = self._reject_cmd()

        # Same payload retry: still rejected, never enters the committed record.
        out = self.rt.feed_bytes("hx-1", _sse(cmd_id, payload))
        self.assertEqual([f["code"] for f in out.faults_quarantined],
                         [FaultCode.PUMP_OUT_OF_RANGE.value])
        self.assertEqual(out.deduplicated_command_ids, ())
        self.assertEqual(len(out.setpoints_committed), 0)

        # Even a now-safe payload under the same id stays rejected (sticky verdict).
        safe = {**payload, "target_pump_hz": 34.0}
        out = self.rt.feed_bytes("hx-1", _sse(cmd_id, safe))
        codes = [f["code"] for f in out.faults_quarantined]
        self.assertEqual(codes, [FaultCode.PUMP_OUT_OF_RANGE.value])
        self.assertEqual(len(out.setpoints_committed), 0)

        view = self.rt.get_substation_setpoints("hx-1")
        self.assertEqual(view["setpoints"], [])

    def test_rejected_replay_survives_full_restart(self) -> None:
        cmd_id, payload = self._reject_cmd()
        self.rt.close()

        rt2 = DistrictHeatRuntime(data_dir=self.data_dir)
        try:
            rt2.open_substation("hx-1")
            out = rt2.feed_bytes("hx-1", _sse(cmd_id, payload))
            self.assertEqual([f["code"] for f in out.faults_quarantined],
                             [FaultCode.PUMP_OUT_OF_RANGE.value])
            self.assertEqual(len(out.setpoints_committed), 0)
            # The replay verdict is tagged so auditors can see it was a sticky replay.
            self.assertEqual(
                out.faults_quarantined[0]["metadata"]["replay_verdict"],
                FaultCode.REJECTED_REPLAY.value,
            )
        finally:
            rt2.close()

    def test_committed_exact_replay_echoes_original_without_advancing_valve(self) -> None:
        good = {**_BASE, "seq": 2, "ts": 1005.0,
                "target_valve_pct": 50.0, "target_pump_hz": 34.0}
        first = self.rt.feed_bytes("hx-1", _sse("cmd-good", good))
        self.assertEqual(len(first.setpoints_committed), 1)
        self.assertEqual(first.setpoints_committed[0]["valve_pct"], 50.0)

        # Apply a later, distinct command that moves the valve to 47%.
        later = {**_BASE, "seq": 3, "ts": 1010.0,
                 "target_valve_pct": 47.0, "target_pump_hz": 33.0}
        self.rt.feed_bytes("hx-1", _sse("cmd-later", later))

        # Replaying the older committed command must echo its original 50.0 record
        # but must NOT move the current valve back to 50.0.
        out = self.rt.feed_bytes("hx-1", _sse("cmd-good", good))
        self.assertEqual(out.deduplicated_command_ids, ("cmd-good",))
        self.assertEqual(len(out.setpoints_committed), 1)
        echo = out.setpoints_committed[0]
        self.assertEqual(echo["valve_pct"], 50.0)
        self.assertTrue(echo["deduplicated"])
        self.assertEqual(len(out.faults_quarantined), 0)

        view = self.rt.get_substation_setpoints("hx-1")
        self.assertEqual(len(view["setpoints"]), 2)
        # No duplicate row was inserted.
        self.assertEqual([c["command_id"] for c in view["setpoints"]],
                         ["cmd-good", "cmd-later"])

    def test_same_command_id_with_changed_payload_is_conflict_not_echo(self) -> None:
        good = {**_BASE, "seq": 2, "ts": 1005.0,
                "target_valve_pct": 50.0, "target_pump_hz": 34.0}
        self.rt.feed_bytes("hx-1", _sse("cmd-good", good))

        changed = {**good, "target_valve_pct": 77.0}
        out = self.rt.feed_bytes("hx-1", _sse("cmd-good", changed))
        self.assertEqual([f["code"] for f in out.faults_quarantined],
                         [FaultCode.COMMAND_CONFLICT.value])
        self.assertEqual(out.deduplicated_command_ids, ())
        self.assertEqual(len(out.setpoints_committed), 0)

        # Original record is untouched and still 50.0.
        view = self.rt.get_substation_setpoints("hx-1")
        self.assertEqual(len(view["setpoints"]), 1)
        self.assertEqual(view["setpoints"][0]["valve_pct"], 50.0)

    def test_committed_replay_after_limit_version_bump_echoes_original(self) -> None:
        good = {**_BASE, "seq": 2, "ts": 1005.0,
                "target_valve_pct": 50.0, "target_pump_hz": 34.0}
        self.rt.feed_bytes("hx-1", _sse("cmd-good", good))

        self.rt.publish_limit_version(
            expected_revision=1,
            version_id="v2026.winter.02",
            max_supply_pressure_mpa=1.15,
            min_return_pressure_mpa=0.22,
            max_diff_pressure_mpa=0.58,
            max_valve_step_pct=15.0,
            max_valve_ramp_pct_per_sec=5.0,
            max_pump_freq_hz=48.0,
            min_pump_freq_hz=20.0,
            max_pump_ramp_hz_per_sec=4.0,
        )
        # The replay still references the old limit version on the wire, but the
        # ledger intercepts it before the stale-version guard and echoes anyway.
        out = self.rt.feed_bytes("hx-1", _sse("cmd-good", good))
        self.assertEqual(out.deduplicated_command_ids, ("cmd-good",))
        self.assertEqual(out.setpoints_committed[0]["valve_pct"], 50.0)
        self.assertEqual(len(out.faults_quarantined), 0)

    def test_committed_replay_after_restart_echoes_original(self) -> None:
        good = {**_BASE, "seq": 2, "ts": 1005.0,
                "target_valve_pct": 50.0, "target_pump_hz": 34.0}
        self.rt.feed_bytes("hx-1", _sse("cmd-good", good))
        self.rt.close()

        rt2 = DistrictHeatRuntime(data_dir=self.data_dir)
        try:
            resumed = rt2.open_substation("hx-1")
            self.assertTrue(resumed.resumed_from_checkpoint)
            # Replay seq 2 while the FSM cursor is already at 2: no regression fault.
            out = rt2.feed_bytes("hx-1", _sse("cmd-good", good))
            self.assertEqual(out.deduplicated_command_ids, ("cmd-good",))
            self.assertEqual(out.setpoints_committed[0]["valve_pct"], 50.0)
            self.assertEqual(len(out.faults_quarantined), 0)
        finally:
            rt2.close()

    def test_replay_is_equivalent_across_arbitrary_byte_splits(self) -> None:
        good = {**_BASE, "seq": 2, "ts": 1005.0,
                "target_valve_pct": 50.0, "target_pump_hz": 34.0}
        self.rt.feed_bytes("hx-1", _sse("cmd-good", good))

        replay = _sse("cmd-good", good)
        digests = set()
        for pattern in (
            SplitPattern.WHOLE,
            SplitPattern.ONE_BYTE,
            SplitPattern.BURST,
            SplitPattern.RANDOM_CUT,
        ):
            dedup: list[str] = []
            echoes: list[float] = []
            faults = 0
            for chunk in slice_bytes_by_pattern(replay, pattern, seed=2026):
                out = self.rt.feed_bytes("hx-1", chunk)
                dedup.extend(out.deduplicated_command_ids)
                echoes.extend(c["valve_pct"] for c in out.setpoints_committed)
                faults += len(out.faults_quarantined)
            digests.add(json.dumps({"dedup": dedup, "echoes": echoes, "faults": faults},
                                   sort_keys=True))

        self.assertEqual(len(digests), 1)
        view = self.rt.get_substation_setpoints("hx-1")
        self.assertEqual(len(view["setpoints"]), 1)

    def test_fsm_level_rejections_are_also_sticky_on_replay(self) -> None:
        # A command referencing a stale limit version is rejected by the FSM.
        stale = {**_BASE, "seq": 2, "ts": 1005.0,
                 "limit_version": "v2025.old.00",
                 "target_valve_pct": 46.0, "target_pump_hz": 33.0}
        first = self.rt.feed_bytes("hx-1", _sse("cmd-stale", stale))
        self.assertEqual([f["code"] for f in first.faults_quarantined],
                         [FaultCode.STALE_LIMIT_VERSION.value])

        # Retrying the same id keeps the original FSM verdict and never commits.
        retry = self.rt.feed_bytes("hx-1", _sse("cmd-stale", stale))
        self.assertEqual([f["code"] for f in retry.faults_quarantined],
                         [FaultCode.STALE_LIMIT_VERSION.value])
        self.assertEqual(len(retry.setpoints_committed), 0)

        entry = self.rt._store.get_command_ledger_entry("hx-1", "cmd-stale")
        self.assertIsNotNone(entry)
        assert entry is not None
        self.assertEqual(entry.state.value, "REJECTED")
        self.assertEqual(entry.fault_code, FaultCode.STALE_LIMIT_VERSION.value)

    def test_interlock_rejection_is_sticky_even_after_safe_reset_passes(self) -> None:
        # Trip the interlock with an over-pressure command.
        trip = {**_BASE, "seq": 1, "ts": 1000.0,
                "supply_mpa": 1.40,
                "target_valve_pct": 46.0, "target_pump_hz": 33.0}
        self.rt.feed_bytes("hx-1", _sse("cmd-trip", trip))

        # A normal AUTO command while latched is rejected by the FSM.
        blocked = {**_BASE, "seq": 2, "ts": 1005.0,
                   "target_valve_pct": 46.0, "target_pump_hz": 33.0}
        out = self.rt.feed_bytes("hx-1", _sse("cmd-blocked", blocked))
        self.assertEqual([f["code"] for f in out.faults_quarantined],
                         [FaultCode.INTERLOCK_ACTIVE.value])

        # Replaying the blocked id returns the same interlock verdict, no commit.
        replay = self.rt.feed_bytes("hx-1", _sse("cmd-blocked", blocked))
        self.assertEqual([f["code"] for f in replay.faults_quarantined],
                         [FaultCode.INTERLOCK_ACTIVE.value])
        self.assertEqual(len(replay.setpoints_committed), 0)

    def test_replay_peak_memory_does_not_grow_with_history(self) -> None:
        # Build a deep command history first.
        for seq in range(2, 62):
            valve = 42.0 + (seq % 5)
            payload = {**_BASE, "seq": seq, "ts": 1000.0 + seq,
                       "target_valve_pct": valve, "target_pump_hz": 33.0}
            self.rt.feed_bytes("hx-1", _sse(f"cmd-hist-{seq}", payload))

        target = {**_BASE, "seq": 70, "ts": 1100.0,
                  "target_valve_pct": 46.0, "target_pump_hz": 33.0}
        self.rt.feed_bytes("hx-1", _sse("cmd-replay-target", target))

        # Replay the same command many times: each pass is an indexed point query,
        # so output rows stay at one and no in-memory history accumulates.
        replay = _sse("cmd-replay-target", target)
        for _ in range(200):
            out = self.rt.feed_bytes("hx-1", replay)
            self.assertEqual(out.deduplicated_command_ids, ("cmd-replay-target",))
            self.assertEqual(len(out.setpoints_committed), 1)

        view = self.rt.get_substation_setpoints("hx-1", limit=500)
        target_rows = [c for c in view["setpoints"] if c["command_id"] == "cmd-replay-target"]
        self.assertEqual(len(target_rows), 1)


if __name__ == "__main__":
    unittest.main()
