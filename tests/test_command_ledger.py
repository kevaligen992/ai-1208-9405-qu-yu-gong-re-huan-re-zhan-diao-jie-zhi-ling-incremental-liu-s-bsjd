"""Tests for the durable command ledger adjudication in HeatStateStore."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from district_heat_parser.heat_state_db import (
    CommandLedgerState,
    HeatStateStore,
    canonical_command_fingerprint,
)


class TestCommandLedger(unittest.TestCase):
    """Ledger must durably distinguish COMMITTED and REJECTED command verdicts."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dhp_test_ledger_")
        self.db_path = Path(self._tmp.name) / "state.db"
        self.store = HeatStateStore(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def _fingerprint(self, valve: float = 48.5) -> str:
        return canonical_command_fingerprint(
            substation_id="hx-01",
            command_id="cmd-ledger",
            seq=1,
            mode="AUTO",
            limit_version_id="v2026.winter.01",
            supply_mpa=0.95,
            return_mpa=0.44,
            valve_pct=valve,
            pump_hz=34.0,
            event_ts=1733640010.0,
        )

    def test_commit_records_committed_ledger_entry_with_payload_identity(self) -> None:
        sha = self._fingerprint()
        self.store.commit_setpoint(
            substation_id="hx-01",
            command_id="cmd-ledger",
            seq=1,
            station_name="城北一号换热站",
            mode="AUTO",
            limit_version_id="v2026.winter.01",
            limit_revision=1,
            supply_mpa=0.95,
            return_mpa=0.44,
            valve_pct=48.5,
            pump_hz=34.0,
            event_ts=1733640010.0,
        )
        entry = self.store.get_command_ledger_entry("hx-01", "cmd-ledger")
        self.assertIsNotNone(entry)
        assert entry is not None
        self.assertEqual(entry.state, CommandLedgerState.COMMITTED)
        self.assertEqual(entry.payload_sha256, sha)
        self.assertEqual(entry.fault_code, "")

    def test_rejection_is_persisted_and_idempotent_across_restart(self) -> None:
        sha = self._fingerprint()
        first = self.store.record_command_rejection(
            substation_id="hx-01",
            command_id="cmd-reject",
            seq=2,
            payload_sha256=sha,
            fault_code="ERR_RAMP_EXCEEDED",
            detail="Valve step too large",
            limit_version_id="v2026.winter.01",
            limit_revision=1,
        )
        self.assertEqual(first.state, CommandLedgerState.REJECTED)

        # Re-recording the same rejected id returns the stored verdict (one row).
        second = self.store.record_command_rejection(
            substation_id="hx-01",
            command_id="cmd-reject",
            seq=2,
            payload_sha256="different-fingerprint-value",
            fault_code="ERR_OVERPRESSURE_LOCK",
            detail="Attempted verdict overwrite",
            limit_version_id="v2026.winter.02",
            limit_revision=2,
        )
        self.assertEqual(second.fault_code, "ERR_RAMP_EXCEEDED")
        self.assertEqual(second.payload_sha256, sha)

        self.store.close()
        reopened = HeatStateStore(self.db_path)
        try:
            loaded = reopened.get_command_ledger_entry("hx-01", "cmd-reject")
            self.assertIsNotNone(loaded)
            assert loaded is not None
            self.assertEqual(loaded.state, CommandLedgerState.REJECTED)
            self.assertEqual(loaded.fault_code, "ERR_RAMP_EXCEEDED")
        finally:
            reopened.close()
            self.store = reopened

    def test_fingerprint_detects_any_payload_change_under_same_command_id(self) -> None:
        base = self._fingerprint(valve=48.5)
        changed_valve = self._fingerprint(valve=77.0)
        self.assertNotEqual(base, changed_valve)

    def test_committed_lookup_by_command_id_uses_index_point_query(self) -> None:
        self.store.commit_setpoint(
            substation_id="hx-01",
            command_id="cmd-point",
            seq=3,
            station_name="城北一号换热站",
            mode="AUTO",
            limit_version_id="v2026.winter.01",
            limit_revision=1,
            supply_mpa=0.95,
            return_mpa=0.44,
            valve_pct=51.0,
            pump_hz=34.0,
            event_ts=1733640020.0,
        )
        row = self.store.get_committed_setpoint_by_command_id("hx-01", "cmd-point")
        self.assertIsNotNone(row)
        assert row is not None
        self.assertEqual(row.valve_pct, 51.0)
        self.assertIsNone(self.store.get_committed_setpoint_by_command_id("hx-01", "missing"))


if __name__ == "__main__":
    unittest.main()
