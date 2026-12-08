"""Unit tests for heat_state_db SQLite WAL persistence and optimistic locking."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from district_heat_parser.heat_state_db import (
    DbStorageError,
    HeatStateStore,
    SessionCheckpoint,
    VersionConflictError,
)


class TestHeatStateDb(unittest.TestCase):
    """Verify WAL persistence, CAS revisions, idempotent commits, and checkpoints."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dhp_test_db_")
        self.db_path = Path(self._tmp.name) / "state.db"
        self.store = HeatStateStore(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_wal_mode_and_baseline_limit_initialized(self) -> None:
        self.assertEqual(self.store.journal_mode(), "wal")
        active = self.store.get_active_limit_version()
        self.assertEqual(active.revision, 1)
        self.assertEqual(active.version_id, "v2026.winter.01")
        self.assertAlmostEqual(active.max_supply_pressure_mpa, 1.25)

    def test_publish_limit_version_optimistic_lock_success_and_conflict(self) -> None:
        v2 = self.store.publish_limit_version(
            expected_revision=1,
            version_id="v2026.winter.02",
            max_supply_pressure_mpa=1.18,
            min_return_pressure_mpa=0.22,
            max_diff_pressure_mpa=0.60,
            max_valve_step_pct=15.0,
            max_valve_ramp_pct_per_sec=5.0,
            max_pump_freq_hz=48.0,
            min_pump_freq_hz=20.0,
            max_pump_ramp_hz_per_sec=4.0,
            reason="cold_snap",
        )
        self.assertEqual(v2.revision, 2)
        self.assertEqual(self.store.get_active_limit_version().version_id, "v2026.winter.02")

        with self.assertRaises(VersionConflictError) as ctx:
            self.store.publish_limit_version(
                expected_revision=1,
                version_id="v2026.winter.stale",
                max_supply_pressure_mpa=1.10,
                min_return_pressure_mpa=0.22,
                max_diff_pressure_mpa=0.55,
                max_valve_step_pct=15.0,
                max_valve_ramp_pct_per_sec=5.0,
                max_pump_freq_hz=48.0,
                min_pump_freq_hz=20.0,
                max_pump_ramp_hz_per_sec=4.0,
            )
        self.assertEqual(ctx.exception.expected_revision, 1)
        self.assertEqual(ctx.exception.actual_revision, 2)

    def test_invalid_limit_profile_rejected(self) -> None:
        with self.assertRaises(DbStorageError):
            self.store.publish_limit_version(
                expected_revision=1,
                version_id="v2026.bad",
                max_supply_pressure_mpa=0.5,
                min_return_pressure_mpa=0.6,
                max_diff_pressure_mpa=0.4,
                max_valve_step_pct=15.0,
                max_valve_ramp_pct_per_sec=5.0,
                max_pump_freq_hz=48.0,
                min_pump_freq_hz=20.0,
                max_pump_ramp_hz_per_sec=4.0,
            )
        self.assertEqual(self.store.get_active_limit_version().revision, 1)

    def test_idempotent_setpoint_commit_deduplicates_retries(self) -> None:
        first = self.store.commit_setpoint(
            substation_id="hx-01",
            command_id="cmd-101",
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
        second = self.store.commit_setpoint(
            substation_id="hx-01",
            command_id="cmd-101",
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
        self.assertFalse(first.deduplicated)
        self.assertTrue(second.deduplicated)
        self.assertEqual(first.record.payload_sha256, second.record.payload_sha256)
        self.assertEqual(len(self.store.list_committed_setpoints("hx-01")), 1)

    def test_checkpoint_persistence_across_reopen(self) -> None:
        cp = SessionCheckpoint(
            substation_id="hx-east-04",
            display_name="东区四号换热站",
            control_mode="AUTO",
            last_seq=12,
            last_command_id="cmd-012",
            last_valve_pct=53.5,
            last_pump_hz=36.0,
            last_event_ts=1733640120.0,
            bound_limit_version="v2026.winter.01",
            bound_limit_revision=1,
            interlock_latched=False,
            bytes_processed=4096,
            updated_at=1733640121.0,
        )
        self.store.save_checkpoint(cp)
        self.store.close()

        reopened = HeatStateStore(self.db_path)
        try:
            loaded = reopened.load_checkpoint("hx-east-04")
            self.assertIsNotNone(loaded)
            assert loaded is not None
            self.assertEqual(loaded.last_seq, 12)
            self.assertEqual(loaded.display_name, "东区四号换热站")
            self.assertAlmostEqual(loaded.last_valve_pct, 53.5)
        finally:
            self.store = reopened

    def test_quarantine_audit_recording_and_filtering(self) -> None:
        self.store.record_quarantine_audit(
            substation_id="hx-01",
            error_code="ERR_OVERPRESSURE_LOCK",
            detail="Supply pressure 1.48 MPa exceeded ceiling",
            limit_version_id="v2026.winter.01",
            raw_excerpt="data: {\"supply_mpa\": 1.48}",
            metadata={"supply_mpa": 1.48},
        )
        self.store.record_quarantine_audit(
            substation_id="hx-02",
            error_code="ERR_MALFORMED_JSON",
            detail="Broken payload",
            limit_version_id="v2026.winter.01",
            raw_excerpt="data: {bad",
        )
        hx1 = self.store.list_quarantine_audit("hx-01")
        all_rows = self.store.list_quarantine_audit()
        self.assertEqual(len(hx1), 1)
        self.assertEqual(hx1[0].error_code, "ERR_OVERPRESSURE_LOCK")
        self.assertEqual(len(all_rows), 2)


if __name__ == "__main__":
    unittest.main()
