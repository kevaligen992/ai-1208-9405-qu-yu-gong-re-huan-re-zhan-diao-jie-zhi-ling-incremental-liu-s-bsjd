"""SQLite WAL state persistence service for district heating substations."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from district_heat_parser.heat_state_db.contracts import (
    CommitOutcome,
    CommandLedgerEntry,
    CommandLedgerState,
    CommittedSetpoint,
    DbErrorCode,
    DbStorageError,
    LimitVersion,
    QuarantineAuditRecord,
    SessionCheckpoint,
    VersionConflictError,
)


def canonical_command_fingerprint(
    substation_id: str,
    command_id: str,
    seq: int,
    mode: str,
    limit_version_id: str,
    supply_mpa: float,
    return_mpa: float,
    valve_pct: float,
    pump_hz: float,
    reset_interlock: bool = False,
    event_ts: float = 0.0,
) -> str:
    """Compute the canonical SHA-256 identity of a command's original payload.

    The fingerprint is deterministic across restarts and byte-stream
    re-splitting: identical logical directives always hash to the same value,
    while any payload change under the same command_id produces a different
    identity and can therefore be detected as a conflict.
    """
    digest_input = (
        f"{substation_id}|{command_id}|{int(seq)}|{mode}|{limit_version_id}|"
        f"{float(supply_mpa):.4f}|{float(return_mpa):.4f}|"
        f"{float(valve_pct):.3f}|{float(pump_hz):.3f}|"
        f"{1 if reset_interlock else 0}|{float(event_ts):.3f}"
    )
    return hashlib.sha256(digest_input.encode("utf-8")).hexdigest()


def default_limit_version() -> LimitVersion:
    """Return baseline winter heating hydraulic safety policy."""
    return LimitVersion(
        version_id="v2026.winter.01",
        revision=1,
        max_supply_pressure_mpa=1.25,
        min_return_pressure_mpa=0.20,
        max_diff_pressure_mpa=0.65,
        max_valve_step_pct=18.0,
        max_valve_ramp_pct_per_sec=6.0,
        max_pump_freq_hz=50.0,
        min_pump_freq_hz=18.0,
        max_pump_ramp_hz_per_sec=4.5,
        reason="initial_winter_baseline",
        created_at=time.time(),
    )


class HeatStateStore:
    """Thread-safe SQLite WAL repository for limits, setpoints, checkpoints, and faults."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self._db_path),
            timeout=15.0,
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._configure_pragmas()
        self._init_schema()
        self._ensure_baseline_limit()

    def _configure_pragmas(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.execute("PRAGMA busy_timeout=5000;")

    def _init_schema(self) -> None:
        schema_sql = """
        CREATE TABLE IF NOT EXISTS limit_versions (
            revision INTEGER PRIMARY KEY,
            version_id TEXT NOT NULL UNIQUE,
            max_supply_pressure_mpa REAL NOT NULL,
            min_return_pressure_mpa REAL NOT NULL,
            max_diff_pressure_mpa REAL NOT NULL,
            max_valve_step_pct REAL NOT NULL,
            max_valve_ramp_pct_per_sec REAL NOT NULL,
            max_pump_freq_hz REAL NOT NULL,
            min_pump_freq_hz REAL NOT NULL,
            max_pump_ramp_hz_per_sec REAL NOT NULL,
            reason TEXT NOT NULL,
            created_at REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS committed_setpoints (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            substation_id TEXT NOT NULL,
            command_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            station_name TEXT NOT NULL,
            mode TEXT NOT NULL,
            limit_version_id TEXT NOT NULL,
            limit_revision INTEGER NOT NULL,
            supply_mpa REAL NOT NULL,
            return_mpa REAL NOT NULL,
            diff_mpa REAL NOT NULL,
            valve_pct REAL NOT NULL,
            pump_hz REAL NOT NULL,
            event_ts REAL NOT NULL,
            committed_at REAL NOT NULL,
            payload_sha256 TEXT NOT NULL,
            UNIQUE(substation_id, command_id)
        );

        CREATE INDEX IF NOT EXISTS idx_setpoints_station_seq
            ON committed_setpoints(substation_id, seq);

        CREATE TABLE IF NOT EXISTS command_ledger (
            substation_id TEXT NOT NULL,
            command_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            state TEXT NOT NULL,
            payload_sha256 TEXT NOT NULL,
            fault_code TEXT NOT NULL,
            detail TEXT NOT NULL,
            limit_version_id TEXT NOT NULL,
            limit_revision INTEGER NOT NULL,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            PRIMARY KEY (substation_id, command_id)
        );

        CREATE INDEX IF NOT EXISTS idx_command_ledger_station_state
            ON command_ledger(substation_id, state);

        CREATE TABLE IF NOT EXISTS session_checkpoints (
            substation_id TEXT PRIMARY KEY,
            display_name TEXT NOT NULL,
            control_mode TEXT NOT NULL,
            last_seq INTEGER NOT NULL,
            last_command_id TEXT NOT NULL,
            last_valve_pct REAL NOT NULL,
            last_pump_hz REAL NOT NULL,
            last_event_ts REAL NOT NULL,
            bound_limit_version TEXT NOT NULL,
            bound_limit_revision INTEGER NOT NULL,
            interlock_latched INTEGER NOT NULL,
            bytes_processed INTEGER NOT NULL,
            updated_at REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS quarantine_audit (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            substation_id TEXT NOT NULL,
            error_code TEXT NOT NULL,
            detail TEXT NOT NULL,
            limit_version_id TEXT NOT NULL,
            raw_excerpt TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            created_at REAL NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_quarantine_station
            ON quarantine_audit(substation_id, id);
        """
        with self._lock:
            self._conn.executescript(schema_sql)

    def _ensure_baseline_limit(self) -> None:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS cnt FROM limit_versions").fetchone()
            if row and int(row["cnt"]) == 0:
                base = default_limit_version()
                base.validate()
                self._conn.execute(
                    """
                    INSERT INTO limit_versions (
                        revision, version_id, max_supply_pressure_mpa, min_return_pressure_mpa,
                        max_diff_pressure_mpa, max_valve_step_pct, max_valve_ramp_pct_per_sec,
                        max_pump_freq_hz, min_pump_freq_hz, max_pump_ramp_hz_per_sec,
                        reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        base.revision,
                        base.version_id,
                        base.max_supply_pressure_mpa,
                        base.min_return_pressure_mpa,
                        base.max_diff_pressure_mpa,
                        base.max_valve_step_pct,
                        base.max_valve_ramp_pct_per_sec,
                        base.max_pump_freq_hz,
                        base.min_pump_freq_hz,
                        base.max_pump_ramp_hz_per_sec,
                        base.reason,
                        base.created_at,
                    ),
                )

    def journal_mode(self) -> str:
        """Inspect active SQLite journal mode."""
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    def get_active_limit_version(self) -> LimitVersion:
        """Fetch latest published safety limit version."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM limit_versions ORDER BY revision DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise DbStorageError(DbErrorCode.NOT_FOUND, "No safety limit version configured")
            return self._row_to_limit(row)

    def get_limit_version_by_id(self, version_id: str) -> LimitVersion | None:
        """Fetch a specific safety limit version by identifier."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM limit_versions WHERE version_id = ?",
                (version_id,),
            ).fetchone()
            return self._row_to_limit(row) if row is not None else None

    def list_limit_versions(self) -> list[LimitVersion]:
        """List all safety limit versions ordered by ascending revision."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM limit_versions ORDER BY revision ASC"
            ).fetchall()
            return [self._row_to_limit(r) for r in rows]

    def publish_limit_version(
        self,
        expected_revision: int,
        version_id: str,
        max_supply_pressure_mpa: float,
        min_return_pressure_mpa: float,
        max_diff_pressure_mpa: float,
        max_valve_step_pct: float,
        max_valve_ramp_pct_per_sec: float,
        max_pump_freq_hz: float,
        min_pump_freq_hz: float,
        max_pump_ramp_hz_per_sec: float,
        reason: str = "emergency_update",
    ) -> LimitVersion:
        """Atomically publish a new limit version guarded by optimistic revision CAS."""
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                row = self._conn.execute(
                    "SELECT MAX(revision) AS max_rev FROM limit_versions"
                ).fetchone()
                current_rev = int(row["max_rev"]) if row and row["max_rev"] is not None else 0
                if current_rev != expected_revision:
                    self._conn.execute("ROLLBACK;")
                    raise VersionConflictError(expected_revision, current_rev)

                candidate = LimitVersion(
                    version_id=version_id,
                    revision=current_rev + 1,
                    max_supply_pressure_mpa=float(max_supply_pressure_mpa),
                    min_return_pressure_mpa=float(min_return_pressure_mpa),
                    max_diff_pressure_mpa=float(max_diff_pressure_mpa),
                    max_valve_step_pct=float(max_valve_step_pct),
                    max_valve_ramp_pct_per_sec=float(max_valve_ramp_pct_per_sec),
                    max_pump_freq_hz=float(max_pump_freq_hz),
                    min_pump_freq_hz=float(min_pump_freq_hz),
                    max_pump_ramp_hz_per_sec=float(max_pump_ramp_hz_per_sec),
                    reason=reason,
                    created_at=now,
                )
                candidate.validate()

                self._conn.execute(
                    """
                    INSERT INTO limit_versions (
                        revision, version_id, max_supply_pressure_mpa, min_return_pressure_mpa,
                        max_diff_pressure_mpa, max_valve_step_pct, max_valve_ramp_pct_per_sec,
                        max_pump_freq_hz, min_pump_freq_hz, max_pump_ramp_hz_per_sec,
                        reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        candidate.revision,
                        candidate.version_id,
                        candidate.max_supply_pressure_mpa,
                        candidate.min_return_pressure_mpa,
                        candidate.max_diff_pressure_mpa,
                        candidate.max_valve_step_pct,
                        candidate.max_valve_ramp_pct_per_sec,
                        candidate.max_pump_freq_hz,
                        candidate.min_pump_freq_hz,
                        candidate.max_pump_ramp_hz_per_sec,
                        candidate.reason,
                        candidate.created_at,
                    ),
                )
                self._conn.execute("COMMIT;")
                return candidate
            except sqlite3.IntegrityError as exc:
                self._conn.execute("ROLLBACK;")
                raise DbStorageError(DbErrorCode.INTEGRITY_VIOLATION, str(exc)) from exc
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK;")
                raise

    def commit_setpoint(
        self,
        substation_id: str,
        command_id: str,
        seq: int,
        station_name: str,
        mode: str,
        limit_version_id: str,
        limit_revision: int,
        supply_mpa: float,
        return_mpa: float,
        valve_pct: float,
        pump_hz: float,
        event_ts: float,
    ) -> CommitOutcome:
        """Persist a validated setpoint package idempotently on (substation_id, command_id)."""
        diff_mpa = round(supply_mpa - return_mpa, 6)
        now = time.time()
        payload_sha = canonical_command_fingerprint(
            substation_id=substation_id,
            command_id=command_id,
            seq=seq,
            mode=mode,
            limit_version_id=limit_version_id,
            supply_mpa=supply_mpa,
            return_mpa=return_mpa,
            valve_pct=valve_pct,
            pump_hz=pump_hz,
            event_ts=event_ts,
        )

        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute(
                    """
                    SELECT * FROM committed_setpoints
                    WHERE substation_id = ? AND command_id = ?
                    """,
                    (substation_id, command_id),
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT;")
                    return CommitOutcome(record=self._row_to_setpoint(existing), deduplicated=True)

                self._conn.execute(
                    """
                    INSERT INTO committed_setpoints (
                        substation_id, command_id, seq, station_name, mode,
                        limit_version_id, limit_revision, supply_mpa, return_mpa,
                        diff_mpa, valve_pct, pump_hz, event_ts, committed_at, payload_sha256
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        substation_id,
                        command_id,
                        seq,
                        station_name,
                        mode,
                        limit_version_id,
                        limit_revision,
                        supply_mpa,
                        return_mpa,
                        diff_mpa,
                        valve_pct,
                        pump_hz,
                        event_ts,
                        now,
                        payload_sha,
                    ),
                )
                # Durable ledger adjudication: the command id is now COMMITTED with
                # its original payload identity. A prior REJECTED row must never be
                # overwritten, so the upsert only fills absent ledger entries.
                self._conn.execute(
                    """
                    INSERT INTO command_ledger (
                        substation_id, command_id, seq, state, payload_sha256,
                        fault_code, detail, limit_version_id, limit_revision,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, '', '', ?, ?, ?, ?)
                    ON CONFLICT(substation_id, command_id) DO NOTHING
                    """,
                    (
                        substation_id,
                        command_id,
                        seq,
                        CommandLedgerState.COMMITTED.value,
                        payload_sha,
                        limit_version_id,
                        limit_revision,
                        now,
                        now,
                    ),
                )
                self._conn.execute("COMMIT;")
                record = CommittedSetpoint(
                    substation_id=substation_id,
                    command_id=command_id,
                    seq=seq,
                    station_name=station_name,
                    mode=mode,
                    limit_version_id=limit_version_id,
                    limit_revision=limit_revision,
                    supply_mpa=supply_mpa,
                    return_mpa=return_mpa,
                    diff_mpa=diff_mpa,
                    valve_pct=valve_pct,
                    pump_hz=pump_hz,
                    event_ts=event_ts,
                    committed_at=now,
                    payload_sha256=payload_sha,
                )
                return CommitOutcome(record=record, deduplicated=False)
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK;")
                raise

    def get_last_committed_setpoint(self, substation_id: str) -> CommittedSetpoint | None:
        """Fetch most recently committed setpoint for a substation."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM committed_setpoints
                WHERE substation_id = ?
                ORDER BY seq DESC, id DESC
                LIMIT 1
                """,
                (substation_id,),
            ).fetchone()
            return self._row_to_setpoint(row) if row is not None else None

    def list_committed_setpoints(self, substation_id: str, limit: int = 100) -> list[CommittedSetpoint]:
        """List committed setpoints for a substation ordered by sequence."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM committed_setpoints
                WHERE substation_id = ?
                ORDER BY seq ASC, id ASC
                LIMIT ?
                """,
                (substation_id, max(1, int(limit))),
            ).fetchall()
            return [self._row_to_setpoint(r) for r in rows]

    def get_command_ledger_entry(
        self,
        substation_id: str,
        command_id: str,
    ) -> CommandLedgerEntry | None:
        """Point-index lookup of the durable adjudication state for a command id."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM command_ledger
                WHERE substation_id = ? AND command_id = ?
                """,
                (substation_id, command_id),
            ).fetchone()
            return self._row_to_ledger_entry(row) if row is not None else None

    def record_command_rejection(
        self,
        substation_id: str,
        command_id: str,
        seq: int,
        payload_sha256: str,
        fault_code: str,
        detail: str,
        limit_version_id: str,
        limit_revision: int,
    ) -> CommandLedgerEntry:
        """Persist a safety rejection so retries remain rejected across restarts.

        A rejection is recorded exactly once per command id: repeated identical
        retransmissions return the stored verdict rather than creating new rows,
        keeping replay memory and table growth independent of replay length.
        A command id that has already committed can never be downgraded.
        """
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute(
                    """
                    SELECT * FROM command_ledger
                    WHERE substation_id = ? AND command_id = ?
                    """,
                    (substation_id, command_id),
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT;")
                    return self._row_to_ledger_entry(existing)

                self._conn.execute(
                    """
                    INSERT INTO command_ledger (
                        substation_id, command_id, seq, state, payload_sha256,
                        fault_code, detail, limit_version_id, limit_revision,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        substation_id,
                        command_id,
                        int(seq),
                        CommandLedgerState.REJECTED.value,
                        payload_sha256,
                        fault_code,
                        detail,
                        limit_version_id,
                        int(limit_revision),
                        now,
                        now,
                    ),
                )
                self._conn.execute("COMMIT;")
                return CommandLedgerEntry(
                    substation_id=substation_id,
                    command_id=command_id,
                    seq=int(seq),
                    state=CommandLedgerState.REJECTED,
                    payload_sha256=payload_sha256,
                    fault_code=fault_code,
                    detail=detail,
                    limit_version_id=limit_version_id,
                    limit_revision=int(limit_revision),
                    created_at=now,
                    updated_at=now,
                )
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK;")
                raise

    def get_committed_setpoint_by_command_id(
        self,
        substation_id: str,
        command_id: str,
    ) -> CommittedSetpoint | None:
        """Index lookup of one committed setpoint by idempotency key."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM committed_setpoints
                WHERE substation_id = ? AND command_id = ?
                """,
                (substation_id, command_id),
            ).fetchone()
            return self._row_to_setpoint(row) if row is not None else None

    def save_checkpoint(self, checkpoint: SessionCheckpoint) -> None:
        """Upsert substation stream session checkpoint atomically."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                self._conn.execute(
                    """
                    INSERT INTO session_checkpoints (
                        substation_id, display_name, control_mode, last_seq, last_command_id,
                        last_valve_pct, last_pump_hz, last_event_ts, bound_limit_version,
                        bound_limit_revision, interlock_latched, bytes_processed, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(substation_id) DO UPDATE SET
                        display_name=excluded.display_name,
                        control_mode=excluded.control_mode,
                        last_seq=excluded.last_seq,
                        last_command_id=excluded.last_command_id,
                        last_valve_pct=excluded.last_valve_pct,
                        last_pump_hz=excluded.last_pump_hz,
                        last_event_ts=excluded.last_event_ts,
                        bound_limit_version=excluded.bound_limit_version,
                        bound_limit_revision=excluded.bound_limit_revision,
                        interlock_latched=excluded.interlock_latched,
                        bytes_processed=excluded.bytes_processed,
                        updated_at=excluded.updated_at
                    """,
                    (
                        checkpoint.substation_id,
                        checkpoint.display_name,
                        checkpoint.control_mode,
                        checkpoint.last_seq,
                        checkpoint.last_command_id,
                        checkpoint.last_valve_pct,
                        checkpoint.last_pump_hz,
                        checkpoint.last_event_ts,
                        checkpoint.bound_limit_version,
                        checkpoint.bound_limit_revision,
                        1 if checkpoint.interlock_latched else 0,
                        checkpoint.bytes_processed,
                        checkpoint.updated_at,
                    ),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK;")
                raise

    def load_checkpoint(self, substation_id: str) -> SessionCheckpoint | None:
        """Load persisted session checkpoint if present."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM session_checkpoints WHERE substation_id = ?",
                (substation_id,),
            ).fetchone()
            if row is None:
                return None
            return SessionCheckpoint(
                substation_id=str(row["substation_id"]),
                display_name=str(row["display_name"]),
                control_mode=str(row["control_mode"]),
                last_seq=int(row["last_seq"]),
                last_command_id=str(row["last_command_id"]),
                last_valve_pct=float(row["last_valve_pct"]),
                last_pump_hz=float(row["last_pump_hz"]),
                last_event_ts=float(row["last_event_ts"]),
                bound_limit_version=str(row["bound_limit_version"]),
                bound_limit_revision=int(row["bound_limit_revision"]),
                interlock_latched=bool(row["interlock_latched"]),
                bytes_processed=int(row["bytes_processed"]),
                updated_at=float(row["updated_at"]),
            )

    def record_quarantine_audit(
        self,
        substation_id: str,
        error_code: str,
        detail: str,
        limit_version_id: str,
        raw_excerpt: str,
        metadata: dict[str, Any] | None = None,
    ) -> QuarantineAuditRecord:
        """Persist a quarantine event summary for audit review."""
        now = time.time()
        excerpt = raw_excerpt[:240]
        meta_obj = dict(metadata or {})
        meta_json = json.dumps(meta_obj, ensure_ascii=False, sort_keys=True)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = self._conn.execute(
                    """
                    INSERT INTO quarantine_audit (
                        substation_id, error_code, detail, limit_version_id,
                        raw_excerpt, metadata_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (substation_id, error_code, detail, limit_version_id, excerpt, meta_json, now),
                )
                row_id = int(cur.lastrowid or 0)
                self._conn.execute("COMMIT;")
                return QuarantineAuditRecord(
                    record_id=row_id,
                    substation_id=substation_id,
                    error_code=error_code,
                    detail=detail,
                    limit_version_id=limit_version_id,
                    raw_excerpt=excerpt,
                    created_at=now,
                    metadata=meta_obj,
                )
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK;")
                raise

    def list_quarantine_audit(self, substation_id: str | None = None, limit: int = 100) -> list[QuarantineAuditRecord]:
        """List quarantine audit records optionally filtered by substation."""
        with self._lock:
            if substation_id:
                rows = self._conn.execute(
                    """
                    SELECT * FROM quarantine_audit
                    WHERE substation_id = ?
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (substation_id, max(1, int(limit))),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM quarantine_audit ORDER BY id ASC LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
            result: list[QuarantineAuditRecord] = []
            for row in rows:
                try:
                    meta = json.loads(str(row["metadata_json"]))
                except json.JSONDecodeError:
                    meta = {}
                result.append(
                    QuarantineAuditRecord(
                        record_id=int(row["id"]),
                        substation_id=str(row["substation_id"]),
                        error_code=str(row["error_code"]),
                        detail=str(row["detail"]),
                        limit_version_id=str(row["limit_version_id"]),
                        raw_excerpt=str(row["raw_excerpt"]),
                        created_at=float(row["created_at"]),
                        metadata=meta,
                    )
                )
            return result

    def close(self) -> None:
        """Close underlying SQLite connection safely."""
        with self._lock:
            self._conn.close()

    @staticmethod
    def _row_to_limit(row: sqlite3.Row) -> LimitVersion:
        return LimitVersion(
            version_id=str(row["version_id"]),
            revision=int(row["revision"]),
            max_supply_pressure_mpa=float(row["max_supply_pressure_mpa"]),
            min_return_pressure_mpa=float(row["min_return_pressure_mpa"]),
            max_diff_pressure_mpa=float(row["max_diff_pressure_mpa"]),
            max_valve_step_pct=float(row["max_valve_step_pct"]),
            max_valve_ramp_pct_per_sec=float(row["max_valve_ramp_pct_per_sec"]),
            max_pump_freq_hz=float(row["max_pump_freq_hz"]),
            min_pump_freq_hz=float(row["min_pump_freq_hz"]),
            max_pump_ramp_hz_per_sec=float(row["max_pump_ramp_hz_per_sec"]),
            reason=str(row["reason"]),
            created_at=float(row["created_at"]),
        )

    @staticmethod
    def _row_to_setpoint(row: sqlite3.Row) -> CommittedSetpoint:
        return CommittedSetpoint(
            substation_id=str(row["substation_id"]),
            command_id=str(row["command_id"]),
            seq=int(row["seq"]),
            station_name=str(row["station_name"]),
            mode=str(row["mode"]),
            limit_version_id=str(row["limit_version_id"]),
            limit_revision=int(row["limit_revision"]),
            supply_mpa=float(row["supply_mpa"]),
            return_mpa=float(row["return_mpa"]),
            diff_mpa=float(row["diff_mpa"]),
            valve_pct=float(row["valve_pct"]),
            pump_hz=float(row["pump_hz"]),
            event_ts=float(row["event_ts"]),
            committed_at=float(row["committed_at"]),
            payload_sha256=str(row["payload_sha256"]),
        )

    @staticmethod
    def _row_to_ledger_entry(row: sqlite3.Row) -> CommandLedgerEntry:
        state_raw = str(row["state"])
        try:
            state = CommandLedgerState(state_raw)
        except ValueError:
            state = CommandLedgerState.REJECTED
        return CommandLedgerEntry(
            substation_id=str(row["substation_id"]),
            command_id=str(row["command_id"]),
            seq=int(row["seq"]),
            state=state,
            payload_sha256=str(row["payload_sha256"]),
            fault_code=str(row["fault_code"]),
            detail=str(row["detail"]),
            limit_version_id=str(row["limit_version_id"]),
            limit_revision=int(row["limit_revision"]),
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
        )
