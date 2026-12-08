"""Top-level pipeline runtime wiring the eight district heating parser modules."""

from __future__ import annotations

import enum
import json
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from district_heat_parser.corrupt_sink import CorruptSinkService, FaultCode, SinkConfig
from district_heat_parser.heat_state_db import (
    CommandLedgerState,
    CommittedSetpoint,
    HeatStateStore,
    LimitVersion,
    SessionCheckpoint,
    canonical_command_fingerprint,
)
from district_heat_parser.load_verifier import (
    BenchmarkReport,
    EquivalenceReport,
    FuzzReport,
    LoadVerifierService,
)
from district_heat_parser.pressure_lock import (
    PressureInterlockGate,
    PriorActuatorState,
)
from district_heat_parser.setpoint_fsm import ControlMode, FrameKind, SetpointProtocolFsm
from district_heat_parser.station_ingest import IngestConfig, StationIngestManager
from district_heat_parser.valve_lexer import IncrementalSseLexer, LexerConfig, LexerIssueCode


@dataclass(frozen=True)
class FeedOutcome:
    """Result returned after feeding a byte chunk or EOF flush into a substation pipeline."""

    substation_id: str
    accepted_bytes: int
    rejected_bytes: int
    backpressure: str
    active_limit_version: str
    active_limit_revision: int
    control_mode: str
    interlock_latched: bool
    telemetry_emitted: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    setpoints_committed: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    deduplicated_command_ids: tuple[str, ...] = field(default_factory=tuple)
    faults_quarantined: tuple[dict[str, Any], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "substation_id": self.substation_id,
            "accepted_bytes": self.accepted_bytes,
            "rejected_bytes": self.rejected_bytes,
            "backpressure": self.backpressure,
            "active_limit_version": self.active_limit_version,
            "active_limit_revision": self.active_limit_revision,
            "control_mode": self.control_mode,
            "interlock_latched": self.interlock_latched,
            "telemetry_emitted": list(self.telemetry_emitted),
            "setpoints_committed": list(self.setpoints_committed),
            "deduplicated_command_ids": list(self.deduplicated_command_ids),
            "faults_quarantined": list(self.faults_quarantined),
        }


@dataclass(frozen=True)
class SubstationSessionView:
    """Status view for an opened substation stream session."""

    substation_id: str
    display_name: str
    control_mode: str
    interlock_latched: bool
    last_seq: int
    last_command_id: str
    last_valve_pct: float
    last_pump_hz: float
    active_limit_version: str
    active_limit_revision: int
    resumed_from_checkpoint: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "substation_id": self.substation_id,
            "display_name": self.display_name,
            "control_mode": self.control_mode,
            "interlock_latched": self.interlock_latched,
            "last_seq": self.last_seq,
            "last_command_id": self.last_command_id,
            "last_valve_pct": self.last_valve_pct,
            "last_pump_hz": self.last_pump_hz,
            "active_limit_version": self.active_limit_version,
            "active_limit_revision": self.active_limit_revision,
            "resumed_from_checkpoint": self.resumed_from_checkpoint,
        }


class _LedgerVerdict(enum.Enum):
    """Outcome of the pre-FSM durable ledger lookup for a valve command frame."""

    NOT_ADJUDICATED = "not_adjudicated"
    INTERCEPTED = "intercepted"


class _StationPipeline:
    """Per-substation pipeline state bundle."""

    def __init__(
        self,
        substation_id: str,
        display_name: str,
        lexer: IncrementalSseLexer,
        fsm: SetpointProtocolFsm,
        prior: PriorActuatorState,
    ) -> None:
        self.substation_id = substation_id
        self.display_name = display_name
        self.lexer = lexer
        self.fsm = fsm
        self.prior = prior
        self.bytes_processed = 0


class DistrictHeatRuntime:
    """Coordinates stream intake, SSE parsing, safety interlocks, and SQLite WAL state."""

    def __init__(
        self,
        data_dir: str | Path | None = None,
        ingest_config: IngestConfig | None = None,
        lexer_config: LexerConfig | None = None,
        sink_config: SinkConfig | None = None,
    ) -> None:
        resolved_dir = Path(
            data_dir
            or os.environ.get("APP_DATA_DIR")
            or "/tmp/district_heat_parser_data"
        )
        resolved_dir.mkdir(parents=True, exist_ok=True)
        self._data_dir = resolved_dir
        self._store = HeatStateStore(self._data_dir / "heat_state.db")
        self._ingest = StationIngestManager(ingest_config or IngestConfig())
        self._lexer_config = lexer_config or LexerConfig()
        self._gate = PressureInterlockGate()
        self._sink = CorruptSinkService(sink_config or SinkConfig())
        self._lock = threading.RLock()
        self._pipelines: dict[str, _StationPipeline] = {}

    @property
    def data_dir(self) -> Path:
        return self._data_dir

    def health_status(self) -> dict[str, Any]:
        """Return health probe payload with SQLite WAL verification and active policy."""
        active = self._store.get_active_limit_version()
        with self._lock:
            open_count = len(self._pipelines)
        return {
            "status": "ok",
            "journal_mode": self._store.journal_mode(),
            "active_limit_version": active.version_id,
            "active_limit_revision": active.revision,
            "open_substations": open_count,
            "gate_metrics": self._gate.metrics().to_dict(),
            "quarantine_stats": self._sink.stats().to_dict(),
        }

    def open_substation(
        self,
        substation_id: str,
        display_name: str = "",
        initial_valve_pct: float = 42.0,
        initial_pump_hz: float = 32.0,
    ) -> SubstationSessionView:
        """Open or resume a substation stream pipeline using persisted checkpoints."""
        clean_id = substation_id.strip()
        if not clean_id:
            raise ValueError("substation_id must be non-empty")

        with self._lock:
            active = self._store.get_active_limit_version()
            existing = self._pipelines.get(clean_id)
            if existing is not None:
                existing.fsm.sync_limit_version(active)
                snap = existing.fsm.snapshot()
                return SubstationSessionView(
                    substation_id=clean_id,
                    display_name=snap.display_name,
                    control_mode=snap.mode.value,
                    interlock_latched=snap.interlock_latched,
                    last_seq=snap.last_seq,
                    last_command_id=snap.last_command_id,
                    last_valve_pct=existing.prior.valve_pct,
                    last_pump_hz=existing.prior.pump_hz,
                    active_limit_version=active.version_id,
                    active_limit_revision=active.revision,
                    resumed_from_checkpoint=False,
                )

            checkpoint = self._store.load_checkpoint(clean_id)
            resumed = checkpoint is not None
            if checkpoint is not None:
                resolved_name = display_name or checkpoint.display_name
                mode = ControlMode(checkpoint.control_mode)
                fsm = SetpointProtocolFsm(
                    substation_id=clean_id,
                    display_name=resolved_name,
                    active_limit=active,
                    initial_mode=mode,
                    last_seq=checkpoint.last_seq,
                    last_command_id=checkpoint.last_command_id,
                    interlock_latched=checkpoint.interlock_latched,
                )
                prior = PriorActuatorState(
                    valve_pct=checkpoint.last_valve_pct,
                    pump_hz=checkpoint.last_pump_hz,
                    event_ts=checkpoint.last_event_ts,
                    has_prior_commit=(checkpoint.last_seq > 0),
                )
                bytes_done = checkpoint.bytes_processed
            else:
                resolved_name = display_name or clean_id
                fsm = SetpointProtocolFsm(
                    substation_id=clean_id,
                    display_name=resolved_name,
                    active_limit=active,
                )
                prior = PriorActuatorState(
                    valve_pct=float(initial_valve_pct),
                    pump_hz=float(initial_pump_hz),
                    event_ts=0.0,
                    has_prior_commit=False,
                )
                bytes_done = 0

            self._ingest.open_station(clean_id, resolved_name)
            pipeline = _StationPipeline(
                substation_id=clean_id,
                display_name=resolved_name,
                lexer=IncrementalSseLexer(self._lexer_config),
                fsm=fsm,
                prior=prior,
            )
            pipeline.bytes_processed = bytes_done
            self._pipelines[clean_id] = pipeline
            self._persist_checkpoint_locked(pipeline, active)
            snap = fsm.snapshot()
            return SubstationSessionView(
                substation_id=clean_id,
                display_name=snap.display_name,
                control_mode=snap.mode.value,
                interlock_latched=snap.interlock_latched,
                last_seq=snap.last_seq,
                last_command_id=snap.last_command_id,
                last_valve_pct=pipeline.prior.valve_pct,
                last_pump_hz=pipeline.prior.pump_hz,
                active_limit_version=active.version_id,
                active_limit_revision=active.revision,
                resumed_from_checkpoint=resumed,
            )

    def feed_bytes(
        self,
        substation_id: str,
        chunk: bytes,
        flush_eof: bool = False,
    ) -> FeedOutcome:
        """Feed arbitrary byte chunk through ingest, UTF-8 guard, SSE lexer, FSM, gate, and DB."""
        with self._lock:
            pipeline = self._pipelines.get(substation_id)
            if pipeline is None:
                raise KeyError(f"Substation '{substation_id}' is not open")

            active = self._store.get_active_limit_version()
            pipeline.fsm.sync_limit_version(active)

            telemetry_emitted: list[dict[str, Any]] = []
            setpoints_committed: list[dict[str, Any]] = []
            deduplicated_ids: list[str] = []
            faults_quarantined: list[dict[str, Any]] = []

            batch = self._ingest.feed_bytes(substation_id, chunk, drain_immediately=True)
            pipeline.bytes_processed += batch.accepted_bytes
            for notice in batch.faults:
                entry = self._record_fault_locked(
                    substation_id=substation_id,
                    code=notice.code,
                    detail=notice.detail,
                    raw_excerpt=notice.raw_excerpt,
                    active_limit=active,
                )
                faults_quarantined.append(entry)

            if batch.lines:
                self._process_lines_locked(
                    pipeline=pipeline,
                    lines=batch.lines,
                    active=active,
                    telemetry_emitted=telemetry_emitted,
                    setpoints_committed=setpoints_committed,
                    deduplicated_ids=deduplicated_ids,
                    faults_quarantined=faults_quarantined,
                )

            bp_state = batch.backpressure.value
            if flush_eof:
                flush_batch = self._ingest.flush_station(substation_id)
                bp_state = flush_batch.backpressure.value
                for notice in flush_batch.faults:
                    entry = self._record_fault_locked(
                        substation_id=substation_id,
                        code=notice.code,
                        detail=notice.detail,
                        raw_excerpt=notice.raw_excerpt,
                        active_limit=active,
                    )
                    faults_quarantined.append(entry)
                if flush_batch.lines:
                    self._process_lines_locked(
                        pipeline=pipeline,
                        lines=flush_batch.lines,
                        active=active,
                        telemetry_emitted=telemetry_emitted,
                        setpoints_committed=setpoints_committed,
                        deduplicated_ids=deduplicated_ids,
                        faults_quarantined=faults_quarantined,
                    )
                eof_scan = pipeline.lexer.flush_eof()
                for issue in eof_scan.issues:
                    code = self._map_lexer_issue(issue.code)
                    entry = self._record_fault_locked(
                        substation_id=substation_id,
                        code=code,
                        detail=issue.detail,
                        raw_excerpt=issue.raw_excerpt,
                        active_limit=active,
                        frame_id=issue.event_id,
                    )
                    faults_quarantined.append(entry)

            self._persist_checkpoint_locked(pipeline, active)
            snap = pipeline.fsm.snapshot()
            return FeedOutcome(
                substation_id=substation_id,
                accepted_bytes=batch.accepted_bytes,
                rejected_bytes=batch.rejected_bytes,
                backpressure=bp_state,
                active_limit_version=active.version_id,
                active_limit_revision=active.revision,
                control_mode=snap.mode.value,
                interlock_latched=snap.interlock_latched,
                telemetry_emitted=tuple(telemetry_emitted),
                setpoints_committed=tuple(setpoints_committed),
                deduplicated_command_ids=tuple(deduplicated_ids),
                faults_quarantined=tuple(faults_quarantined),
            )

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
        reason: str = "winter_emergency_tightening",
    ) -> LimitVersion:
        """Publish a new safety limit version and propagate it to all open substation pipelines."""
        with self._lock:
            new_limit = self._store.publish_limit_version(
                expected_revision=expected_revision,
                version_id=version_id,
                max_supply_pressure_mpa=max_supply_pressure_mpa,
                min_return_pressure_mpa=min_return_pressure_mpa,
                max_diff_pressure_mpa=max_diff_pressure_mpa,
                max_valve_step_pct=max_valve_step_pct,
                max_valve_ramp_pct_per_sec=max_valve_ramp_pct_per_sec,
                max_pump_freq_hz=max_pump_freq_hz,
                min_pump_freq_hz=min_pump_freq_hz,
                max_pump_ramp_hz_per_sec=max_pump_ramp_hz_per_sec,
                reason=reason,
            )
            for pipeline in self._pipelines.values():
                pipeline.fsm.sync_limit_version(new_limit)
                self._persist_checkpoint_locked(pipeline, new_limit)
            return new_limit

    def get_active_limit_version(self) -> LimitVersion:
        """Fetch current active safety limit policy from SQLite."""
        return self._store.get_active_limit_version()

    def get_substation_setpoints(self, substation_id: str, limit: int = 100) -> dict[str, Any]:
        """Query committed setpoints, checkpoint state, and quarantine audit for a substation."""
        active = self._store.get_active_limit_version()
        committed = self._store.list_committed_setpoints(substation_id, limit=limit)
        checkpoint = self._store.load_checkpoint(substation_id)
        audit = self._store.list_quarantine_audit(substation_id, limit=limit)
        return {
            "substation_id": substation_id,
            "active_limit_version": active.to_dict(),
            "checkpoint": checkpoint.to_dict() if checkpoint else None,
            "setpoints": [item.to_dict() for item in committed],
            "quarantine_count": len(audit),
            "quarantine_audit": [item.to_dict() for item in audit],
        }

    def run_verification_suite(self, seed: int = 2026) -> EquivalenceReport:
        verifier = LoadVerifierService(self._store.get_active_limit_version())
        return verifier.verify_split_equivalence(seed=seed)

    def run_benchmark(self, chunks: int = 1500, seed: int = 2026) -> BenchmarkReport:
        verifier = LoadVerifierService(self._store.get_active_limit_version())
        return verifier.run_benchmark(chunks=chunks, seed=seed)

    def run_fuzz(self, cases: int = 40, seed: int = 2026) -> FuzzReport:
        verifier = LoadVerifierService(self._store.get_active_limit_version())
        return verifier.run_fuzz_harness(cases=cases, seed=seed)

    def close(self) -> None:
        """Close underlying SQLite store cleanly."""
        self._store.close()

    def _process_lines_locked(
        self,
        pipeline: _StationPipeline,
        lines: tuple[Any, ...],
        active: LimitVersion,
        telemetry_emitted: list[dict[str, Any]],
        setpoints_committed: list[dict[str, Any]],
        deduplicated_ids: list[str],
        faults_quarantined: list[dict[str, Any]],
    ) -> None:
        scanned = pipeline.lexer.feed_lines(lines)
        for issue in scanned.issues:
            entry = self._record_fault_locked(
                substation_id=pipeline.substation_id,
                code=self._map_lexer_issue(issue.code),
                detail=issue.detail,
                raw_excerpt=issue.raw_excerpt,
                active_limit=active,
                frame_id=issue.event_id,
            )
            faults_quarantined.append(entry)

        for frame in scanned.frames:
            # Durable ledger pre-arbitration: retransmissions of already
            # adjudicated command ids must be resolved from persisted state
            # before the FSM applies sequence/version guards, otherwise a
            # restart or limit bump would wrongly flag them as regressions.
            ledger_verdict = self._pre_arbitrate_ledger_locked(
                pipeline=pipeline,
                frame=frame,
                active=active,
                setpoints_committed=setpoints_committed,
                deduplicated_ids=deduplicated_ids,
                faults_quarantined=faults_quarantined,
            )
            if ledger_verdict is _LedgerVerdict.INTERCEPTED:
                continue

            tr = pipeline.fsm.process_frame(frame, active)
            if tr.kind == FrameKind.FAULT and tr.fault is not None:
                entry = self._record_fault_locked(
                    substation_id=pipeline.substation_id,
                    code=tr.fault.code,
                    detail=tr.fault.detail,
                    raw_excerpt=tr.fault.raw_excerpt,
                    active_limit=active,
                    frame_id=tr.fault.frame_id,
                    seq=tr.fault.seq,
                    metadata=tr.fault.metadata,
                )
                faults_quarantined.append(entry)
                self._record_fsm_valve_rejection_locked(
                    pipeline=pipeline,
                    frame=frame,
                    fault=tr.fault,
                    active=active,
                )
                continue

            if tr.kind == FrameKind.TELEMETRY and tr.telemetry is not None:
                dec = self._gate.evaluate_telemetry(tr.telemetry, active)
                if dec.allowed:
                    telemetry_emitted.append(tr.telemetry.to_dict())
                else:
                    if dec.latch_interlock:
                        pipeline.fsm.latch_overpressure_lock(dec.reason)
                    entry = self._record_fault_locked(
                        substation_id=pipeline.substation_id,
                        code=dec.fault_code or FaultCode.OVERPRESSURE_LOCK,
                        detail=dec.reason,
                        raw_excerpt=frame.data[:160],
                        active_limit=active,
                        frame_id=tr.telemetry.frame_id,
                        seq=tr.telemetry.seq,
                        metadata=dec.metrics_detail,
                    )
                    faults_quarantined.append(entry)
                continue

            if tr.kind == FrameKind.VALVE_CMD and tr.command is not None:
                self._adjudicate_valve_command_locked(
                    pipeline=pipeline,
                    frame=frame,
                    command=tr.command,
                    active=active,
                    setpoints_committed=setpoints_committed,
                    deduplicated_ids=deduplicated_ids,
                    faults_quarantined=faults_quarantined,
                )

    def _record_fsm_valve_rejection_locked(
        self,
        pipeline: _StationPipeline,
        frame: Any,
        fault: Any,
        active: LimitVersion,
    ) -> None:
        """Persist an FSM-level valve command rejection into the durable ledger.

        Covers sequence regression, stale limit version, illegal transition, and
        active-interlock refusals so that *every* rejected valve directive is
        sticky on retry. Frames without a resolvable command identity (e.g.
        malformed JSON) have no idempotency key and are quarantined only.
        """
        command_id = self._resolve_command_id(frame.event_type, frame.event_id, frame.data)
        if command_id is None:
            return
        # Never downgrade an existing committed or rejected ledger verdict.
        if self._store.get_command_ledger_entry(pipeline.substation_id, command_id) is not None:
            return

        fingerprint = ""
        seq = fault.seq if isinstance(fault.seq, int) else 0
        try:
            payload = json.loads(frame.data)
            if isinstance(payload, dict):
                fp = self._fingerprint_raw_command(
                    substation_id=pipeline.substation_id,
                    command_id=command_id,
                    payload=payload,
                    frame=frame,
                    active=active,
                )
                if fp is not None:
                    fingerprint = fp
                raw_seq = payload.get("seq")
                if isinstance(raw_seq, int) and not isinstance(raw_seq, bool):
                    seq = raw_seq
        except (json.JSONDecodeError, TypeError):
            pass

        self._store.record_command_rejection(
            substation_id=pipeline.substation_id,
            command_id=command_id,
            seq=max(1, int(seq)),
            payload_sha256=fingerprint,
            fault_code=fault.code.value,
            detail=fault.detail,
            limit_version_id=active.version_id,
            limit_revision=active.revision,
        )

    def _pre_arbitrate_ledger_locked(
        self,
        pipeline: _StationPipeline,
        frame: Any,
        active: LimitVersion,
        setpoints_committed: list[dict[str, Any]],
        deduplicated_ids: list[str],
        faults_quarantined: list[dict[str, Any]],
    ) -> _LedgerVerdict:
        """Resolve retransmissions from the durable ledger before the FSM runs.

        Only frames that lexically declare themselves as valve commands and
        carry a known command id are considered. Malformed frames and unknown
        ids fall through to the normal FSM + safety gate path. A ledger hit is
        fully adjudicated here (echo, conflict, or sticky rejection) and the
        frame is intercepted so the FSM sequence/version guards never see it.
        """
        if frame.event_type.lower().strip() != FrameKind.VALVE_CMD.value:
            return _LedgerVerdict.NOT_ADJUDICATED

        try:
            payload = json.loads(frame.data)
        except (json.JSONDecodeError, TypeError):
            return _LedgerVerdict.NOT_ADJUDICATED
        if not isinstance(payload, dict):
            return _LedgerVerdict.NOT_ADJUDICATED

        command_id = self._resolve_command_id(frame.event_type, frame.event_id, frame.data)
        if command_id is None:
            return _LedgerVerdict.NOT_ADJUDICATED

        ledger_entry = self._store.get_command_ledger_entry(pipeline.substation_id, command_id)
        if ledger_entry is None:
            return _LedgerVerdict.NOT_ADJUDICATED

        fingerprint = self._fingerprint_raw_command(
            substation_id=pipeline.substation_id,
            command_id=command_id,
            payload=payload,
            frame=frame,
            active=active,
        )
        if fingerprint is None:
            # Payload cannot be interpreted as a valid command; let the FSM
            # emit its normal deterministic fault rather than guessing.
            return _LedgerVerdict.NOT_ADJUDICATED

        seq = int(payload["seq"]) if isinstance(payload.get("seq"), int) and not isinstance(payload.get("seq"), bool) else ledger_entry.seq

        if ledger_entry.state == CommandLedgerState.COMMITTED:
            if ledger_entry.payload_sha256 != fingerprint:
                entry = self._record_fault_locked(
                    substation_id=pipeline.substation_id,
                    code=FaultCode.COMMAND_CONFLICT,
                    detail=(
                        f"Command '{command_id}' reuses a committed idempotency key with a "
                        "different payload; the original committed record is authoritative"
                    ),
                    raw_excerpt=frame.data[:160],
                    active_limit=active,
                    frame_id=command_id,
                    seq=seq,
                    metadata={
                        "ledger_payload_sha256": ledger_entry.payload_sha256,
                        "incoming_payload_sha256": fingerprint,
                        "ledger_state": ledger_entry.state.value,
                    },
                )
                faults_quarantined.append(entry)
                return _LedgerVerdict.INTERCEPTED

            committed = self._store.get_committed_setpoint_by_command_id(
                pipeline.substation_id,
                command_id,
            )
            if committed is None:
                entry = self._record_fault_locked(
                    substation_id=pipeline.substation_id,
                    code=FaultCode.COMMAND_CONFLICT,
                    detail=(
                        f"Ledger marks command '{command_id}' COMMITTED but no setpoint package "
                        "is present; refusing to apply the retransmission"
                    ),
                    raw_excerpt=frame.data[:160],
                    active_limit=active,
                    frame_id=command_id,
                    seq=seq,
                    metadata={"ledger_payload_sha256": ledger_entry.payload_sha256},
                )
                faults_quarantined.append(entry)
                return _LedgerVerdict.INTERCEPTED

            # Exact retransmission: echo the original package. No actuator,
            # sequence cursor, or current valve position is advanced.
            deduplicated_ids.append(command_id)
            setpoints_committed.append(self._format_committed(committed, deduplicated=True))
            return _LedgerVerdict.INTERCEPTED

        # REJECTED is sticky: a safety refusal can never be retried into the
        # committed setpoint record, regardless of payload or limit changes.
        reject_code = self._resolve_fault_code(ledger_entry.fault_code)
        entry = self._record_fault_locked(
            substation_id=pipeline.substation_id,
            code=reject_code,
            detail=(
                f"Retransmission of previously rejected command '{command_id}' remains rejected: "
                f"{ledger_entry.detail}"
            ),
            raw_excerpt=frame.data[:160],
            active_limit=active,
            frame_id=command_id,
            seq=seq,
            metadata={
                "replay_verdict": FaultCode.REJECTED_REPLAY.value,
                "original_fault_code": ledger_entry.fault_code,
                "ledger_payload_sha256": ledger_entry.payload_sha256,
                "payload_identity_match": ledger_entry.payload_sha256 == fingerprint,
            },
        )
        faults_quarantined.append(entry)
        return _LedgerVerdict.INTERCEPTED

    @staticmethod
    def _resolve_command_id(event_type: str, event_id: str, raw_data: str) -> str | None:
        """Resolve the idempotency key exactly as the FSM would, from a raw frame.

        Mirrors `SetpointProtocolFsm._handle_valve_cmd`: prefer the SSE `id:`
        field, then a JSON `command_id`, finally the derived `cmd-<seq>`.
        Returns None when the frame is not a valve command or cannot supply a key.
        """
        if event_type.lower().strip() != FrameKind.VALVE_CMD.value:
            return None
        explicit = (event_id or "").strip()
        if explicit:
            return explicit
        try:
            payload = json.loads(raw_data)
        except (json.JSONDecodeError, TypeError):
            return None
        if not isinstance(payload, dict):
            return None
        nested = str(payload.get("command_id") or "").strip()
        if nested:
            return nested
        seq_raw = payload.get("seq")
        if isinstance(seq_raw, int) and not isinstance(seq_raw, bool) and seq_raw >= 1:
            return f"cmd-{seq_raw}"
        return None

    @staticmethod
    def _fingerprint_raw_command(
        substation_id: str,
        command_id: str,
        payload: dict[str, Any],
        frame: Any,
        active: LimitVersion,
    ) -> str | None:
        """Build the canonical payload fingerprint directly from a raw SSE frame."""
        try:
            seq = payload["seq"]
            if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
                return None
            event_ts = float(payload["ts"])
            supply_mpa = float(payload["supply_mpa"])
            return_mpa = float(payload["return_mpa"])
            target_valve_pct = float(payload["target_valve_pct"])
            target_pump_hz = float(payload["target_pump_hz"])
        except (KeyError, TypeError, ValueError):
            return None
        mode_raw = str(payload.get("mode") or "AUTO").strip().upper()
        if mode_raw not in {m.value for m in ControlMode}:
            return None
        limit_version_id = str(payload.get("limit_version") or "").strip() or active_limit.version_id
        reset_interlock = bool(payload.get("reset_interlock", False))
        _ = frame
        return canonical_command_fingerprint(
            substation_id=substation_id,
            command_id=command_id,
            seq=seq,
            mode=mode_raw,
            limit_version_id=limit_version_id,
            supply_mpa=supply_mpa,
            return_mpa=return_mpa,
            valve_pct=target_valve_pct,
            pump_hz=target_pump_hz,
            reset_interlock=reset_interlock,
            event_ts=event_ts,
        )

    def _adjudicate_valve_command_locked(
        self,
        pipeline: _StationPipeline,
        frame: Any,
        command: Any,
        active: LimitVersion,
        setpoints_committed: list[dict[str, Any]],
        deduplicated_ids: list[str],
        faults_quarantined: list[dict[str, Any]],
    ) -> None:
        """Run the full safety gate for a command id absent from the durable ledger.

        Retransmissions are already intercepted by `_pre_arbitrate_ledger_locked`,
        so reaching this method means this is a genuinely new directive. The
        resulting verdict (commit or rejection) is durably recorded before
        returning, which makes all subsequent retries ledger-deterministic.
        """
        fingerprint = self._fingerprint_command(command)
        snap = pipeline.fsm.snapshot()
        dec = self._gate.evaluate_valve_command(
            command=command,
            active_limit=active,
            prior=pipeline.prior,
            interlock_latched=snap.interlock_latched,
        )

        if dec.allowed and dec.package is not None:
            pkg = dec.package
            outcome = self._store.commit_setpoint(
                substation_id=pkg.substation_id,
                command_id=pkg.command_id,
                seq=pkg.seq,
                station_name=pkg.station_name,
                mode=pkg.mode.value,
                limit_version_id=pkg.limit_version_id,
                limit_revision=pkg.limit_revision,
                supply_mpa=pkg.supply_mpa,
                return_mpa=pkg.return_mpa,
                valve_pct=pkg.target_valve_pct,
                pump_hz=pkg.target_pump_hz,
                event_ts=pkg.event_ts,
            )
            if outcome.deduplicated:
                # A committed row already existed without a ledger entry (legacy
                # data): echo it deterministically without advancing actuators.
                deduplicated_ids.append(pkg.command_id)
            else:
                pipeline.fsm.commit_mode_transition(
                    pkg.mode,
                    cleared_interlock=dec.clear_interlock,
                )
                # Only a durable commit consumes the sequence number.
                pipeline.fsm.advance_committed_cursor(pkg.seq, pkg.command_id)
                pipeline.prior = PriorActuatorState(
                    valve_pct=pkg.target_valve_pct,
                    pump_hz=pkg.target_pump_hz,
                    event_ts=pkg.event_ts,
                    has_prior_commit=True,
                )
            setpoints_committed.append(self._format_committed(outcome.record, outcome.deduplicated))
            return

        if dec.latch_interlock:
            pipeline.fsm.latch_overpressure_lock(dec.reason)
        fault_code = dec.fault_code or FaultCode.OVERPRESSURE_LOCK
        entry = self._record_fault_locked(
            substation_id=pipeline.substation_id,
            code=fault_code,
            detail=dec.reason,
            raw_excerpt=frame.data[:160],
            active_limit=active,
            frame_id=command.command_id,
            seq=command.seq,
            metadata=dec.metrics_detail,
        )
        faults_quarantined.append(entry)
        self._store.record_command_rejection(
            substation_id=pipeline.substation_id,
            command_id=command.command_id,
            seq=command.seq,
            payload_sha256=fingerprint,
            fault_code=fault_code.value,
            detail=dec.reason,
            limit_version_id=active.version_id,
            limit_revision=active.revision,
        )

    @staticmethod
    def _fingerprint_command(command: Any) -> str:
        return canonical_command_fingerprint(
            substation_id=command.substation_id,
            command_id=command.command_id,
            seq=command.seq,
            mode=command.requested_mode.value,
            limit_version_id=command.limit_version_id,
            supply_mpa=command.supply_mpa,
            return_mpa=command.return_mpa,
            valve_pct=command.target_valve_pct,
            pump_hz=command.target_pump_hz,
            reset_interlock=command.reset_interlock,
            event_ts=command.event_ts,
        )

    @staticmethod
    def _resolve_fault_code(stored_code: str) -> FaultCode:
        try:
            return FaultCode(stored_code)
        except ValueError:
            return FaultCode.REJECTED_REPLAY

    def _record_fault_locked(
        self,
        substation_id: str,
        code: FaultCode,
        detail: str,
        raw_excerpt: str,
        active_limit: LimitVersion,
        frame_id: str = "",
        seq: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        entry = self._sink.record_fault(
            substation_id=substation_id,
            code=code,
            detail=detail,
            raw_excerpt=raw_excerpt,
            limit_version_id=active_limit.version_id,
            frame_id=frame_id,
            seq=seq,
            metadata=metadata,
        )
        self._store.record_quarantine_audit(
            substation_id=substation_id,
            error_code=code.value,
            detail=detail,
            limit_version_id=active_limit.version_id,
            raw_excerpt=entry.raw_excerpt,
            metadata=metadata,
        )
        return entry.to_dict()

    def _persist_checkpoint_locked(self, pipeline: _StationPipeline, active: LimitVersion) -> None:
        snap = pipeline.fsm.snapshot()
        checkpoint = SessionCheckpoint(
            substation_id=pipeline.substation_id,
            display_name=snap.display_name,
            control_mode=snap.mode.value,
            last_seq=snap.last_seq,
            last_command_id=snap.last_command_id,
            last_valve_pct=pipeline.prior.valve_pct,
            last_pump_hz=pipeline.prior.pump_hz,
            last_event_ts=pipeline.prior.event_ts,
            bound_limit_version=active.version_id,
            bound_limit_revision=active.revision,
            interlock_latched=snap.interlock_latched,
            bytes_processed=pipeline.bytes_processed,
            updated_at=time.time(),
        )
        self._store.save_checkpoint(checkpoint)

    @staticmethod
    def _format_committed(record: CommittedSetpoint, deduplicated: bool) -> dict[str, Any]:
        data = record.to_dict()
        data["deduplicated"] = deduplicated
        return data

    @staticmethod
    def _map_lexer_issue(code: LexerIssueCode) -> FaultCode:
        if code == LexerIssueCode.TRUNCATED_FRAME_EOF:
            return FaultCode.TRUNCATED_FRAME
        if code == LexerIssueCode.TRUNCATED_LINE:
            return FaultCode.LINE_TOO_LONG
        return FaultCode.FRAME_TOO_LARGE
