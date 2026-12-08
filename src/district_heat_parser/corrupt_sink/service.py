"""Quarantine storage, stale-version isolation, and SSE boundary resynchronization."""

from __future__ import annotations

import threading
import time
from collections import Counter, deque
from typing import Any

from district_heat_parser.corrupt_sink.contracts import (
    FaultCode,
    FaultSeverity,
    QuarantineEntry,
    QuarantineStats,
    ResyncResult,
    SinkConfig,
)

_FRAME_DELIMITERS = (b"\r\n\r\n", b"\n\n", b"\r\r")


class CorruptSinkService:
    """Thread-safe bounded quarantine repository and stream resync helper.

    Isolates malformed SSE frames, broken JSON, stale safety limit versions,
    and hydraulic interlock trips while bounding retained memory via per-station
    ring buffers.
    """

    def __init__(self, config: SinkConfig | None = None) -> None:
        self._config = config or SinkConfig()
        self._config.validate()
        self._lock = threading.RLock()
        self._next_entry_id = 1
        self._by_station: dict[str, deque[QuarantineEntry]] = {}
        self._code_counts: dict[str, Counter[str]] = {}
        self._total_counts: Counter[str] = Counter()
        self._evicted_counts: Counter[str] = Counter()
        self._lockout_counts: Counter[str] = Counter()

    def record_fault(
        self,
        substation_id: str,
        code: FaultCode,
        detail: str,
        raw_excerpt: str = "",
        limit_version_id: str = "",
        severity: FaultSeverity | None = None,
        frame_id: str = "",
        seq: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> QuarantineEntry:
        """Store a structured fault entry into the station's bounded quarantine ring."""
        resolved_severity = severity or self._default_severity(code)
        trimmed = self._sanitize_excerpt(raw_excerpt, self._config.max_raw_excerpt_chars)
        meta_copy = dict(metadata or {})

        with self._lock:
            entry = QuarantineEntry(
                entry_id=self._next_entry_id,
                substation_id=substation_id,
                code=code,
                severity=resolved_severity,
                detail=detail,
                limit_version_id=limit_version_id,
                raw_excerpt=trimmed,
                timestamp=time.time(),
                frame_id=frame_id,
                seq=seq,
                metadata=meta_copy,
            )
            self._next_entry_id += 1

            ring = self._by_station.get(substation_id)
            if ring is None:
                ring = deque(maxlen=self._config.max_entries_per_station)
                self._by_station[substation_id] = ring
                self._code_counts[substation_id] = Counter()

            if len(ring) == ring.maxlen:
                self._evicted_counts[substation_id] += 1

            ring.append(entry)
            self._total_counts[substation_id] += 1
            self._code_counts[substation_id][code.value] += 1
            if resolved_severity == FaultSeverity.LOCKOUT:
                self._lockout_counts[substation_id] += 1
            return entry

    def record_stale_version_rejection(
        self,
        substation_id: str,
        frame_limit_version: str,
        active_limit_version: str,
        active_revision: int,
        frame_id: str = "",
        seq: int | None = None,
        raw_excerpt: str = "",
    ) -> QuarantineEntry:
        """Record a command rejected due to superseded emergency pressure limit version."""
        detail = (
            f"Command bound to stale limit version '{frame_limit_version}', "
            f"active version is '{active_limit_version}' (rev={active_revision})"
        )
        return self.record_fault(
            substation_id=substation_id,
            code=FaultCode.STALE_LIMIT_VERSION,
            severity=FaultSeverity.ISOLATE,
            detail=detail,
            raw_excerpt=raw_excerpt,
            limit_version_id=active_limit_version,
            frame_id=frame_id,
            seq=seq,
            metadata={
                "frame_limit_version": frame_limit_version,
                "active_limit_version": active_limit_version,
                "active_revision": active_revision,
            },
        )

    def resync_sse_bytes(self, damaged_payload: bytes) -> ResyncResult:
        """Scan damaged raw bytes to the earliest SSE blank-line boundary.

        Returns bytes starting immediately after the delimiter so parsing of
        subsequent valid events can resume cleanly.
        """
        if not damaged_payload:
            return ResyncResult(
                resynced=False,
                discarded_bytes=0,
                remaining_bytes=b"",
                discarded_excerpt="",
            )

        best_pos = -1
        best_delim_len = 0
        for delim in _FRAME_DELIMITERS:
            pos = damaged_payload.find(delim)
            if pos != -1 and (best_pos == -1 or pos < best_pos):
                best_pos = pos
                best_delim_len = len(delim)

        if best_pos == -1:
            excerpt = self._sanitize_excerpt(
                damaged_payload.decode("utf-8", errors="replace"),
                self._config.max_raw_excerpt_chars,
            )
            return ResyncResult(
                resynced=False,
                discarded_bytes=len(damaged_payload),
                remaining_bytes=b"",
                discarded_excerpt=excerpt,
            )

        split_idx = best_pos + best_delim_len
        discarded = damaged_payload[:split_idx]
        remaining = damaged_payload[split_idx:]
        excerpt = self._sanitize_excerpt(
            discarded.decode("utf-8", errors="replace"),
            self._config.max_raw_excerpt_chars,
        )
        return ResyncResult(
            resynced=True,
            discarded_bytes=len(discarded),
            remaining_bytes=remaining,
            discarded_excerpt=excerpt,
        )

    def list_entries(self, substation_id: str | None = None, limit: int = 100) -> list[QuarantineEntry]:
        """Return retained quarantine entries for one station or across all stations."""
        cap = max(1, int(limit))
        with self._lock:
            if substation_id is not None:
                ring = self._by_station.get(substation_id)
                if not ring:
                    return []
                return list(ring)[-cap:]

            merged: list[QuarantineEntry] = []
            for ring in self._by_station.values():
                merged.extend(ring)
            merged.sort(key=lambda item: item.entry_id)
            return merged[-cap:]

    def stats(self, substation_id: str | None = None) -> QuarantineStats:
        """Compute quarantine totals, eviction count, lockout count, and error histogram."""
        with self._lock:
            if substation_id is not None:
                ring = self._by_station.get(substation_id)
                retained = len(ring) if ring else 0
                counts = dict(self._code_counts.get(substation_id, Counter()))
                return QuarantineStats(
                    total_recorded=self._total_counts.get(substation_id, 0),
                    retained_in_memory=retained,
                    evicted_count=self._evicted_counts.get(substation_id, 0),
                    lockout_count=self._lockout_counts.get(substation_id, 0),
                    by_code=counts,
                )

            agg_codes: Counter[str] = Counter()
            for counter in self._code_counts.values():
                agg_codes.update(counter)
            retained_total = sum(len(ring) for ring in self._by_station.values())
            return QuarantineStats(
                total_recorded=sum(self._total_counts.values()),
                retained_in_memory=retained_total,
                evicted_count=sum(self._evicted_counts.values()),
                lockout_count=sum(self._lockout_counts.values()),
                by_code=dict(agg_codes),
            )

    def clear_station(self, substation_id: str) -> None:
        """Clear in-memory ring buffer for a specific substation."""
        with self._lock:
            self._by_station.pop(substation_id, None)
            self._code_counts.pop(substation_id, None)
            self._total_counts.pop(substation_id, None)
            self._evicted_counts.pop(substation_id, None)
            self._lockout_counts.pop(substation_id, None)

    @staticmethod
    def _default_severity(code: FaultCode) -> FaultSeverity:
        if code in (FaultCode.OVERPRESSURE_LOCK, FaultCode.INTERLOCK_ACTIVE):
            return FaultSeverity.LOCKOUT
        if code in (FaultCode.INVALID_UTF8, FaultCode.SEQUENCE_REGRESSION):
            return FaultSeverity.WARN
        return FaultSeverity.ISOLATE

    @staticmethod
    def _sanitize_excerpt(raw: str, max_chars: int) -> str:
        collapsed = raw.replace("\r", "\\r").replace("\n", "\\n")
        if len(collapsed) <= max_chars:
            return collapsed
        return collapsed[: max_chars - 3] + "..."
