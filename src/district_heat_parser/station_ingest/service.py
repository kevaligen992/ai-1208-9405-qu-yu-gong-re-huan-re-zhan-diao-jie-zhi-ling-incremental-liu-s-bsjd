"""Multi-substation bounded stream intake with hysteresis backpressure."""

from __future__ import annotations

import threading
from collections import deque

from district_heat_parser.corrupt_sink.contracts import FaultCode
from district_heat_parser.multibyte_guard.contracts import (
    DecodeIssueCode,
    DecodedLine,
    DecoderConfig,
)
from district_heat_parser.multibyte_guard.service import IncrementalUtf8LineDecoder
from district_heat_parser.station_ingest.contracts import (
    BackpressureState,
    IngestBatch,
    IngestConfig,
    IngestError,
    IngestErrorCode,
    IngestFaultNotice,
    StationBufferMetrics,
)


class _StationChannel:
    """Internal per-substation bounded byte/line buffer and UTF-8 line decoder."""

    def __init__(self, substation_id: str, display_name: str, config: IngestConfig) -> None:
        self.substation_id = substation_id
        self.display_name = display_name
        self.config = config
        self.decoder = IncrementalUtf8LineDecoder(
            DecoderConfig(
                max_line_bytes=config.max_line_bytes,
                strip_leading_bom=True,
                reject_nul_bytes=True,
            )
        )
        self.line_queue: deque[DecodedLine] = deque()
        self.queued_bytes = 0
        self.total_bytes_in = 0
        self.total_bytes_rejected = 0
        self.total_lines_emitted = 0
        self.backpressure = BackpressureState.NORMAL
        self.backpressure_transitions = 0

    def buffered_bytes(self) -> int:
        stats = self.decoder.stats()
        return self.queued_bytes + stats.pending_line_bytes + stats.pending_utf8_bytes

    def update_watermark(self) -> BackpressureState:
        used = self.buffered_bytes()
        cap = self.config.max_station_buffer_bytes
        high_bytes = int(cap * self.config.high_water_ratio)
        low_bytes = int(cap * self.config.low_water_ratio)

        prev = self.backpressure
        if used >= cap or len(self.line_queue) >= self.config.max_pending_lines:
            nxt = BackpressureState.SATURATED
        elif prev == BackpressureState.NORMAL:
            nxt = BackpressureState.BACKPRESSURE if used >= high_bytes else BackpressureState.NORMAL
        else:
            nxt = BackpressureState.NORMAL if used <= low_bytes else BackpressureState.BACKPRESSURE

        if nxt != prev:
            self.backpressure = nxt
            self.backpressure_transitions += 1
        return self.backpressure


class StationIngestManager:
    """Manages isolated intake buffers for concurrent heating substations.

    Each substation receives a bounded memory budget and independent incremental
    UTF-8 line decoder so slow or misbehaving links cannot affect peer stations.
    """

    def __init__(self, config: IngestConfig | None = None) -> None:
        self._config = config or IngestConfig()
        self._config.validate()
        self._lock = threading.RLock()
        self._channels: dict[str, _StationChannel] = {}

    def open_station(self, substation_id: str, display_name: str = "") -> StationBufferMetrics:
        """Open or reuse an isolated intake channel for a substation."""
        clean_id = substation_id.strip()
        if not clean_id:
            raise IngestError(IngestErrorCode.INVALID_CONFIG, "substation_id must be non-empty")
        with self._lock:
            channel = self._channels.get(clean_id)
            if channel is None:
                channel = _StationChannel(
                    substation_id=clean_id,
                    display_name=display_name or clean_id,
                    config=self._config,
                )
                self._channels[clean_id] = channel
            elif display_name:
                channel.display_name = display_name
            return self._snapshot(channel)

    def has_station(self, substation_id: str) -> bool:
        with self._lock:
            return substation_id in self._channels

    def feed_bytes(
        self,
        substation_id: str,
        chunk: bytes,
        drain_immediately: bool = True,
    ) -> IngestBatch:
        """Accept raw bytes into a substation channel under bounded capacity guards.

        When `drain_immediately` is True, decoded lines are returned immediately and
        removed from the station queue. When False, lines remain queued until
        `drain_lines()` is called, allowing callers to test backpressure saturation.
        """
        with self._lock:
            channel = self._channels.get(substation_id)
            if channel is None:
                raise IngestError(
                    IngestErrorCode.STATION_NOT_OPEN,
                    f"Substation '{substation_id}' has not been opened",
                )

            if not chunk:
                return IngestBatch(
                    substation_id=substation_id,
                    accepted_bytes=0,
                    rejected_bytes=0,
                    backpressure=channel.update_watermark(),
                )

            faults: list[IngestFaultNotice] = []
            raw = bytes(chunk)
            accepted_bytes = 0
            rejected_bytes = 0
            bom_stripped = False

            # Enforce single-chunk ceiling and per-station memory budget.
            available_budget = self._config.max_station_buffer_bytes - channel.buffered_bytes()
            if available_budget <= 0 or len(channel.line_queue) >= self._config.max_pending_lines:
                channel.total_bytes_rejected += len(raw)
                bp = channel.update_watermark()
                faults.append(
                    IngestFaultNotice(
                        code=FaultCode.BUFFER_OVERFLOW,
                        detail=(
                            f"Station buffer saturated ({channel.buffered_bytes()}/"
                            f"{self._config.max_station_buffer_bytes} bytes)"
                        ),
                        byte_offset=channel.total_bytes_in,
                        raw_excerpt=raw[:96].decode("utf-8", errors="replace"),
                    )
                )
                return IngestBatch(
                    substation_id=substation_id,
                    accepted_bytes=0,
                    rejected_bytes=len(raw),
                    faults=tuple(faults),
                    backpressure=bp,
                )

            slice_limit = min(len(raw), self._config.max_chunk_bytes, available_budget)
            to_process = raw[:slice_limit]
            dropped = raw[slice_limit:]
            if dropped:
                rejected_bytes = len(dropped)
                channel.total_bytes_rejected += rejected_bytes
                faults.append(
                    IngestFaultNotice(
                        code=FaultCode.BUFFER_OVERFLOW,
                        detail=f"Chunk exceeded remaining station budget; truncated {rejected_bytes} trailing bytes",
                        byte_offset=channel.total_bytes_in + len(to_process),
                        raw_excerpt=dropped[:96].decode("utf-8", errors="replace"),
                    )
                )

            accepted_bytes = len(to_process)
            channel.total_bytes_in += accepted_bytes
            decoded = channel.decoder.feed(to_process)
            bom_stripped = decoded.bom_stripped

            for issue in decoded.issues:
                faults.append(
                    IngestFaultNotice(
                        code=self._map_decode_issue(issue.code),
                        detail=issue.detail,
                        byte_offset=issue.byte_offset,
                        raw_excerpt=issue.raw_hex,
                    )
                )

            for line in decoded.lines:
                if len(channel.line_queue) >= self._config.max_pending_lines:
                    channel.total_bytes_rejected += line.byte_length
                    faults.append(
                        IngestFaultNotice(
                            code=FaultCode.BUFFER_OVERFLOW,
                            detail=f"Pending line queue exceeded max_pending_lines={self._config.max_pending_lines}",
                            byte_offset=channel.total_bytes_in,
                            raw_excerpt=line.text[:96],
                        )
                    )
                    continue
                channel.line_queue.append(line)
                channel.queued_bytes += line.byte_length

            bp = channel.update_watermark()
            emitted: tuple[DecodedLine, ...] = ()
            if drain_immediately and channel.line_queue:
                emitted = self._drain_channel_locked(channel, max_lines=len(channel.line_queue))
                bp = channel.update_watermark()

            return IngestBatch(
                substation_id=substation_id,
                accepted_bytes=accepted_bytes,
                rejected_bytes=rejected_bytes,
                lines=emitted,
                faults=tuple(faults),
                backpressure=bp,
                bom_stripped=bom_stripped,
            )

    def drain_lines(self, substation_id: str, max_lines: int = 128) -> tuple[DecodedLine, ...]:
        """Drain buffered decoded lines from a substation channel, easing backpressure."""
        with self._lock:
            channel = self._channels.get(substation_id)
            if channel is None:
                raise IngestError(
                    IngestErrorCode.STATION_NOT_OPEN,
                    f"Substation '{substation_id}' has not been opened",
                )
            lines = self._drain_channel_locked(channel, max_lines=max(1, int(max_lines)))
            channel.update_watermark()
            return lines

    def flush_station(self, substation_id: str) -> IngestBatch:
        """Flush buffered decoder state at EOF and drain remaining lines."""
        with self._lock:
            channel = self._channels.get(substation_id)
            if channel is None:
                raise IngestError(
                    IngestErrorCode.STATION_NOT_OPEN,
                    f"Substation '{substation_id}' has not been opened",
                )
            decoded = channel.decoder.flush()
            faults = [
                IngestFaultNotice(
                    code=self._map_decode_issue(issue.code),
                    detail=issue.detail,
                    byte_offset=issue.byte_offset,
                    raw_excerpt=issue.raw_hex,
                )
                for issue in decoded.issues
            ]
            for line in decoded.lines:
                channel.line_queue.append(line)
                channel.queued_bytes += line.byte_length
            emitted = self._drain_channel_locked(channel, max_lines=len(channel.line_queue))
            bp = channel.update_watermark()
            return IngestBatch(
                substation_id=substation_id,
                accepted_bytes=0,
                rejected_bytes=0,
                lines=emitted,
                faults=tuple(faults),
                backpressure=bp,
            )

    def metrics(self, substation_id: str) -> StationBufferMetrics:
        """Inspect point-in-time intake metrics for one substation."""
        with self._lock:
            channel = self._channels.get(substation_id)
            if channel is None:
                raise IngestError(
                    IngestErrorCode.STATION_NOT_OPEN,
                    f"Substation '{substation_id}' has not been opened",
                )
            return self._snapshot(channel)

    def list_metrics(self) -> list[StationBufferMetrics]:
        """Inspect metrics across all open substations."""
        with self._lock:
            return [self._snapshot(ch) for ch in self._channels.values()]

    def close_station(self, substation_id: str) -> None:
        """Release buffers for a closed substation session."""
        with self._lock:
            self._channels.pop(substation_id, None)

    def _drain_channel_locked(self, channel: _StationChannel, max_lines: int) -> tuple[DecodedLine, ...]:
        drained: list[DecodedLine] = []
        while channel.line_queue and len(drained) < max_lines:
            line = channel.line_queue.popleft()
            channel.queued_bytes = max(0, channel.queued_bytes - line.byte_length)
            channel.total_lines_emitted += 1
            drained.append(line)
        return tuple(drained)

    @staticmethod
    def _snapshot(channel: _StationChannel) -> StationBufferMetrics:
        return StationBufferMetrics(
            substation_id=channel.substation_id,
            display_name=channel.display_name,
            buffered_bytes=channel.buffered_bytes(),
            pending_lines=len(channel.line_queue),
            total_bytes_in=channel.total_bytes_in,
            total_bytes_rejected=channel.total_bytes_rejected,
            total_lines_emitted=channel.total_lines_emitted,
            backpressure=channel.backpressure,
            backpressure_transitions=channel.backpressure_transitions,
        )

    @staticmethod
    def _map_decode_issue(code: DecodeIssueCode) -> FaultCode:
        if code == DecodeIssueCode.LINE_TOO_LONG:
            return FaultCode.LINE_TOO_LONG
        return FaultCode.INVALID_UTF8
