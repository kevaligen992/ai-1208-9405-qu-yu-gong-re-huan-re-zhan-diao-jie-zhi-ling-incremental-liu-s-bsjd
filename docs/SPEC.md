# Protocol & Safety Specification

## 1. SSE Stream Wire Grammar

Each substation stream carries UTF-8 encoded SSE frames separated by an empty line (`\n\n`, `\r\n\r\n`, or `\r\r`).

- Optional UTF-8 BOM (`0xEF 0xBB 0xBF`) at stream start is stripped once before field scanning.
- Lines beginning with `:` are comments/heartbeats and do not alter active frame fields.
- Recognized fields:
  - `event:<name>` — Event type (`telemetry`, `valve_cmd`, `limit_notice`); defaults to `valve_cmd` if omitted.
  - `id:<token>` — Idempotency key for command deduplication.
  - `data:<payload>` — Payload fragment; multiple `data:` lines within one frame are concatenated with `\n`.
  - `retry:<ms>` — Optional non-negative integer reconnect interval hint.
- A single optional ASCII space (`0x20`) immediately following `:` is stripped per SSE semantics.
- Lines exceeding `max_line_bytes` or frames exceeding `max_event_lines` trigger immediate fault isolation and frame resynchronization.

## 2. Substation Control Modes

- `IDLE`: Initial state prior to receiving active control directives.
- `AUTO`: Closed-loop hydraulic dispatch mode accepting validated `valve_cmd` directives.
- `MANUAL`: Operator-assisted mode accepting bounded setpoint adjustments.
- `OVERPRESSURE_LOCKED`: Latched safety interlock state entered upon any pressure ceiling breach or emergency trip. Rejects normal `AUTO`/`MANUAL` commands until an explicit `MAINTENANCE` command with `reset_interlock: true` and safe pressures clears the latch.
- `MAINTENANCE`: Controlled recovery and diagnostic mode permitting interlock reset and return to `IDLE` or `AUTO`.

## 3. Hydraulic Safety Envelope

For active `LimitVersion` `L` and prior committed setpoint `P`:

- Supply pressure: `0.0 < supply_mpa <= L.max_supply_pressure_mpa`
- Return pressure: `return_mpa >= L.min_return_pressure_mpa` and `return_mpa < supply_mpa`
- Differential pressure: `(supply_mpa - return_mpa) <= L.max_diff_pressure_mpa`
- Valve opening bounds: `0.0 <= target_valve_pct <= 100.0`
- Valve step & ramp: `|target_valve_pct - P.valve_pct| <= L.max_valve_step_pct` and `|delta_valve| / max(dt, 1.0) <= L.max_valve_ramp_pct_per_sec`
- Pump frequency bounds: `L.min_pump_freq_hz <= target_pump_hz <= L.max_pump_freq_hz`
- Pump ramp: `|target_pump_hz - P.pump_hz| / max(dt, 1.0) <= L.max_pump_ramp_hz_per_sec`

## 4. Persistence & Idempotency Guarantees

- SQLite database runs in `PRAGMA journal_mode=WAL` with `PRAGMA synchronous=NORMAL` and `PRAGMA foreign_keys=ON`.
- Committed setpoints enforce uniqueness on `(substation_id, command_id)`. Retransmitted commands with identical `(substation_id, command_id)` return the existing committed package without double-applying ramp state.
- Publishing a new `LimitVersion` requires matching `expected_revision`; mismatched revisions fail deterministically with a version conflict error.
