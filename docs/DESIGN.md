# System Design — District Heat Parser

## 1. Operational Context

Urban district heating secondary loops adjust motorized control valves and circulation pumps dynamically based on outdoor weather and return temperature feedback. Dispatchers stream incremental adjustment directives to substation controllers over persistent SSE-style HTTP channels:

```text
event: valve_cmd
id: cmd-2001
data: {"station": "城北一号换热站", "seq": 2, "ts": 1733640005.0,
data: "limit_version": "v2026.winter.01", "mode": "AUTO",
data: "supply_mpa": 0.94, "return_mpa": 0.45, "target_valve_pct": 50.0, "target_pump_hz": 35.0}

```

Network intermediaries frequently segment these streams at arbitrary byte boundaries, including inside multi-byte UTF-8 sequences, between `\r` and `\n`, or mid-JSON object across multiple `data:` lines.

## 2. Layered Module Graph

The codebase enforces a strict directed acyclic graph (DAG) across eight independent packages under `src/district_heat_parser/`:

- Layer 0: `heat_state_db`, `multibyte_guard`, `corrupt_sink`
- Layer 1: `station_ingest` (`multibyte_guard`, `corrupt_sink`), `valve_lexer` (`multibyte_guard`)
- Layer 2: `setpoint_fsm` (`valve_lexer`, `heat_state_db`, `corrupt_sink`)
- Layer 3: `pressure_lock` (`setpoint_fsm`, `heat_state_db`, `corrupt_sink`)
- Layer 4: `load_verifier` (cross-pipeline verification and benchmarks)
- Coordinator: `runtime.py`, `cli.py`, `server.py`

Cross-module calls strictly target public package facades (`__init__`, `contracts`, `service`).

## 3. State & Version Propagation

Safety limits evolve during severe cold snaps when secondary-loop pressure ceilings are tightened. Version propagation operates across four modules:

1. `heat_state_db` stores immutable `LimitVersion` records with monotonically increasing integer `revision` values guarded by optimistic compare-and-swap (`expected_revision`) in SQLite WAL mode.
2. `setpoint_fsm` binds each parsed frame to the currently active `LimitVersion` snapshot and flags mismatches when an incoming command references an outdated version identifier.
3. `pressure_lock` re-checks the active limit version at arbitration time, evaluates supply pressure ceiling, return pressure floor, supply-return differential pressure, and valve/pump ramp rates relative to the last committed setpoint stored in `heat_state_db`.
4. When a winter emergency update bumps the active limit version, in-flight commands referencing superseded versions are isolated via `corrupt_sink` and recorded against the substation audit trail without halting subsequent valid frames.
5. A durable `command_ledger` table records the final verdict (`COMMITTED`/`REJECTED`) and canonical payload fingerprint for every `(substation_id, command_id)`. The runtime pre-arbitrates each valve command against this ledger *before* the FSM sequence/version guards: exact replays echo the original package, changed payloads under a reused id raise `ERR_COMMAND_CONFLICT`, and safety rejections remain sticky across retries, restarts, and limit-version changes. All lookups are indexed point queries, keeping replay memory independent of history length.

## 4. Buffering & Fault Isolation

- `station_ingest` enforces hard per-station byte budgets and watermark hysteresis (`NORMAL`, `BACKPRESSURE`, `SATURATED`) so slow or stalled peers cannot exhaust process memory.
- `pressure_lock` permits early emission of validated `telemetry` frames while buffering `valve_cmd` frames until the blank-line SSE delimiter closes the entire multi-line JSON payload.
- `corrupt_sink` records structured fault codes (`ERR_INVALID_UTF8`, `ERR_LINE_TOO_LONG`, `ERR_MALFORMED_JSON`, `ERR_TRUNCATED_FRAME`, `ERR_STALE_LIMIT_VERSION`, `ERR_OVERPRESSURE_LOCK`, `ERR_RAMP_EXCEEDED`, `ERR_ILLEGAL_TRANSITION`) and advances the stream to the next frame boundary.
