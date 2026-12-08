> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# District Heat Parser (`district_heat_parser`)

Incremental Server-Sent Events (SSE) stream parser, protocol state machine, and secondary-loop over-pressure interlock protection engine for urban district heating substations. Built exclusively with the Python 3.11 standard library.

## Architecture Overview

The pipeline processes chunked byte streams from multiple heat exchange substations (`hx-*`) in an arbitrary-split-invariant manner and emits validated station setpoint packages while enforcing hydraulic pressure limits and ramp-rate constraints:

1. `station_ingest`: Multi-substation intake with bounded byte/line buffers and watermark backpressure control.
2. `multibyte_guard`: Incremental UTF-8 decoder handling split multi-byte substation names, BOM prefixes, and CRLF/LF boundaries.
3. `valve_lexer`: Incremental SSE field scanner (`event:`, `id:`, `data:`, `retry:`, comment lines `:`, and blank-line delimiters).
4. `setpoint_fsm`: Substation control protocol state machine assembling multi-line `data:` JSON frames, verifying sequence monotonicity, and governing control mode transitions.
5. `pressure_lock`: Safety gate distinguishing early telemetry emission from atomic full-command buffering, blocking commands violating supply pressure ceiling, return pressure floor, differential pressure ceiling, or valve/pump ramp rates.
6. `corrupt_sink`: Quarantine store and frame resynchronizer isolating malformed UTF-8, truncated SSE frames, invalid JSON, stale limit versions, and safety trips without losing subsequent frames.
7. `heat_state_db`: SQLite WAL persistence for safety limit versions, optimistic lock revisions, idempotent setpoint commits, and session checkpoints.
8. `load_verifier`: Split-equivalence verifier (1-byte / burst / random / whole), latency + `tracemalloc` benchmark, and fuzz fault harness.

## Quick Start

```bash
# Run unit tests
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# Run CLI workflows
PYTHONPATH=src python3 -m district_heat_parser.cli demo
PYTHONPATH=src python3 -m district_heat_parser.cli bench --chunks 1500
PYTHONPATH=src python3 -m district_heat_parser.cli fuzz --seed 2026 --cases 60

# Start HTTP API server
PYTHONPATH=src python3 -m district_heat_parser.cli serve --host 0.0.0.0 --port 8000
```

## HTTP API

- `GET /healthz` — Service liveness and SQLite WAL status
- `GET /routes` — Registered endpoint index
- `POST /api/v1/substations/open` — Open or resume a substation stream session
- `POST /api/v1/substations/<id>/feed` — Feed raw or UTF-8 SSE chunk bytes into a substation pipeline
- `GET /api/v1/substations/<id>/setpoints` — Query committed setpoint packages and quarantine summary
- `POST /api/v1/limits/versions` — Publish a new safety limit version using optimistic revision locking

## Docker Deployment

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18304/healthz
```
