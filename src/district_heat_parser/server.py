"""Standard-library ThreadingHTTPServer API for district_heat_parser."""

from __future__ import annotations

import base64
import json
import re
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from district_heat_parser.heat_state_db import DbStorageError, VersionConflictError
from district_heat_parser.runtime import DistrictHeatRuntime

_FEED_PATTERN = re.compile(r"^/api/v1/substations/([^/]+)/feed$")
_SETPOINTS_PATTERN = re.compile(r"^/api/v1/substations/([^/]+)/setpoints$")

REGISTERED_ROUTES: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness probe and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API endpoints"},
    {"method": "POST", "path": "/api/v1/substations/open", "summary": "Open or resume a substation SSE stream session"},
    {"method": "POST", "path": "/api/v1/substations/<id>/feed", "summary": "Feed raw or base64 SSE chunk bytes"},
    {"method": "GET", "path": "/api/v1/substations/<id>/setpoints", "summary": "Query committed setpoints and quarantine audit"},
    {"method": "POST", "path": "/api/v1/limits/versions", "summary": "Publish safety limit version with optimistic lock"},
]


class DistrictHeatHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer carrying a shared DistrictHeatRuntime instance."""

    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], runtime: DistrictHeatRuntime) -> None:
        self.runtime = runtime
        super().__init__(server_address, DistrictHeatRequestHandler)


class DistrictHeatRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP handler exposing substation stream and safety limit endpoints."""

    server: DistrictHeatHTTPServer

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/healthz":
            self._send_json(HTTPStatus.OK, self.server.runtime.health_status())
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": REGISTERED_ROUTES})
            return

        match = _SETPOINTS_PATTERN.match(path)
        if match:
            substation_id = match.group(1)
            query = parse_qs(parsed.query)
            limit = int(query.get("limit", ["100"])[0])
            payload = self.server.runtime.get_substation_setpoints(substation_id, limit=limit)
            self._send_json(HTTPStatus.OK, payload)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/api/v1/substations/open":
            body = self._read_json_body()
            if body is None:
                return
            substation_id = str(body.get("substation_id") or "").strip()
            if not substation_id:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "substation_id is required"})
                return
            view = self.server.runtime.open_substation(
                substation_id=substation_id,
                display_name=str(body.get("display_name") or ""),
                initial_valve_pct=float(body.get("initial_valve_pct", 42.0)),
                initial_pump_hz=float(body.get("initial_pump_hz", 32.0)),
            )
            self._send_json(HTTPStatus.OK, view.to_dict())
            return

        if path == "/api/v1/limits/versions":
            body = self._read_json_body()
            if body is None:
                return
            try:
                version = self.server.runtime.publish_limit_version(
                    expected_revision=int(body["expected_revision"]),
                    version_id=str(body["version_id"]),
                    max_supply_pressure_mpa=float(body["max_supply_pressure_mpa"]),
                    min_return_pressure_mpa=float(body["min_return_pressure_mpa"]),
                    max_diff_pressure_mpa=float(body["max_diff_pressure_mpa"]),
                    max_valve_step_pct=float(body.get("max_valve_step_pct", 18.0)),
                    max_valve_ramp_pct_per_sec=float(body.get("max_valve_ramp_pct_per_sec", 6.0)),
                    max_pump_freq_hz=float(body.get("max_pump_freq_hz", 50.0)),
                    min_pump_freq_hz=float(body.get("min_pump_freq_hz", 18.0)),
                    max_pump_ramp_hz_per_sec=float(body.get("max_pump_ramp_hz_per_sec", 4.5)),
                    reason=str(body.get("reason") or "api_update"),
                )
            except KeyError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Missing required field {exc}"})
                return
            except VersionConflictError as exc:
                self._send_json(
                    HTTPStatus.CONFLICT,
                    {
                        "error": exc.code.value,
                        "detail": exc.message,
                        "expected_revision": exc.expected_revision,
                        "actual_revision": exc.actual_revision,
                    },
                )
                return
            except (DbStorageError, ValueError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            self._send_json(HTTPStatus.CREATED, version.to_dict())
            return

        match = _FEED_PATTERN.match(path)
        if match:
            substation_id = match.group(1)
            raw_bytes, flush_eof = self._read_feed_payload()
            if raw_bytes is None:
                return
            try:
                outcome = self.server.runtime.feed_bytes(
                    substation_id=substation_id,
                    chunk=raw_bytes,
                    flush_eof=flush_eof,
                )
            except KeyError as exc:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
                return
            self._send_json(HTTPStatus.OK, outcome.to_dict())
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def log_message(self, format: str, *args: Any) -> None:
        # Suppress default stderr access log spam during tests and CLI execution.
        _ = (format, args)

    def _read_raw_body(self) -> bytes:
        length_header = self.headers.get("Content-Length")
        if not length_header:
            return b""
        try:
            length = max(0, int(length_header))
        except ValueError:
            return b""
        return self.rfile.read(length)

    def _read_json_body(self) -> dict[str, Any] | None:
        raw = self._read_raw_body()
        if not raw:
            return {}
        try:
            obj = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON body: {exc}"})
            return None
        if not isinstance(obj, dict):
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "JSON body must be an object"})
            return None
        return obj

    def _read_feed_payload(self) -> tuple[bytes | None, bool]:
        content_type = (self.headers.get("Content-Type") or "").lower()
        raw = self._read_raw_body()
        if "application/json" in content_type:
            try:
                obj = json.loads(raw.decode("utf-8")) if raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON feed body: {exc}"})
                return None, False
            if not isinstance(obj, dict):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "JSON feed body must be an object"})
                return None, False
            flush_eof = bool(obj.get("flush_eof", False))
            if "chunk_b64" in obj:
                try:
                    return base64.b64decode(str(obj["chunk_b64"])), flush_eof
                except Exception as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid chunk_b64: {exc}"})
                    return None, False
            chunk_text = str(obj.get("chunk", ""))
            return chunk_text.encode("utf-8"), flush_eof

        query = parse_qs(urlparse(self.path).query)
        flush_eof = query.get("flush_eof", ["false"])[0].lower() in ("1", "true", "yes")
        return raw, flush_eof

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def create_server(host: str, port: int, data_dir: str | None = None) -> DistrictHeatHTTPServer:
    """Create a configured ThreadingHTTPServer bound to `(host, port)`."""
    runtime = DistrictHeatRuntime(data_dir=data_dir)
    return DistrictHeatHTTPServer((host, port), runtime)


def run_server(host: str = "0.0.0.0", port: int = 8000, data_dir: str | None = None) -> None:
    """Launch blocking HTTP API server until interrupted."""
    srv = create_server(host=host, port=port, data_dir=data_dir)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
        srv.runtime.close()
