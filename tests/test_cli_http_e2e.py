"""End-to-end runtime, CLI, and live ThreadingHTTPServer API tests."""

from __future__ import annotations

import base64
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from district_heat_parser.cli import main as cli_main
from district_heat_parser.runtime import DistrictHeatRuntime
from district_heat_parser.server import create_server


class TestCliHttpEndToEnd(unittest.TestCase):
    """Verify full pipeline persistence, version propagation, CLI subcommands, and HTTP API."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dhp_e2e_")
        self.data_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cross_module_limit_version_propagation_and_checkpoint_resume(self) -> None:
        rt = DistrictHeatRuntime(data_dir=self.data_dir)
        opened = rt.open_substation("hx-north-01", "城北一号换热站", 42.0, 32.0)
        self.assertEqual(opened.active_limit_revision, 1)

        # Feed valid command under revision 1.
        cmd1 = (
            "event: valve_cmd\nid: cmd-1\n"
            "data: {\"station\": \"城北一号换热站\", \"seq\": 1, \"ts\": 1000.0, "
            "\"limit_version\": \"v2026.winter.01\", \"mode\": \"AUTO\", "
            "\"supply_mpa\": 0.95, \"return_mpa\": 0.45, \"target_valve_pct\": 48.0, \"target_pump_hz\": 34.0}\n\n"
        ).encode("utf-8")
        out1 = rt.feed_bytes("hx-north-01", cmd1)
        self.assertEqual(len(out1.setpoints_committed), 1)
        self.assertEqual(len(out1.faults_quarantined), 0)

        # Publish winter emergency limit v2 -> invalidates stale v1 command.
        v2 = rt.publish_limit_version(
            expected_revision=1,
            version_id="v2026.winter.02",
            max_supply_pressure_mpa=1.15,
            min_return_pressure_mpa=0.22,
            max_diff_pressure_mpa=0.58,
            max_valve_step_pct=15.0,
            max_valve_ramp_pct_per_sec=5.0,
            max_pump_freq_hz=48.0,
            min_pump_freq_hz=20.0,
            max_pump_ramp_hz_per_sec=4.0,
            reason="cold_snap",
        )
        self.assertEqual(v2.revision, 2)

        stale_cmd = (
            "event: valve_cmd\nid: cmd-2-stale\n"
            "data: {\"station\": \"城北一号换热站\", \"seq\": 2, \"ts\": 1005.0, "
            "\"limit_version\": \"v2026.winter.01\", \"mode\": \"AUTO\", "
            "\"supply_mpa\": 0.95, \"return_mpa\": 0.45, \"target_valve_pct\": 50.0, \"target_pump_hz\": 35.0}\n\n"
        ).encode("utf-8")
        out2 = rt.feed_bytes("hx-north-01", stale_cmd)
        self.assertEqual(len(out2.setpoints_committed), 0)
        self.assertEqual(len(out2.faults_quarantined), 1)
        self.assertEqual(out2.faults_quarantined[0]["code"], "ERR_STALE_LIMIT_VERSION")
        rt.close()

        # Reopen runtime against same SQLite WAL directory and verify checkpoint resume.
        rt2 = DistrictHeatRuntime(data_dir=self.data_dir)
        try:
            resumed = rt2.open_substation("hx-north-01")
            self.assertTrue(resumed.resumed_from_checkpoint)
            self.assertEqual(resumed.last_seq, 1)
            self.assertEqual(resumed.active_limit_version, "v2026.winter.02")
            self.assertAlmostEqual(resumed.last_valve_pct, 48.0)
        finally:
            rt2.close()

    def test_cli_demo_returns_structured_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["demo", "--data-dir", str(self.data_dir / "cli_demo")])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["command"], "demo")
        self.assertTrue(payload["split_equivalence_ok"])
        self.assertGreaterEqual(payload["committed_total"], 2)
        self.assertGreaterEqual(payload["quarantine_total"], 2)

    def test_cli_bench_returns_metrics_and_bounded_memory(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["bench", "--chunks", "300"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["command"], "bench")
        self.assertTrue(payload["bounded_memory_ok"])
        self.assertGreater(payload["frames_parsed"], 50)

    def test_cli_fuzz_passes_all_adversarial_cases(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["fuzz", "--cases", "16", "--seed", "2026"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["command"], "fuzz")
        self.assertEqual(payload["passed_cases"], 16)
        self.assertTrue(payload["split_equivalence_ok"])

    def test_live_http_server_health_routes_open_feed_and_setpoints(self) -> None:
        server = create_server("127.0.0.1", 0, data_dir=str(self.data_dir / "http_srv"))
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{port}"
        try:
            with urllib.request.urlopen(f"{base_url}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["journal_mode"], "wal")

            with urllib.request.urlopen(f"{base_url}/routes", timeout=3) as resp:
                routes_body = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(len(routes_body["routes"]), 6)

            # Open substation.
            open_req = urllib.request.Request(
                f"{base_url}/api/v1/substations/open",
                data=json.dumps({"substation_id": "hx-http-01", "display_name": "城北HTTP站"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(open_req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                opened = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(opened["substation_id"], "hx-http-01")

            # Feed a multi-line SSE valve command split across two HTTP POST calls (mid-UTF8!).
            sse_bytes = (
                "event: valve_cmd\nid: http-cmd-1\n"
                "data: {\"station\": \"城北一号换热站\", \"seq\": 1, \"ts\": 1733640005.0,\n"
                "data: \"limit_version\": \"v2026.winter.01\", \"mode\": \"AUTO\",\n"
                "data: \"supply_mpa\": 0.94, \"return_mpa\": 0.44, \"target_valve_pct\": 49.0, \"target_pump_hz\": 34.0}\n\n"
            ).encode("utf-8")
            # Cut directly inside the Chinese UTF-8 label bytes!
            cut = sse_bytes.find("城".encode("utf-8")) + 1
            for part in (sse_bytes[:cut], sse_bytes[cut:]):
                feed_req = urllib.request.Request(
                    f"{base_url}/api/v1/substations/hx-http-01/feed",
                    data=json.dumps({"chunk_b64": base64.b64encode(part).decode("ascii")}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(feed_req, timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    feed_body = json.loads(resp.read().decode("utf-8"))

            self.assertEqual(len(feed_body["setpoints_committed"]), 1)
            self.assertEqual(feed_body["setpoints_committed"][0]["station_name"], "城北一号换热站")

            # Query setpoints endpoint.
            with urllib.request.urlopen(f"{base_url}/api/v1/substations/hx-http-01/setpoints", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                sp_body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(len(sp_body["setpoints"]), 1)
                self.assertEqual(sp_body["setpoints"][0]["command_id"], "http-cmd-1")
        finally:
            server.shutdown()
            server.server_close()
            server.runtime.close()
            thread.join(timeout=3)

    def test_http_limit_version_publish_and_conflict_409(self) -> None:
        server = create_server("127.0.0.1", 0, data_dir=str(self.data_dir / "http_lim"))
        port = int(server.server_address[1])
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base_url = f"http://127.0.0.1:{port}"
        try:
            body = {
                "expected_revision": 1,
                "version_id": "v2026.winter.02",
                "max_supply_pressure_mpa": 1.16,
                "min_return_pressure_mpa": 0.22,
                "max_diff_pressure_mpa": 0.58,
                "reason": "cold_wave",
            }
            req1 = urllib.request.Request(
                f"{base_url}/api/v1/limits/versions",
                data=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req1, timeout=3) as resp:
                self.assertEqual(resp.status, 201)
                created = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(created["revision"], 2)

            # Repeating with stale expected_revision=1 must return HTTP 409 Conflict.
            req2 = urllib.request.Request(
                f"{base_url}/api/v1/limits/versions",
                data=json.dumps({**body, "version_id": "v2026.winter.conflict"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(req2, timeout=3)
            self.assertEqual(ctx.exception.code, 409)
        finally:
            server.shutdown()
            server.server_close()
            server.runtime.close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
