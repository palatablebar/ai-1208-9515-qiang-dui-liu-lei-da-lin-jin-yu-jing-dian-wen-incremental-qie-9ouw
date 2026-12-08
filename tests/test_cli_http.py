"""End-to-end tests for CLI subcommands (demo, bench, fuzz) and live HTTP JSON API."""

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
from typing import Any

from convective_wire_nlp.cli import main as cli_main
from convective_wire_nlp.coordinator import build_sample_convective_stream
from convective_wire_nlp.http_api import create_http_server


def _http_json(
    url: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestCliAndHttp(unittest.TestCase):
    """Verify CLI demo/bench/fuzz commands and live ThreadingHTTPServer endpoints."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.server = create_http_server("127.0.0.1", 0, data_dir=self._tmp.name)
        self.port = self.server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.server.pipeline.close()
        self._thread.join(timeout=3)
        self._tmp.cleanup()

    def test_demo_cli_executes_and_prints_valid_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(["demo", "--data-dir", tmpdir])
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue())
            self.assertTrue(payload["ok"])
            self.assertTrue(payload["split_equivalence"])
            self.assertTrue(payload["calibration_switch"]["stale_session_isolated"])

    def test_bench_cli_measures_throughput_and_peak_memory(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(["bench", "--items", "60", "--data-dir", tmpdir])
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue())
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["alerts_committed"], 60)
            self.assertGreater(payload["throughput_bulletins_per_sec"], 0.0)
            self.assertGreater(payload["peak_memory_kib"], 0.0)

    def test_fuzz_cli_verifies_split_equivalence(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["fuzz", "--seed", "77", "--iterations", "6"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["mismatches"], 0)
        self.assertEqual(payload["equivalence_passed"], 6)
        self.assertGreaterEqual(payload["total_quarantined_frames"], 18)

    def test_http_healthz_and_routes_discovery(self) -> None:
        code_h, health = _http_json(f"{self.base_url}/healthz")
        self.assertEqual(code_h, 200)
        self.assertTrue(health["ok"])
        self.assertEqual(health["journal_mode"], "wal")

        code_r, routes = _http_json(f"{self.base_url}/routes")
        self.assertEqual(code_r, 200)
        paths = {r["path"] for r in routes["routes"]}
        self.assertIn("/api/v1/wire/ingest", paths)
        self.assertIn("/api/v1/alerts", paths)
        self.assertIn("/api/v1/calibrations/version", paths)

    def test_http_wire_ingest_and_alert_quarantine_queries(self) -> None:
        sample = build_sample_convective_stream()
        code, ingest = _http_json(
            f"{self.base_url}/api/v1/wire/ingest",
            method="POST",
            payload={
                "session_id": "http-sess-1",
                "station_code": "Z9371",
                "payload_b64": base64.b64encode(sample).decode("ascii"),
                "chunk_size": 5,
                "eof": True,
            },
        )
        self.assertEqual(code, 200)
        self.assertTrue(ingest["ok"])
        self.assertTrue(ingest["bom_stripped"])
        self.assertGreaterEqual(len(ingest["early_emissions"]), 1)

        code_a, alerts = _http_json(f"{self.base_url}/api/v1/alerts?station=Z9371")
        self.assertEqual(code_a, 200)
        self.assertEqual(alerts["count"], 3)

        code_q, quarantine = _http_json(f"{self.base_url}/api/v1/quarantine?station=Z9371")
        self.assertEqual(code_q, 200)
        self.assertGreaterEqual(quarantine["count"], 1)

        code_s, sessions = _http_json(f"{self.base_url}/api/v1/sessions?station=Z9371")
        self.assertEqual(code_s, 200)
        self.assertGreaterEqual(len(sessions["persisted_sessions"]), 1)

    def test_http_calibration_version_optimistic_lock_and_conflict(self) -> None:
        code_c, cals = _http_json(f"{self.base_url}/api/v1/calibrations?station=Z9371")
        self.assertEqual(code_c, 200)
        self.assertGreaterEqual(cals["count"], 1)

        code_ok, updated = _http_json(
            f"{self.base_url}/api/v1/calibrations/version",
            method="POST",
            payload={
                "action": "publish",
                "station_code": "Z9371",
                "calib_version": "CAL-2026.12-R2",
                "expected_rev": 1,
                "az_offset_deg": 0.85,
            },
        )
        self.assertEqual(code_ok, 200)
        self.assertEqual(updated["calibration"]["optimistic_rev"], 2)

        # Repeating with stale expected_rev=1 must return HTTP 409 Conflict.
        code_conflict, err_body = _http_json(
            f"{self.base_url}/api/v1/calibrations/version",
            method="POST",
            payload={
                "action": "publish",
                "station_code": "Z9371",
                "calib_version": "CAL-2026.12-R3",
                "expected_rev": 1,
                "az_offset_deg": 1.2,
            },
        )
        self.assertEqual(code_conflict, 409)
        self.assertFalse(err_body["ok"])
        self.assertEqual(err_body["actual_rev"], 2)


if __name__ == "__main__":
    unittest.main()
