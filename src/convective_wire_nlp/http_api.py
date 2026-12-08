"""Standard-library ThreadingHTTPServer exposing convective radar wire API endpoints."""

from __future__ import annotations

import base64
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from convective_wire_nlp.coordinator import ConvectiveWirePipeline
from convective_wire_nlp.radar_alert_wal import (
    CalibrationConflictError,
    CalibrationProfile,
    WalStorageError,
)
from convective_wire_nlp.radar_wire_intake import BufferBackpressureError, IntakeError

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service liveness and SQLite WAL status"},
    {"method": "GET", "path": "/routes", "summary": "List available convective radar wire HTTP endpoints"},
    {"method": "POST", "path": "/api/v1/wire/ingest", "summary": "Ingest radar bulletin stream chunk(s) into a station session"},
    {"method": "GET", "path": "/api/v1/alerts", "summary": "Query committed weather alerts from WAL"},
    {"method": "GET", "path": "/api/v1/ledger/replay", "summary": "Replay the alert change journal into the current alert ledger"},
    {"method": "GET", "path": "/api/v1/quarantine", "summary": "Query quarantined malformed or stale wire frames"},
    {"method": "GET", "path": "/api/v1/calibrations", "summary": "List radar station calibration profiles and versions"},
    {"method": "POST", "path": "/api/v1/calibrations/version", "summary": "Publish or rollback a radar calibration version with optimistic lock"},
    {"method": "GET", "path": "/api/v1/sessions", "summary": "Inspect active and persisted station stream sessions"},
)


def _chunk_bytes(raw: bytes, chunk_size: int) -> list[bytes]:
    if chunk_size <= 0 or chunk_size >= len(raw):
        return [raw]
    return [raw[i : i + chunk_size] for i in range(0, len(raw), chunk_size)]


class ConvectiveWireHttpServer(ThreadingHTTPServer):
    """ThreadingHTTPServer bound to a ConvectiveWirePipeline instance."""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: ConvectiveWirePipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, _ConvectiveWireHandler)


class _ConvectiveWireHandler(BaseHTTPRequestHandler):
    server: ConvectiveWireHttpServer

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        if length > 2 * 1024 * 1024:
            raise ValueError("Request payload exceeds 2 MiB limit")
        raw = self.rfile.read(length)
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("JSON body must be an object")
        return parsed

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)
        pipe = self.server.pipeline

        if path == "/healthz":
            counts = pipe.wal.summary_counts()
            self._send_json(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "status": "healthy",
                    "service": "convective_wire_nlp",
                    "journal_mode": pipe.wal.journal_mode(),
                    "counts": counts,
                },
            )
            return

        if path == "/routes":
            self._send_json(
                HTTPStatus.OK,
                {"ok": True, "service": "convective_wire_nlp", "routes": list(ROUTE_CATALOG)},
            )
            return

        if path == "/api/v1/alerts":
            station = qs.get("station", [None])[0]
            severity = qs.get("severity", [None])[0]
            limit = int(qs.get("limit", ["100"])[0])
            alerts = [a.to_dict() for a in pipe.wal.list_alerts(station, severity, limit)]
            self._send_json(HTTPStatus.OK, {"ok": True, "count": len(alerts), "alerts": alerts})
            return

        if path == "/api/v1/ledger/replay":
            station = qs.get("station", [None])[0]
            session_id = qs.get("session_id", [None])[0]
            report = pipe.replay_alert_ledger(station_code=station, session_id=session_id)
            self._send_json(HTTPStatus.OK, report)
            return

        if path == "/api/v1/quarantine":
            station = qs.get("station", [None])[0]
            limit = int(qs.get("limit", ["100"])[0])
            items = [q.to_dict() for q in pipe.wal.list_quarantined(station, limit)]
            self._send_json(HTTPStatus.OK, {"ok": True, "count": len(items), "quarantined": items})
            return

        if path == "/api/v1/calibrations":
            station = qs.get("station", [None])[0]
            items = [c.to_dict() for c in pipe.wal.list_calibrations(station)]
            self._send_json(HTTPStatus.OK, {"ok": True, "count": len(items), "calibrations": items})
            return

        if path == "/api/v1/sessions":
            station = qs.get("station", [None])[0]
            live = [s.to_dict() for s in pipe.intake.list_active_sessions()]
            persisted = [s.to_dict() for s in pipe.wal.list_sessions(station)]
            self._send_json(
                HTTPStatus.OK,
                {"ok": True, "live_sessions": live, "persisted_sessions": persisted},
            )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Route not found: {path}"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        pipe = self.server.pipeline
        try:
            body = self._read_json_body()
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            return

        if path == "/api/v1/wire/ingest":
            session_id = str(body.get("session_id", "")).strip()
            station_code = str(body.get("station_code", "")).strip()
            if not session_id or not station_code:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"ok": False, "error": "session_id and station_code are required"},
                )
                return

            if "payload_b64" in body:
                try:
                    raw = base64.b64decode(str(body["payload_b64"]), validate=True)
                except Exception as exc:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"ok": False, "error": f"Invalid base64 payload: {exc}"},
                    )
                    return
            else:
                raw = str(body.get("payload", "")).encode("utf-8")

            chunk_size = int(body.get("chunk_size", 0))
            close_eof = bool(body.get("eof", True))
            rebind = bool(body.get("rebind", False))

            try:
                pipe.open_session(session_id, station_code)
                if rebind:
                    pipe.rebind_session(session_id)
                chunks = _chunk_bytes(raw, chunk_size)
                summary = pipe.process_wire_stream(
                    session_id=session_id,
                    station_code=station_code,
                    chunks=chunks,
                    close_eof=close_eof,
                )
            except BufferBackpressureError as exc:
                self._send_json(HTTPStatus.TOO_MANY_REQUESTS, {"ok": False, "error": str(exc)})
                return
            except IntakeError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
                return

            self._send_json(HTTPStatus.OK, {"ok": True, **summary})
            return

        if path == "/api/v1/calibrations/version":
            action = str(body.get("action", "publish")).strip().lower()
            station_code = str(body.get("station_code", "")).strip()
            calib_version = str(body.get("calib_version", "")).strip()
            expected_rev = int(body.get("expected_rev", 1))
            try:
                if action == "rollback":
                    updated = pipe.rollback_station_calibration(
                        station_code, calib_version, expected_rev=expected_rev
                    )
                else:
                    existing = pipe.wal.get_active_calibration(station_code)
                    profile = CalibrationProfile(
                        station_code=station_code,
                        calib_version=calib_version,
                        origin_lat=float(body.get("origin_lat", existing.origin_lat if existing else 34.7061)),
                        origin_lon=float(body.get("origin_lon", existing.origin_lon if existing else 113.6972)),
                        az_offset_deg=float(body.get("az_offset_deg", existing.az_offset_deg if existing else 0.0)),
                        max_range_km=float(body.get("max_range_km", existing.max_range_km if existing else 230.0)),
                        min_dbz=float(body.get("min_dbz", existing.min_dbz if existing else 15.0)),
                        severe_dbz=float(body.get("severe_dbz", existing.severe_dbz if existing else 55.0)),
                        severe_vil_kgm2=float(body.get("severe_vil_kgm2", existing.severe_vil_kgm2 if existing else 42.0)),
                        max_coord_drift_km=float(body.get("max_coord_drift_km", existing.max_coord_drift_km if existing else 15.0)),
                    )
                    updated = pipe.switch_station_calibration(profile, expected_rev=expected_rev)
            except CalibrationConflictError as exc:
                self._send_json(
                    HTTPStatus.CONFLICT,
                    {
                        "ok": False,
                        "error": str(exc),
                        "expected_rev": exc.expected_rev,
                        "actual_rev": exc.actual_rev,
                    },
                )
                return
            except (WalStorageError, ValueError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
                return

            self._send_json(
                HTTPStatus.OK,
                {"ok": True, "action": action, "calibration": updated.to_dict()},
            )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Route not found: {path}"})


def create_http_server(
    host: str,
    port: int,
    data_dir: str | None = None,
) -> ConvectiveWireHttpServer:
    """Instantiate a ThreadingHTTPServer wired to a persistent SQLite WAL pipeline."""
    pipeline = ConvectiveWirePipeline(data_dir=data_dir)
    return ConvectiveWireHttpServer((host, port), pipeline)
