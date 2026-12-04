"""Integration tests for DWD ICON HTTP provider (mock gateway)."""

from __future__ import annotations

import json
import threading
import unittest
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

from src.config import Settings
from src.env_provider import resolve_environment, _fetch_dwd_icon
from src.weather_maps import resolve_weather_map


class _DwdMockHandler(BaseHTTPRequestHandler):
    def log_message(self, *_args) -> None:
        return

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path == "/v1/dwd-icon":
            qs = parse_qs(parsed.query)
            body = {
                "fields": {
                    "cloud_cover_total_pct": 77,
                    "visibility_m": 4100,
                    "wind_speed_10m_ms": 9.5,
                    "wind_speed_80m_ms": 11.2,
                }
            }
            self._json(200, body)
            return
        if parsed.path == "/v1/dwd-icon/map":
            qs = parse_qs(parsed.query)
            lat = float((qs.get("lat") or ["54.55"])[0])
            body = {
                "source": "mock-icon",
                "valid_time": "2026-11-15T22:00:00Z",
                "cells": [
                    {
                        "lat": lat,
                        "lon": float((qs.get("lon") or ["14.1"])[0]),
                        "cloud_cover_total_pct": 79,
                        "wind_speed_10m_ms": 9.0,
                        "visibility_m": 3500,
                    }
                ],
            }
            self._json(200, body)
            return
        self._json(404, {"error": "not found"})

    def _json(self, code: int, obj: dict) -> None:
        raw = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class TestWeatherApiProvider(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._httpd = HTTPServer(("127.0.0.1", 0), _DwdMockHandler)
        cls._port = cls._httpd.server_address[1]
        cls._base = f"http://127.0.0.1:{cls._port}"
        cls._thread = threading.Thread(target=cls._httpd.serve_forever, daemon=True)
        cls._thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls._httpd.shutdown()

    def test_fetch_dwd_icon_point_live(self) -> None:
        when = datetime(2026, 11, 15, 22, 0, tzinfo=timezone.utc)
        data = _fetch_dwd_icon(self._base, 54.55, 14.10, when, timeout_s=3)
        self.assertIsNotNone(data)
        assert data is not None
        self.assertEqual(data["cloud_cover_total_pct"], 77)
        self.assertEqual(data["wind_speed_10m_ms"], 9.5)

    def test_resolve_environment_cmems_icon_live(self) -> None:
        settings = Settings()
        settings.env_provider = "cmems+icon"
        settings.dwd_icon_base_url = self._base
        settings.env_fixture_fallback = False
        settings.cmems_api_url = ""
        when = datetime(2026, 11, 15, 22, 0, tzinfo=timezone.utc)
        merged, prov = resolve_environment({}, 54.55, 14.10, when, settings)
        self.assertEqual(merged["cloud_cover_pct"], 77)
        self.assertEqual(prov.dwd_model, settings.dwd_icon_model)

    def test_resolve_weather_map_live(self) -> None:
        settings = Settings()
        settings.weather_map_enabled = True
        settings.dwd_icon_base_url = self._base
        settings.env_provider = "live"
        settings.weather_map_fixture_fallback = False
        when = datetime(2026, 11, 15, 22, 0, tzinfo=timezone.utc)
        snap = resolve_weather_map(54.55, 14.10, when, settings)
        self.assertIsNotNone(snap)
        assert snap is not None
        self.assertFalse(snap.fallback_used)
        self.assertEqual(snap.incident_sample["cloud_cover_total_pct"], 79)
        self.assertEqual(snap.theater.cell_count, 1)


if __name__ == "__main__":
    unittest.main()