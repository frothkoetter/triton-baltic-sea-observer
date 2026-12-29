"""Watermark helpers for --incremental ingest."""
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ops_text_incremental import _parse_os_max, format_trino_timestamp


def test_format_trino_timestamp_utc():
    dt = datetime(2025, 12, 29, 9, 15, 30, 123456, tzinfo=timezone.utc)
    assert format_trino_timestamp(dt) == "2025-12-29 09:15:30.123"


def test_parse_os_max_iso_z():
    dt = _parse_os_max("2025-12-01T12:00:00.000Z")
    assert dt is not None
    assert dt.year == 2025 and dt.month == 12