"""Tumbling time-window alignment and watermark late-event evaluation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Tuple


def parse_utc_iso(ts_str: str) -> datetime:
    """Parse ISO-8601 UTC timestamp string."""
    normalized = ts_str.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compute_tumbling_window(event_ts: str, window_minutes: int = 5) -> Tuple[str, str]:
    """Map an event timestamp onto its [window_start, window_end) ISO-8601 boundaries."""
    dt = parse_utc_iso(event_ts)
    floored_minute = (dt.minute // window_minutes) * window_minutes
    start = dt.replace(minute=floored_minute, second=0, microsecond=0)
    end = start + timedelta(minutes=window_minutes)
    return start.strftime("%Y-%m-%dT%H:%M:%SZ"), end.strftime("%Y-%m-%dT%H:%M:%SZ")


def is_late_beyond_watermark(
    event_ts: str,
    watermark_ts: str | None,
    allowed_lateness_seconds: int = 300,
) -> bool:
    """Return True if event_ts falls older than (watermark_ts - allowed_lateness_seconds)."""
    if not watermark_ts:
        return False
    ev_dt = parse_utc_iso(event_ts)
    wm_dt = parse_utc_iso(watermark_ts)
    return ev_dt < (wm_dt - timedelta(seconds=allowed_lateness_seconds))
