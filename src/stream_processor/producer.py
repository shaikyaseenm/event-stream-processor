"""Deterministic synthetic telemetry event producer."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Dict

from stream_processor.broker import LocalPartitionBroker


def generate_synthetic_events(
    broker: LocalPartitionBroker,
    count: int = 12,
    include_duplicates: bool = True,
    include_poison_pill: bool = True,
) -> Dict[str, int]:
    """Generate and publish realistic building telemetry events to the partitioned broker."""
    base_ts = datetime(2026, 2, 10, 11, 0, 0, tzinfo=timezone.utc)
    buildings = ["BLDG-101", "BLDG-102", "BLDG-103"]
    sensors = [
        ("hvac_kw", "kW", 130.0),
        ("temp_c", "C", 21.5),
        ("occupancy_count", "persons", 60.0),
    ]

    published = 0
    first_payload = ""
    for idx in range(count):
        bldg = buildings[idx % len(buildings)]
        s_type, unit, base_val = sensors[idx % len(sensors)]
        evt_ts = (base_ts + timedelta(seconds=idx * 45)).strftime("%Y-%m-%dT%H:%M:%SZ")
        payload = json.dumps(
            {
                "event_id": f"GEN-{idx + 1:04d}",
                "building_id": bldg,
                "sensor_type": s_type,
                "event_ts": evt_ts,
                "reading_value": round(base_val + (idx % 5) * 4.2, 2),
                "unit": unit,
            }
        )
        if idx == 0:
            first_payload = payload
        broker.publish_raw(payload, partition_key=bldg)
        published += 1

    duplicates = 0
    if include_duplicates and first_payload:
        broker.publish_raw(first_payload)
        duplicates = 1
        published += 1

    poison = 0
    if include_poison_pill:
        broker.publish_raw(
            json.dumps(
                {
                    "event_id": "GEN-POISON-1",
                    "building_id": "BLDG-101",
                    "sensor_type": "unknown_sensor",
                    "event_ts": "2026-02-10T11:05:00Z",
                    "reading_value": 10.0,
                    "unit": "x",
                }
            )
        )
        poison = 1
        published += 1

    return {"published": published, "duplicates": duplicates, "poison": poison}
