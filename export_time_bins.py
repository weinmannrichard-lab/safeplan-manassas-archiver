#!/usr/bin/env python3
"""
SafePlan Virginia — Time-Bin Rollup & Exporter (15-min, 30-min, 1-hr)
=====================================================================
Aggregates archived City of Manassas TomTom & VDOT SmarterRoads records
at 15-minute, 30-minute, and 60-minute (1-hr) bins and exports CSV + JSON.

IMPORTANT ENGINEERING NOTE:
  `p50_interval_avg_speed_mph`, `p85_interval_avg_speed_mph`, and
  `p95_interval_avg_speed_mph` are rolling **interval-average speed
  percentiles** computed across archived probe-segment interval averages
  within each rollup bin (or rolling window for 15-min bins) — NOT
  individual-vehicle spot speed percentiles.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

try:
    import psycopg  # type: ignore
    PG_DRIVER: Optional[str] = "psycopg3"
except ImportError:
    try:
        import psycopg2  # type: ignore
        PG_DRIVER = "psycopg2"
    except ImportError:
        PG_DRIVER = None

EASTERN_TZ = ZoneInfo("America/New_York")


def percentile(values: list[float], pct: float) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(s[int(k)], 2)
    return round(s[f] * (c - k) + s[c] * (k - f), 2)


def floor_minutes(dt_utc: datetime, minutes: int) -> datetime:
    dt_utc = dt_utc.astimezone(timezone.utc)
    return dt_utc.replace(minute=(dt_utc.minute // minutes) * minutes, second=0, microsecond=0)


def load_rows(sqlite_path: Path, database_url: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    conn: Any = None
    if database_url and PG_DRIVER:
        conn = psycopg.connect(database_url) if PG_DRIVER == "psycopg3" else psycopg2.connect(database_url)
    else:
        if not sqlite_path.exists():
            sys.exit(f"SQLite database not found: {sqlite_path}")
        conn = sqlite3.connect(sqlite_path)

    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT corridor_id, corridor_name, bin_utc, current_speed_mph,
                   free_flow_speed_mph, delay_sec, congestion_ratio
            FROM tomtom_flow_15min
            ORDER BY bin_utc ASC
            """
        )
        tt_cols = [d[0] for d in cur.description]
        tt_rows = [dict(zip(tt_cols, r)) for r in cur.fetchall()]

        cur.execute(
            """
            SELECT feed_name, record_uid, bin_utc
            FROM smarterroads_events_15min
            ORDER BY bin_utc ASC
            """
        )
        sr_cols = [d[0] for d in cur.description]
        sr_rows = [dict(zip(sr_cols, r)) for r in cur.fetchall()]
        return tt_rows, sr_rows
    finally:
        conn.close()


def aggregate_bins(
    tt_rows: list[dict[str, Any]],
    sr_rows: list[dict[str, Any]],
    bin_minutes: int,
) -> list[dict[str, Any]]:
    # Group SmarterRoads unique records per rolled-up bin
    sr_counts: dict[str, dict[str, set[str]]] = {}
    for r in sr_rows:
        dt = datetime.fromisoformat(str(r["bin_utc"]).replace("Z", "+00:00"))
        bkey = floor_minutes(dt, bin_minutes).strftime("%Y-%m-%dT%H:%M:%SZ")
        feeds = sr_counts.setdefault(bkey, {})
        feeds.setdefault(r["feed_name"], set()).add(r["record_uid"])

    # Group TomTom observations per (corridor_id, rolled_up_bin)
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    for r in tt_rows:
        dt = datetime.fromisoformat(str(r["bin_utc"]).replace("Z", "+00:00"))
        bdt = floor_minutes(dt, bin_minutes)
        bkey = bdt.strftime("%Y-%m-%dT%H:%M:%SZ")
        gkey = (r["corridor_id"], bkey)
        bucket = grouped.setdefault(
            gkey,
            {
                "corridor_id": r["corridor_id"],
                "corridor_name": r["corridor_name"],
                "bin_utc": bkey,
                "bin_et": bdt.astimezone(EASTERN_TZ).isoformat(),
                "speeds": [],
                "ff_speeds": [],
                "delays": [],
                "tti": [],
            },
        )
        if r["current_speed_mph"] is not None:
            bucket["speeds"].append(float(r["current_speed_mph"]))
        if r["free_flow_speed_mph"] is not None:
            bucket["ff_speeds"].append(float(r["free_flow_speed_mph"]))
        if r["delay_sec"] is not None:
            bucket["delays"].append(float(r["delay_sec"]))
        if r["congestion_ratio"] is not None:
            bucket["tti"].append(float(r["congestion_ratio"]))

    # Also build rolling history of 15-min interval-average speeds per corridor
    # (uses last 4 bins = 1 hr window for 15-min percentiles, or all samples in bin for 30/60-min)
    history_by_corridor: dict[str, list[float]] = {}
    output: list[dict[str, Any]] = []

    for (_, bkey), b in sorted(grouped.items(), key=lambda x: (x[0][1], x[0][0])):
        cid = b["corridor_id"]
        speeds = b["speeds"]
        ff_speeds = b["ff_speeds"]
        delays = b["delays"]
        tti = b["tti"]

        hist = history_by_corridor.setdefault(cid, [])
        hist.extend(speeds)
        rolling_window = hist[-4:] if bin_minutes == 15 else speeds

        sr_bin = sr_counts.get(bkey, {})
        output.append({
            "bin_minutes": bin_minutes,
            "bin_utc": b["bin_utc"],
            "bin_et": b["bin_et"],
            "corridor_id": cid,
            "corridor_name": b["corridor_name"],
            "sample_count": len(speeds),
            "avg_current_speed_mph": round(sum(speeds) / len(speeds), 2) if speeds else None,
            "avg_free_flow_speed_mph": round(sum(ff_speeds) / len(ff_speeds), 2) if ff_speeds else None,
            "mean_delay_sec": round(sum(delays) / len(delays), 2) if delays else None,
            "max_delay_sec": round(max(delays), 2) if delays else None,
            "congestion_ratio": round(sum(tti) / len(tti), 4) if tti else None,
            "p50_interval_avg_speed_mph": percentile(rolling_window, 50),
            "p85_interval_avg_speed_mph": percentile(rolling_window, 85),
            "p95_interval_avg_speed_mph": percentile(rolling_window, 95),
            "incident_count": len(sr_bin.get("incidents", set())),
            "work_zone_count": len(sr_bin.get("work_zones", set())),
            "road_closure_count": len(sr_bin.get("road_closures", set())),
            "planned_event_count": len(sr_bin.get("planned_events", set())),
            "sensor_station_count": len(sr_bin.get("traffic_sensors", set())),
        })

    return output


def write_outputs(rows: list[dict[str, Any]], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = out_dir / "manassas_traffic_rollups.csv"
    json_path = out_dir / "manassas_traffic_rollups.json"

    fieldnames = [
        "bin_minutes", "bin_utc", "bin_et", "corridor_id", "corridor_name",
        "sample_count", "avg_current_speed_mph", "avg_free_flow_speed_mph",
        "mean_delay_sec", "max_delay_sec", "congestion_ratio",
        "p50_interval_avg_speed_mph", "p85_interval_avg_speed_mph", "p95_interval_avg_speed_mph",
        "incident_count", "work_zone_count", "road_closure_count",
        "planned_event_count", "sensor_station_count",
    ]

    import csv
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    payload = {
        "metadata": {
            "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "bin_sizes_minutes": [15, 30, 60],
            "percentile_definition": (
                "p50/p85/p95_interval_avg_speed_mph are rolling interval-average "
                "speed percentiles across archived segment interval averages "
                "(4-bin 1-hr rolling window for bin_minutes=15; intra-bin samples "
                "for bin_minutes=30 and 60), NOT individual-vehicle spot speeds."
            ),
            "congestion_ratio_definition": "currentTravelTime / freeFlowTravelTime (Travel Time Index).",
            "row_count": len(rows),
        },
        "data": rows,
    }
    json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"Exported {len(rows)} rows -> {csv_path} and {json_path}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Export 15-min, 30-min, and 1-hr traffic rollups.")
    parser.add_argument("--db", default="./traffic_archive/manassas_traffic.db", help="Path to SQLite DB")
    parser.add_argument("--out-dir", default="./traffic_archive/exports", help="Output directory")
    args = parser.parse_args()

    tt_rows, sr_rows = load_rows(Path(args.db), os.getenv("DATABASE_URL", "").strip())
    all_rows: list[dict[str, Any]] = []
    for mins in (15, 30, 60):
        all_rows.extend(aggregate_bins(tt_rows, sr_rows, mins))

    write_outputs(all_rows, Path(args.out_dir))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
