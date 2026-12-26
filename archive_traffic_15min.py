#!/usr/bin/env python3
"""
SafePlan Virginia — City of Manassas 15-Minute Traffic Data Archiver
====================================================================
Production-ready, zero-server archiver pulling:
  1. TomTom Flow Segment Data v4 for 6 City of Manassas HIN corridors
  2. VDOT SmarterRoads (5 feeds: Road Closures, WZDx v4 Work Zones,
     Incidents TMDD XML, Planned Events TMDD XML, Traffic Sensors TMDD XML)
     filtered to Manassas / surrounding Prince William County bbox.

All credentials are read strictly from environment variables (never hardcoded):
  - TOMTOM_API_KEY
  - SMARTERROADS_TOKENS_JSON (JSON object mapping feed keys to per-dataset tokens)
  - SMARTERROADS_TOKEN_ROAD_CLOSURES / _WORK_ZONES / _INCIDENTS /
    _PLANNED_EVENTS / _TRAFFIC_SENSORS (optional per-feed overrides)
  - SMARTERROADS_TOKEN (fallback when a feed-specific token is not provided)
  - DATABASE_URL (optional Postgres/Supabase DSN; defaults to SQLite)
  - TOMTOM_DAILY_CAP (default: 2000; 6 corridors * 96 bins/day = 576 calls/day)
  - ARCHIVE_DIR (default: ./traffic_archive)
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from urllib.parse import quote, quote_plus
from zoneinfo import ZoneInfo

try:
    import requests
except ImportError:
    sys.exit("Missing dependency: pip install requests")

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# Optional Postgres support (psycopg v3 or psycopg2)
PG_DRIVER: Optional[str] = None
try:
    import psycopg  # type: ignore
    PG_DRIVER = "psycopg3"
except ImportError:
    try:
        import psycopg2  # type: ignore
        PG_DRIVER = "psycopg2"
    except ImportError:
        PG_DRIVER = None

# Optional Parquet export support
try:
    import pandas as pd  # type: ignore
    HAS_PANDAS = True
except ImportError:
    HAS_PANDAS = False

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("safeplan_archiver")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
EASTERN_TZ = ZoneInfo("America/New_York")

# Bounding box: City of Manassas + surrounding Prince William County
BBOX = {
    "lat_min": 38.70,
    "lat_max": 38.80,
    "lon_min": -77.54,
    "lon_max": -77.42,
}

# Key City of Manassas HIN corridors (representative centerline coordinates)
MANASSAS_CORRIDORS = [
    {"id": "sudley_va234", "name": "Sudley Rd (VA-234)", "lat": 38.7580, "lon": -77.4892},
    {"id": "centreville_va28", "name": "Centreville Rd (VA-28)", "lat": 38.7544, "lon": -77.4695},
    {"id": "liberia_ave", "name": "Liberia Ave", "lat": 38.7495, "lon": -77.4562},
    {"id": "mathis_ave", "name": "Mathis Ave", "lat": 38.7523, "lon": -77.4728},
    {"id": "dumfries_rd", "name": "Dumfries Rd (VA-234 S)", "lat": 38.7320, "lon": -77.4648},
    {"id": "wellington_rd", "name": "Wellington Rd", "lat": 38.7396, "lon": -77.5060},
]

TOMTOM_FLOW_URL = (
    "https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json"
)
SMARTERROADS_BASE = "https://data.511-atis-ttrip-prod.iteriscloud.com/smarterRoads"
SMARTERROADS_FEEDS = {
    "road_closures": {
        "path": "/other/vDOTRoadClosures/current/RoadClosures_current.json",
        "format": "json",
    },
    "work_zones": {
        "path": "/workzone/workZoneJSON/current/workZone.json",
        "format": "geojson",
    },
    "incidents": {
        "path": "/incidentFiltered/incidentFilteredTMDD/current/incidentFiltered_tmdd.xml",
        "format": "tmdd_xml",
    },
    "planned_events": {
        "path": "/eventFiltered/eventFilteredTMDD/current/eventFiltered_tmdd.xml",
        "format": "tmdd_xml",
    },
    "traffic_sensors": {
        "path": "/trafficSensor/detectorTMDD/current/trafficSensor_tmdd.xml",
        "format": "tmdd_xml",
    },
}

# Optional per-feed env vars. JSON keys and SMARTERROADS_FEEDS keys match.
SMARTERROADS_FEED_TOKEN_ENV = {
    "road_closures": "SMARTERROADS_TOKEN_ROAD_CLOSURES",
    "work_zones": "SMARTERROADS_TOKEN_WORK_ZONES",
    "incidents": "SMARTERROADS_TOKEN_INCIDENTS",
    "planned_events": "SMARTERROADS_TOKEN_PLANNED_EVENTS",
    "traffic_sensors": "SMARTERROADS_TOKEN_TRAFFIC_SENSORS",
}

DEFAULT_TOMTOM_DAILY_CAP = int(os.getenv("TOMTOM_DAILY_CAP", "2000"))
REQUEST_TIMEOUT_SEC = int(os.getenv("REQUEST_TIMEOUT_SEC", "30"))
ARCHIVE_DIR = Path(os.getenv("ARCHIVE_DIR", "./traffic_archive"))
SQLITE_PATH = Path(os.getenv("SQLITE_PATH", str(ARCHIVE_DIR / "manassas_traffic.db")))
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()


# ---------------------------------------------------------------------------
# Time-bin helpers
# ---------------------------------------------------------------------------
def floor_15min(dt_utc: datetime) -> datetime:
    dt_utc = dt_utc.astimezone(timezone.utc)
    return dt_utc.replace(minute=(dt_utc.minute // 15) * 15, second=0, microsecond=0)


def in_bbox(lat: Optional[float], lon: Optional[float]) -> bool:
    if lat is None or lon is None:
        return False
    return (
        BBOX["lat_min"] <= lat <= BBOX["lat_max"]
        and BBOX["lon_min"] <= lon <= BBOX["lon_max"]
    )


def _normalize_coord(val: Any, is_lat: bool) -> Optional[float]:
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    # TMDD XML often encodes microdegrees (integers scaled by 1e6)
    if abs(num) > 180:
        num = num / 1_000_000.0
    if is_lat and -90 <= num <= 90:
        return num
    if not is_lat and -180 <= num <= 180:
        return num
    return None


def _local_tag(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def _stable_uid(*parts: Any) -> str:
    raw = "|".join(str(p or "") for p in parts)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


# ---------------------------------------------------------------------------
# Storage Abstraction (SQLite default + Postgres/Supabase via DATABASE_URL)
# ---------------------------------------------------------------------------
class TrafficStore:
    def __init__(self, sqlite_path: Path, database_url: str = ""):
        self.sqlite_path = sqlite_path
        self.database_url = database_url
        self.use_pg = bool(database_url)
        self.conn: Any = None

    def connect(self) -> None:
        if self.use_pg:
            if PG_DRIVER == "psycopg3":
                self.conn = psycopg.connect(self.database_url)
            elif PG_DRIVER == "psycopg2":
                self.conn = psycopg2.connect(self.database_url)
            else:
                log.warning(
                    "DATABASE_URL is set but neither psycopg nor psycopg2 is installed; "
                    "falling back to SQLite at %s",
                    self.sqlite_path,
                )
                self.use_pg = False

        if not self.use_pg:
            self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
            self.conn = sqlite3.connect(self.sqlite_path)
            self.conn.execute("PRAGMA journal_mode=WAL;")

        self._init_schema()

    def close(self) -> None:
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def _p(self) -> str:
        return "%s" if self.use_pg else "?"

    def _init_schema(self) -> None:
        cur = self.conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS tomtom_flow_15min (
                corridor_id TEXT NOT NULL,
                corridor_name TEXT NOT NULL,
                bin_utc TEXT NOT NULL,
                bin_et TEXT NOT NULL,
                fetched_utc TEXT NOT NULL,
                lat REAL,
                lon REAL,
                frc TEXT,
                current_speed_mph REAL,
                free_flow_speed_mph REAL,
                current_travel_time_sec INTEGER,
                free_flow_travel_time_sec INTEGER,
                delay_sec INTEGER,
                congestion_ratio REAL,
                confidence REAL,
                road_closure INTEGER,
                raw_json TEXT,
                PRIMARY KEY (corridor_id, bin_utc)
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS smarterroads_events_15min (
                feed_name TEXT NOT NULL,
                record_uid TEXT NOT NULL,
                bin_utc TEXT NOT NULL,
                bin_et TEXT NOT NULL,
                fetched_utc TEXT NOT NULL,
                lat REAL,
                lon REAL,
                description TEXT,
                severity TEXT,
                road_name TEXT,
                raw_json TEXT,
                PRIMARY KEY (feed_name, record_uid, bin_utc)
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS api_usage_log (
                run_utc TEXT NOT NULL,
                day_utc TEXT NOT NULL,
                source TEXT NOT NULL,
                endpoint TEXT NOT NULL,
                status_code INTEGER,
                calls_made INTEGER NOT NULL,
                records_saved INTEGER NOT NULL,
                note TEXT
            )
            """
        )
        self.conn.commit()

    def tomtom_calls_today(self, day_utc: str) -> int:
        p = self._p()
        cur = self.conn.cursor()
        cur.execute(
            f"SELECT COALESCE(SUM(calls_made), 0) FROM api_usage_log "
            f"WHERE day_utc = {p} AND source = 'tomtom'",
            (day_utc,),
        )
        row = cur.fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    def has_tomtom_bin(self, corridor_id: str, bin_utc: str) -> bool:
        p = self._p()
        cur = self.conn.cursor()
        cur.execute(
            f"SELECT 1 FROM tomtom_flow_15min "
            f"WHERE corridor_id = {p} AND bin_utc = {p} LIMIT 1",
            (corridor_id, bin_utc),
        )
        return cur.fetchone() is not None

    def upsert_tomtom(self, row: dict[str, Any]) -> bool:
        p = self._p()
        cols = [
            "corridor_id", "corridor_name", "bin_utc", "bin_et", "fetched_utc",
            "lat", "lon", "frc", "current_speed_mph", "free_flow_speed_mph",
            "current_travel_time_sec", "free_flow_travel_time_sec", "delay_sec",
            "congestion_ratio", "confidence", "road_closure", "raw_json",
        ]
        placeholders = ", ".join([p] * len(cols))
        sql = (
            f"INSERT INTO tomtom_flow_15min ({', '.join(cols)}) "
            f"VALUES ({placeholders}) "
            f"ON CONFLICT (corridor_id, bin_utc) DO NOTHING"
        )
        cur = self.conn.cursor()
        cur.execute(sql, tuple(row[c] for c in cols))
        self.conn.commit()
        return cur.rowcount > 0

    def upsert_smarterroads(self, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        p = self._p()
        cols = [
            "feed_name", "record_uid", "bin_utc", "bin_et", "fetched_utc",
            "lat", "lon", "description", "severity", "road_name", "raw_json",
        ]
        placeholders = ", ".join([p] * len(cols))
        sql = (
            f"INSERT INTO smarterroads_events_15min ({', '.join(cols)}) "
            f"VALUES ({placeholders}) "
            f"ON CONFLICT (feed_name, record_uid, bin_utc) DO NOTHING"
        )
        cur = self.conn.cursor()
        inserted = 0
        for r in rows:
            cur.execute(sql, tuple(r[c] for c in cols))
            inserted += max(cur.rowcount, 0)
        self.conn.commit()
        return inserted

    def log_api_call(
        self,
        run_utc: str,
        day_utc: str,
        source: str,
        endpoint: str,
        status_code: Optional[int],
        calls_made: int,
        records_saved: int,
        note: str = "",
    ) -> None:
        p = self._p()
        cur = self.conn.cursor()
        cur.execute(
            f"INSERT INTO api_usage_log "
            f"(run_utc, day_utc, source, endpoint, status_code, calls_made, records_saved, note) "
            f"VALUES ({', '.join([p] * 8)})",
            (run_utc, day_utc, source, endpoint, status_code, calls_made, records_saved, note),
        )
        self.conn.commit()

    def write_parquet_snapshot(self, out_dir: Path) -> None:
        if not HAS_PANDAS or self.use_pg:
            return
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
            df_tt = pd.read_sql_query("SELECT * FROM tomtom_flow_15min", self.conn)
            df_sr = pd.read_sql_query("SELECT * FROM smarterroads_events_15min", self.conn)
            df_tt.to_parquet(out_dir / "tomtom_flow_15min.parquet", index=False)
            df_sr.to_parquet(out_dir / "smarterroads_events_15min.parquet", index=False)
            log.info("Updated Parquet snapshots in %s", out_dir)
        except Exception as exc:
            log.warning("Parquet export skipped (%s)", exc)


# ---------------------------------------------------------------------------
# TomTom Flow Segment Data v4
# ---------------------------------------------------------------------------
def collect_tomtom(
    store: TrafficStore,
    api_key: str,
    bin_utc_dt: datetime,
    run_utc: str,
    day_utc: str,
    daily_cap: int,
) -> tuple[int, int]:
    if not api_key:
        log.warning("TOMTOM_API_KEY missing; skipping TomTom collection.")
        return 0, 0

    bin_utc = bin_utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    bin_et = bin_utc_dt.astimezone(EASTERN_TZ).isoformat()
    used_today = store.tomtom_calls_today(day_utc)
    calls_made = 0
    saved = 0

    headers = {"User-Agent": "SafePlan-Virginia-Archiver/1.0"}
    for c in MANASSAS_CORRIDORS:
        if store.has_tomtom_bin(c["id"], bin_utc):
            log.info("[TomTom] Deduplicated skip: %s @ %s", c["id"], bin_utc)
            continue
        if used_today + calls_made >= daily_cap:
            log.warning(
                "[TomTom] Daily cap (%d) reached; skipping remaining corridors.",
                daily_cap,
            )
            store.log_api_call(
                run_utc, day_utc, "tomtom", c["id"], None, 0, 0,
                f"skipped: daily cap {daily_cap} reached",
            )
            break

        params = {
            "point": f"{c['lat']},{c['lon']}",
            "unit": "MPH",
            "key": api_key,
        }
        calls_made += 1
        try:
            resp = requests.get(
                TOMTOM_FLOW_URL,
                params=params,
                headers=headers,
                timeout=REQUEST_TIMEOUT_SEC,
            )
            status = resp.status_code
            resp.raise_for_status()
            payload = resp.json()
            seg = payload.get("flowSegmentData", {})
            cur_spd = seg.get("currentSpeed")
            ff_spd = seg.get("freeFlowSpeed")
            cur_tt = seg.get("currentTravelTime")
            ff_tt = seg.get("freeFlowTravelTime")

            delay_sec = (
                max(0, int(cur_tt) - int(ff_tt))
                if cur_tt is not None and ff_tt is not None
                else None
            )
            congestion_ratio = (
                round(float(cur_tt) / float(ff_tt), 4)
                if cur_tt is not None and ff_tt not in (None, 0)
                else None
            )

            row = {
                "corridor_id": c["id"],
                "corridor_name": c["name"],
                "bin_utc": bin_utc,
                "bin_et": bin_et,
                "fetched_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "lat": c["lat"],
                "lon": c["lon"],
                "frc": seg.get("frc"),
                "current_speed_mph": cur_spd,
                "free_flow_speed_mph": ff_spd,
                "current_travel_time_sec": cur_tt,
                "free_flow_travel_time_sec": ff_tt,
                "delay_sec": delay_sec,
                "congestion_ratio": congestion_ratio,
                "confidence": seg.get("confidence"),
                "road_closure": 1 if seg.get("roadClosure") else 0,
                "raw_json": json.dumps(seg),
            }
            if store.upsert_tomtom(row):
                saved += 1
            store.log_api_call(run_utc, day_utc, "tomtom", c["id"], status, 1, 1 if saved else 0, "ok")
        except Exception as exc:
            log.error("[TomTom] Failed for %s: %s", c["id"], exc)
            store.log_api_call(run_utc, day_utc, "tomtom", c["id"], None, 1, 0, f"error: {exc}")

    return calls_made, saved


# ---------------------------------------------------------------------------
# VDOT SmarterRoads Parsers (JSON, WZDx v4 GeoJSON, TMDD XML)
# ---------------------------------------------------------------------------
def _extract_first_lon_lat(geom: Any) -> tuple[Optional[float], Optional[float]]:
    if not isinstance(geom, dict):
        return None, None
    coords = geom.get("coordinates")
    gtype = geom.get("type", "")
    if gtype == "Point" and isinstance(coords, list) and len(coords) >= 2:
        return _normalize_coord(coords[1], True), _normalize_coord(coords[0], False)
    if gtype in ("LineString", "MultiPoint") and isinstance(coords, list) and coords:
        pt = coords[0]
        if isinstance(pt, list) and len(pt) >= 2:
            return _normalize_coord(pt[1], True), _normalize_coord(pt[0], False)
    if gtype in ("MultiLineString", "Polygon") and isinstance(coords, list) and coords:
        ring = coords[0]
        if isinstance(ring, list) and ring and isinstance(ring[0], list) and len(ring[0]) >= 2:
            return _normalize_coord(ring[0][1], True), _normalize_coord(ring[0][0], False)
    return None, None


def _parse_json_closures(raw_bytes: bytes, feed_name: str, bin_utc: str, bin_et: str, fetched: str) -> list[dict[str, Any]]:
    data = json.loads(raw_bytes.decode("utf-8", errors="replace"))
    items = data if isinstance(data, list) else data.get("features", data.get("closures", data.get("records", [])))
    rows = []
    if not isinstance(items, list):
        return rows
    for item in items:
        if not isinstance(item, dict):
            continue
        props = item.get("properties", item) if isinstance(item.get("properties"), dict) else item
        lat, lon = _extract_first_lon_lat(item.get("geometry"))
        if lat is None or lon is None:
            lat = _normalize_coord(props.get("latitude") or props.get("lat") or props.get("startLatitude"), True)
            lon = _normalize_coord(props.get("longitude") or props.get("lon") or props.get("lng") or props.get("startLongitude"), False)
        if not in_bbox(lat, lon):
            continue
        desc = str(props.get("description") or props.get("comment") or props.get("reason") or "")[:500]
        road = str(props.get("roadName") or props.get("route") or props.get("road") or "")[:200]
        sev = str(props.get("severity") or props.get("status") or props.get("type") or "")[:100]
        uid = str(props.get("id") or props.get("closureId") or _stable_uid(feed_name, road, lat, lon, desc))
        rows.append({
            "feed_name": feed_name,
            "record_uid": uid,
            "bin_utc": bin_utc,
            "bin_et": bin_et,
            "fetched_utc": fetched,
            "lat": lat,
            "lon": lon,
            "description": desc,
            "severity": sev,
            "road_name": road,
            "raw_json": json.dumps(item),
        })
    return rows


def _parse_wzdx_geojson(raw_bytes: bytes, feed_name: str, bin_utc: str, bin_et: str, fetched: str) -> list[dict[str, Any]]:
    data = json.loads(raw_bytes.decode("utf-8", errors="replace"))
    features = data.get("features", []) if isinstance(data, dict) else []
    rows = []
    for feat in features:
        geom = feat.get("geometry")
        props = feat.get("properties", {}) if isinstance(feat.get("properties"), dict) else {}
        lat, lon = _extract_first_lon_lat(geom)
        if not in_bbox(lat, lon):
            continue
        core = props.get("core_details", {}) if isinstance(props.get("core_details"), dict) else props
        road_names = core.get("road_names") or props.get("road_names") or []
        road = ", ".join(road_names) if isinstance(road_names, list) else str(road_names)
        desc = str(core.get("description") or props.get("description") or "")[:500]
        sev = str(core.get("event_type") or core.get("vehicle_impact") or "")[:100]
        uid = str(feat.get("id") or props.get("id") or _stable_uid(feed_name, road, lat, lon, desc))
        rows.append({
            "feed_name": feed_name,
            "record_uid": uid,
            "bin_utc": bin_utc,
            "bin_et": bin_et,
            "fetched_utc": fetched,
            "lat": lat,
            "lon": lon,
            "description": desc,
            "severity": sev,
            "road_name": road[:200],
            "raw_json": json.dumps(feat),
        })
    return rows


def _parse_tmdd_xml(raw_bytes: bytes, feed_name: str, bin_utc: str, bin_et: str, fetched: str) -> list[dict[str, Any]]:
    root = ET.fromstring(raw_bytes)
    target_tags = {"event", "eventreport", "incident", "detector", "station", "trafficsensor", "event-element"}
    rows = []
    for elem in root.iter():
        if _local_tag(elem.tag).lower() not in target_tags:
            continue
        lat = lon = None
        desc = sev = road = uid = ""
        snapshot: dict[str, str] = {}
        for child in elem.iter():
            t = _local_tag(child.tag).lower()
            txt = (child.text or "").strip()
            if not txt:
                continue
            if t in ("latitude", "lat") and lat is None:
                lat = _normalize_coord(txt, True)
            elif t in ("longitude", "lon", "lng") and lon is None:
                lon = _normalize_coord(txt, False)
            elif t in ("event-id", "eventid", "detector-id", "station-id", "device-id", "id") and not uid:
                uid = txt
            elif t in ("event-headline", "description", "phrase", "event-description", "comment") and not desc:
                desc = txt[:500]
            elif t in ("severity", "priority", "event-type", "status") and not sev:
                sev = txt[:100]
            elif t in ("cross-street", "route-designator", "roadway-name", "link-name", "location-name") and not road:
                road = txt[:200]
            if len(snapshot) < 40:
                snapshot[t] = txt[:200]
        if not in_bbox(lat, lon):
            continue
        if not uid:
            uid = _stable_uid(feed_name, road, lat, lon, desc)
        rows.append({
            "feed_name": feed_name,
            "record_uid": uid,
            "bin_utc": bin_utc,
            "bin_et": bin_et,
            "fetched_utc": fetched,
            "lat": lat,
            "lon": lon,
            "description": desc,
            "severity": sev,
            "road_name": road,
            "raw_json": json.dumps(snapshot),
        })
    return rows


def _env_token(name: str) -> str:
    return os.getenv(name, "").strip()


def load_smarterroads_tokens_json() -> dict[str, str]:
    """Parse SMARTERROADS_TOKENS_JSON. Never logs the secret payload."""
    raw = _env_token("SMARTERROADS_TOKENS_JSON")
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        log.error(
            "SMARTERROADS_TOKENS_JSON is invalid JSON; ignoring it and using "
            "per-feed env vars or SMARTERROADS_TOKEN if available."
        )
        return {}
    if not isinstance(parsed, dict):
        log.error(
            "SMARTERROADS_TOKENS_JSON must be a JSON object mapping feed keys "
            "to tokens; ignoring it."
        )
        return {}

    tokens: dict[str, str] = {}
    for key, value in parsed.items():
        if not isinstance(key, str):
            continue
        if not isinstance(value, str):
            log.warning(
                "SMARTERROADS_TOKENS_JSON entry for %s is not a string; skipping it.",
                key,
            )
            continue
        token = value.strip()
        if token:
            tokens[key] = token
    return tokens


def resolve_smarterroads_token(
    feed_name: str,
    json_tokens: Optional[dict[str, str]] = None,
) -> str:
    """
    Resolve the token for one SmarterRoads feed.

    Precedence:
      1. Per-feed env var (e.g. SMARTERROADS_TOKEN_ROAD_CLOSURES)
      2. SMARTERROADS_TOKENS_JSON[feed_name]
      3. SMARTERROADS_TOKEN fallback
    """
    env_name = SMARTERROADS_FEED_TOKEN_ENV.get(feed_name)
    if env_name:
        per_feed = _env_token(env_name)
        if per_feed:
            return per_feed

    if json_tokens is None:
        json_tokens = load_smarterroads_tokens_json()
    json_token = (json_tokens.get(feed_name) or "").strip()
    if json_token:
        return json_token

    return _env_token("SMARTERROADS_TOKEN")


def redact_secrets(text: str, secrets: list[str]) -> str:
    """Remove raw and URL-encoded secret values from log/error text."""
    redacted = text
    for secret in secrets:
        if not secret:
            continue
        variants = {secret, quote(secret, safe=""), quote_plus(secret)}
        for variant in variants:
            if variant:
                redacted = redacted.replace(variant, "***")
    return redacted


def collect_smarterroads(
    store: TrafficStore,
    bin_utc_dt: datetime,
    run_utc: str,
    day_utc: str,
) -> tuple[int, int]:
    json_tokens = load_smarterroads_tokens_json()
    feed_tokens = {
        feed_name: resolve_smarterroads_token(feed_name, json_tokens)
        for feed_name in SMARTERROADS_FEEDS
    }
    if not any(feed_tokens.values()):
        log.warning(
            "No SmarterRoads tokens found (SMARTERROADS_TOKENS_JSON, per-feed "
            "SMARTERROADS_TOKEN_* vars, or SMARTERROADS_TOKEN); skipping collection."
        )
        return 0, 0

    bin_utc = bin_utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    bin_et = bin_utc_dt.astimezone(EASTERN_TZ).isoformat()
    fetched = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    headers = {"User-Agent": "SafePlan-Virginia-Archiver/1.0"}

    calls_made = 0
    total_saved = 0
    known_secrets = [token for token in feed_tokens.values() if token]
    for feed_name, meta in SMARTERROADS_FEEDS.items():
        token = feed_tokens.get(feed_name, "")
        if not token:
            log.warning("[SmarterRoads] No token for %s; skipping feed.", feed_name)
            store.log_api_call(
                run_utc, day_utc, "smarterroads", feed_name, None, 0, 0,
                "skipped: missing feed token",
            )
            continue

        url = f"{SMARTERROADS_BASE}{meta['path']}"
        calls_made += 1
        try:
            # Pass token via params so bcrypt-style $2b$10$... values are URL-encoded.
            resp = requests.get(
                url,
                params={"token": token},
                headers=headers,
                timeout=REQUEST_TIMEOUT_SEC,
            )
            status = resp.status_code
            resp.raise_for_status()
            if meta["format"] == "geojson":
                rows = _parse_wzdx_geojson(resp.content, feed_name, bin_utc, bin_et, fetched)
            elif meta["format"] == "json":
                rows = _parse_json_closures(resp.content, feed_name, bin_utc, bin_et, fetched)
            else:
                rows = _parse_tmdd_xml(resp.content, feed_name, bin_utc, bin_et, fetched)

            saved = store.upsert_smarterroads(rows)
            total_saved += saved
            log.info(
                "[SmarterRoads] %s: %d matched bbox, %d newly saved",
                feed_name, len(rows), saved,
            )
            store.log_api_call(
                run_utc, day_utc, "smarterroads", feed_name, status, 1, saved,
                f"bbox_matches={len(rows)}",
            )
        except Exception as exc:
            safe_err = redact_secrets(str(exc), known_secrets)
            log.error("[SmarterRoads] %s failed: %s", feed_name, safe_err)
            store.log_api_call(
                run_utc, day_utc, "smarterroads", feed_name, None, 1, 0,
                f"error: {safe_err}",
            )

    return calls_made, total_saved


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------
def main() -> int:
    now_utc = datetime.now(timezone.utc)
    bin_utc_dt = floor_15min(now_utc)
    run_utc = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    day_utc = now_utc.strftime("%Y-%m-%d")

    log.info(
        "Starting SafePlan Manassas 15-min archive | bin_utc=%s | bin_et=%s",
        bin_utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        bin_utc_dt.astimezone(EASTERN_TZ).isoformat(),
    )

    store = TrafficStore(SQLITE_PATH, DATABASE_URL)
    store.connect()
    try:
        tt_calls, tt_saved = collect_tomtom(
            store,
            os.getenv("TOMTOM_API_KEY", "").strip(),
            bin_utc_dt,
            run_utc,
            day_utc,
            DEFAULT_TOMTOM_DAILY_CAP,
        )
        sr_calls, sr_saved = collect_smarterroads(
            store,
            bin_utc_dt,
            run_utc,
            day_utc,
        )
        store.write_parquet_snapshot(ARCHIVE_DIR / "parquet")
        log.info(
            "Run complete | TomTom: %d calls / %d saved | SmarterRoads: %d calls / %d saved",
            tt_calls, tt_saved, sr_calls, sr_saved,
        )
    finally:
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
