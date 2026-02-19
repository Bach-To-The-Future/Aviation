"""
flight_status_producer.py

Streams real-time flight status events to Kafka topic `flight-status`.
Runs in an infinite 30-second poll loop:
  1. Loads all flights from MinIO  (raw/flights/)
  2. Recomputes current live position for active flights using wall-clock time
  3. Publishes one event per flight to Kafka

Message key  = flight IATA code (bytes)  → enables per-flight partitioning
Message value = JSON event (see build_status_event())
"""

import json
import math
import os
import random
import logging
import time

import boto3
from datetime import datetime, timezone
from kafka import KafkaProducer
from utils import load_json_from_minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

TOPIC = "flight-status"
POLL_INTERVAL_SECONDS = 30
AIRPORT_REFRESH_CYCLES = 60   # refresh airport lat/lon index every 60 cycles (30 min)


# ---------------------------------------------------------------------------
# Spatial helpers
# ---------------------------------------------------------------------------

def _bearing(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """
    Compute initial bearing (degrees true) from (lat1, lon1) to (lat2, lon2).
    """
    dlon = math.radians(lon2 - lon1)
    lat1r, lat2r = math.radians(lat1), math.radians(lat2)
    x = math.sin(dlon) * math.cos(lat2r)
    y = (math.cos(lat1r) * math.sin(lat2r)
         - math.sin(lat1r) * math.cos(lat2r) * math.cos(dlon))
    return round((math.degrees(math.atan2(x, y)) + 360) % 360, 1)


def _build_airport_index(airports: list) -> dict:
    """Build IATA → {lat, lon} lookup from airport records."""
    idx = {}
    for a in airports:
        iata = a.get("iata_code")
        if not iata:
            continue
        try:
            idx[iata] = {
                "lat": float(a["latitude"]),
                "lon": float(a["longitude"]),
            }
        except (KeyError, ValueError, TypeError):
            pass
    return idx


def _live_position(dep_iata: str, arr_iata: str,
                   dep_est_str: str, arr_est_str: str,
                   airport_idx: dict, now: datetime, distance_km: float) -> dict:
    """
    Interpolate current aircraft position along the great-circle path.

    Returns a live-position dict, or None if data is unavailable.

    Altitude profile:
      - Climb phase  (0–15% of flight time): 0 → cruise alt
      - Cruise phase (15–85%): cruise alt ± 200 ft
      - Descent phase (85–100%): cruise alt → 0
    """
    dep = airport_idx.get(dep_iata)
    arr = airport_idx.get(arr_iata)
    if not dep or not arr:
        return None

    try:
        dep_time = datetime.fromisoformat(dep_est_str.replace("Z", "+00:00"))
        arr_time = datetime.fromisoformat(arr_est_str.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None

    total_secs = (arr_time - dep_time).total_seconds()
    if total_secs <= 0:
        return None

    frac = max(0.0, min(1.0, (now - dep_time).total_seconds() / total_secs))

    lat = dep["lat"] + frac * (arr["lat"] - dep["lat"])
    lon = dep["lon"] + frac * (arr["lon"] - dep["lon"])
    heading = _bearing(dep["lat"], dep["lon"], arr["lat"], arr["lon"])

    # Cruise altitude: scales with route distance (capped 18,000–41,000 ft)
    cruise_alt = int(min(41_000, max(18_000, distance_km * 28)))

    if frac < 0.15:
        altitude_ft = int(cruise_alt * (frac / 0.15))
        vs_fpm = 2_000
        speed_kts = random.randint(200, 420)
    elif frac > 0.85:
        altitude_ft = int(cruise_alt * ((1.0 - frac) / 0.15))
        vs_fpm = -2_000
        speed_kts = random.randint(200, 420)
    else:
        altitude_ft = cruise_alt + random.randint(-200, 200)
        vs_fpm = 0
        speed_kts = random.randint(460, 530)

    return {
        "latitude": round(lat, 5),
        "longitude": round(lon, 5),
        "altitude_ft": max(0, altitude_ft),
        "heading_deg": heading,
        "speed_kts": speed_kts,
        "vertical_speed_fpm": vs_fpm,
        "progress_pct": round(frac * 100, 1),
        "is_ground": False,
    }


# ---------------------------------------------------------------------------
# Event builder
# ---------------------------------------------------------------------------

def build_status_event(flight: dict, airport_idx: dict, now: datetime) -> dict:
    """
    Build a flight-status Kafka event from a MinIO flight record.

    Uses the flat flight schema (refactored for OLTP):
      flight_iata, flight_date, airline_iata, airline_name, flight_status,
      origin_iata, dest_iata,
      departure_scheduled_utc, arrival_scheduled_utc,
      departure_estimated_utc, arrival_estimated_utc,
      departure_actual_utc, arrival_actual_utc,
      departure_delay_min, arrival_delay_min,
      registration_number, aircraft_type_iata,
      route_id, distance_km

    Schema of emitted event:
      event_type          : "flight_status_update"
      flight_iata         : "AA1234"
      flight_date         : "YYYY-MM-DD"
      airline_iata        : "AA"
      airline_name        : "American Airlines"
      status              : scheduled | active | landed | cancelled
      departure_iata      : "ORD"
      arrival_iata        : "LAX"
      departure_scheduled : ISO-8601
      arrival_scheduled   : ISO-8601
      departure_estimated : ISO-8601 | null
      arrival_estimated   : ISO-8601 | null
      departure_actual    : ISO-8601 | null
      arrival_actual      : ISO-8601 | null
      departure_delay_min : int
      arrival_delay_min   : int
      aircraft_registration: "N12345"
      aircraft_type       : "B738"
      route_id            : UUID | null
      distance_km         : float | null
      timestamp           : ISO-8601 (event generation time)
      live                : { latitude, longitude, altitude_ft, heading_deg,
                              speed_kts, vertical_speed_fpm, progress_pct,
                              is_ground }
    """
    status = flight.get("flight_status", "scheduled")

    event = {
        "event_type":   "flight_status_update",
        "flight_iata":  flight["flight_iata"],
        "flight_date":  flight.get("flight_date"),
        "airline_iata": flight["airline_iata"],
        "airline_name": flight["airline_name"],
        "status":       status,

        # Airport natural keys
        "departure_iata": flight["origin_iata"],
        "arrival_iata":   flight["dest_iata"],

        # Timestamps (flat field names)
        "departure_scheduled": flight["departure_scheduled_utc"],
        "arrival_scheduled":   flight["arrival_scheduled_utc"],
        "departure_estimated": flight.get("departure_estimated_utc"),
        "arrival_estimated":   flight.get("arrival_estimated_utc"),
        "departure_actual":    flight.get("departure_actual_utc"),
        "arrival_actual":      flight.get("arrival_actual_utc"),

        # Delays
        "departure_delay_min": flight.get("departure_delay_min", 0),
        "arrival_delay_min":   flight.get("arrival_delay_min", 0),

        # Aircraft
        "aircraft_registration": flight["registration_number"],
        "aircraft_type":         flight.get("aircraft_type_iata", ""),

        # Route
        "route_id":   flight.get("route_id"),
        "distance_km": flight.get("distance_km"),

        "timestamp": now.isoformat(),
        "live": None,
    }

    if status == "active":
        event["live"] = _live_position(
            dep_iata=flight["origin_iata"],
            arr_iata=flight["dest_iata"],
            dep_est_str=flight.get(
                "departure_estimated_utc", flight["departure_scheduled_utc"]
            ),
            arr_est_str=flight.get(
                "arrival_estimated_utc", flight["arrival_scheduled_utc"]
            ),
            airport_idx=airport_idx,
            now=now,
            distance_km=float(flight.get("distance_km", 800)),
        ) or {"is_ground": False}
    else:
        event["live"] = {"is_ground": True}

    return event


# ---------------------------------------------------------------------------
# Main producer loop
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    bucket = os.getenv("BUCKET_NAME", "aviation-data")
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS",
                              "kafka1:19092,kafka2:19093").split(",")

    minio_client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password"),
    )

    producer = KafkaProducer(
        bootstrap_servers=kafka_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        # Partition by flight IATA so consumers see ordered updates per flight
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )

    airport_idx: dict = {}
    cycle: int = 0

    logging.info(f"Flight status producer started — topic={TOPIC}, interval={POLL_INTERVAL_SECONDS}s")

    while True:
        now = datetime.now(timezone.utc)
        cycle += 1

        # Refresh airport index on first cycle and every AIRPORT_REFRESH_CYCLES
        if cycle == 1 or cycle % AIRPORT_REFRESH_CYCLES == 0:
            try:
                airports = load_json_from_minio(minio_client, bucket, "raw/airports/")
                airport_idx = _build_airport_index(airports)
                logging.info(f"Airport index refreshed: {len(airport_idx)} airports loaded")
            except Exception as exc:
                logging.warning(f"Airport index refresh failed (will retry): {exc}")

        # Load and publish current flight statuses
        try:
            flights = load_json_from_minio(minio_client, bucket, "raw/flights/")

            if not flights:
                logging.warning("No flights found in MinIO; waiting for dim-loader to run...")
                time.sleep(POLL_INTERVAL_SECONDS)
                continue

            published = 0
            errors = 0
            status_counts: dict = {}

            for flight in flights:
                try:
                    event = build_status_event(flight, airport_idx, now)
                    producer.send(
                        TOPIC,
                        key=event["flight_iata"],
                        value=event,
                    )
                    published += 1
                    s = event["status"]
                    status_counts[s] = status_counts.get(s, 0) + 1
                except Exception as exc:
                    errors += 1
                    fid = flight.get("flight_iata", "?")
                    logging.error(f"Failed to build/send event for {fid}: {exc}")

            producer.flush()
            logging.info(
                f"[cycle {cycle}] Published {published} events "
                f"({errors} errors) — {status_counts}"
            )

        except Exception as exc:
            logging.error(f"Flight status cycle error: {exc}")

        time.sleep(POLL_INTERVAL_SECONDS)
