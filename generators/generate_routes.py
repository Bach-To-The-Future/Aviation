import json
import os
import random
from faker import Faker
import boto3
import logging
import re
from datetime import datetime, timezone
from math import radians, sin, cos, sqrt, atan2

from fault_injection import inject_faults
from utils import load_json_from_minio

fake = Faker()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


class RouteDataQualityValidator:
    """Validates route data quality across 6 dimensions"""

    @staticmethod
    def validate_route(route):
        errors = []
        warnings = []

        required_fields = ['route_id', 'departure', 'arrival', 'airline', 'flight']
        for field in required_fields:
            if not route.get(field):
                errors.append(f"Missing required field: {field}")

        dep_iata = route.get('departure', {}).get('iata')
        arr_iata = route.get('arrival', {}).get('iata')

        if dep_iata and len(dep_iata) != 3:
            errors.append(f"Invalid departure IATA: {dep_iata}")
        if arr_iata and len(arr_iata) != 3:
            errors.append(f"Invalid arrival IATA: {arr_iata}")

        if dep_iata == arr_iata:
            errors.append(f"Route to same airport: {dep_iata}")

        dep_time = route.get('departure', {}).get('time')
        arr_time = route.get('arrival', {}).get('time')

        time_pattern = r'^([01]\d|2[0-3]):([0-5]\d):([0-5]\d)$'
        if dep_time and not re.match(time_pattern, dep_time):
            errors.append(f"Invalid departure time format: {dep_time}")
        if arr_time and not re.match(time_pattern, arr_time):
            errors.append(f"Invalid arrival time format: {arr_time}")

        flight_num = route.get('flight', {}).get('number')
        if flight_num and not flight_num.isdigit():
            warnings.append(f"Non-numeric flight number: {flight_num}")

        return errors, warnings

    @staticmethod
    def calculate_distance(lat1, lon1, lat2, lon2):
        """Great circle distance in km using Haversine formula."""
        R = 6371
        lat1, lon1, lat2, lon2 = map(radians, [lat1, lon1, lat2, lon2])
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        a = sin(dlat / 2) ** 2 + cos(lat1) * cos(lat2) * sin(dlon / 2) ** 2
        c = 2 * atan2(sqrt(a), sqrt(1 - a))
        return R * c


def assign_airline_hubs(airlines, airports):
    """
    Assign each active airline 1-3 hub airports drawn from the actual airports list.
    Hub count scales with fleet size: small carriers get 1, major carriers get up to 3.
    Returns a dict: airline_iata -> [hub_iata, ...]
    """
    airport_codes = [a['iata_code'] for a in airports if a.get('iata_code')]
    hub_assignments = {}

    for airline in airlines:
        if airline.get('status') != 'active':
            continue
        fleet_size = int(airline.get('fleet_size', 50))

        # Use hub_codes from airline record if they are real airport codes
        existing_hubs = [
            h for h in airline.get('hub_codes', [])
            if h in airport_codes
        ]

        if existing_hubs:
            hub_assignments[airline['iata_code']] = existing_hubs
        else:
            # Fallback: assign random airports
            num_hubs = 3 if fleet_size > 200 else (2 if fleet_size > 100 else 1)
            hubs = random.sample(airport_codes, min(num_hubs, len(airport_codes)))
            hub_assignments[airline['iata_code']] = hubs

    return hub_assignments


def generate_departure_times_for_route(distance_km, freq_index):
    """
    Generate a distinct departure slot for one frequency on a given route.
    Slots are spread across the operating day (06:00-22:00).
    Short routes have more daily frequencies.
    """
    avg_speed_kmh = 850
    flight_hours = distance_km / avg_speed_kmh + 0.5  # +30 min taxi/holding

    # Operating window 06:00 – 22:00 (960 minutes)
    window_start = 6 * 60          # 06:00 in minutes from midnight
    window_end = 22 * 60           # 22:00 in minutes from midnight
    window_size = window_end - window_start

    # Spread slots evenly; add small jitter to avoid exact regularity
    if freq_index == 0:
        slot_base = window_start + random.randint(0, 60)
    else:
        slot_base = window_start + int(window_size * freq_index / 10) + random.randint(-15, 15)
        slot_base = max(window_start, min(window_end - 60, slot_base))

    # Round to nearest 5-minute block (airlines schedule on :00, :05, :30, :35)
    slot_base = (slot_base // 5) * 5

    dep_hour = slot_base // 60
    dep_minute = slot_base % 60

    total_flight_minutes = int(flight_hours * 60)
    arr_total = slot_base + total_flight_minutes
    arr_hour = (arr_total // 60) % 24
    arr_minute = arr_total % 60

    dep_time = f"{dep_hour:02d}:{dep_minute:02d}:00"
    arr_time = f"{arr_hour:02d}:{arr_minute:02d}:00"

    return dep_time, arr_time, round(flight_hours, 2)


def route_daily_frequency(distance_km):
    """
    Determine how many daily departures a route gets based on distance.
    Short-haul routes have many more frequencies than long-haul.
    """
    if distance_km < 300:
        return random.randint(4, 8)   # Very short: commuter service
    elif distance_km < 800:
        return random.randint(3, 6)   # Short-haul
    elif distance_km < 2000:
        return random.randint(2, 4)   # Medium-haul
    elif distance_km < 4000:
        return random.randint(1, 3)   # Long domestic
    else:
        return random.randint(1, 2)   # Ultra long-haul


def generate_hub_spoke_routes(airports, airlines):
    """
    Build a realistic hub-spoke route network.

    Each active airline operates:
      - Hub-to-all-spokes routes (outbound from each hub)
      - Hub-to-hub routes if the airline has multiple hubs
      - Multiple daily frequencies per route based on distance

    Routes shorter than 50 km are excluded as unrealistic.
    """
    if not airports or not airlines:
        raise ValueError("airports and airlines must be non-empty lists")

    airport_map = {a['iata_code']: a for a in airports if a.get('iata_code')}
    hub_assignments = assign_airline_hubs(
        [a for a in airlines if a.get('status') == 'active'],
        airports
    )

    routes = []
    seen_route_freq = set()   # (airline_iata, dep_iata, arr_iata, dep_time) uniqueness

    for airline in airlines:
        if airline.get('status') != 'active':
            continue

        airline_iata = airline['iata_code']
        airline_icao = airline['icao_code']
        airline_name = airline['airline_name']
        callsign = airline.get('callsign', '')

        hubs = hub_assignments.get(airline_iata, [])
        if not hubs:
            continue

        # Determine spoke airports: all airports that are not this airline's hubs
        spoke_codes = [code for code in airport_map if code not in hubs]

        # Build route list: hub → spoke for each hub, and hub → hub if multiple hubs
        route_pairs = []
        for hub_code in hubs:
            for spoke_code in spoke_codes:
                route_pairs.append((hub_code, spoke_code))
                route_pairs.append((spoke_code, hub_code))   # Return leg

        # Add hub-to-hub routes for multi-hub carriers
        if len(hubs) > 1:
            for i, h1 in enumerate(hubs):
                for h2 in hubs[i + 1:]:
                    route_pairs.append((h1, h2))
                    route_pairs.append((h2, h1))

        for dep_code, arr_code in route_pairs:
            dep_airport = airport_map.get(dep_code)
            arr_airport = airport_map.get(arr_code)
            if not dep_airport or not arr_airport:
                continue

            dep_lat = float(dep_airport.get('latitude', 0))
            dep_lon = float(dep_airport.get('longitude', 0))
            arr_lat = float(arr_airport.get('latitude', 0))
            arr_lon = float(arr_airport.get('longitude', 0))

            distance_km = RouteDataQualityValidator.calculate_distance(
                dep_lat, dep_lon, arr_lat, arr_lon
            )

            if distance_km < 50:
                logging.debug(f"Skipping short route {dep_code}-{arr_code}: {distance_km:.1f} km")
                continue

            daily_freq = route_daily_frequency(distance_km)
            route_type = "domestic" if distance_km < 2000 else "long-haul"

            for freq_idx in range(daily_freq):
                dep_time, arr_time, flight_hours = generate_departure_times_for_route(
                    distance_km, freq_idx
                )

                # Assign flight number: unique per airline+route+frequency
                flight_number = str(random.randint(100, 9999))
                route_id = f"{airline_iata}-{dep_code}{arr_code}-{freq_idx + 1}"

                freq_key = (airline_iata, dep_code, arr_code, dep_time)
                if freq_key in seen_route_freq:
                    continue
                seen_route_freq.add(freq_key)

                route = {
                    "route_id": route_id,
                    "departure": {
                        "airport": dep_airport.get("airport_name", "Unknown"),
                        "timezone": dep_airport.get("timezone", "UTC"),
                        "iata": dep_code,
                        "icao": dep_airport.get("icao_code", ""),
                        "terminal": str(random.randint(1, 4)),
                        "time": dep_time
                    },
                    "arrival": {
                        "airport": arr_airport.get("airport_name", "Unknown"),
                        "timezone": arr_airport.get("timezone", "UTC"),
                        "iata": arr_code,
                        "icao": arr_airport.get("icao_code", ""),
                        "terminal": str(random.randint(1, 4)),
                        "time": arr_time
                    },
                    "airline": {
                        "name": airline_name,
                        "callsign": callsign,
                        "iata": airline_iata,
                        "icao": airline_icao
                    },
                    "flight": {
                        "number": flight_number,
                        "iata": airline_iata + flight_number,
                        "icao": airline_icao + flight_number
                    },
                    "distance_km": round(distance_km, 1),
                    "estimated_duration_hours": flight_hours,
                    "route_type": route_type,
                    "daily_frequency": daily_freq,
                    "frequency_index": freq_idx + 1,
                    "is_hub_route": dep_code in hubs or arr_code in hubs,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "data_quality_version": "2.0"
                }

                route = inject_faults(route, "routes")
                errors, warnings = RouteDataQualityValidator.validate_route(route)
                if errors:
                    logging.error(f"Route validation errors for {route_id}: {errors}")
                    continue
                if warnings:
                    logging.warning(f"Route validation warnings for {route_id}: {warnings}")

                routes.append(route)

    logging.info(f"Generated {len(routes)} routes across {len(hub_assignments)} active airlines")
    return routes


def split_and_save_routes(routes, num_files=5, minio_client=None, bucket_name=None, minio_prefix='raw/routes/'):
    """Split route list into multiple JSON files with quality metrics."""
    if not routes:
        raise ValueError("No routes to save")

    chunk_size = max(1, len(routes) // num_files)

    for i in range(num_files):
        start = i * chunk_size
        end = start + chunk_size if i < num_files - 1 else len(routes)
        chunk = routes[start:end]
        if not chunk:
            continue

        total_errors = 0
        total_warnings = 0
        for route in chunk:
            errors, warnings = RouteDataQualityValidator.validate_route(route)
            total_errors += len(errors)
            total_warnings += len(warnings)

        quality_score = max(0, 1.0 - (total_errors * 0.1 + total_warnings * 0.02))

        data = {
            "pagination": {
                "limit": len(chunk),
                "offset": start,
                "count": len(chunk),
                "total": len(routes)
            },
            "metadata": {
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "data_quality_version": "2.0",
                "file_number": i + 1,
                "total_files": num_files,
                "quality_score": round(quality_score, 3),
                "validation_errors": total_errors,
                "validation_warnings": total_warnings
            },
            "data": chunk
        }

        file_name = f"routes_{i + 1}.json"
        minio_key = f"{minio_prefix}{file_name}"

        try:
            minio_client.put_object(
                Bucket=bucket_name,
                Key=minio_key,
                Body=json.dumps(data, indent=2).encode('utf-8')
            )
            logging.info(
                f"Saved {len(chunk)} routes → s3a://{bucket_name}/{minio_key} "
                f"(Quality: {quality_score:.3f})"
            )
        except Exception as e:
            logging.error(f"Error uploading {file_name}: {e}")


if __name__ == "__main__":
    bucket_name = os.getenv('BUCKET_NAME', 'aviation-data')
    routes_prefix = "raw/routes/"
    airports_prefix = "raw/airports/"
    airlines_prefix = "raw/airlines/"

    minio_client = boto3.client(
        's3',
        endpoint_url=os.getenv('MINIO_ENDPOINT', 'http://minio:9000'),
        aws_access_key_id=os.getenv('MINIO_ACCESS_KEY', 'minio_user'),
        aws_secret_access_key=os.getenv('MINIO_SECRET_KEY', 'minio_password')
    )

    try:
        try:
            minio_client.create_bucket(Bucket=bucket_name)
        except minio_client.exceptions.ClientError as e:
            if e.response['Error']['Code'] != 'BucketAlreadyOwnedByYou':
                raise

        airports = load_json_from_minio(minio_client, bucket_name, airports_prefix)
        airlines = load_json_from_minio(minio_client, bucket_name, airlines_prefix)

        routes = generate_hub_spoke_routes(airports, airlines)
        split_and_save_routes(
            routes,
            num_files=5,
            minio_client=minio_client,
            bucket_name=bucket_name,
            minio_prefix=routes_prefix
        )

        logging.info(f"Successfully generated {len(routes)} hub-spoke routes across 5 files")

    except Exception as e:
        logging.error(f"Error generating or uploading routes: {e}")
        exit(1)
