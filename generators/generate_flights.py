import json
import os
import uuid
import random
import logging
import boto3
from datetime import datetime, timedelta, timezone
from fault_injection import inject_faults
from utils import load_json_from_minio

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


class FlightDataQualityValidator:
    """Validates flight data quality across 6 dimensions"""

    @staticmethod
    def validate_flight(flight):
        errors = []
        warnings = []

        # COMPLETENESS
        required = [
            'flight_id', 'flight_date', 'flight_status',
            'origin_iata', 'dest_iata', 'airline_iata', 'flight_iata',
            'departure_scheduled_utc', 'arrival_scheduled_utc',
        ]
        for field in required:
            if field not in flight or not flight[field]:
                errors.append(f"Missing required field: {field}")

        # VALIDITY & TIMELINESS
        try:
            dep_time = datetime.fromisoformat(
                flight['departure_scheduled_utc'].replace('Z', '+00:00')
            )
            arr_time = datetime.fromisoformat(
                flight['arrival_scheduled_utc'].replace('Z', '+00:00')
            )

            if arr_time <= dep_time:
                errors.append("Arrival time before or equal to departure time")

            duration = (arr_time - dep_time).total_seconds() / 3600
            if duration < 0.25 or duration > 18:
                warnings.append(f"Unusual flight duration: {duration:.1f} hours")

            # CONSISTENCY: delay vs estimated time
            dep_delay = flight.get('departure_delay_min', 0)
            if dep_delay > 0 and flight.get('departure_estimated_utc'):
                est_time = datetime.fromisoformat(
                    flight['departure_estimated_utc'].replace('Z', '+00:00')
                )
                expected_delay = (est_time - dep_time).total_seconds() / 60
                if abs(expected_delay - dep_delay) > 20:
                    warnings.append(
                        f"Delay mismatch: stated={dep_delay}, calculated={expected_delay:.0f}"
                    )

        except (ValueError, KeyError) as e:
            errors.append(f"Invalid timestamp format: {e}")

        # ACCURACY: Status consistency
        status = flight.get('flight_status')
        if status == 'landed' and not flight.get('arrival_actual_utc'):
            errors.append("Landed flight missing actual arrival time")
        if status == 'cancelled' and flight.get('departure_actual_utc'):
            errors.append("Cancelled flight has actual departure time")

        return errors, warnings


# ---------------------------------------------------------------------------
# Delay model — realistic distribution based on US BTS on-time statistics
# ~78% on-time, ~12% minor delay, ~7% moderate delay, ~2% significant, ~1% severe
# ---------------------------------------------------------------------------
def sample_departure_delay_minutes():
    """
    Returns a departure delay in minutes following a realistic distribution.
    Negative values represent early departures.
    """
    bucket = random.choices(
        ['on_time', 'minor', 'moderate', 'significant', 'severe'],
        weights=[78, 12, 7, 2, 1]
    )[0]
    if bucket == 'on_time':
        return random.randint(-5, 0)
    elif bucket == 'minor':
        return random.randint(1, 15)
    elif bucket == 'moderate':
        return random.randint(16, 60)
    elif bucket == 'significant':
        return random.randint(61, 180)
    else:
        return random.randint(181, 360)


def sample_cancellation(dep_delay_minutes):
    """
    Cancellations are ~1.5% of all operations.
    Severely delayed flights have a higher cancellation probability.
    """
    if dep_delay_minutes > 180:
        return random.random() < 0.15
    return random.random() < 0.015


def arrival_delay_from_departure(dep_delay_minutes):
    """
    Arrival delay is typically less than departure delay because aircraft
    can make up time in cruise. On average ~50% of departure delay is absorbed.
    """
    if dep_delay_minutes <= 0:
        return random.randint(-10, 5)
    makeup = random.uniform(0.3, 0.7)
    return max(0, int(dep_delay_minutes * (1 - makeup)))


def build_flight_times(route, base_date):
    """
    Build scheduled/estimated/actual timestamps by applying the route's
    scheduled departure time onto today's date, then layering delay logic.
    Route fields are flat: route['departure_time'], route['arrival_time'].
    """
    dep_time_str = route['departure_time']   # "HH:MM:SS"
    arr_time_str = route['arrival_time']

    dep_h, dep_m, dep_s = map(int, dep_time_str.split(':'))
    arr_h, arr_m, arr_s = map(int, arr_time_str.split(':'))

    scheduled_dep = base_date.replace(hour=dep_h, minute=dep_m, second=dep_s, microsecond=0)
    scheduled_arr = base_date.replace(hour=arr_h, minute=arr_m, second=arr_s, microsecond=0)

    # Handle overnight flights (arrival on next calendar day)
    if scheduled_arr <= scheduled_dep:
        scheduled_arr += timedelta(days=1)

    dep_delay = sample_departure_delay_minutes()
    cancelled = sample_cancellation(dep_delay)
    arr_delay = arrival_delay_from_departure(dep_delay)

    estimated_dep = scheduled_dep + timedelta(minutes=max(0, dep_delay))
    estimated_arr = scheduled_arr + timedelta(minutes=arr_delay)

    return {
        'scheduled_dep': scheduled_dep,
        'scheduled_arr': scheduled_arr,
        'estimated_dep': estimated_dep,
        'estimated_arr': estimated_arr,
        'dep_delay': max(0, dep_delay),   # stored delay is never negative
        'arr_delay': max(0, arr_delay),
        'cancelled': cancelled,
    }


def determine_status(times):
    """
    Derive flight status from timestamps relative to now.
    Status transitions: scheduled → active → landed (or cancelled).
    """
    now = datetime.now(timezone.utc)
    if times['cancelled']:
        return 'cancelled'
    if times['scheduled_dep'] > now:
        return 'scheduled'
    if times['estimated_dep'] <= now < times['estimated_arr']:
        return 'active'
    if now >= times['estimated_arr']:
        return 'landed'
    return 'scheduled'


def generate_flights_data(routes, airplanes, num_records=10):
    """
    Generate realistic flat flight records by:
      1. Sampling from the pre-built route network (correct airline, airports, duration)
      2. Applying a realistic delay/cancellation model
      3. Matching aircraft from the operating airline's fleet
      4. Producing a fully flat record (no nested objects) with UUID PKs/FKs

    flight_id         : UUID PK
    route_id          : UUID FK → routes.route_id
    airline_id        : UUID FK → airlines.airline_id
    airplane_id       : UUID FK → airplanes.airplane_id
    origin_airport_id : UUID FK → airports.airport_id
    dest_airport_id   : UUID FK → airports.airport_id
    """
    if not routes:
        raise ValueError("No routes available — run generate_routes first")

    # Build fleet index: airline_iata → [active airplane, ...]
    fleet_index = {}
    for ap in airplanes:
        iata = ap.get('airline_iata', '')
        if iata and ap.get('plane_status') == 'active':
            fleet_index.setdefault(iata, []).append(ap)

    any_active = [ap for ap in airplanes if ap.get('plane_status') == 'active']

    today = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    seen_flight_dates = set()   # (flight_iata, flight_date_str) — guards per-day uniqueness

    data = []
    validation_errors = 0
    validation_warnings = 0

    for _ in range(num_records):
        for attempt in range(5):
            route = random.choice(routes)

            # Spread flights across a 30-day window for OLAP date-dimension coverage.
            # Past-dated flights naturally become 'landed'; today's/future become 'scheduled'.
            day_offset = random.randint(0, 29)
            base_date  = today - timedelta(days=day_offset)
            flight_date_str = base_date.strftime("%Y-%m-%d")

            # Each (flight_iata, date) pair is unique — same FK uniqueness as real OLTP
            if (route['flight_iata'], flight_date_str) in seen_flight_dates:
                continue

            # Flat route fields (from refactored generate_routes.py)
            airline_iata = route['airline_iata']
            airline_icao = route['airline_icao']
            dep_iata     = route['departure_iata']
            arr_iata     = route['arrival_iata']

            # Aircraft matched to the operating airline's fleet
            fleet = fleet_index.get(airline_iata, [])
            airplane = random.choice(fleet) if fleet else (
                random.choice(any_active) if any_active else random.choice(airplanes)
            )

            times  = build_flight_times(route, base_date)
            status = determine_status(times)

            # Actual times based on status
            actual_dep = None
            actual_arr = None
            if status in ('active', 'landed'):
                actual_dep = times['estimated_dep'] + timedelta(minutes=random.randint(-3, 3))
            if status == 'landed':
                actual_arr = times['estimated_arr'] + timedelta(minutes=random.randint(-5, 5))

            # Aircraft type code — read directly from airplane record (e.g. "B737", "A320")
            aircraft_type_iata = airplane.get('aircraft_type_iata', 'B737')

            flight = {
                # ── Primary key ──────────────────────────────────────────────
                "flight_id": str(uuid.uuid4()),          # UUID PK

                # ── Dimension FKs ────────────────────────────────────────────
                "route_id":          route.get('route_id'),           # UUID FK → routes
                "airline_id":        route.get('airline_id'),         # UUID FK → airlines
                "airplane_id":       airplane.get('airplane_id'),     # UUID FK → airplanes
                "origin_airport_id": route.get('origin_airport_id'), # UUID FK → airports
                "dest_airport_id":   route.get('dest_airport_id'),   # UUID FK → airports

                # ── Flight classification ────────────────────────────────────
                "flight_date":   flight_date_str,
                "flight_status": status,
                "route_type":    route.get('route_type', 'domestic'),   # 'domestic' | 'long-haul'
                "is_hub_route":  route.get('is_hub_route', False),      # True when dep or arr is a hub

                # ── Flight identifiers (natural keys) ────────────────────────
                "flight_number": route['flight_number'],
                "flight_iata":   route['flight_iata'],
                "flight_icao":   route['flight_icao'],

                # ── Airline (natural keys) ───────────────────────────────────
                "airline_iata": airline_iata,
                "airline_icao": airline_icao,
                "airline_name": route['airline_name'],

                # ── Aircraft (natural keys) ──────────────────────────────────
                "registration_number": airplane['registration_number'],
                "aircraft_type_iata":  aircraft_type_iata,
                "icao24":              airplane.get('icao_code_hex', ''),

                # ── Origin airport (natural keys + coordinates) ───────────────
                "origin_iata":         dep_iata,
                "origin_icao":         route['departure_icao'],
                "origin_airport_name": route['departure_airport_name'],
                "origin_timezone":     route['departure_timezone'],
                "origin_latitude":     route['origin_latitude'],
                "origin_longitude":    route['origin_longitude'],

                # ── Destination airport (natural keys + coordinates) ───────────
                "dest_iata":         arr_iata,
                "dest_icao":         route['arrival_icao'],
                "dest_airport_name": route['arrival_airport_name'],
                "dest_timezone":     route['arrival_timezone'],
                "dest_latitude":     route['dest_latitude'],
                "dest_longitude":    route['dest_longitude'],

                # ── Route metrics ────────────────────────────────────────────
                "distance_km":               route.get('distance_km', 0),
                "estimated_duration_hours":  route.get('estimated_duration_hours', 1.0),

                # ── Departure times ──────────────────────────────────────────
                "departure_scheduled_utc": times['scheduled_dep'].isoformat(),
                "departure_estimated_utc": times['estimated_dep'].isoformat(),
                "departure_actual_utc":    actual_dep.isoformat() if actual_dep else None,
                "departure_delay_min":     times['dep_delay'],
                "departure_terminal":      route['departure_terminal'],
                "departure_gate":          random.choice(['A', 'B', 'C', 'D']) + str(random.randint(1, 30)),

                # ── Arrival times ────────────────────────────────────────────
                "arrival_scheduled_utc": times['scheduled_arr'].isoformat(),
                "arrival_estimated_utc": times['estimated_arr'].isoformat(),
                "arrival_actual_utc":    actual_arr.isoformat() if actual_arr else None,
                "arrival_delay_min":     times['arr_delay'],
                "arrival_terminal":      route['arrival_terminal'],
                "arrival_gate":          random.choice(['A', 'B', 'C', 'D']) + str(random.randint(1, 30)),
                "arrival_baggage_claim": random.choice(['A', 'B', 'C']) + str(random.randint(1, 10)),

                "created_at": datetime.now(timezone.utc).isoformat(),
            }

            flight = inject_faults(flight, "flights")
            errors, warnings = FlightDataQualityValidator.validate_flight(flight)
            if not errors:
                validation_warnings += len(warnings)
                seen_flight_dates.add((route['flight_iata'], flight_date_str))
                data.append(flight)
                break
            else:
                validation_errors += len(errors)
                logging.warning(f"Attempt {attempt + 1}: regenerating flight — {errors}")
        else:
            logging.error("Failed to produce valid flight after 5 retries.")

    quality_score = max(0, 1.0 - (validation_errors * 0.1 + validation_warnings * 0.02))

    status_counts = {}
    for f in data:
        s = f['flight_status']
        status_counts[s] = status_counts.get(s, 0) + 1

    return {
        "pagination": {
            "limit": num_records,
            "offset": 0,
            "count": len(data),
            "total": num_records
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": round(quality_score, 3),
            "validation_errors": validation_errors,
            "validation_warnings": validation_warnings,
            "status_distribution": status_counts,
            "delayed_count": sum(1 for f in data if f['departure_delay_min'] > 0),
            "cancelled_count": status_counts.get('cancelled', 0)
        },
        "data": data
    }


if __name__ == "__main__":
    bucket_name = os.getenv('BUCKET_NAME', 'aviation-data')
    flights_prefix  = "raw/flights/"
    routes_prefix   = "raw/routes/"
    airplanes_prefix = "raw/airplanes/"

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

        routes   = load_json_from_minio(minio_client, bucket_name, routes_prefix)
        airplanes = load_json_from_minio(minio_client, bucket_name, airplanes_prefix)

        if not routes:
            raise ValueError("No routes data available — run generate_routes first")
        if not airplanes:
            raise ValueError("No airplanes data available — run generate_airplanes first")

        flights_data = generate_flights_data(routes, airplanes, num_records=10)
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        file_name = f"{flights_prefix}flights_{timestamp}.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(flights_data).encode('utf-8')
        )
        logging.info(f"Flights saved to s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {flights_data['metadata']['quality_score']}")
        logging.info(f"Status distribution: {flights_data['metadata']['status_distribution']}")
        logging.info(f"Delayed: {flights_data['metadata']['delayed_count']}, "
                     f"Cancelled: {flights_data['metadata']['cancelled_count']}")

    except Exception as e:
        logging.error(f"Error generating flights: {e}")
        exit(1)
