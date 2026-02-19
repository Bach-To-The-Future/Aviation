import json
import os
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
        required = ['flight_date', 'flight_status', 'departure', 'arrival', 'airline', 'flight']
        for field in required:
            if field not in flight or not flight[field]:
                errors.append(f"Missing required field: {field}")

        # VALIDITY & TIMELINESS
        try:
            dep_time = datetime.fromisoformat(flight['departure']['scheduled'].replace('Z', '+00:00'))
            arr_time = datetime.fromisoformat(flight['arrival']['scheduled'].replace('Z', '+00:00'))

            if arr_time <= dep_time:
                errors.append("Arrival time before or equal to departure time")

            duration = (arr_time - dep_time).total_seconds() / 3600
            if duration < 0.25 or duration > 18:
                warnings.append(f"Unusual flight duration: {duration:.1f} hours")

            # CONSISTENCY: delay vs estimated time
            dep_delay = flight['departure'].get('delay', 0)
            if dep_delay > 0:
                est_time = datetime.fromisoformat(
                    flight['departure']['estimated'].replace('Z', '+00:00')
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
        if status == 'landed' and not flight['arrival'].get('actual'):
            errors.append("Landed flight missing actual arrival time")
        if status == 'cancelled' and flight['departure'].get('actual'):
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
        return random.randint(-5, 0)   # Early departures happen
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
    """
    dep_time_str = route['departure']['time']   # "HH:MM:SS"
    arr_time_str = route['arrival']['time']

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


def build_live_data(status, dep_lat, dep_lon, arr_lat, arr_lon, times):
    """
    Live tracking is only meaningful for active flights.
    Landed / scheduled / cancelled flights return a null-filled block.
    Position is linearly interpolated between departure and arrival.
    """
    if status != 'active':
        return {
            "updated": None,
            "latitude": None,
            "longitude": None,
            "altitude": None,
            "direction": None,
            "speed_horizontal": None,
            "speed_vertical": None,
            "is_ground": status in ('landed', 'scheduled', 'cancelled')
        }

    now = datetime.now(timezone.utc)
    elapsed = (now - times['estimated_dep']).total_seconds()
    total = (times['estimated_arr'] - times['estimated_dep']).total_seconds()
    frac = max(0.0, min(1.0, elapsed / total if total > 0 else 0.5))

    lat = round(dep_lat + frac * (arr_lat - dep_lat), 6)
    lon = round(dep_lon + frac * (arr_lon - dep_lon), 6)

    return {
        "updated": now.isoformat(),
        "latitude": lat,
        "longitude": lon,
        "altitude": round(random.uniform(28000, 42000), 0),
        "direction": round(random.uniform(0, 360), 1),
        "speed_horizontal": round(random.uniform(780, 920), 1),
        "speed_vertical": round(random.uniform(-5, 5), 1),
        "is_ground": False
    }


def generate_flights_data(routes, airplanes, num_records=10):
    """
    Generate realistic flight records by:
      1. Sampling from the pre-built route network (correct airline, airports, duration)
      2. Applying a realistic delay/cancellation model
      3. Matching aircraft from the operating airline's fleet
      4. Populating live tracking only for active flights
    """
    if not routes:
        raise ValueError("No routes available — run generate_routes first")

    # Build fleet index: airline_iata -> [active airplane, ...]
    fleet_index = {}
    for ap in airplanes:
        iata = ap.get('airline_iata_code', '')
        if iata and ap.get('plane_status') == 'active':
            fleet_index.setdefault(iata, []).append(ap)

    any_active = [ap for ap in airplanes if ap.get('plane_status') == 'active']

    base_date = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )

    data = []
    validation_errors = 0
    validation_warnings = 0

    for _ in range(num_records):
        for attempt in range(5):
            route = random.choice(routes)
            airline_iata = route['airline']['iata']
            airline_icao = route['airline']['icao']

            # Aircraft matched to the operating airline's fleet
            fleet = fleet_index.get(airline_iata, [])
            airplane = random.choice(fleet) if fleet else (
                random.choice(any_active) if any_active else random.choice(airplanes)
            )

            times = build_flight_times(route, base_date)
            status = determine_status(times)

            dep_iata = route['departure']['iata']
            arr_iata = route['arrival']['iata']

            # Actual times based on status
            actual_dep = None
            actual_arr = None
            if status in ('active', 'landed'):
                actual_dep = times['estimated_dep'] + timedelta(minutes=random.randint(-3, 3))
            if status == 'landed':
                actual_arr = times['estimated_arr'] + timedelta(minutes=random.randint(-5, 5))

            # Extract aircraft type code
            iata_type_raw = airplane.get('iata_type', 'Boeing 737-800')
            model_tokens = iata_type_raw.split('-')[0].strip().split()
            aircraft_type = model_tokens[-1] if model_tokens else 'B737'

            # Coordinates for live data interpolation
            dep_lat = float(route['departure'].get('latitude', 35.0))
            dep_lon = float(route['departure'].get('longitude', -95.0))
            arr_lat = float(route['arrival'].get('latitude', 35.0))
            arr_lon = float(route['arrival'].get('longitude', -95.0))

            flight = {
                "flight_date": base_date.strftime("%Y-%m-%d"),
                "flight_status": status,
                "departure": {
                    "airport": route['departure'].get('airport', 'Unknown'),
                    "timezone": route['departure'].get('timezone', 'UTC'),
                    "iata": dep_iata,
                    "icao": route['departure'].get('icao', ''),
                    "terminal": route['departure'].get('terminal', '1'),
                    "gate": random.choice(['A', 'B', 'C', 'D']) + str(random.randint(1, 30)),
                    "delay": times['dep_delay'],
                    "scheduled": times['scheduled_dep'].isoformat(),
                    "estimated": times['estimated_dep'].isoformat(),
                    "actual": actual_dep.isoformat() if actual_dep else None,
                },
                "arrival": {
                    "airport": route['arrival'].get('airport', 'Unknown'),
                    "timezone": route['arrival'].get('timezone', 'UTC'),
                    "iata": arr_iata,
                    "icao": route['arrival'].get('icao', ''),
                    "terminal": route['arrival'].get('terminal', '1'),
                    "gate": random.choice(['A', 'B', 'C', 'D']) + str(random.randint(1, 30)),
                    "baggage": random.choice(['A', 'B', 'C']) + str(random.randint(1, 10)),
                    "delay": times['arr_delay'],
                    "scheduled": times['scheduled_arr'].isoformat(),
                    "estimated": times['estimated_arr'].isoformat(),
                    "actual": actual_arr.isoformat() if actual_arr else None,
                },
                "airline": {
                    "name": route['airline']['name'],
                    "iata": airline_iata,
                    "icao": airline_icao
                },
                "flight": {
                    "number": route['flight']['number'],
                    "iata": route['flight'].get('iata', airline_iata + route['flight']['number']),
                    "icao": route['flight'].get('icao', airline_icao + route['flight']['number']),
                    "codeshared": None
                },
                "aircraft": {
                    "registration": airplane["registration_number"],
                    "iata": aircraft_type,
                    "icao": aircraft_type,
                    "icao24": airplane.get("icao_code_hex", "")
                },
                "route": {
                    "route_id": route.get("route_id", ""),
                    "distance_km": route.get("distance_km", 0),
                    "estimated_duration_hours": route.get("estimated_duration_hours", 1.0)
                },
                "live": build_live_data(
                    status, dep_lat, dep_lon, arr_lat, arr_lon, times
                )
            }

            flight = inject_faults(flight, "flights")
            errors, warnings = FlightDataQualityValidator.validate_flight(flight)
            if not errors:
                validation_warnings += len(warnings)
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
            "delayed_count": sum(1 for f in data if f['departure']['delay'] > 0),
            "cancelled_count": status_counts.get('cancelled', 0)
        },
        "data": data
    }


if __name__ == "__main__":
    bucket_name = os.getenv('BUCKET_NAME', 'aviation-data')
    flights_prefix = "raw/flights/"
    routes_prefix = "raw/routes/"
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

        routes = load_json_from_minio(minio_client, bucket_name, routes_prefix)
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
