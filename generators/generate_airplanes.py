import json
import os
from faker import Faker
import random
import boto3
import logging
import uuid
from datetime import datetime, timedelta, timezone

from fault_injection import inject_faults
from utils import load_json_from_minio

fake = Faker()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Realistic aircraft models with specifications
AIRCRAFT_MODELS = {
    "Boeing 737": {"engines": 2, "type": "JET", "manufacturer": "Boeing", "typical_age": (0, 25), "class": ["Passenger"]},
    "Boeing 747": {"engines": 4, "type": "JET", "manufacturer": "Boeing", "typical_age": (5, 30), "class": ["Passenger", "Cargo"]},
    "Boeing 757": {"engines": 2, "type": "JET", "manufacturer": "Boeing", "typical_age": (10, 30), "class": ["Passenger"]},
    "Boeing 767": {"engines": 2, "type": "JET", "manufacturer": "Boeing", "typical_age": (5, 30), "class": ["Passenger", "Cargo"]},
    "Boeing 777": {"engines": 2, "type": "JET", "manufacturer": "Boeing", "typical_age": (0, 20), "class": ["Passenger"]},
    "Boeing 787": {"engines": 2, "type": "JET", "manufacturer": "Boeing", "typical_age": (0, 10), "class": ["Passenger"]},
    "Airbus A220": {"engines": 2, "type": "JET", "manufacturer": "Airbus", "typical_age": (0, 5), "class": ["Passenger"]},
    "Airbus A319": {"engines": 2, "type": "JET", "manufacturer": "Airbus", "typical_age": (5, 25), "class": ["Passenger"]},
    "Airbus A320": {"engines": 2, "type": "JET", "manufacturer": "Airbus", "typical_age": (0, 25), "class": ["Passenger"]},
    "Airbus A321": {"engines": 2, "type": "JET", "manufacturer": "Airbus", "typical_age": (0, 20), "class": ["Passenger"]},
    "Airbus A330": {"engines": 2, "type": "JET", "manufacturer": "Airbus", "typical_age": (5, 25), "class": ["Passenger"]},
    "Airbus A340": {"engines": 4, "type": "JET", "manufacturer": "Airbus", "typical_age": (10, 30), "class": ["Passenger"]},
    "Airbus A350": {"engines": 2, "type": "JET", "manufacturer": "Airbus", "typical_age": (0, 8), "class": ["Passenger"]},
    "Airbus A380": {"engines": 4, "type": "JET", "manufacturer": "Airbus", "typical_age": (5, 15), "class": ["Passenger"]},
    "Embraer E170": {"engines": 2, "type": "JET", "manufacturer": "Embraer", "typical_age": (5, 20), "class": ["Passenger"]},
    "Embraer E190": {"engines": 2, "type": "JET", "manufacturer": "Embraer", "typical_age": (0, 18), "class": ["Passenger"]},
    "Bombardier CRJ700": {"engines": 2, "type": "JET", "manufacturer": "Bombardier", "typical_age": (5, 25), "class": ["Passenger"]},
    "Bombardier Q400": {"engines": 2, "type": "TURBOPROP", "manufacturer": "Bombardier", "typical_age": (5, 20), "class": ["Passenger"]},
    "ATR 72": {"engines": 2, "type": "TURBOPROP", "manufacturer": "ATR", "typical_age": (0, 25), "class": ["Passenger"]},
}

# Mapping from AIRCRAFT_MODELS key → list of (IATA_code, relative_weight) tuples.
# Multi-variant families emit different codes with realistic production share weights,
# so downstream lookup tables (fuel burn rates, seat capacities) are actually exercised.
IATA_TYPE_CODES = {
    "Boeing 737":        [("B737", 20), ("B738", 60), ("B739", 20)],  # -700 / -800 / -900
    "Boeing 747":        [("B747", 60), ("B748", 40)],                # -400 / -8
    "Boeing 757":        [("B757", 100)],
    "Boeing 767":        [("B767", 100)],
    "Boeing 777":        [("B772", 50), ("B773", 30), ("B777", 20)],  # -200ER / -300ER / base
    "Boeing 787":        [("B788", 60), ("B789", 40)],                # Dreamliner -8 / -9
    "Airbus A220":       [("BCS1", 100)],
    "Airbus A319":       [("A319", 100)],
    "Airbus A320":       [("A320", 100)],
    "Airbus A321":       [("A321", 100)],
    "Airbus A330":       [("A332", 70), ("A333", 30)],                # -200 / -300
    "Airbus A340":       [("A346", 100)],
    "Airbus A350":       [("A359", 100)],
    "Airbus A380":       [("A388", 100)],
    "Embraer E170":      [("E170", 100)],
    "Embraer E190":      [("E190", 100)],
    "Bombardier CRJ700": [("CRJ", 60), ("CR9", 40)],                  # CRJ-700 / CRJ-900
    "Bombardier Q400":   [("DH8", 100)],
    "ATR 72":            [("AT72", 100)],
}


class AirplaneDataQualityValidator:
    """Validates airplane data quality across 6 dimensions"""

    @staticmethod
    def validate_airplane(airplane):
        errors = []
        warnings = []

        required_fields = ['airplane_id', 'model_code', 'registration_number',
                           'engines_count', 'engines_type', 'plane_age', 'plane_status']
        for field in required_fields:
            if not airplane.get(field):
                errors.append(f"Missing required field: {field}")

        reg_num = airplane.get('registration_number', '')
        if reg_num and not reg_num.startswith('N'):
            warnings.append(f"US registration should start with N: {reg_num}")

        try:
            age = int(airplane.get('plane_age', 0))
            if age < 0 or age > 50:
                errors.append(f"Invalid plane age: {age}")
            if airplane.get('delivery_date'):
                delivery = datetime.fromisoformat(airplane['delivery_date'].replace('Z', '+00:00'))
                expected_age = (datetime.now(timezone.utc) - delivery).days // 365
                if abs(expected_age - age) > 2:
                    warnings.append(f"Age mismatch: stated={age}, calculated={expected_age}")
        except (ValueError, TypeError) as e:
            errors.append(f"Invalid age format: {e}")

        try:
            engine_count = int(airplane.get('engines_count', 0))
            if engine_count not in [2, 4]:
                warnings.append(f"Unusual engine count: {engine_count}")
        except ValueError:
            errors.append("Invalid engine count format")

        engine_type = airplane.get('engines_type')
        if engine_type and engine_type not in ['JET', 'TURBOPROP', 'PISTON']:
            errors.append(f"Invalid engine type: {engine_type}")

        date_fields = ['delivery_date', 'first_flight_date', 'registration_date', 'rollout_date']
        dates = {}
        for field in date_fields:
            if airplane.get(field):
                try:
                    dates[field] = datetime.fromisoformat(airplane[field].replace('Z', '+00:00'))
                except ValueError:
                    errors.append(f"Invalid date format in {field}")

        if 'rollout_date' in dates and 'first_flight_date' in dates:
            if dates['rollout_date'] > dates['first_flight_date']:
                errors.append("Rollout date after first flight date")

        if 'first_flight_date' in dates and 'delivery_date' in dates:
            if dates['first_flight_date'] > dates['delivery_date']:
                errors.append("First flight after delivery date")

        status = airplane.get('plane_status')
        valid_statuses = ['active', 'stored', 'maintenance', 'retired', 'scrapped']
        if status and status not in valid_statuses:
            warnings.append(f"Unusual status: {status}")

        return errors, warnings


def _pick_iata_variant(model_name: str) -> str:
    """
    Pick a specific IATA equipment type code for the given model family,
    weighted by real-world production share.
    e.g. "Boeing 737" → "B738" (60% of 737s are -800 variants).
    """
    variants = IATA_TYPE_CODES.get(model_name)
    if not variants:
        return "B737"
    codes   = [c for c, _ in variants]
    weights = [w for _, w in variants]
    return random.choices(codes, weights=weights)[0]


def generate_fake_airplane(airline=None):
    """
    Generate a single fake airplane linked to a specific airline when provided.
    airline_id (UUID FK) enables correct fleet-to-airline joins in downstream analytics.
    """
    model_name = random.choice(list(AIRCRAFT_MODELS.keys()))
    model_specs = AIRCRAFT_MODELS[model_name]

    manufacturer = model_specs['manufacturer']
    model_number = model_name.split()[1]

    age_min, age_max = model_specs['typical_age']
    plane_age = random.randint(age_min, age_max)

    delivery_date = datetime.now(timezone.utc) - timedelta(days=plane_age * 365)
    first_flight_date = delivery_date - timedelta(days=random.randint(60, 180))
    rollout_date = first_flight_date - timedelta(days=random.randint(30, 90))
    registration_date = delivery_date + timedelta(days=random.randint(-30, 30))

    registration_number = "N" + str(random.randint(100, 999)) + \
                          ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=2))

    engines_count = model_specs['engines']   # int (not str)
    engines_type = model_specs['type']
    plane_class = random.choice(model_specs['class'])

    if plane_age > 30:
        plane_status = random.choices(['stored', 'retired', 'scrapped'], weights=[30, 50, 20])[0]
    elif plane_age > 20:
        plane_status = random.choices(['active', 'stored', 'maintenance'], weights=[70, 20, 10])[0]
    else:
        plane_status = random.choices(['active', 'maintenance'], weights=[95, 5])[0]

    series_num = str(random.randint(100, 900))

    # Link to a real airline when provided
    if airline:
        airline_id = airline.get('airline_id', '')        # UUID FK
        airline_iata = airline.get('iata_code', '')
        plane_owner = airline.get('airline_name', fake.company())
    else:
        airline_id = None
        airline_iata = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=2))
        plane_owner = fake.company() + " " + random.choice(["Leasing", "Aviation", "Airlines"])

    airplane = {
        "airplane_id": str(uuid.uuid4()),               # UUID PK
        "airline_id": airline_id,                        # UUID FK → airlines.airline_id
        "airline_iata": airline_iata,                    # Natural key (readability)
        "aircraft_type_iata": _pick_iata_variant(model_name),           # e.g. "B738", "A332"
        "iata_type": f"{model_name}-{series_num}",
        "iata_code_long": manufacturer[0] + str(random.randint(700, 999)) + str(random.randint(1, 9)),
        "iata_code_short": str(random.randint(700, 999)),
        "construction_number": str(random.randint(10000, 99999)),
        "delivery_date": delivery_date.isoformat(),
        "engines_count": engines_count,                  # int
        "engines_type": engines_type,
        "first_flight_date": first_flight_date.isoformat(),
        "icao_code_hex": ''.join(random.choices('ABCDEF0123456789', k=6)),
        "line_number": str(random.randint(1000, 5000)),
        "model_code": f"{model_name}-{series_num}",
        "registration_number": registration_number,
        "test_registration_number": None,
        "plane_age": plane_age,                          # int
        "plane_class": plane_class,
        "model_name": model_number,
        "plane_owner": plane_owner,
        "plane_series": series_num,
        "plane_status": plane_status,
        "production_line": f"{model_name} Series",
        "registration_date": registration_date.isoformat(),
        "rollout_date": rollout_date.isoformat(),
        "manufacturer": manufacturer,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    airplane = inject_faults(airplane, "airplanes")
    errors, warnings = AirplaneDataQualityValidator.validate_airplane(airplane)
    if errors:
        logging.error(f"Airplane validation errors for {registration_number}: {errors}")
    if warnings:
        logging.warning(f"Airplane validation warnings for {registration_number}: {warnings}")

    return airplane


def generate_airplanes_data(num_records=100, airlines=None):
    """
    Generate airplane records distributed proportionally across airlines.
    Each aircraft is linked via airline_id UUID FK for correct fleet-per-airline queries.
    """
    data = []
    seen_registration = set()
    seen_construction = set()
    seen_icao_hex = set()

    # Build a weighted airline pool based on fleet_size so larger carriers get more aircraft
    airline_pool = []
    if airlines:
        active_airlines = [a for a in airlines if a.get('status') == 'active']
        for a in active_airlines:
            fleet_size = int(a.get('fleet_size', 50))
            slots = max(1, fleet_size // 50)
            airline_pool.extend([a] * slots)
        if not airline_pool:
            airline_pool = airlines  # fallback if no active airlines

    attempts = 0
    max_attempts = num_records * 3

    while len(data) < num_records and attempts < max_attempts:
        attempts += 1

        airline = random.choice(airline_pool) if airline_pool else None
        airplane = generate_fake_airplane(airline)

        if (airplane['registration_number'] not in seen_registration and
                airplane['construction_number'] not in seen_construction and
                airplane['icao_code_hex'] not in seen_icao_hex):

            seen_registration.add(airplane['registration_number'])
            seen_construction.add(airplane['construction_number'])
            seen_icao_hex.add(airplane['icao_code_hex'])
            data.append(airplane)

    if len(data) < num_records:
        logging.warning(f"Only generated {len(data)}/{num_records} unique airplanes")

    total_errors = 0
    total_warnings = 0
    for airplane in data:
        errors, warnings = AirplaneDataQualityValidator.validate_airplane(airplane)
        total_errors += len(errors)
        total_warnings += len(warnings)

    quality_score = max(0, 1.0 - (total_errors * 0.1 + total_warnings * 0.02))

    fleet_by_airline = {}
    for ap in data:
        iata = ap.get('airline_iata', 'UNKNOWN')
        fleet_by_airline[iata] = fleet_by_airline.get(iata, 0) + 1

    return {
        "pagination": {
            "limit": num_records,
            "offset": 0,
            "count": len(data),
            "total": len(data)
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": round(quality_score, 3),
            "validation_errors": total_errors,
            "validation_warnings": total_warnings,
            "fleet_by_airline": fleet_by_airline
        },
        "data": data
    }


if __name__ == "__main__":
    bucket_name = os.getenv('BUCKET_NAME', 'aviation-data')
    raw_prefix = "raw/airplanes/"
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

        airlines = load_json_from_minio(minio_client, bucket_name, airlines_prefix)
        if not airlines:
            logging.warning("No airlines found; generating airplanes without airline linkage")

        airplanes_data = generate_airplanes_data(num_records=100, airlines=airlines)
        file_name = f"{raw_prefix}airplanes.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(airplanes_data, indent=2).encode('utf-8')
        )

        logging.info(f"Airplanes data saved to s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {airplanes_data['metadata']['quality_score']}")
        logging.info(f"Generated {airplanes_data['pagination']['count']} validated airplanes")
        logging.info(f"Airlines with fleet: {len(airplanes_data['metadata']['fleet_by_airline'])}")

    except Exception as e:
        logging.error(f"Error generating Airplanes: {e}")
        exit(1)
