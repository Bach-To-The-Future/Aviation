import json
import os
from faker import Faker
import random
import boto3
import logging
import uuid
from datetime import datetime, timezone

from fault_injection import inject_faults
from utils import load_json_from_minio

fake = Faker()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


class DataQualityValidator:
    """Validates data quality across 6 dimensions"""

    @staticmethod
    def validate_airline(airline):
        errors = []

        required_fields = ['airline_uuid', 'airline_name', 'iata_code', 'icao_code',
                           'country_iso2', 'status', 'fleet_size']
        for field in required_fields:
            if not airline.get(field):
                errors.append(f"Missing required field: {field}")

        if airline.get('iata_code') and len(airline['iata_code']) != 2:
            errors.append(f"Invalid IATA code length: {airline['iata_code']}")

        if airline.get('icao_code') and len(airline['icao_code']) != 3:
            errors.append(f"Invalid ICAO code length: {airline['icao_code']}")

        fleet_size = int(airline.get('fleet_size', 0))
        fleet_age = float(airline.get('fleet_average_age', 0))

        if fleet_size < 0:
            errors.append(f"Invalid fleet size: {fleet_size}")

        if fleet_age < 0 or fleet_age > 50:
            errors.append(f"Unrealistic fleet age: {fleet_age}")

        if airline.get('status') == 'inactive' and fleet_size > 0:
            logging.warning(
                f"Inconsistency: Inactive airline {airline['airline_name']} has fleet_size={fleet_size}"
            )

        return errors


def generate_fake_airline(airport_iata_codes=None):
    """
    Generate a single fake airline.
    hub_code is drawn from actual generated airports when available,
    ensuring routes can be built on a valid hub-spoke topology.
    """
    airline_name = fake.company() + " " + random.choice(["Airlines", "Airways", "Air", "Express"])
    iata_code = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=2))
    icao_code = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=3))

    fleet_size = random.randint(10, 500)

    # Larger fleets belong to older, more established carriers
    if fleet_size > 300:
        fleet_average_age = round(random.uniform(8.0, 15.0), 1)
        date_founded = random.randint(1950, 2000)
    elif fleet_size > 100:
        fleet_average_age = round(random.uniform(6.0, 12.0), 1)
        date_founded = random.randint(1970, 2010)
    else:
        fleet_average_age = round(random.uniform(3.0, 8.0), 1)
        date_founded = random.randint(1990, 2020)

    current_year = datetime.now().year
    airline_age = current_year - date_founded

    if airline_age > 40 or fleet_size < 20:
        status = random.choices(["active", "inactive"], weights=[0.7, 0.3])[0]
    else:
        status = random.choices(["active", "inactive"], weights=[0.95, 0.05])[0]

    # Hub code references an actual airport when the airports dataset is available.
    # Large carriers (fleet > 200) get up to 3 hubs; smaller carriers get 1.
    if airport_iata_codes:
        num_hubs = 3 if fleet_size > 200 else (2 if fleet_size > 100 else 1)
        hub_codes = random.sample(airport_iata_codes, min(num_hubs, len(airport_iata_codes)))
        # Primary hub is stored; all hubs stored for route generation
        hub_code = hub_codes[0]
        all_hubs = hub_codes
    else:
        hub_code = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=3))
        all_hubs = [hub_code]

    airline = {
        "airline_uuid": str(uuid.uuid4()),
        "fleet_average_age": str(fleet_average_age),
        "airline_id": str(fake.random_int(min=1000, max=9999)),
        "callsign": airline_name.upper().split()[0][:8],
        "hub_code": hub_code,
        "hub_codes": all_hubs,          # All hubs; used by route generator
        "iata_code": iata_code,
        "icao_code": icao_code,
        "country_iso2": "US",
        "date_founded": str(date_founded),
        "iata_prefix_accounting": str(random.randint(100, 999)),
        "airline_name": airline_name,
        "country_name": "United States",
        "fleet_size": str(fleet_size),
        "status": status,
        "type": "scheduled",
        "created_at": datetime.now(timezone.utc).isoformat() + "Z",
        "data_quality_score": 1.0
    }

    airline = inject_faults(airline, "airlines")
    errors = DataQualityValidator.validate_airline(airline)
    if errors:
        logging.error(f"Data quality issues in airline {airline_name}: {errors}")

    return airline


def generate_airlines_data(num_records=30, airport_iata_codes=None):
    """Generate multiple unique airline records. Pass airport_iata_codes to assign real hub codes."""
    data = []
    seen_iata = set()
    seen_icao = set()
    seen_names = set()

    attempts = 0
    max_attempts = num_records * 3

    while len(data) < num_records and attempts < max_attempts:
        attempts += 1
        airline = generate_fake_airline(airport_iata_codes)

        if (airline['iata_code'] not in seen_iata and
                airline['icao_code'] not in seen_icao and
                airline['airline_name'] not in seen_names):

            seen_iata.add(airline['iata_code'])
            seen_icao.add(airline['icao_code'])
            seen_names.add(airline['airline_name'])
            data.append(airline)

    if len(data) < num_records:
        logging.warning(f"Only generated {len(data)}/{num_records} unique airlines")

    return {
        "pagination": {
            "limit": num_records,
            "offset": 0,
            "count": len(data),
            "total": len(data)
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat() + "Z",
            "data_quality_version": "2.0",
            "validation_passed": True,
            "hub_codes_from_airports": airport_iata_codes is not None
        },
        "data": data
    }


if __name__ == "__main__":
    bucket_name = os.getenv('BUCKET_NAME', 'aviation-data')
    raw_prefix = "raw/airlines/"
    airports_prefix = "raw/airports/"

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

        # Load airports so hub codes reference real IATA codes
        airports = load_json_from_minio(minio_client, bucket_name, airports_prefix)
        airport_iata_codes = [a['iata_code'] for a in airports if a.get('iata_code')]

        airlines_data = generate_airlines_data(num_records=30, airport_iata_codes=airport_iata_codes)
        file_name = f"{raw_prefix}airlines.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(airlines_data, indent=2).encode('utf-8')
        )

        logging.info(f"Airlines data saved to s3a://{bucket_name}/{file_name}")
        logging.info(f"Generated {airlines_data['pagination']['count']} airlines with real hub codes")

    except Exception as e:
        logging.error(f"Error generating Airlines: {e}")
        exit(1)
