import json
import os
from faker import Faker
import random
import boto3
import logging
import uuid
from datetime import datetime, timezone

from fault_injection import inject_faults

fake = Faker()
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Realistic US airport data with region and climate zone for downstream generators
US_STATES = {
    "CA": {
        "name": "California", "timezone": "America/Los_Angeles", "gmt_offset": -8,
        "lat_range": (32.5, 42.0), "lon_range": (-124.5, -114.1),
        "region": "West", "climate_zone": "mediterranean"
    },
    "NY": {
        "name": "New York", "timezone": "America/New_York", "gmt_offset": -5,
        "lat_range": (40.5, 45.0), "lon_range": (-79.8, -71.8),
        "region": "Northeast", "climate_zone": "humid_continental"
    },
    "TX": {
        "name": "Texas", "timezone": "America/Chicago", "gmt_offset": -6,
        "lat_range": (25.8, 36.5), "lon_range": (-106.6, -93.5),
        "region": "South", "climate_zone": "subtropical"
    },
    "FL": {
        "name": "Florida", "timezone": "America/New_York", "gmt_offset": -5,
        "lat_range": (24.5, 31.0), "lon_range": (-87.6, -80.0),
        "region": "South", "climate_zone": "tropical"
    },
    "IL": {
        "name": "Illinois", "timezone": "America/Chicago", "gmt_offset": -6,
        "lat_range": (37.0, 42.5), "lon_range": (-91.5, -87.5),
        "region": "Midwest", "climate_zone": "humid_continental"
    },
    "PA": {
        "name": "Pennsylvania", "timezone": "America/New_York", "gmt_offset": -5,
        "lat_range": (39.7, 42.3), "lon_range": (-80.5, -74.7),
        "region": "Northeast", "climate_zone": "humid_continental"
    },
    "OH": {
        "name": "Ohio", "timezone": "America/New_York", "gmt_offset": -5,
        "lat_range": (38.4, 42.3), "lon_range": (-84.8, -80.5),
        "region": "Midwest", "climate_zone": "humid_continental"
    },
    "GA": {
        "name": "Georgia", "timezone": "America/New_York", "gmt_offset": -5,
        "lat_range": (30.4, 35.0), "lon_range": (-85.6, -80.8),
        "region": "South", "climate_zone": "subtropical"
    },
    "NC": {
        "name": "North Carolina", "timezone": "America/New_York", "gmt_offset": -5,
        "lat_range": (33.8, 36.6), "lon_range": (-84.3, -75.5),
        "region": "South", "climate_zone": "humid_subtropical"
    },
    "MI": {
        "name": "Michigan", "timezone": "America/Detroit", "gmt_offset": -5,
        "lat_range": (41.7, 48.3), "lon_range": (-90.4, -82.4),
        "region": "Midwest", "climate_zone": "humid_continental"
    },
    "AZ": {
        "name": "Arizona", "timezone": "America/Phoenix", "gmt_offset": -7,
        "lat_range": (31.3, 37.0), "lon_range": (-114.8, -109.0),
        "region": "West", "climate_zone": "desert"
    },
    "WA": {
        "name": "Washington", "timezone": "America/Los_Angeles", "gmt_offset": -8,
        "lat_range": (45.5, 49.0), "lon_range": (-124.7, -116.9),
        "region": "West", "climate_zone": "oceanic"
    },
    "CO": {
        "name": "Colorado", "timezone": "America/Denver", "gmt_offset": -7,
        "lat_range": (36.9, 41.0), "lon_range": (-109.1, -102.0),
        "region": "West", "climate_zone": "semi_arid"
    },
    "NV": {
        "name": "Nevada", "timezone": "America/Los_Angeles", "gmt_offset": -8,
        "lat_range": (35.0, 42.0), "lon_range": (-120.0, -114.0),
        "region": "West", "climate_zone": "desert"
    },
    "MN": {
        "name": "Minnesota", "timezone": "America/Chicago", "gmt_offset": -6,
        "lat_range": (43.5, 49.4), "lon_range": (-97.2, -89.5),
        "region": "Midwest", "climate_zone": "humid_continental"
    },
    "TN": {
        "name": "Tennessee", "timezone": "America/Chicago", "gmt_offset": -6,
        "lat_range": (34.9, 36.7), "lon_range": (-90.3, -81.6),
        "region": "South", "climate_zone": "humid_subtropical"
    },
    "VA": {
        "name": "Virginia", "timezone": "America/New_York", "gmt_offset": -5,
        "lat_range": (36.5, 39.5), "lon_range": (-83.7, -75.2),
        "region": "South", "climate_zone": "humid_subtropical"
    },
    "MA": {
        "name": "Massachusetts", "timezone": "America/New_York", "gmt_offset": -5,
        "lat_range": (41.2, 42.9), "lon_range": (-73.5, -69.9),
        "region": "Northeast", "climate_zone": "humid_continental"
    },
    "MO": {
        "name": "Missouri", "timezone": "America/Chicago", "gmt_offset": -6,
        "lat_range": (35.9, 40.6), "lon_range": (-95.8, -89.1),
        "region": "Midwest", "climate_zone": "humid_continental"
    },
    "WI": {
        "name": "Wisconsin", "timezone": "America/Chicago", "gmt_offset": -6,
        "lat_range": (42.5, 47.0), "lon_range": (-92.9, -86.8),
        "region": "Midwest", "climate_zone": "humid_continental"
    }
}


class AirportDataQualityValidator:
    """Validates airport data quality across 6 dimensions"""

    @staticmethod
    def validate_airport(airport):
        errors = []
        warnings = []

        # COMPLETENESS: Required fields
        required_fields = ['airport_id', 'airport_name', 'iata_code', 'icao_code',
                           'latitude', 'longitude', 'country_iso2', 'timezone']
        for field in required_fields:
            if not airport.get(field):
                errors.append(f"Missing required field: {field}")

        # VALIDITY: Format validation
        if airport.get('iata_code'):
            if len(airport['iata_code']) != 3 or not airport['iata_code'].isalpha():
                errors.append(f"Invalid IATA code format: {airport['iata_code']}")

        if airport.get('icao_code'):
            if len(airport['icao_code']) != 4 or not airport['icao_code'].isalpha():
                errors.append(f"Invalid ICAO code format: {airport['icao_code']}")
            if airport.get('country_iso2') == 'US' and not airport['icao_code'].startswith('K'):
                warnings.append(f"US ICAO code should start with K: {airport['icao_code']}")

        # ACCURACY: Coordinate validation
        try:
            lat = float(airport.get('latitude', 0))
            lon = float(airport.get('longitude', 0))
            if not (-90 <= lat <= 90):
                errors.append(f"Latitude out of range: {lat}")
            if not (-180 <= lon <= 180):
                errors.append(f"Longitude out of range: {lon}")
            if airport.get('country_iso2') == 'US':
                if not (24.0 <= lat <= 50.0):
                    warnings.append(f"Latitude outside continental US range: {lat}")
                if not (-125.0 <= lon <= -66.0):
                    warnings.append(f"Longitude outside continental US range: {lon}")
        except (ValueError, TypeError):
            errors.append("Invalid coordinate format")

        # ACCURACY: Elevation validation
        try:
            elevation = int(airport.get('elevation_ft', 0))
            if elevation < -100 or elevation > 15000:
                warnings.append(f"Unusual elevation: {elevation} ft")
        except (ValueError, TypeError):
            errors.append("Invalid elevation format")

        # CONSISTENCY: State-timezone alignment
        state_code = airport.get('state_code')
        timezone_val = airport.get('timezone')
        if state_code in US_STATES:
            expected_tz = US_STATES[state_code]['timezone']
            if timezone_val != expected_tz:
                warnings.append(
                    f"Timezone mismatch for {state_code}: expected {expected_tz}, got {timezone_val}"
                )

        return errors, warnings


def generate_fake_airport():
    """
    Generate a single fake airport with realistic data quality.
    Includes region and climate_zone for use by weather and route generators.
    """
    state_code = random.choice(list(US_STATES.keys()))
    state_info = US_STATES[state_code]

    lat_min, lat_max = state_info['lat_range']
    lon_min, lon_max = state_info['lon_range']
    latitude = round(random.uniform(lat_min, lat_max), 6)
    longitude = round(random.uniform(lon_min, lon_max), 6)

    # Elevation varies by geography: coastal low, high-altitude interior, flat midwest
    if state_code in ['FL', 'NC', 'VA', 'MA']:
        elevation = random.randint(0, 400)
    elif state_code in ['CA', 'WA', 'NV']:
        elevation = random.randint(0, 1500)
    elif state_code in ['CO']:
        elevation = random.randint(4500, 7000)   # Rocky Mountain airports are high
    elif state_code in ['AZ']:
        elevation = random.randint(1000, 5000)
    elif state_code in ['IL', 'OH', 'PA', 'MI', 'NY', 'MN', 'MO', 'WI', 'TN']:
        elevation = random.randint(200, 1200)
    else:
        elevation = random.randint(300, 2000)

    iata_code = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=3))
    icao_code = 'K' + ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=3))

    city_name = fake.city()
    airport_types = [
        "International Airport", "Regional Airport", "Municipal Airport",
        "County Airport", "Executive Airport"
    ]
    airport_name = f"{city_name} {random.choice(airport_types)}"

    airport = {
        "airport_id": str(uuid.uuid4()),
        "airport_name": airport_name,
        "iata_code": iata_code,
        "icao_code": icao_code,
        "latitude": latitude,
        "longitude": longitude,
        "elevation_ft": elevation,
        "geoname_id": fake.random_int(min=4000000, max=9999999),
        "timezone": state_info['timezone'],
        "gmt_offset": state_info['gmt_offset'],
        "phone_number": fake.phone_number(),
        "country_name": "United States",
        "country_iso2": "US",
        "state_name": state_info['name'],
        "state_code": state_code,
        "city_name": city_name,
        "city_iata_code": ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=3)),
        # Geographic metadata used by route and weather generators
        "region": state_info['region'],
        "climate_zone": state_info['climate_zone'],
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    airport = inject_faults(airport, "airports")
    errors, warnings = AirportDataQualityValidator.validate_airport(airport)
    if errors:
        logging.error(f"Airport validation errors for {airport_name}: {errors}")
    if warnings:
        logging.warning(f"Airport validation warnings for {airport_name}: {warnings}")

    return airport


def generate_airports_data(num_records=40):
    """Generate multiple unique airport records with comprehensive validation."""
    data = []
    seen_iata = set()
    seen_icao = set()
    seen_names = set()

    attempts = 0
    max_attempts = num_records * 5

    while len(data) < num_records and attempts < max_attempts:
        attempts += 1
        airport = generate_fake_airport()

        if (airport['iata_code'] not in seen_iata and
                airport['icao_code'] not in seen_icao and
                airport['airport_name'] not in seen_names):

            seen_iata.add(airport['iata_code'])
            seen_icao.add(airport['icao_code'])
            seen_names.add(airport['airport_name'])
            data.append(airport)

    if len(data) < num_records:
        logging.warning(f"Only generated {len(data)}/{num_records} unique airports after {attempts} attempts")

    total_errors = 0
    total_warnings = 0
    for airport in data:
        errors, warnings = AirportDataQualityValidator.validate_airport(airport)
        total_errors += len(errors)
        total_warnings += len(warnings)

    quality_score = max(0, 1.0 - (total_errors * 0.1 + total_warnings * 0.02))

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
            "region_distribution": {
                r: sum(1 for a in data if a.get('region') == r)
                for r in set(a.get('region') for a in data)
            }
        },
        "data": data
    }


if __name__ == "__main__":
    bucket_name = os.getenv('BUCKET_NAME', 'aviation-data')
    raw_prefix = "raw/airports/"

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

        airports_data = generate_airports_data(num_records=40)
        file_name = f"{raw_prefix}airports.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(airports_data, indent=2).encode('utf-8')
        )

        logging.info(f"Airports data saved to s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {airports_data['metadata']['quality_score']}")
        logging.info(f"Generated {airports_data['pagination']['count']} validated airports")

    except Exception as e:
        logging.error(f"Error generating Airports: {e}")
        exit(1)
