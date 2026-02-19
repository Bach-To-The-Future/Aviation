import json
import os
import uuid
import random
import logging
import boto3
from datetime import datetime, timezone
from fault_injection import inject_faults
from utils import load_json_from_minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# ---------------------------------------------------------------------------
# Fuel burn rates in kg per km, based on published aircraft performance data.
# These are cruising averages; actual burn varies with load, altitude, and wind.
# ---------------------------------------------------------------------------
FUEL_BURN_KG_PER_KM = {
    # Narrowbody
    "A319": 4.8,  "A320": 5.0,  "A321": 5.4,
    "B737": 5.5,  "B738": 5.7,  "B739": 6.0,
    "E175": 3.5,  "E190": 4.0,
    "CRJ":  2.8,  "CR9":  3.2,
    "DH8":  2.5,
    # Widebody
    "A332": 9.0,  "A333": 9.5,  "A359": 8.8,
    "B777": 11.0, "B772": 10.5, "B773": 12.0,
    "B747": 14.0, "B748": 14.5,
    "A380": 17.0, "A388": 17.0,
    "B787": 8.0,  "B788": 7.8,  "B789": 8.5,
    "DEFAULT": 6.0,
}

# Taxi fuel consumption (kg/minute at idle thrust), varies by aircraft size
TAXI_FUEL_KG_PER_MIN = {
    "narrowbody": 8.0,
    "widebody": 16.0,
}

# ---------------------------------------------------------------------------
# Airport fuel pricing (USD per US gallon of Jet-A).
# Hub airports benefit from fuel-farm contracts and high volume throughput.
# Regional/spoke airports pay a premium due to lower volume.
# Jet-A density ≈ 0.804 kg/litre → 3.044 kg/US gallon.
# ---------------------------------------------------------------------------
HUB_FUEL_PRICE_USD_PER_GAL = (2.80, 3.50)
SPOKE_FUEL_PRICE_USD_PER_GAL = (3.10, 4.20)

# US domestic fuel tax (approximate, per gallon)
FUEL_TAX_USD_PER_GAL = 0.044

# Jet-A fuel density: kg per US gallon
JET_A_KG_PER_GALLON = 3.044

# FAA 14 CFR § 121.645 fuel reserves
# Domestic: 45 minutes at normal cruise consumption
# International: 10% of trip fuel (Jeppesen reserve) + 30 min alternate fuel
DOMESTIC_RESERVE_MINUTES = 45
INTERNATIONAL_RESERVE_PCT = 0.10

# Major hub airports (IATA codes) — receive preferential fuel pricing
HUB_AIRPORTS = {
    "ATL", "ORD", "DFW", "DEN", "LAX", "JFK", "LGA", "SFO",
    "SEA", "MCO", "MIA", "BOS", "IAH", "PHX", "CLT", "EWR",
    "MSP", "DTW", "PHL", "LAS",
}

# Altitude/wind correction factors for actual vs planned burn
# - Favorable tailwinds: 0.90-0.98× planned
# - Headwinds or ATC re-routes: 1.02-1.12× planned
BURN_VARIATION_RANGE = (0.88, 1.14)


class FuelLogDataQualityValidator:
    """Validates fuel log records for physical and operational plausibility."""

    @staticmethod
    def validate_fuel_log(record):
        errors = []
        warnings = []

        required_fields = [
            "fuel_log_id", "flight_iata", "flight_date",
            "registration_number", "departure_iata", "arrival_iata",
            "planned_fuel_kg", "actual_fuel_kg", "fuel_cost_usd",
        ]
        for field in required_fields:
            if not record.get(field):
                errors.append(f"Missing field: {field}")

        try:
            uuid.UUID(record.get("fuel_log_id", ""))
        except ValueError:
            errors.append(f"Invalid UUID: {record.get('fuel_log_id')}")

        planned = record.get("planned_fuel_kg", 0)
        actual = record.get("actual_fuel_kg", 0)
        if planned <= 0:
            errors.append(f"Non-positive planned fuel: {planned}")
        if actual <= 0:
            errors.append(f"Non-positive actual fuel: {actual}")

        distance = record.get("distance_km", 0)
        if distance <= 0:
            errors.append(f"Non-positive distance: {distance}")

        # Burn rate sanity check: should be between 1.5 and 25 kg/km
        if distance > 0 and actual > 0:
            burn_rate = actual / distance
            if not (1.5 <= burn_rate <= 25):
                warnings.append(f"Unusual burn rate: {burn_rate:.2f} kg/km")

        # Reserve fuel should be at least 5% of trip fuel (sanity floor)
        reserve = record.get("reserve_fuel_kg", 0)
        if planned > 0 and reserve < planned * 0.03:
            warnings.append(f"Reserve fuel very low: {reserve:.0f} kg "
                            f"vs trip fuel {planned:.0f} kg")

        return errors, warnings


def _aircraft_size_class(aircraft_type):
    """Classify aircraft as narrowbody or widebody for taxi fuel estimation."""
    widebody_prefixes = {"A33", "A35", "A38", "B77", "B74", "B78", "B79"}
    for prefix in widebody_prefixes:
        if aircraft_type.startswith(prefix):
            return "widebody"
    return "narrowbody"


def _fuel_price_for_airport(airport_iata):
    """Return a fuel price (USD/gal) based on whether airport is a hub or spoke."""
    if airport_iata in HUB_AIRPORTS:
        lo, hi = HUB_FUEL_PRICE_USD_PER_GAL
    else:
        lo, hi = SPOKE_FUEL_PRICE_USD_PER_GAL
    return round(random.uniform(lo, hi), 3)


def _is_international(dep_iata, arr_iata):
    """
    Simple heuristic: treat as international if both airports are outside the
    US hub set. In a real system this would check country codes.
    """
    all_airports = {dep_iata, arr_iata}
    # If neither airport is in the US hub list, assume international routing
    return len(all_airports & HUB_AIRPORTS) == 0


def generate_fuel_log_for_flight(flight):
    """
    Generate a single fuel log record for a flight.

    Key calculations:
    - Trip fuel = burn_rate × distance × load_variation
    - Reserve fuel = 45 min at cruise burn (domestic) or 10% trip (international)
    - Taxi fuel = taxi_time × taxi_burn_rate
    - Uplift (total loaded) = trip + reserve + taxi + contingency (3-5%)
    - Actual burn derived from uplift minus landing fuel
    - Cost = uplift gallons × price per gallon (dep airport)
    """
    flight_iata = flight["flight"]["iata"]
    airline_iata = flight["airline"]["iata"]
    flight_date = flight.get("flight_date", "")
    distance_km = float(flight.get("route", {}).get("distance_km", 800))
    flight_hours = float(flight.get("route", {}).get("estimated_duration_hours", 1.5))
    aircraft_type = flight.get("aircraft", {}).get("iata", "DEFAULT")
    registration = flight.get("aircraft", {}).get("registration", "N-UNKNOWN")
    dep_iata = flight["departure"]["iata"]
    arr_iata = flight["arrival"]["iata"]

    burn_rate_nominal = FUEL_BURN_KG_PER_KM.get(aircraft_type, FUEL_BURN_KG_PER_KM["DEFAULT"])

    # Planned burn based on nominal rate and distance
    planned_trip_fuel = round(burn_rate_nominal * distance_km, 1)

    # FAA reserve calculation
    international = _is_international(dep_iata, arr_iata)
    if international:
        reserve_fuel = round(planned_trip_fuel * INTERNATIONAL_RESERVE_PCT +
                             (burn_rate_nominal * (burn_rate_nominal * 0.5) * 30 / 60), 1)
    else:
        # 45 min at cruise burn rate (convert flight_hours burn to per-minute)
        cruise_burn_per_min = planned_trip_fuel / max(1, flight_hours * 60)
        reserve_fuel = round(cruise_burn_per_min * DOMESTIC_RESERVE_MINUTES, 1)

    # Taxi fuel: average 15-25 min taxi each end
    size_class = _aircraft_size_class(aircraft_type)
    taxi_rate = TAXI_FUEL_KG_PER_MIN[size_class]
    taxi_minutes = random.uniform(12, 28)
    taxi_fuel = round(taxi_rate * taxi_minutes * 2, 1)  # dep + arr taxi

    # Contingency fuel (3-5% of trip)
    contingency_fuel = round(planned_trip_fuel * random.uniform(0.03, 0.05), 1)

    # Total uplift (fuel loaded at departure)
    uplift_fuel = round(planned_trip_fuel + reserve_fuel + taxi_fuel + contingency_fuel, 1)

    # Actual trip burn: varies with wind, load, ATC routing
    burn_variation = random.uniform(*BURN_VARIATION_RANGE)
    actual_trip_fuel = round(planned_trip_fuel * burn_variation, 1)

    # Actual burn rate (kg/km)
    actual_burn_rate = round(actual_trip_fuel / max(1, distance_km), 4)

    # Fuel remaining on landing (uplift minus actual burn and taxi)
    landing_fuel = round(uplift_fuel - actual_trip_fuel - taxi_fuel, 1)
    landing_fuel = max(reserve_fuel * 0.5, landing_fuel)  # never below half reserve

    # Fuel efficiency in liters per 100 km (for cross-aircraft comparison)
    # Jet-A density ≈ 0.804 kg/litre
    liters_burned = actual_trip_fuel / 0.804
    fuel_efficiency_l_per_100km = round((liters_burned / max(1, distance_km)) * 100, 2)

    # Cost calculation (departure airport fuel price)
    fuel_price_per_gal = _fuel_price_for_airport(dep_iata)
    uplift_gallons = round(uplift_fuel / JET_A_KG_PER_GALLON, 1)
    fuel_cost = round(uplift_gallons * (fuel_price_per_gal + FUEL_TAX_USD_PER_GAL), 2)

    # Efficiency delta: positive means more efficient than planned
    efficiency_delta_pct = round(((planned_trip_fuel - actual_trip_fuel) / planned_trip_fuel) * 100, 2)

    return {
        "fuel_log_id": str(uuid.uuid4()),
        "flight_iata": flight_iata,
        "flight_date": flight_date,
        "registration_number": registration,
        "airline_iata": airline_iata,
        "departure_iata": dep_iata,
        "arrival_iata": arr_iata,
        "departure_airport_type": "hub" if dep_iata in HUB_AIRPORTS else "spoke",
        "distance_km": distance_km,
        "flight_duration_hours": round(flight_hours, 2),
        "aircraft_type": aircraft_type,
        "fuel_type": "Jet-A",
        "planned_trip_fuel_kg": planned_trip_fuel,
        "actual_trip_fuel_kg": actual_trip_fuel,
        "reserve_fuel_kg": reserve_fuel,
        "taxi_fuel_kg": round(taxi_fuel, 1),
        "contingency_fuel_kg": contingency_fuel,
        "uplift_fuel_kg": uplift_fuel,
        "landing_fuel_kg": round(landing_fuel, 1),
        "fuel_burn_rate_kg_per_km": actual_burn_rate,
        "nominal_burn_rate_kg_per_km": burn_rate_nominal,
        "fuel_efficiency_l_per_100km": fuel_efficiency_l_per_100km,
        "burn_variation_pct": round(burn_variation * 100 - 100, 2),
        "efficiency_vs_plan_pct": efficiency_delta_pct,
        "is_international": international,
        "fuel_price_usd_per_gal": fuel_price_per_gal,
        "uplift_gallons": uplift_gallons,
        "fuel_cost_usd": fuel_cost,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "data_quality_version": "2.0",
    }


def generate_fuel_logs_data(flights):
    """
    Generate fuel log records for all provided flights.
    Cancelled flights are skipped (no fuel is consumed).
    """
    all_logs = []
    validation_errors = 0
    validation_warnings = 0
    skipped_cancelled = 0

    for flight in flights:
        if flight.get("flight_status") == "cancelled":
            skipped_cancelled += 1
            continue

        log = generate_fuel_log_for_flight(flight)
        log = inject_faults(log, "fuel_logs")
        errors, warnings = FuelLogDataQualityValidator.validate_fuel_log(log)
        if errors:
            validation_errors += len(errors)
            logging.warning(f"Fuel log validation errors for {log.get('fuel_log_id')}: {errors}")
            continue
        if warnings:
            validation_warnings += len(warnings)
        all_logs.append(log)

    quality_score = round(max(0, 1.0 - (validation_errors * 0.1 + validation_warnings * 0.02)), 3)

    total_cost = sum(r["fuel_cost_usd"] for r in all_logs)
    total_uplift = sum(r["uplift_fuel_kg"] for r in all_logs)
    total_actual = sum(r["actual_trip_fuel_kg"] for r in all_logs)
    avg_efficiency = (
        round(sum(r["fuel_efficiency_l_per_100km"] for r in all_logs) / len(all_logs), 2)
        if all_logs else 0
    )

    hub_count = sum(1 for r in all_logs if r["departure_airport_type"] == "hub")
    intl_count = sum(1 for r in all_logs if r["is_international"])

    return {
        "pagination": {
            "limit": len(all_logs),
            "offset": 0,
            "count": len(all_logs),
            "total": len(all_logs),
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": quality_score,
            "validation_errors": validation_errors,
            "validation_warnings": validation_warnings,
            "total_fuel_cost_usd": round(total_cost, 2),
            "total_uplift_fuel_kg": round(total_uplift, 1),
            "total_actual_burn_kg": round(total_actual, 1),
            "avg_fuel_efficiency_l_per_100km": avg_efficiency,
            "hub_departure_count": hub_count,
            "international_flight_count": intl_count,
            "cancelled_skipped": skipped_cancelled,
            "unique_aircraft": len(set(r["registration_number"] for r in all_logs)),
        },
        "data": all_logs,
    }


if __name__ == "__main__":
    bucket_name = os.getenv("BUCKET_NAME", "aviation-data")
    flights_prefix = "raw/flights/"
    fuel_logs_prefix = "raw/fuel_logs/"

    minio_client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password"),
    )

    try:
        flights = load_json_from_minio(minio_client, bucket_name, flights_prefix)

        if not flights:
            raise ValueError("No flights data available")

        fuel_logs_data = generate_fuel_logs_data(flights)

        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        file_name = f"{fuel_logs_prefix}fuel_logs_{timestamp}.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(fuel_logs_data).encode("utf-8"),
        )

        logging.info(f"Fuel logs saved: s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {fuel_logs_data['metadata']['quality_score']}")
        logging.info(
            f"Generated {fuel_logs_data['pagination']['count']} fuel logs, "
            f"Total cost: ${fuel_logs_data['metadata']['total_fuel_cost_usd']:,.2f}, "
            f"Total uplift: {fuel_logs_data['metadata']['total_uplift_fuel_kg']:,.0f} kg"
        )
        logging.info(
            f"Avg efficiency: {fuel_logs_data['metadata']['avg_fuel_efficiency_l_per_100km']} "
            f"L/100km, International: {fuel_logs_data['metadata']['international_flight_count']}"
        )

    except Exception as e:
        logging.error(f"Error generating fuel logs: {e}")
        exit(1)
