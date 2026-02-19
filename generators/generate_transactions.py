import json
import os
import uuid
import random
import logging
import boto3
from faker import Faker
from datetime import datetime, timezone, timedelta
from fault_injection import inject_faults
from utils import load_json_from_minio

fake = Faker()
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# Services that are purchased pre-flight (check-in, booking) — not in-flight transactions.
# Generating these as in-flight transactions is incorrect.
PRE_FLIGHT_SERVICE_IDS = {
    "SVC012",   # Extra Baggage - 23kg
    "SVC013",   # Overweight Baggage Fee
    "SVC014",   # Lounge Access
    "SVC015",   # Priority Boarding
    "SVC016",   # Fast Track Security
    "SVC017",   # Travel Insurance - Domestic
    "SVC018",   # Travel Insurance - International
    "SVC028",   # Seat Selection - Standard
    "SVC029",   # Seat Selection - Exit Row
}


class TransactionDataQualityValidator:
    """Validates transaction data across 6 dimensions."""

    @staticmethod
    def validate_transaction(txn):
        errors = []
        warnings = []

        required_fields = [
            "transaction_id", "customer_id", "flight_iata",
            "service_id", "quantity", "unit_price_usd",
            "total_price_usd", "transaction_time"
        ]
        for field in required_fields:
            if not txn.get(field):
                errors.append(f"Missing field: {field}")

        try:
            uuid.UUID(txn.get("transaction_id", ""))
        except ValueError:
            errors.append(f"Invalid UUID: {txn.get('transaction_id')}")

        qty = txn.get("quantity", 0)
        unit = txn.get("unit_price_usd", 0)
        total = txn.get("total_price_usd", 0)

        if qty <= 0:
            errors.append(f"Non-positive quantity: {qty}")
        if unit < 0:
            errors.append(f"Negative unit price: {unit}")
        if abs(total - qty * unit) > 0.01:
            errors.append(f"Total mismatch: {total} != {qty} * {unit}")

        try:
            txn_time = datetime.fromisoformat(txn["transaction_time"].replace("Z", "+00:00"))
            dep_time = datetime.fromisoformat(txn["departure_scheduled"].replace("Z", "+00:00"))
            arr_time = datetime.fromisoformat(txn["arrival_scheduled"].replace("Z", "+00:00"))

            # In-flight transactions must occur between departure and arrival
            if not (dep_time <= txn_time <= arr_time + timedelta(minutes=30)):
                warnings.append(
                    f"Transaction time {txn_time.isoformat()} outside flight window "
                    f"({dep_time.isoformat()} – {arr_time.isoformat()})"
                )
        except (KeyError, ValueError) as e:
            errors.append(f"Invalid timestamp: {e}")

        return errors, warnings


def get_inflight_services(services):
    """
    Return only services appropriate for in-flight purchase:
    - Excludes pre-flight services (baggage, boarding, seats, insurance, lounge)
    - Excludes zero-price services (they don't generate revenue transactions)
    """
    return [
        s for s in services
        if s.get("service_id") not in PRE_FLIGHT_SERVICE_IDS
        and float(s.get("base_price_usd", 0)) > 0
    ]


def weight_services_by_flight_duration(services, flight_hours):
    """
    Adjust service weights based on flight duration.
    Long-haul flights see more WiFi, meals, and premium purchases.
    Short-haul flights see mostly beverages and snacks.
    """
    weights = []
    for s in services:
        cat = s.get("category", "")
        name = s.get("service_name", "").lower()
        w = 1.0

        if flight_hours < 2:
            # Short-haul: beverages dominate
            if "beverage" in name:
                w = 4.0
            elif "meal" in name:
                w = 1.5
            elif "wifi" in name or "upgrade" in cat.lower():
                w = 0.3
        elif flight_hours < 5:
            if "meal" in name or "beverage" in name:
                w = 3.0
            elif "wifi" in name:
                w = 2.0
        else:
            # Long-haul: everything sells
            if "meal" in name:
                w = 3.0
            elif "wifi" in name:
                w = 3.0
            elif "premium" in cat.lower() or "upgrade" in name:
                w = 2.0
            elif "duty free" in name.lower():
                w = 2.0

        weights.append(w)

    return weights


def place_transaction_in_flight(dep_time, arr_time):
    """
    Place a transaction randomly within the flight window.
    Transactions cluster around meal times (first 30 min and last 30 min of flight).
    """
    flight_seconds = (arr_time - dep_time).total_seconds()
    if flight_seconds <= 0:
        return dep_time

    r = random.random()
    if r < 0.25:
        # Boarding / early-flight phase (first 20%)
        offset = random.uniform(0, 0.2) * flight_seconds
    elif r < 0.75:
        # Mid-flight
        offset = random.uniform(0.2, 0.8) * flight_seconds
    else:
        # Pre-descent phase (last 20%)
        offset = random.uniform(0.8, 0.97) * flight_seconds

    return dep_time + timedelta(seconds=offset)


def generate_transactions_for_flight(flight, services, num_transactions=5):
    """
    Generate in-flight purchase transactions for a single flight.
    - Customer names generated fresh with Faker (not a fixed pool)
    - Services filtered to in-flight only
    - Transaction times placed within the flight window
    - Only services with positive prices are included
    """
    flight_status = flight.get("flight_status", "scheduled")

    # No in-flight transactions for cancelled flights
    if flight_status == "cancelled":
        return []

    dep_str = flight["departure"]["scheduled"]
    arr_str = flight["arrival"]["scheduled"]
    flight_iata = flight["flight"]["iata"]
    airline_iata = flight["airline"]["iata"]

    try:
        dep_time = datetime.fromisoformat(dep_str.replace("Z", "+00:00"))
        arr_time = datetime.fromisoformat(arr_str.replace("Z", "+00:00"))
    except ValueError:
        logging.warning(f"Invalid flight times for {flight_iata}")
        return []

    flight_hours = (arr_time - dep_time).total_seconds() / 3600
    inflight_svcs = get_inflight_services(services)
    if not inflight_svcs:
        return []

    weights = weight_services_by_flight_duration(inflight_svcs, flight_hours)

    transactions = []
    for _ in range(num_transactions):
        service = random.choices(inflight_svcs, weights=weights, k=1)[0]

        base_price = float(service.get("base_price_usd", 0))
        if base_price <= 0:
            continue

        # Small price variation: ±10% of base to simulate currency conversion / promotions
        unit_price = round(base_price * random.uniform(0.90, 1.10), 2)
        quantity = random.choices([1, 2, 3], weights=[80, 15, 5])[0]
        total_price = round(unit_price * quantity, 2)

        txn_time = place_transaction_in_flight(dep_time, arr_time)

        # Use Faker for customer names — avoids the repeated 15-name pool
        customer_id = str(uuid.uuid4())
        customer_name = fake.name()

        txn = {
            "transaction_id": str(uuid.uuid4()),
            "customer_id": customer_id,
            "customer_name": customer_name,
            "flight_iata": flight_iata,
            "airline_iata": airline_iata,
            "service_id": service["service_id"],
            "service_name": service["service_name"],
            "service_category": service.get("category", ""),
            "quantity": quantity,
            "unit_price_usd": unit_price,
            "total_price_usd": total_price,
            "currency": "USD",
            "transaction_time": txn_time.isoformat(),
            "departure_scheduled": dep_str,
            "arrival_scheduled": arr_str,
            "flight_date": flight.get("flight_date", ""),
            "payment_method": random.choice(["credit_card", "debit_card", "miles"]),
            "created_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0"
        }

        txn = inject_faults(txn, "transactions")
        errors, warnings = TransactionDataQualityValidator.validate_transaction(txn)
        if errors:
            logging.warning(f"Transaction errors: {errors}")
            continue
        if warnings:
            logging.debug(f"Transaction warnings: {warnings}")

        transactions.append(txn)

    return transactions


def generate_transactions_data(flights, services, transactions_per_flight=5):
    """Generate transactions for all provided flights."""
    all_transactions = []
    validation_errors = 0
    validation_warnings = 0

    for flight in flights:
        txns = generate_transactions_for_flight(flight, services, transactions_per_flight)
        all_transactions.extend(txns)

    for txn in all_transactions:
        errors, warnings = TransactionDataQualityValidator.validate_transaction(txn)
        validation_errors += len(errors)
        validation_warnings += len(warnings)

    quality_score = max(0, 1.0 - (validation_errors * 0.1 + validation_warnings * 0.02))

    category_revenue = {}
    for t in all_transactions:
        cat = t.get("service_category", "Unknown")
        category_revenue[cat] = round(
            category_revenue.get(cat, 0) + t["total_price_usd"], 2
        )

    return {
        "pagination": {
            "limit": len(all_transactions),
            "offset": 0,
            "count": len(all_transactions),
            "total": len(all_transactions)
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": round(quality_score, 3),
            "validation_errors": validation_errors,
            "validation_warnings": validation_warnings,
            "total_revenue_usd": round(sum(t["total_price_usd"] for t in all_transactions), 2),
            "revenue_by_category": category_revenue,
            "unique_customers": len(set(t["customer_id"] for t in all_transactions)),
            "flights_with_transactions": len(set(t["flight_iata"] for t in all_transactions))
        },
        "data": all_transactions
    }


if __name__ == "__main__":
    bucket_name = os.getenv("BUCKET_NAME", "aviation-data")
    flights_prefix = "raw/flights/"
    services_prefix = "raw/services/"
    transactions_prefix = "raw/transactions/"

    minio_client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password")
    )

    try:
        flights = load_json_from_minio(minio_client, bucket_name, flights_prefix)
        services = load_json_from_minio(minio_client, bucket_name, services_prefix)

        if not flights:
            raise ValueError("No flights data available")
        if not services:
            raise ValueError("No services data available")

        txns_data = generate_transactions_data(flights, services, transactions_per_flight=5)

        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        file_name = f"{transactions_prefix}transactions_{timestamp}.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(txns_data).encode("utf-8")
        )

        logging.info(f"Transactions saved: s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {txns_data['metadata']['quality_score']}")
        logging.info(
            f"Generated {txns_data['pagination']['count']} transactions, "
            f"Total revenue: ${txns_data['metadata']['total_revenue_usd']:,.2f}, "
            f"Unique customers: {txns_data['metadata']['unique_customers']}"
        )

    except Exception as e:
        logging.error(f"Error generating transactions: {e}")
        exit(1)
