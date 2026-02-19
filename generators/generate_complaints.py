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

# Issue types with severity distributions, refund likelihood, and relevant triggers
ISSUE_TYPES = {
    "Flight Delay":         {"severities": ["Minor","Moderate","Severe"],  "weights": [55,35,10], "refund_prob": 0.25, "trigger": "delay"},
    "Flight Cancellation":  {"severities": ["Severe"],                     "weights": [100],      "refund_prob": 0.85, "trigger": "cancelled"},
    "Lost Luggage":         {"severities": ["Moderate","Severe"],           "weights": [60,40],    "refund_prob": 0.65, "trigger": None},
    "Damaged Luggage":      {"severities": ["Minor","Moderate"],            "weights": [55,45],    "refund_prob": 0.50, "trigger": None},
    "Poor Service":         {"severities": ["Minor","Moderate"],            "weights": [65,35],    "refund_prob": 0.15, "trigger": None},
    "Food Quality":         {"severities": ["Minor","Moderate"],            "weights": [70,30],    "refund_prob": 0.20, "trigger": "transaction"},
    "Overcharging":         {"severities": ["Minor","Moderate","Severe"],   "weights": [40,45,15], "refund_prob": 0.75, "trigger": "transaction"},
    "Seat Issue":           {"severities": ["Minor","Moderate"],            "weights": [60,40],    "refund_prob": 0.30, "trigger": None},
    "WiFi Not Working":     {"severities": ["Minor","Moderate"],            "weights": [70,30],    "refund_prob": 0.55, "trigger": "transaction"},
    "Boarding Issue":       {"severities": ["Minor","Moderate"],            "weights": [65,35],    "refund_prob": 0.10, "trigger": None},
}

COMPLAINT_CHANNELS = ["Online Portal", "Email", "Phone", "Airport Counter", "Mobile App"]


class ComplaintDataQualityValidator:
    """Validates complaint data across 6 dimensions."""

    @staticmethod
    def validate_complaint(complaint):
        errors = []
        warnings = []

        required_fields = [
            "complaint_id", "customer_id", "flight_iata", "flight_date",
            "issue_type", "severity", "complaint_time", "status"
        ]
        for field in required_fields:
            if not complaint.get(field):
                errors.append(f"Missing field: {field}")

        try:
            uuid.UUID(complaint.get("complaint_id", ""))
        except ValueError:
            errors.append(f"Invalid complaint UUID: {complaint.get('complaint_id')}")

        valid_severities = ["Minor", "Moderate", "Severe"]
        if complaint.get("severity") not in valid_severities:
            errors.append(f"Invalid severity: {complaint.get('severity')}")

        valid_statuses = ["Open", "Under Review", "Resolved", "Closed", "Escalated"]
        if complaint.get("status") not in valid_statuses:
            errors.append(f"Invalid status: {complaint.get('status')}")

        comp_time_str = complaint.get("complaint_time")
        flight_date_str = complaint.get("flight_date")
        if comp_time_str and flight_date_str:
            try:
                comp_time = datetime.fromisoformat(comp_time_str.replace("Z", "+00:00"))
                flight_date = datetime.fromisoformat(flight_date_str + "T00:00:00+00:00")
                if comp_time < flight_date:
                    errors.append("Complaint time before flight date")
                days_after = (comp_time - flight_date).days
                if days_after > 90:
                    warnings.append(f"Complaint filed {days_after} days after flight")
            except ValueError as e:
                errors.append(f"Invalid date format: {e}")

        return errors, warnings


def complaints_for_flight(flight):
    """
    Determine the number of complaints a flight generates.
    Based on realistic industry rates (~0.5% of ~150 avg passengers per flight).

    Cancelled flights receive more complaints. Severely delayed flights receive
    a few more. Most normal flights receive 0-1 complaints.
    """
    status = flight.get("flight_status", "scheduled")
    dep_delay = flight.get("departure", {}).get("delay", 0) or 0

    if status == "cancelled":
        # ~5% of 150 passengers complain about cancellation = 7-8 complaints
        return random.randint(5, 9)
    elif dep_delay > 180:
        return random.randint(2, 4)
    elif dep_delay > 60:
        return random.randint(1, 3)
    elif dep_delay > 15:
        return random.choices([0, 1, 2], weights=[50, 40, 10])[0]
    else:
        # ~0.5% of 150 passengers = ~0.75 expected complaints per flight
        return random.choices([0, 1, 2], weights=[65, 30, 5])[0]


def select_issue_type(flight, transactions):
    """
    Select a realistic issue type weighted by flight conditions.
    - Cancelled flights always trigger cancellation complaints
    - Delayed flights are more likely to trigger delay complaints
    - Transactions open up food/wifi/overcharging complaint types
    """
    status = flight.get("flight_status", "scheduled")
    dep_delay = flight.get("departure", {}).get("delay", 0) or 0
    has_transactions = bool(transactions)

    candidates = list(ISSUE_TYPES.keys())
    weights = []

    for issue in candidates:
        spec = ISSUE_TYPES[issue]
        trigger = spec.get("trigger")
        w = 1.0

        if status == "cancelled" and issue == "Flight Cancellation":
            w = 20.0
        elif dep_delay > 60 and issue == "Flight Delay":
            w = 10.0
        elif dep_delay > 0 and issue == "Flight Delay":
            w = 4.0
        elif trigger == "transaction" and has_transactions:
            w = 2.5
        elif trigger == "transaction" and not has_transactions:
            w = 0.2   # Can still happen (e.g., pre-booked meals)
        elif trigger == "cancelled" and status != "cancelled":
            w = 0.05  # Very unlikely to file a cancellation complaint if flight wasn't cancelled

        weights.append(w)

    return random.choices(candidates, weights=weights)[0]


def determine_status_from_age(hours_since_complaint):
    """
    Map complaint age to a realistic status.
    - Fresh complaints are Open
    - Older ones progress through the workflow
    - Very old ones are Closed or Resolved
    Status is only derived from past complaints; future complaints stay Open.
    """
    if hours_since_complaint < 0:
        # Complaint is for a future or active flight — always Open
        return "Open"
    elif hours_since_complaint < 2:
        return "Open"
    elif hours_since_complaint < 24:
        return random.choices(
            ["Open", "Under Review"],
            weights=[60, 40]
        )[0]
    elif hours_since_complaint < 72:
        return random.choices(
            ["Under Review", "Resolved", "Open"],
            weights=[50, 30, 20]
        )[0]
    elif hours_since_complaint < 168:   # 1 week
        return random.choices(
            ["Resolved", "Closed", "Under Review", "Escalated"],
            weights=[40, 30, 20, 10]
        )[0]
    else:
        return random.choices(
            ["Closed", "Resolved", "Escalated"],
            weights=[55, 35, 10]
        )[0]


def generate_complaint(flight, transactions=None):
    """
    Generate a single realistic complaint record.
    - Issue type weighted by flight conditions (delay, cancellation, transactions)
    - Complaint filed 1 hour – 7 days after the flight's arrival
    - Status derived correctly from complaint age (no negative-hours bug)
    - Refund flag correlated with issue type and severity
    """
    if transactions is None:
        transactions = []

    arr_str = flight["arrival"].get("actual") or flight["arrival"]["scheduled"]
    try:
        arr_time = datetime.fromisoformat(arr_str.replace("Z", "+00:00"))
    except ValueError:
        arr_time = datetime.now(timezone.utc)

    # Complaints are filed 1 hour to 7 days after arrival
    hours_after = random.uniform(1, 7 * 24)
    complaint_time = arr_time + timedelta(hours=hours_after)

    issue_type = select_issue_type(flight, transactions)
    issue_spec = ISSUE_TYPES[issue_type]

    severity = random.choices(
        issue_spec["severities"],
        weights=issue_spec["weights"]
    )[0]

    refund_requested = random.random() < issue_spec["refund_prob"]
    refund_amount = None
    if refund_requested and severity != "Minor":
        refund_amount = round(random.uniform(20, 500), 2)

    # Link to a transaction if the issue is transaction-related
    linked_txn_id = None
    if issue_spec.get("trigger") == "transaction" and transactions:
        linked_txn_id = random.choice(transactions).get("transaction_id")
        customer_id = random.choice(transactions).get("customer_id", str(uuid.uuid4()))
        customer_name = random.choice(transactions).get("customer_name", fake.name())
    else:
        customer_id = str(uuid.uuid4())
        customer_name = fake.name()

    now = datetime.now(timezone.utc)
    hours_since_complaint = (now - complaint_time).total_seconds() / 3600
    status = determine_status_from_age(hours_since_complaint)

    # Response time: only set for complaints that have progressed past Open
    response_time = None
    if status not in ("Open",) and hours_since_complaint > 0:
        response_hours = random.uniform(1, min(hours_since_complaint, 72))
        response_time = (complaint_time + timedelta(hours=response_hours)).isoformat()

    return {
        "complaint_id": str(uuid.uuid4()),
        "customer_id": customer_id,
        "customer_name": customer_name,
        "flight_iata": flight["flight"]["iata"],
        "flight_date": flight["flight_date"],
        "airline_iata": flight["airline"]["iata"],
        "issue_type": issue_type,
        "severity": severity,
        "description": fake.sentence(nb_words=12),
        "complaint_time": complaint_time.isoformat(),
        "complaint_channel": random.choice(COMPLAINT_CHANNELS),
        "status": status,
        "response_time": response_time,
        "refund_requested": refund_requested,
        "refund_amount_usd": refund_amount,
        "linked_transaction_id": linked_txn_id,
        "flight_status_at_time": flight.get("flight_status"),
        "departure_delay_min": flight.get("departure", {}).get("delay", 0),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "data_quality_version": "2.0"
    }


def generate_complaints_data(flights, transactions_data=None):
    """
    Generate complaints across all flights.
    - Realistic complaint counts per flight (0-9 depending on delay/cancellation)
    - Transaction data linked for food/wifi/overcharging issue types
    - Status derived from complaint age, never incorrectly set for future flights
    """
    # Build transaction index: flight_iata -> [txn, ...]
    txn_index = {}
    if transactions_data:
        for txn in transactions_data:
            fi = txn.get("flight_iata", "")
            txn_index.setdefault(fi, []).append(txn)

    all_complaints = []
    validation_errors = 0
    validation_warnings = 0

    for flight in flights:
        flight_iata = flight["flight"]["iata"]
        flight_txns = txn_index.get(flight_iata, [])
        n = complaints_for_flight(flight)

        for _ in range(n):
            complaint = generate_complaint(flight, flight_txns)
            complaint = inject_faults(complaint, "complaints")
            errors, warnings = ComplaintDataQualityValidator.validate_complaint(complaint)
            if errors:
                validation_errors += len(errors)
                logging.warning(f"Complaint validation errors: {errors}")
                continue
            if warnings:
                validation_warnings += len(warnings)
            all_complaints.append(complaint)

    quality_score = max(0, 1.0 - (validation_errors * 0.1 + validation_warnings * 0.02))

    issue_counts, severity_counts, status_counts = {}, {}, {}
    total_refund = 0.0
    for c in all_complaints:
        issue_counts[c["issue_type"]] = issue_counts.get(c["issue_type"], 0) + 1
        severity_counts[c["severity"]] = severity_counts.get(c["severity"], 0) + 1
        status_counts[c["status"]] = status_counts.get(c["status"], 0) + 1
        if c.get("refund_amount_usd"):
            total_refund += c["refund_amount_usd"]

    return {
        "pagination": {
            "limit": len(all_complaints),
            "offset": 0,
            "count": len(all_complaints),
            "total": len(all_complaints)
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": round(quality_score, 3),
            "validation_errors": validation_errors,
            "validation_warnings": validation_warnings,
            "issue_distribution": issue_counts,
            "severity_distribution": severity_counts,
            "status_distribution": status_counts,
            "refund_requests": sum(1 for c in all_complaints if c["refund_requested"]),
            "total_refund_exposure_usd": round(total_refund, 2),
            "linked_to_transaction": sum(
                1 for c in all_complaints if c.get("linked_transaction_id")
            )
        },
        "data": all_complaints
    }


if __name__ == "__main__":
    bucket_name = os.getenv("BUCKET_NAME", "aviation-data")
    flights_prefix = "raw/flights/"
    transactions_prefix = "raw/transactions/"
    complaints_prefix = "raw/complaints/"

    minio_client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password")
    )

    try:
        flights = load_json_from_minio(minio_client, bucket_name, flights_prefix)
        transactions = load_json_from_minio(minio_client, bucket_name, transactions_prefix)

        if not flights:
            raise ValueError("No flights data available")

        complaints_data = generate_complaints_data(flights, transactions)

        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        file_name = f"{complaints_prefix}complaints_{timestamp}.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(complaints_data).encode("utf-8")
        )

        logging.info(f"Complaints saved: s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {complaints_data['metadata']['quality_score']}")
        logging.info(
            f"Generated {complaints_data['pagination']['count']} complaints, "
            f"Refund exposure: ${complaints_data['metadata']['total_refund_exposure_usd']:,.2f}"
        )
        logging.info(f"Issue distribution: {complaints_data['metadata']['issue_distribution']}")

    except Exception as e:
        logging.error(f"Error generating complaints: {e}")
        exit(1)
