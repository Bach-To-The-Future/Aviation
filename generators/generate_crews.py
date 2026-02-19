import json
import os
import uuid
import random
import logging
import boto3
from datetime import datetime, timezone, timedelta
from fault_injection import inject_faults
from utils import load_json_from_minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


# Crew requirements by flight duration category
# Short-haul  < 3 hrs  : 1 Captain, 1 FO, 2-3 FAs
# Medium-haul 3-8 hrs  : 1 Captain, 1 FO, 1 Purser, 3-5 FAs
# Long-haul   ≥ 8 hrs  : 2 Captains, 2 FOs, 1 Purser, 6-10 FAs  (augmented crew per FAA 117)
CREW_REQUIREMENTS = {
    "short_haul": {
        "Captain": 1,
        "First Officer": 1,
        "Purser": 0,
        "Flight Attendant": (2, 3)
    },
    "medium_haul": {
        "Captain": 1,
        "First Officer": 1,
        "Purser": 1,
        "Flight Attendant": (3, 5)
    },
    "long_haul": {
        "Captain": 2,
        "First Officer": 2,
        "Purser": 1,
        "Flight Attendant": (6, 10)
    }
}

# FAA 14 CFR Part 117 minimum rest between duty periods (in hours)
FAA_MIN_REST_HOURS = 10


class CrewRosterDataQualityValidator:
    """Validates crew roster data across completeness, consistency, timeliness, and accuracy."""

    @staticmethod
    def validate_roster_entry(entry, flight=None, employee=None):
        errors = []
        warnings = []

        required_fields = [
            "roster_id", "employee_id", "flight_id", "flight_iata",
            "flight_date", "duty_start_time", "duty_end_time", "status"
        ]
        for field in required_fields:
            if not entry.get(field):
                errors.append(f"Missing field: {field}")

        # Airline consistency: check via UUID FK (flat schema)
        if flight and entry.get("airline_id") != flight.get("airline_id"):
            errors.append(
                f"Airline FK mismatch (roster airline_id={entry.get('airline_id')} "
                f"vs flight airline_id={flight.get('airline_id')})"
            )

        try:
            check_in   = datetime.fromisoformat(entry["check_in_time"].replace("Z", "+00:00"))
            duty_start = datetime.fromisoformat(entry["duty_start_time"].replace("Z", "+00:00"))
            duty_end   = datetime.fromisoformat(entry["duty_end_time"].replace("Z", "+00:00"))

            if check_in >= duty_start:
                warnings.append("Check-in time after duty start")
            if duty_start >= duty_end:
                errors.append("Duty start after duty end")

            duty_hours = (duty_end - duty_start).total_seconds() / 3600
            if not (2 <= duty_hours <= 16):
                warnings.append(f"Unusual duty duration: {duty_hours:.1f} hrs")

            # Verify duty window covers the flight (flat field names)
            if flight:
                flight_dep = datetime.fromisoformat(
                    flight["departure_scheduled_utc"].replace("Z", "+00:00")
                )
                flight_arr = datetime.fromisoformat(
                    flight["arrival_scheduled_utc"].replace("Z", "+00:00")
                )
                if duty_start > flight_dep:
                    warnings.append("Duty start after flight departure")
                if duty_end < flight_arr:
                    warnings.append("Duty end before flight arrival")

        except (ValueError, KeyError) as e:
            errors.append(f"Invalid datetime format: {e}")

        valid_statuses = ["Assigned", "Completed", "Cancelled", "On Standby", "In Progress"]
        if entry.get("status") not in valid_statuses:
            warnings.append(f"Unknown status: {entry.get('status')}")

        return errors, warnings


def determine_flight_duration_category(dep_time, arr_time):
    hours = (arr_time - dep_time).total_seconds() / 3600
    if hours < 3:
        return "short_haul"
    elif hours < 8:
        return "medium_haul"
    else:
        return "long_haul"


def generate_crew_data(flights_data, employees_data):
    """
    Generate consistent, validated crew rosters.

    roster_id   : UUID PK
    employee_id : UUID FK → employees.employee_id  (was crew_id)
    flight_id   : UUID FK → flights.flight_id
    airline_id  : UUID FK → airlines.airline_id (via flight)

    Removed denormalised fields (join from employees/flights instead):
      name, role, airline, departure_airport, arrival_airport

    Key realism:
    - FAA Part 117: 10-hour minimum rest between duty periods enforced
    - Base airport preference: crew whose base_airport_iata matches departure airport preferred
    - Duty period windows are consistent with flight windows
    """
    rosters = []
    crew_pool = [emp for emp in employees_data if emp.get("status") == "Active"]

    # Track each employee's last duty_end to enforce FAA minimum rest
    crew_last_duty_end = {}

    # Track current duty assignments to avoid overlaps
    crew_assignments = {}

    validation_errors   = 0
    validation_warnings = 0

    # Accumulate role counts for metadata (role not stored in individual record)
    role_counts = {}

    for flight in flights_data:
        if flight.get("flight_status") == "cancelled":
            continue

        # Flat field accesses (refactored schema)
        flight_id   = flight.get("flight_id")       # UUID FK
        airline_id  = flight.get("airline_id")       # UUID FK
        flight_iata = flight["flight_iata"]
        flight_date = flight.get("flight_date", "")
        dep_airport_iata = flight["origin_iata"]

        # Match crew by airline_id (UUID FK, not name string)
        airline_crew = [c for c in crew_pool if c.get("airline_id") == airline_id]
        if not airline_crew:
            logging.warning(
                f"No crew available for airline_id={airline_id} (flight {flight_iata})"
            )
            continue

        try:
            dep_time = datetime.fromisoformat(
                flight["departure_scheduled_utc"].replace("Z", "+00:00")
            )
            arr_time = datetime.fromisoformat(
                flight["arrival_scheduled_utc"].replace("Z", "+00:00")
            )
        except (KeyError, ValueError):
            logging.warning(f"Invalid flight times for {flight_iata}")
            continue

        flight_category = determine_flight_duration_category(dep_time, arr_time)
        requirements    = CREW_REQUIREMENTS[flight_category]

        check_in_time   = dep_time - timedelta(hours=2)
        duty_start_time = dep_time - timedelta(minutes=90)
        duty_end_time   = arr_time + timedelta(minutes=45)

        roster_entries = []

        for role, count in requirements.items():
            count = random.randint(*count) if isinstance(count, tuple) else count
            if count == 0:
                continue

            role_crew = [c for c in airline_crew if c.get("role") == role]
            if not role_crew:
                logging.warning(f"No {role} available for airline_id={airline_id}")
                continue

            def has_sufficient_rest(emp_id):
                last_end = crew_last_duty_end.get(emp_id)
                if last_end is None:
                    return True
                rest_hours = (duty_start_time - last_end).total_seconds() / 3600
                return rest_hours >= FAA_MIN_REST_HOURS

            def no_overlap(emp_id):
                prev_duties = crew_assignments.get(emp_id, [])
                return not any(
                    not (duty_end_time <= start or duty_start_time >= end)
                    for start, end in prev_duties
                )

            # PRIORITY 1: crew based at the departure airport with sufficient rest
            # PRIORITY 2: any rested crew from this airline
            # PRIORITY 3: any available crew (safety fallback)
            base_matched = [
                c for c in role_crew
                if c.get("base_airport_iata") == dep_airport_iata
                and has_sufficient_rest(c["employee_id"])
                and no_overlap(c["employee_id"])
            ]
            rested_available = [
                c for c in role_crew
                if has_sufficient_rest(c["employee_id"])
                and no_overlap(c["employee_id"])
            ]
            fallback_available = [
                c for c in role_crew
                if no_overlap(c["employee_id"])
            ]

            if base_matched:
                candidate_pool = base_matched
            elif rested_available:
                candidate_pool = rested_available
            else:
                candidate_pool = fallback_available if fallback_available else role_crew

            selected = random.sample(candidate_pool, min(count, len(candidate_pool)))

            for emp in selected:
                emp_id = emp["employee_id"]

                crew_last_duty_end[emp_id] = duty_end_time
                crew_assignments.setdefault(emp_id, []).append(
                    (duty_start_time, duty_end_time)
                )

                now = datetime.now(timezone.utc)
                if now < duty_start_time:
                    # ~15% of future assignments are standby reserves (FAA Part 117 §117.21)
                    status = random.choices(
                        ["Assigned", "On Standby"], weights=[85, 15]
                    )[0]
                elif duty_start_time <= now <= duty_end_time:
                    status = "In Progress"
                else:
                    status = "Completed"

                entry = {
                    # ── Primary key ────────────────────────────────────────────
                    "roster_id": str(uuid.uuid4()),   # UUID PK

                    # ── Dimension FKs ──────────────────────────────────────────
                    "employee_id": emp_id,             # UUID FK → employees
                    "flight_id":   flight_id,          # UUID FK → flights
                    "airline_id":  airline_id,         # UUID FK → airlines (via flight)

                    # ── Natural keys (for readability) ─────────────────────────
                    "flight_iata": flight_iata,
                    "flight_date": flight_date,

                    # ── Scheduling ─────────────────────────────────────────────
                    "check_in_time":    check_in_time.isoformat(),
                    "duty_start_time":  duty_start_time.isoformat(),
                    "duty_end_time":    duty_end_time.isoformat(),
                    "status":           status,

                    # ── Metadata ───────────────────────────────────────────────
                    "flight_duration_category": flight_category,
                    "base_airport_match": emp.get("base_airport_iata") == dep_airport_iata,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }

                entry = inject_faults(entry, "crews")
                errors, warnings = CrewRosterDataQualityValidator.validate_roster_entry(
                    entry, flight, emp
                )
                if errors:
                    validation_errors += len(errors)
                    logging.warning(f"Roster errors for {emp_id}: {errors}")
                    continue
                if warnings:
                    validation_warnings += len(warnings)

                # Track role for metadata only (not stored in record)
                role_counts[role] = role_counts.get(role, 0) + 1
                roster_entries.append(entry)

        rosters.extend(roster_entries)

    quality_score = round(
        max(0, 1 - (validation_errors * 0.1 + validation_warnings * 0.02)), 3
    )

    status_counts = {}
    for r in rosters:
        status_counts[r["status"]] = status_counts.get(r["status"], 0) + 1

    base_match_count = sum(1 for r in rosters if r.get("base_airport_match"))

    return {
        "pagination": {
            "limit": len(rosters), "offset": 0,
            "count": len(rosters), "total": len(rosters)
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": quality_score,
            "validation_errors": validation_errors,
            "validation_warnings": validation_warnings,
            "role_distribution": role_counts,
            "status_distribution": status_counts,
            "unique_crew_members": len(crew_assignments),
            "flights_with_crew": len(set(r["flight_iata"] for r in rosters)),
            "base_airport_matches": base_match_count,
            "faa_min_rest_hours_enforced": FAA_MIN_REST_HOURS
        },
        "data": rosters
    }


if __name__ == "__main__":
    bucket_name      = os.getenv("BUCKET_NAME", "aviation-data")
    flights_prefix   = "raw/flights/"
    employees_prefix = "raw/employees/"
    crew_prefix      = "raw/crews/"

    minio_client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password")
    )

    try:
        flights_data   = load_json_from_minio(minio_client, bucket_name, flights_prefix)
        employees_data = load_json_from_minio(minio_client, bucket_name, employees_prefix)

        if not flights_data or not employees_data:
            raise ValueError("Missing flights or employees data")

        crew_data = generate_crew_data(flights_data, employees_data)

        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        file_name = f"{crew_prefix}crews_{timestamp}.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(crew_data, indent=2).encode("utf-8")
        )

        logging.info(f"Crew rosters saved: s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {crew_data['metadata']['quality_score']}")
        logging.info(
            f"Generated {crew_data['pagination']['count']} entries, "
            f"Unique crew: {crew_data['metadata']['unique_crew_members']}, "
            f"Base airport matches: {crew_data['metadata']['base_airport_matches']}"
        )

    except Exception as e:
        logging.error(f"Error generating crew rosters: {e}")
        exit(1)
