import json
import os
import random
import logging
import boto3
from datetime import datetime, timezone, timedelta
from fault_injection import inject_faults
from utils import load_json_from_minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# ---------------------------------------------------------------------------
# FAA/EASA maintenance check intervals and cost ranges
# Intervals are in calendar days (simplified from flight-hours based for
# data generation purposes).
#
# A-Check: ~500 flight hours ≈ every 30-60 days of airline ops
# B-Check: ~3000-6000 hours ≈ every 4-6 months (being phased out in Part 21)
# C-Check: ~20-24 months
# D-Check (Overhaul): ~10-12 years
# ---------------------------------------------------------------------------
CHECK_SPECS = {
    "A-Check": {
        "interval_days": (30, 60),
        "duration_hours": (6, 24),
        "cost_range_usd": (5_000, 30_000),
        "category": "Line Maintenance",
        "technician_count": (2, 5),
        "description": "Routine inspection of fluid levels, tyres, brakes, lights, "
                       "and interior; minor repairs and lubrication.",
    },
    "B-Check": {
        "interval_days": (120, 180),
        "duration_hours": (24, 72),
        "cost_range_usd": (20_000, 100_000),
        "category": "Light Maintenance",
        "technician_count": (4, 10),
        "description": "Deeper inspection of mechanical and avionics systems; "
                       "filter changes, actuator checks, and component testing.",
    },
    "C-Check": {
        "interval_days": (540, 730),
        "duration_hours": (168, 360),       # 1-2 weeks
        "cost_range_usd": (500_000, 2_000_000),
        "category": "Heavy Maintenance",
        "technician_count": (20, 60),
        "description": "Full airframe structural inspection, wiring harness review, "
                       "interior overhaul, and corrosion treatment.",
    },
    "D-Check": {
        "interval_days": (2_920, 4_380),    # 8-12 years
        "duration_hours": (720, 1_440),     # 1-2 months
        "cost_range_usd": (3_000_000, 10_000_000),
        "category": "Heavy Overhaul",
        "technician_count": (80, 200),
        "description": "Complete aircraft teardown and overhaul; every component "
                       "inspected, repaired, or replaced. Aircraft stripped to bare metal.",
    },
    "AOG": {
        "interval_days": None,              # Unscheduled
        "duration_hours": (2, 72),
        "cost_range_usd": (5_000, 500_000),
        "category": "Unscheduled / AOG",
        "technician_count": (2, 15),
        "description": "Aircraft-on-ground event: unscheduled maintenance required "
                       "before flight due to technical defect or safety finding.",
    },
}

# Parts commonly replaced during each check type (simplified)
PARTS_BY_CHECK = {
    "A-Check": ["Engine oil filter", "Hydraulic fluid", "Brake wear indicators",
                "Landing gear lights", "Oxygen masks"],
    "B-Check": ["Air conditioning filters", "Fuel system filters", "Actuator seals",
                "Tire replacement", "Battery cells"],
    "C-Check": ["Control surface bearings", "Wiring looms", "Avionics modules",
                "Cargo door seals", "Galley equipment", "Seat tracks"],
    "D-Check": ["Engine fan blades", "Landing gear overhaul", "Fuselage panel replacement",
                "Flight control surfaces", "Hydraulic pumps", "APU overhaul",
                "Windows and windshields", "Full interior refit"],
    "AOG":     ["Faulty sensor unit", "Hydraulic actuator", "Avionics LRU",
                "Engine bleed valve", "Brake assembly", "Fuel pump"],
}

# FAA Airworthiness Directives (representative ADs, for realism)
SAMPLE_ADS = [
    "AD 2023-14-03",
    "AD 2022-08-11",
    "AD 2024-01-07",
    "AD 2023-22-19",
    "AD 2021-11-05",
]

MAINTENANCE_BASES = [
    "MRO-ORD", "MRO-DFW", "MRO-ATL", "MRO-MIA",
    "MRO-LAX", "MRO-SEA", "MRO-JFK", "MRO-DEN",
]


class MaintenanceDataQualityValidator:
    """Validates maintenance records for completeness and logical consistency."""

    @staticmethod
    def validate_record(record):
        errors = []
        warnings = []

        required_fields = [
            "maintenance_id", "registration_number", "check_type",
            "scheduled_date", "status",
        ]
        for field in required_fields:
            if not record.get(field):
                errors.append(f"Missing field: {field}")

        valid_statuses = ["Scheduled", "In Progress", "Completed", "Deferred", "Cancelled"]
        if record.get("status") not in valid_statuses:
            errors.append(f"Invalid status: {record.get('status')}")

        valid_checks = list(CHECK_SPECS.keys())
        if record.get("check_type") not in valid_checks:
            errors.append(f"Invalid check type: {record.get('check_type')}")

        cost = record.get("cost_usd", 0)
        if cost < 0:
            errors.append(f"Negative cost: {cost}")
        if cost > 15_000_000:
            warnings.append(f"Unusually high maintenance cost: ${cost:,.0f}")

        sched = record.get("scheduled_date")
        comp = record.get("completion_date")
        if sched and comp:
            try:
                # scheduled_date is stored as YYYY-MM-DD (date-only string → naive).
                # completion_date is a full ISO-8601 timestamp with UTC offset (aware).
                # Comparing a naive and aware datetime raises TypeError, so normalise
                # both to plain date objects before comparing.
                s_date = datetime.fromisoformat(sched).date()
                c_date = datetime.fromisoformat(comp).date()
                if c_date < s_date:
                    errors.append("Completion date before scheduled date")
            except ValueError as e:
                errors.append(f"Invalid date format: {e}")

        return errors, warnings


def _maintenance_status(scheduled_date, completion_date):
    """Derive maintenance status from dates relative to now."""
    now = datetime.now(timezone.utc).date()
    sched = datetime.fromisoformat(scheduled_date).date()

    if completion_date:
        return "Completed"
    if sched > now:
        return "Scheduled"
    if sched == now:
        return "In Progress"
    # Past scheduled date with no completion — deferred or in progress
    return random.choices(["In Progress", "Deferred"], weights=[40, 60])[0]


def _next_due_date(check_type, completion_date_str):
    """Calculate next due date based on check interval."""
    spec = CHECK_SPECS[check_type]
    if spec["interval_days"] is None or not completion_date_str:
        return None
    completion_date = datetime.fromisoformat(completion_date_str)
    min_interval, max_interval = spec["interval_days"]
    interval = random.randint(min_interval, max_interval)
    return (completion_date + timedelta(days=interval)).date().isoformat()


def generate_maintenance_records_for_airplane(airplane, start_date=None):
    """
    Generate historical and upcoming maintenance records for a single aircraft.

    Strategy:
    - Walk backwards from today using check intervals to populate history
    - Older aircraft get proportionally more AOG events (wear and age)
    - Each check type generates records covering the aircraft's operational life
    """
    reg_number = airplane.get("registration_number", "N-UNKNOWN")
    airline_iata = airplane.get("airline_iata_code", "")
    aircraft_type = airplane.get("iata_type", "Boeing 737-800")
    plane_age_years = float(airplane.get("plane_age", 5))

    # Determine operational start (in-service date)
    if start_date is None:
        days_in_service = int(plane_age_years * 365)
        in_service_date = datetime.now(timezone.utc) - timedelta(days=days_in_service)
    else:
        in_service_date = start_date

    records = []
    maintenance_counter = 0

    def next_id():
        nonlocal maintenance_counter
        maintenance_counter += 1
        return f"MNT-{reg_number}-{maintenance_counter:04d}"

    # Generate records for each scheduled check type
    for check_type, spec in CHECK_SPECS.items():
        if check_type == "AOG":
            continue  # Handled separately below

        interval_min, interval_max = spec["interval_days"]
        cursor = in_service_date

        while cursor < datetime.now(timezone.utc) + timedelta(days=interval_max):
            interval_days = random.randint(interval_min, interval_max)
            scheduled_dt = cursor + timedelta(days=interval_days)
            cursor = scheduled_dt

            scheduled_date_str = scheduled_dt.date().isoformat()
            now = datetime.now(timezone.utc)

            # Completion: only for past checks
            completion_date_str = None
            if scheduled_dt < now - timedelta(hours=1):
                dur_min, dur_max = spec["duration_hours"]
                duration_hours = random.uniform(dur_min, dur_max)
                completion_dt = scheduled_dt + timedelta(hours=duration_hours)
                completion_date_str = completion_dt.isoformat()

            status = _maintenance_status(
                scheduled_date_str,
                completion_date_str,
            )

            cost_min, cost_max = spec["cost_range_usd"]
            cost = round(random.uniform(cost_min, cost_max), 2)

            tech_min, tech_max = spec["technician_count"]
            tech_count = random.randint(tech_min, tech_max)

            # Parts replaced: 2-5 items from the check's typical parts list
            part_pool = PARTS_BY_CHECK[check_type]
            parts = random.sample(part_pool, min(len(part_pool), random.randint(2, 4)))

            # FAA AD compliance: only some C/D checks reference an AD
            ad_ref = None
            if check_type in ("C-Check", "D-Check") and random.random() < 0.30:
                ad_ref = random.choice(SAMPLE_ADS)

            next_due = _next_due_date(check_type, completion_date_str)

            record = {
                "maintenance_id": next_id(),
                "registration_number": reg_number,
                "airline_iata": airline_iata,
                "aircraft_type": aircraft_type,
                "check_type": check_type,
                "maintenance_category": spec["category"],
                "scheduled_date": scheduled_date_str,
                "completion_date": completion_date_str,
                "duration_hours": round(
                    (datetime.fromisoformat(completion_date_str) - scheduled_dt
                     ).total_seconds() / 3600, 1
                ) if completion_date_str else None,
                "maintenance_base": random.choice(MAINTENANCE_BASES),
                "technician_count": tech_count,
                "parts_replaced": parts,
                "cost_usd": cost,
                "status": status,
                "description": spec["description"],
                "airworthiness_directive": ad_ref,
                "next_due_date": next_due,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "data_quality_version": "2.0",
            }
            record = inject_faults(record, "maintenance")
            records.append(record)

    # AOG events: frequency correlated with aircraft age
    # Older aircraft (>8 yrs) average ~3 AOG/year; newer (<3 yrs) ~0.5 AOG/year
    if plane_age_years >= 8:
        aog_rate_per_year = random.uniform(2.0, 4.0)
    elif plane_age_years >= 5:
        aog_rate_per_year = random.uniform(1.0, 2.5)
    elif plane_age_years >= 2:
        aog_rate_per_year = random.uniform(0.3, 1.0)
    else:
        aog_rate_per_year = random.uniform(0.1, 0.4)

    total_aog = max(0, int(plane_age_years * aog_rate_per_year))

    spec_aog = CHECK_SPECS["AOG"]
    for _ in range(total_aog):
        # Random point in aircraft's operational history
        rand_days = random.randint(0, int(plane_age_years * 365))
        event_dt = in_service_date + timedelta(days=rand_days)

        if event_dt >= datetime.now(timezone.utc):
            continue  # Skip future AOG events

        dur_min, dur_max = spec_aog["duration_hours"]
        duration_hours = random.uniform(dur_min, dur_max)
        completion_dt = event_dt + timedelta(hours=duration_hours)

        cost_min, cost_max = spec_aog["cost_range_usd"]
        cost = round(random.uniform(cost_min, cost_max), 2)

        tech_min, tech_max = spec_aog["technician_count"]

        record = {
            "maintenance_id": next_id(),
            "registration_number": reg_number,
            "airline_iata": airline_iata,
            "aircraft_type": aircraft_type,
            "check_type": "AOG",
            "maintenance_category": spec_aog["category"],
            "scheduled_date": event_dt.date().isoformat(),
            "completion_date": completion_dt.isoformat(),
            "duration_hours": round(duration_hours, 1),
            "maintenance_base": random.choice(MAINTENANCE_BASES),
            "technician_count": random.randint(tech_min, tech_max),
            "parts_replaced": random.sample(
                PARTS_BY_CHECK["AOG"],
                min(len(PARTS_BY_CHECK["AOG"]), random.randint(1, 3)),
            ),
            "cost_usd": cost,
            "status": "Completed",
            "description": spec_aog["description"],
            "airworthiness_directive": None,
            "next_due_date": None,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
        }
        record = inject_faults(record, "maintenance")
        records.append(record)

    return records


def generate_maintenance_data(airplanes):
    """
    Generate maintenance records for the entire airplane fleet.
    Returns standard envelope with pagination, metadata, and data.
    """
    all_records = []
    validation_errors = 0
    validation_warnings = 0

    for airplane in airplanes:
        records = generate_maintenance_records_for_airplane(airplane)
        for rec in records:
            errors, warnings = MaintenanceDataQualityValidator.validate_record(rec)
            if errors:
                validation_errors += len(errors)
                logging.warning(f"Maintenance validation errors for "
                                f"{rec.get('maintenance_id')}: {errors}")
                continue
            if warnings:
                validation_warnings += len(warnings)
            all_records.append(rec)

    quality_score = round(max(0, 1.0 - (validation_errors * 0.1 + validation_warnings * 0.02)), 3)

    check_counts, status_counts = {}, {}
    total_cost = 0.0
    for r in all_records:
        check_counts[r["check_type"]] = check_counts.get(r["check_type"], 0) + 1
        status_counts[r["status"]] = status_counts.get(r["status"], 0) + 1
        total_cost += r.get("cost_usd", 0)

    return {
        "pagination": {
            "limit": len(all_records),
            "offset": 0,
            "count": len(all_records),
            "total": len(all_records),
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": quality_score,
            "validation_errors": validation_errors,
            "validation_warnings": validation_warnings,
            "check_type_distribution": check_counts,
            "status_distribution": status_counts,
            "total_maintenance_cost_usd": round(total_cost, 2),
            "unique_aircraft": len(set(r["registration_number"] for r in all_records)),
            "aog_events": check_counts.get("AOG", 0),
        },
        "data": all_records,
    }


if __name__ == "__main__":
    bucket_name = os.getenv("BUCKET_NAME", "aviation-data")
    airplanes_prefix = "raw/airplanes/"
    maintenance_prefix = "raw/maintenance/"

    minio_client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password"),
    )

    try:
        airplanes = load_json_from_minio(minio_client, bucket_name, airplanes_prefix)

        if not airplanes:
            raise ValueError("No airplanes data available")

        maintenance_data = generate_maintenance_data(airplanes)

        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        file_name = f"{maintenance_prefix}maintenance_{timestamp}.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(maintenance_data).encode("utf-8"),
        )

        logging.info(f"Maintenance records saved: s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {maintenance_data['metadata']['quality_score']}")
        logging.info(
            f"Generated {maintenance_data['pagination']['count']} records, "
            f"Aircraft: {maintenance_data['metadata']['unique_aircraft']}, "
            f"AOG events: {maintenance_data['metadata']['aog_events']}, "
            f"Total cost: ${maintenance_data['metadata']['total_maintenance_cost_usd']:,.2f}"
        )
        logging.info(f"Check distribution: {maintenance_data['metadata']['check_type_distribution']}")

    except Exception as e:
        logging.error(f"Error generating maintenance records: {e}")
        exit(1)
