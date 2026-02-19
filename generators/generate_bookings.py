import json
import os
import uuid
import random
import string
import logging
import boto3
from faker import Faker
from datetime import datetime, timezone, timedelta
from fault_injection import inject_faults
from utils import load_json_from_minio

fake = Faker()
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# Seat capacity by IATA aircraft type code
AIRCRAFT_CAPACITY = {
    "B737": 162, "B738": 189, "B739": 215,
    "B757": 195, "B767": 218,
    "A319": 128, "A320": 150, "A321": 185,
    "BCS1": 110,                             # Airbus A220-100
    "B777": 314, "B772": 305, "B773": 396,
    "B747": 416, "B748": 467,
    "A332": 253, "A333": 277, "A346": 315, "A359": 314,
    "A380": 555, "A388": 555,
    "B787": 248, "B788": 248, "B789": 296,
    "E170": 68,  "E175": 76,  "E190": 98,
    "CRJ": 50,   "CR9": 76,
    "DH8": 78,   "AT72": 70,
    "DEFAULT": 150,
}

# Cabin class specs: ratio of seats, fare class codes, and base fare multiplier
CABIN_CLASSES = [
    {"cabin": "First",    "fare_classes": ["F", "A"],      "ratio": 0.05, "base_mult": 5.0},
    {"cabin": "Business", "fare_classes": ["J", "C"],      "ratio": 0.10, "base_mult": 2.5},
    {"cabin": "Economy",  "fare_classes": ["Y", "B", "M"], "ratio": 0.85, "base_mult": 1.0},
]

BOOKING_CHANNELS = [
    ("Website", 35), ("Mobile App", 25), ("OTA", 20), ("GDS", 12), ("Phone", 8),
]

LOYALTY_TIERS = ["Silver", "Gold", "Platinum"]
LOYALTY_WEIGHTS = [60, 28, 12]

MEAL_PREFERENCES = ["Standard", "Vegetarian", "Vegan", "Kosher", "Halal", "Gluten-Free"]

# Base fares (USD) by distance category and cabin
BASE_FARES = {
    "short_haul":  {"Economy":  150, "Business":  380, "First":   750},
    "medium_haul": {"Economy":  280, "Business":  700, "First":  1400},
    "long_haul":   {"Economy":  520, "Business": 1800, "First":  4000},
}


class BookingDataQualityValidator:
    """Validates booking records for completeness and consistency."""

    @staticmethod
    def validate_booking(booking):
        errors = []
        warnings = []

        required_fields = [
            "booking_id", "pnr", "customer_id", "flight_id", "flight_iata",
            "cabin_class", "fare_class", "total_fare_usd", "status",
        ]
        for field in required_fields:
            if not booking.get(field):
                errors.append(f"Missing field: {field}")

        try:
            uuid.UUID(booking.get("booking_id", ""))
        except ValueError:
            errors.append(f"Invalid booking UUID: {booking.get('booking_id')}")

        pnr = booking.get("pnr", "")
        if len(pnr) != 6 or not pnr.isalnum():
            errors.append(f"Invalid PNR format: {pnr}")

        total = booking.get("total_fare_usd", 0)
        if total <= 0:
            errors.append(f"Non-positive total fare: {total}")

        base = booking.get("base_fare_usd", 0)
        taxes = booking.get("taxes_fees_usd", 0)
        if abs(total - (base + taxes)) > 0.02:
            warnings.append(f"Fare components don't sum to total: {base}+{taxes}!={total}")

        valid_statuses = ["Confirmed", "Checked-in", "Boarded", "Cancelled",
                          "Refund Pending", "No-show"]
        if booking.get("status") not in valid_statuses:
            errors.append(f"Invalid status: {booking.get('status')}")

        valid_cabins = ["Economy", "Business", "First"]
        if booking.get("cabin_class") not in valid_cabins:
            errors.append(f"Invalid cabin class: {booking.get('cabin_class')}")

        return errors, warnings


def _get_flight_category(distance_km):
    if distance_km < 1000:
        return "short_haul"
    elif distance_km < 4000:
        return "medium_haul"
    return "long_haul"


def _generate_pnr():
    """Generate a 6-character alphanumeric PNR (airline industry standard)."""
    return "".join(random.choices(string.ascii_uppercase + string.digits, k=6))


def _dynamic_price_multiplier(days_before):
    """
    Price scales with booking window.
    - Very early (90+ days): 65-85% of base (advance purchase discount)
    - Early (30-90 days): 80-105%
    - Standard (7-30 days): 95-125%
    - Late (<7 days): 130-175% (last-minute premium)
    """
    if days_before >= 90:
        return random.uniform(0.65, 0.85)
    elif days_before >= 30:
        return random.uniform(0.80, 1.05)
    elif days_before >= 7:
        return random.uniform(0.95, 1.25)
    else:
        return random.uniform(1.30, 1.75)


def _sample_days_before_flight():
    """
    Sample how many days before flight the booking was made.
    Distribution mirrors real airline booking curves.
    """
    r = random.random()
    if r < 0.15:
        return random.randint(91, 365)
    elif r < 0.42:
        return random.randint(31, 90)
    elif r < 0.72:
        return random.randint(8, 30)
    elif r < 0.92:
        return random.randint(3, 7)
    else:
        return random.randint(0, 2)


def _seat_for_cabin(cabin, capacity):
    """Assign a seat row/letter consistent with cabin position in the aircraft."""
    total_rows = max(10, capacity // 6)
    first_rows = max(1, total_rows // 20)
    biz_rows = max(2, total_rows // 10)

    if cabin == "First":
        row = random.randint(1, first_rows)
    elif cabin == "Business":
        row = random.randint(first_rows + 1, first_rows + biz_rows)
    else:
        row = random.randint(first_rows + biz_rows + 1, total_rows)

    return f"{row}{random.choice(['A', 'B', 'C', 'D', 'E', 'F'])}"


def _booking_status(flight_status, flight_dep_time, days_before):
    """Derive booking status from flight state and proximity to departure."""
    now = datetime.now(timezone.utc)

    if flight_status == "cancelled":
        return random.choices(["Cancelled", "Refund Pending"], weights=[55, 45])[0]

    if flight_dep_time > now:
        hours_to_dep = (flight_dep_time - now).total_seconds() / 3600
        if hours_to_dep <= 24:
            return random.choices(["Confirmed", "Checked-in"], weights=[35, 65])[0]
        return "Confirmed"

    if flight_status == "landed":
        return random.choices(["Boarded", "No-show"], weights=[94, 6])[0]

    if flight_status == "active":
        return random.choices(["Boarded", "Checked-in"], weights=[92, 8])[0]

    return "Confirmed"


def generate_bookings_for_flight(flight):
    """
    Generate passenger booking records for a single flight.

    booking_id  : UUID PK
    flight_id   : UUID FK → flights.flight_id
    customer_id : UUID (anonymous passenger identifier)

    Derived columns removed (join from flights/airplanes instead):
      flight_date, airline_iata, aircraft_type, aircraft_capacity,
      load_factor, distance_km, flight_category
    """
    flight_status = flight.get("flight_status", "scheduled")

    # Flat field accesses (refactored schema)
    flight_id   = flight.get("flight_id")                       # UUID FK
    flight_iata = flight["flight_iata"]
    airline_iata = flight["airline_iata"]

    # distance_km is used only for fare calculation; not stored in the record
    distance_km = float(flight.get("distance_km", 800))

    # aircraft capacity for load calculation; not stored in the record
    aircraft_type_iata = flight.get("aircraft_type_iata", "DEFAULT")
    capacity = AIRCRAFT_CAPACITY.get(aircraft_type_iata, AIRCRAFT_CAPACITY["DEFAULT"])

    load_factor = (
        random.uniform(0.70, 0.90) if flight_status == "cancelled"
        else random.uniform(0.78, 0.95)
    )
    num_passengers = max(1, int(capacity * load_factor))

    # Used for fare lookup only; not stored in booking record
    flight_category = _get_flight_category(distance_km)

    dep_str = flight["departure_scheduled_utc"]
    try:
        dep_time = datetime.fromisoformat(dep_str.replace("Z", "+00:00"))
    except ValueError:
        dep_time = datetime.now(timezone.utc)

    bookings = []
    used_seats = set()

    for _ in range(num_passengers):
        cabin_spec = random.choices(CABIN_CLASSES, weights=[c["ratio"] for c in CABIN_CLASSES])[0]
        cabin = cabin_spec["cabin"]
        fare_class = random.choice(cabin_spec["fare_classes"])

        seat = _seat_for_cabin(cabin, capacity)
        attempts = 0
        while seat in used_seats and attempts < 10:
            seat = _seat_for_cabin(cabin, capacity)
            attempts += 1
        used_seats.add(seat)

        days_before = _sample_days_before_flight()
        booking_time = dep_time - timedelta(
            days=days_before,
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59),
        )

        base_fare = BASE_FARES[flight_category][cabin]
        price_mult = _dynamic_price_multiplier(days_before)
        base_fare_final = round(base_fare * price_mult * random.uniform(0.92, 1.08), 2)
        taxes = round(base_fare_final * random.uniform(0.12, 0.20), 2)
        total_fare = round(base_fare_final + taxes, 2)

        customer_id = str(uuid.uuid4())

        has_loyalty = random.random() < 0.40
        loyalty_tier = (
            random.choices(LOYALTY_TIERS, weights=LOYALTY_WEIGHTS)[0] if has_loyalty else None
        )
        loyalty_number = (
            f"{airline_iata}{random.randint(100_000_000, 999_999_999)}" if has_loyalty else None
        )

        # Premium cabins include generous checked-bag allowances; far fewer need extras
        extra_bag_prob = 0.05 if cabin == "First" else (0.10 if cabin == "Business" else 0.25)
        extra_bag = random.random() < extra_bag_prob
        bag_fee = round(random.uniform(30.0, 75.0), 2) if extra_bag else None

        # Meal preference: always for premium cabins, 30% for economy
        if cabin != "Economy" or random.random() < 0.30:
            meal_pref = random.choice(MEAL_PREFERENCES)
        else:
            meal_pref = None

        status = _booking_status(flight_status, dep_time, days_before)

        cancellation_fee = None
        refund_amount = None
        if status in ("Cancelled", "Refund Pending"):
            if flight_status == "cancelled":
                refund_amount = round(total_fare, 2)
            elif days_before >= 14:
                cancellation_fee = round(total_fare * random.uniform(0.10, 0.20), 2)
                refund_amount = round(total_fare - cancellation_fee, 2)
            else:
                cancellation_fee = round(total_fare * random.uniform(0.30, 0.50), 2)
                refund_amount = round(total_fare - cancellation_fee, 2)

        booking = {
            # ── Primary key ──────────────────────────────────────────────────
            "booking_id":   str(uuid.uuid4()),   # UUID PK

            # ── Dimension FKs ────────────────────────────────────────────────
            "flight_id":    flight_id,            # UUID FK → flights.flight_id
            "customer_id":  customer_id,          # UUID (anonymous passenger)

            # ── Natural keys (for readability) ───────────────────────────────
            "flight_iata":  flight_iata,
            "pnr":          _generate_pnr(),

            # ── Customer info ────────────────────────────────────────────────
            "customer_name":  fake.name(),
            "customer_email": fake.email(),

            # ── Booking details ──────────────────────────────────────────────
            "cabin_class":     cabin,
            "fare_class":      fare_class,
            "seat_number":     seat,
            "booking_channel": random.choices(
                [b[0] for b in BOOKING_CHANNELS],
                weights=[b[1] for b in BOOKING_CHANNELS],
            )[0],
            "booking_time":       booking_time.isoformat(),
            "days_before_flight": days_before,

            # ── Fare breakdown ───────────────────────────────────────────────
            "base_fare_usd":   base_fare_final,
            "taxes_fees_usd":  taxes,
            "total_fare_usd":  total_fare,

            # ── Status ───────────────────────────────────────────────────────
            "status": status,

            # ── Loyalty ──────────────────────────────────────────────────────
            "loyalty_number": loyalty_number,
            "loyalty_tier":   loyalty_tier,

            # ── Ancillaries ──────────────────────────────────────────────────
            "extra_bag":       extra_bag,
            "bag_fee_usd":     bag_fee,
            "meal_preference": meal_pref,

            # ── Cancellation ─────────────────────────────────────────────────
            "cancellation_fee_usd": cancellation_fee,
            "refund_amount_usd":    refund_amount,

            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        booking = inject_faults(booking, "bookings")
        bookings.append(booking)

    return bookings


def generate_bookings_data(flights):
    """
    Generate booking records for all provided flights.
    Returns a standard envelope with pagination, metadata, and data.
    """
    all_bookings = []
    validation_errors = 0
    validation_warnings = 0

    for flight in flights:
        flight_bookings = generate_bookings_for_flight(flight)
        for booking in flight_bookings:
            errors, warnings = BookingDataQualityValidator.validate_booking(booking)
            if errors:
                validation_errors += len(errors)
                logging.warning(f"Booking validation errors: {errors}")
                continue
            if warnings:
                validation_warnings += len(warnings)
            all_bookings.append(booking)

    quality_score = round(max(0, 1.0 - (validation_errors * 0.1 + validation_warnings * 0.02)), 3)

    cabin_counts, status_counts, channel_counts = {}, {}, {}
    total_revenue = 0.0
    cancellation_count = 0
    loyalty_count = 0

    for b in all_bookings:
        cabin_counts[b["cabin_class"]] = cabin_counts.get(b["cabin_class"], 0) + 1
        status_counts[b["status"]] = status_counts.get(b["status"], 0) + 1
        channel_counts[b["booking_channel"]] = channel_counts.get(b["booking_channel"], 0) + 1
        total_revenue += b["total_fare_usd"]
        if b["status"] in ("Cancelled", "Refund Pending"):
            cancellation_count += 1
        if b["loyalty_number"]:
            loyalty_count += 1

    return {
        "pagination": {
            "limit": len(all_bookings),
            "offset": 0,
            "count": len(all_bookings),
            "total": len(all_bookings),
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": quality_score,
            "validation_errors": validation_errors,
            "validation_warnings": validation_warnings,
            "cabin_distribution": cabin_counts,
            "status_distribution": status_counts,
            "channel_distribution": channel_counts,
            "total_booking_revenue_usd": round(total_revenue, 2),
            "cancellation_count": cancellation_count,
            "cancellation_rate": round(cancellation_count / max(1, len(all_bookings)), 4),
            "loyalty_enrolled_count": loyalty_count,
            "unique_flights": len(set(b["flight_iata"] for b in all_bookings)),
        },
        "data": all_bookings,
    }


if __name__ == "__main__":
    bucket_name = os.getenv("BUCKET_NAME", "aviation-data")
    flights_prefix  = "raw/flights/"
    bookings_prefix = "raw/bookings/"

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

        bookings_data = generate_bookings_data(flights)

        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        file_name = f"{bookings_prefix}bookings_{timestamp}.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(bookings_data).encode("utf-8"),
        )

        logging.info(f"Bookings saved: s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {bookings_data['metadata']['quality_score']}")
        logging.info(
            f"Generated {bookings_data['pagination']['count']} bookings, "
            f"Revenue: ${bookings_data['metadata']['total_booking_revenue_usd']:,.2f}, "
            f"Cancellation rate: {bookings_data['metadata']['cancellation_rate']:.1%}"
        )
        logging.info(f"Cabin distribution: {bookings_data['metadata']['cabin_distribution']}")

    except Exception as e:
        logging.error(f"Error generating bookings: {e}")
        exit(1)
