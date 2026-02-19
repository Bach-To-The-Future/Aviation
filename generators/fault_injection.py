"""
fault_injection.py

Introduces realistic data-quality faults into generated aviation records.

Usage in any generator
----------------------
    from fault_injection import inject_faults
    record = inject_faults(record, "flights")

The FAULT_RATE environment variable (default 0.05 = 5 %) controls the
probability that any given record receives a single injected fault.

  FAULT_RATE=0.0   → fault injection disabled; all records are clean
  FAULT_RATE=0.05  → default; ~5 % of records carry one fault
  FAULT_RATE=1.0   → every record is faulted (stress-test mode)

All injected faults target fields that the entity's existing
DataQualityValidator already checks, so every fault surfaces in the output
envelope's ``validation_errors`` / ``validation_warnings`` counters.
"""

from __future__ import annotations

import os
import random

FAULT_RATE: float = float(os.getenv("FAULT_RATE", "0.05"))

# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _null(field: str):
    """Return a fault that sets *field* to None."""
    return lambda r: r.update({field: None})


def _set(field: str, value):
    """Return a fault that hard-sets *field* to *value*."""
    return lambda r: r.update({field: value})


def _swap(field_a: str, field_b: str):
    """Return a fault that swaps the values of two fields (temporal inversion)."""
    def _fn(r: dict) -> None:
        r[field_a], r[field_b] = r.get(field_b), r.get(field_a)
    return _fn


def _maintenance_temporal_fault(r: dict) -> None:
    """
    If the maintenance record has a completion_date, move it 30 years before
    the scheduled_date (guaranteed to fail the date-ordering check).
    Fall back to injecting a negative cost if there is no completion_date.
    """
    if r.get("completion_date") and r.get("scheduled_date"):
        r["completion_date"] = "1990-01-01T00:00:00+00:00"
    else:
        r["cost_usd"] = -1.0


# ---------------------------------------------------------------------------
# Fault catalogue — one list of mutation callables per entity type.
# Each callable accepts the record dict and mutates it in place.
# ---------------------------------------------------------------------------

_FAULTS: dict[str, list] = {

    "airports": [
        _null("iata_code"),                        # missing required field
        _set("iata_code", "A1B"),                  # contains digit — not all-alpha
        _set("latitude", "95.0"),                  # exceeds ±90 bound
        _set("longitude", "-200.0"),               # exceeds ±180 bound
        _set("region", "Pacific Rim"),             # unknown region enum
        _set("elevation_ft", "-500"),              # implausible elevation
    ],

    "airlines": [
        _null("hub_airport_id"),                   # missing primary hub FK
        _set("iata_code", "DLT"),                  # 3 chars — must be exactly 2
        _set("status", "suspended"),               # not in {active, inactive}
        _set("fleet_size", "-10"),                 # negative fleet size
    ],

    "airplanes": [
        _null("registration_number"),              # missing primary key
        _set("plane_age", -2),                     # negative age
        _set("plane_status", "scrapped"),          # unknown status enum
        _set("engines_count", 0),                  # physically impossible
    ],

    "services": [
        _null("service_id"),                       # missing primary key
        _set("base_price_usd", -10.0),             # negative price
        _null("service_name"),                     # missing display name
    ],

    "routes": [
        _null("departure_iata"),                   # missing required FK
        _set("distance_km", -500.0),               # negative distance
        _set("daily_frequency", -1),               # negative frequency
        _set("route_type", "orbital"),             # unknown route_type enum
    ],

    "employees": [
        _null("airline_iata"),                     # missing airline natural key
        _set("seniority_number", -1),              # negative seniority
        _set("role", "AI Copilot"),                # unknown role — not in enum
        _set("experience_years", -5),              # negative experience
    ],

    "flights": [
        _null("flight_iata"),                                               # missing primary key
        _swap("departure_scheduled_utc", "arrival_scheduled_utc"),         # arrival before departure
        _set("departure_delay_min", -999),                                  # extreme negative delay
        _null("airline_iata"),                                              # missing airline FK
    ],

    "crews": [
        _null("employee_id"),                      # missing employee FK
        _swap("duty_start_time", "duty_end_time"), # duty ends before it starts
        _null("flight_id"),                        # missing flight FK
    ],

    "bookings": [
        _null("booking_id"),                       # missing primary key UUID
        _set("total_fare_usd", -50.0),             # negative fare
        _set("pnr", "AB"),                         # too short — must be 6 chars
        _set("status", "Waitlisted"),              # unknown status enum
    ],

    "transactions": [
        _null("service_id"),                       # missing service FK
        _set("total_price_usd", -5.0),             # negative total
        _set("quantity", 0),                       # zero quantity — invalid
        _null("transaction_id"),                   # missing primary key UUID
    ],

    "complaints": [
        _null("complaint_id"),                     # missing primary key UUID
        _set("severity", "Catastrophic"),          # not in {Minor, Moderate, Severe}
        _set("departure_delay_min", -9999),        # extreme implausible value
        _null("flight_iata"),                      # missing flight FK
    ],

    "maintenance": [
        _null("registration_number"),              # missing aircraft FK
        _set("cost_usd", -1.0),                    # negative maintenance cost
        _maintenance_temporal_fault,               # completion before scheduled
        _set("check_type", "E-Check"),             # unknown check type
    ],

    "fuel_logs": [
        _null("flight_iata"),                      # missing flight FK
        _set("planned_trip_fuel_kg", -100.0),      # negative fuel quantity
        _set("fuel_burn_rate_kg_per_km", 50.0),    # far above plausible range
        _set("uplift_fuel_kg", -50.0),             # negative uplift
    ],

    "weather": [
        _null("airport_iata"),                     # missing station FK
        _set("temperature_c", 90.0),               # physically impossible surface temp
        _set("wind_speed_kts", -5.0),              # negative wind speed
        _set("altimeter_inhg", 40.0),              # wildly out of plausible range
    ],
}


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def inject_faults(record: dict, entity_type: str) -> dict:
    """
    Randomly inject a single realistic data-quality fault into *record*.

    Parameters
    ----------
    record      :
        The record dict assembled by the generator.  Mutated in place.
    entity_type :
        One of the keys in ``_FAULTS`` (e.g. ``"flights"``, ``"bookings"``).
        Unknown types are silently ignored.

    Returns
    -------
    dict
        The same dict, possibly mutated.
    """
    if FAULT_RATE <= 0.0 or random.random() >= FAULT_RATE:
        return record

    faults = _FAULTS.get(entity_type)
    if not faults:
        return record

    fault_fn = random.choice(faults)
    try:
        fault_fn(record)
    except Exception:
        # Never let fault injection crash a generator.
        pass

    return record
