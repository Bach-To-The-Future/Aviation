# Aviation Data Generators

Synthetic aviation data platform for Apache Airflow + Kafka + MinIO.
Fourteen generators produce highly realistic aviation records covering the full passenger and operations lifecycle — from airport infrastructure through bookings, flights, crew rostering, in-flight transactions, maintenance, and fuel consumption. Two always-on streaming producers continuously push weather observations and live flight status events to Kafka.

---

## Table of Contents

1. [System Architecture](#1-system-architecture)
2. [Infrastructure Stack](#2-infrastructure-stack)
3. [Generator Pipeline](#3-generator-pipeline)
4. [Airflow DAG Orchestration](#4-airflow-dag-orchestration)
5. [MinIO Data Layout](#5-minio-data-layout)
6. [Streaming Architecture](#6-streaming-architecture)
7. [Entity-Relationship Diagram](#7-entity-relationship-diagram)
8. [Generator Reference](#8-generator-reference)
9. [Realism Features](#9-realism-features)
10. [Data Quality Framework](#10-data-quality-framework)
11. [Data Dictionary](#11-data-dictionary)

---

## 1. System Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                            Apache Airflow                                │
│                                                                          │
│  ┌──────────────────────────┐   ┌──────────────────────────────────┐     │
│  │  aviation_dim_loader     │   │  aviation_fact_generators        │     │
│  │  (schedule: @once)       │   │  (schedule: 0 * * * *)           │     │
│  │                          │   │                                  │     │
│  │  airports → airlines     │   │  routes + airplanes              │     │
│  │         → airplanes      │   │       → flights                  │     │
│  │              → routes    │   │           → crews                │     │
│  │         → employees      │   │           → transactions         │     │
│  │              → services  │   │               → complaints       │     │
│  │         → maintenance    │   │           → bookings             │     │
│  └──────────────────────────┘   │           → fuel_logs            │     │
│                                 └──────────────────────────────────┘     │
└──────────────────────────────────────┬───────────────────────────────────┘
                                       │ writes JSON
                              ┌────────▼────────┐
                              │     MinIO        │
                              │  aviation-data   │◄──────────────────────┐
                              │  (S3-compatible) │                       │
                              └────────┬─────────┘                       │
                                       │ reads flights/airports          │
                    ┌──────────────────┼──────────────────────┐          │
                    │                  │                      │          │
             ┌──────▼──────┐  ┌───────▼────────┐  ┌──────────▼──────┐    │
             │  weather-   │  │ flight-status- │  │  PostgreSQL     │    │
             │  producer   │  │ producer       │  │  (Airflow meta) │    │
             │  (10 min)   │  │ (30 sec poll)  │  └─────────────────┘    │
             └──────┬──────┘  └───────┬────────┘                         │
                    │                 │                                  │
                    └────────┬────────┘    writes raw JSON to MinIO ─────┘
                             │
                    ┌────────▼────────┐
                    │     Kafka       │
                    │  weather-data   │  (topic, 4 partitions, 24h retention)
                    │  flight-status  │  (topic, 4 partitions, 24h retention)
                    └─────────────────┘
```

---

## 2. Infrastructure Stack

| Component | Version | Role |
|-----------|---------|------|
| Apache Airflow | 2.11.0 | DAG orchestration, batch data generation |
| Apache Kafka | 2 brokers (cp-kafka 7.9.4) | Real-time streaming backbone; topics `weather-data` and `flight-status` |
| Zookeeper | cp-zookeeper 7.9.4 | Kafka broker coordination |
| MinIO | RELEASE.2025-07-18 | S3-compatible object storage for all generated data |
| minio-init | minio/mc | Bootstrap service: creates the `aviation-data` bucket on first run |
| PostgreSQL | 16 | Airflow metadata database |
| weather-producer | Python 3.12 | Streams METAR observations → Kafka + MinIO every 10 minutes |
| flight-status-producer | Python 3.12 | Streams live flight-status events → Kafka every 30 seconds |
| Python | 3.12 | Generator runtime inside Airflow container |
| Faker | 30.8.0 | Realistic names, emails, phone numbers |
| Boto3 | 1.37.27 | MinIO/S3 client |
| kafka-python | 2.2.15 | Kafka producer client |

All services run via Docker Compose on the `aviation_network` bridge network. Airflow generators execute inside the Airflow worker container at `/opt/airflow/generators/`. Streaming producers run as dedicated long-lived containers.

---

## 3. Generator Pipeline

Generators split into two tiers that must run in order.

### Tier 1 — Dimension Generators (`aviation_dim_loader`, runs once)

Reference/master data that fact generators depend on.

```
generate_airports   ──► generate_airlines ──► generate_airplanes ──► generate_routes
                                          │
                                          └──► generate_employees
                                                    │
                                                    └──► generate_services

generate_airplanes ──► generate_maintenance
```

### Tier 2 — Fact Generators (`aviation_fact_generators`, runs hourly)

Transactional data derived from dimension data.

```
generate_flights (reads routes + airplanes)
         │
         ├──► generate_crews        (reads employees)
         ├──► generate_transactions (reads services)
         │         │
         │         └──► generate_complaints
         ├──► generate_bookings
         └──► generate_fuel_logs
```

**Weather** is separate: `generate_weather` streams METAR observations to Kafka independently for each airport.

---

## 4. Airflow DAG Orchestration

### `aviation_dim_loader` (schedule: `@once`)

```
load_airports
     │
     └──► load_airlines
               │
               ├──► load_airplanes ──► load_routes
               │         │
               │         └──► load_maintenance
               │
               └──► load_employees
                         │
                         └──► load_services (independent)
```

### `aviation_fact_generators` (schedule: `0 * * * *`)

```
generate_flights
     │
     ├──► generate_crews
     ├──► generate_transactions ──► generate_complaints
     ├──► generate_bookings
     └──► generate_fuel_logs
```

XCom is used to pass MinIO object keys between dependent tasks — downstream tasks pull the `flights_key` (and `trans_key` for complaints) from upstream task output.

---

## 5. MinIO Data Layout

Bucket: `aviation-data`

```
aviation-data/
└── raw/
    ├── airports/                    airports_YYYYMMDD_HHMMSS.json
    ├── airlines/                    airlines_YYYYMMDD_HHMMSS.json
    ├── airplanes/                   airplanes_YYYYMMDD_HHMMSS.json
    ├── routes/                      routes_YYYYMMDD_HHMMSS.json
    ├── employees/                   employees_YYYYMMDD_HHMMSS.json
    ├── services/                    services_YYYYMMDD_HHMMSS.json
    ├── maintenance/                 maintenance_YYYYMMDD_HHMMSS.json
    ├── flights/                     flights_YYYY-MM-DD_HH-MM-SS.json
    ├── crews/                       crews_YYYY-MM-DD_HH-MM-SS.json
    ├── transactions/                transactions_YYYY-MM-DD_HH-MM-SS.json
    ├── complaints/                  complaints_YYYY-MM-DD_HH-MM-SS.json
    ├── bookings/                    bookings_YYYY-MM-DD_HH-MM-SS.json
    ├── fuel_logs/                   fuel_logs_YYYY-MM-DD_HH-MM-SS.json
    └── weather/
        └── date=YYYY-MM-DD/         weather_HHMMSS.json   (written every 10 min by weather-producer)
```

> **Note:** The `weather/` path is written directly by the `weather-producer` container (not by Airflow). All other paths are written by Airflow DAG tasks.

Every JSON file follows a standard envelope:

```json
{
  "pagination": { "limit": N, "offset": 0, "count": N, "total": N },
  "metadata": {
    "generated_at": "ISO-8601",
    "data_quality_version": "2.0",
    "quality_score": 0.97,
    "validation_errors": 0,
    "validation_warnings": 2,
    "...": "entity-specific stats"
  },
  "data": [ ...records ]
}
```

---

## 6. Streaming Architecture

Two Docker containers run perpetually alongside Airflow, streaming data in real time.

### Kafka Topics

| Topic | Partitions | Replication | Retention | Key | Producer |
|-------|-----------|-------------|-----------|-----|----------|
| `weather-data` | 4 | 2 | 24 hours | none | `weather-producer` |
| `flight-status` | 4 | 2 | 24 hours | flight IATA code | `flight-status-producer` |

Topics are created once by the `kafka-topic-creator` init container before any producers start. `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` prevents accidental topic creation.

### `weather-producer` — METAR Observations

- **Interval:** every 10 minutes
- **Source:** airport list loaded from MinIO `raw/airports/`
- **Outputs:**
  - Kafka topic `weather-data` (JSON value, no message key)
  - MinIO `raw/weather/date=YYYY-MM-DD/weather_HHMMSS.json`
- **Message schema:** see [Data Dictionary § 9 — weather](#9-weather)

### `flight-status-producer` — Live Flight Status

- **Interval:** every 30 seconds
- **Source:** flights loaded from MinIO `raw/flights/` (waits gracefully if dim-loader hasn't run yet); airport lat/lon index refreshed every 60 cycles (~30 min)
- **Outputs:**
  - Kafka topic `flight-status` (key = flight IATA bytes, enables per-flight consumer partitioning)
- **Message schema:** see [Data Dictionary § 15 — flight\_status\_event](#15-flight_status_event)

**Live position interpolation** (active flights only):

| Phase | Flight Progress | Altitude | Vertical Speed | Airspeed |
|-------|----------------|----------|----------------|---------|
| Climb | 0–15% | 0 → cruise alt | +2,000 fpm | 200–420 kts |
| Cruise | 15–85% | cruise alt ±200 ft | 0 fpm | 460–530 kts |
| Descent | 85–100% | cruise alt → 0 | −2,000 fpm | 200–420 kts |

Cruise altitude scales with route distance: `min(41,000, max(18,000, distance_km × 28))` feet.

---

## 7. Entity-Relationship Diagram

```mermaid
erDiagram

    AIRPORTS {
        string airport_id PK
        string iata_code UK
        string icao_code UK
        string airport_name
        float  latitude
        float  longitude
        int    elevation_ft
        string timezone
        int    gmt_offset
        string state_code
        string region
        string climate_zone
    }

    AIRLINES {
        string airline_uuid PK
        string iata_code UK
        string icao_code UK
        string airline_name
        string hub_code FK
        array  hub_codes
        int    fleet_size
        float  fleet_average_age
        string status
    }

    AIRPLANES {
        string airplane_uuid PK
        string registration_number UK
        string iata_type
        string airline_iata_code FK
        int    engines_count
        string engines_type
        int    plane_age
        string plane_status
        date   delivery_date
    }

    SERVICES {
        string service_id PK
        string service_name
        float  base_price_usd
        string category
        string availability
    }

    EMPLOYEES {
        string employee_id PK
        string name
        string role
        string iata FK
        string base_airport FK
        int    seniority_number
        int    annual_salary_usd
        int    experience_years
        string status
    }

    ROUTES {
        string route_id PK
        string departure_iata FK
        string arrival_iata FK
        string airline_iata FK
        float  distance_km
        float  estimated_duration_hours
        int    daily_frequency
        string route_type
        bool   is_hub_route
    }

    FLIGHTS {
        string flight_iata PK
        string flight_date
        string flight_status
        string departure_iata FK
        string arrival_iata FK
        string airline_iata FK
        string registration FK
        string route_id FK
        int    departure_delay_min
        int    arrival_delay_min
    }

    WEATHER {
        string observation_id PK
        string airport_iata FK
        datetime observation_time
        float  temperature_c
        float  wind_speed_kts
        string flight_category
        string raw_ob
    }

    CREWS {
        string roster_id PK
        string crew_id FK
        string flight_iata FK
        string departure_airport FK
        string arrival_airport FK
        string role
        datetime duty_start_time
        datetime duty_end_time
        string status
    }

    BOOKINGS {
        string booking_id PK
        string pnr
        string customer_id
        string flight_iata FK
        string airline_iata FK
        string cabin_class
        string fare_class
        string seat_number
        float  total_fare_usd
        int    days_before_flight
        string status
        string loyalty_number
    }

    TRANSACTIONS {
        string transaction_id PK
        string customer_id
        string flight_iata FK
        string airline_iata FK
        string service_id FK
        float  total_price_usd
        string payment_method
        datetime transaction_time
    }

    COMPLAINTS {
        string complaint_id PK
        string customer_id
        string flight_iata FK
        string airline_iata FK
        string linked_transaction_id FK
        string issue_type
        string severity
        string status
        bool   refund_requested
    }

    MAINTENANCE {
        string maintenance_id PK
        string registration_number FK
        string airline_iata FK
        string check_type
        date   scheduled_date
        float  cost_usd
        string status
        string airworthiness_directive
    }

    FUEL_LOGS {
        string fuel_log_id PK
        string flight_iata FK
        string registration_number FK
        string airline_iata FK
        string departure_iata FK
        string arrival_iata FK
        float  planned_trip_fuel_kg
        float  actual_trip_fuel_kg
        float  uplift_fuel_kg
        float  fuel_cost_usd
    }

    AIRPORTS ||--o{ AIRLINES       : "hub_code"
    AIRPORTS ||--o{ EMPLOYEES      : "base_airport"
    AIRPORTS ||--o{ ROUTES         : "departure_iata"
    AIRPORTS ||--o{ ROUTES         : "arrival_iata"
    AIRPORTS ||--o{ FLIGHTS        : "departure_iata"
    AIRPORTS ||--o{ FLIGHTS        : "arrival_iata"
    AIRPORTS ||--o{ WEATHER        : "airport_iata"
    AIRPORTS ||--o{ CREWS          : "departure_airport"
    AIRPORTS ||--o{ CREWS          : "arrival_airport"
    AIRPORTS ||--o{ FUEL_LOGS      : "departure_iata"
    AIRPORTS ||--o{ FUEL_LOGS      : "arrival_iata"

    AIRLINES ||--o{ AIRPLANES      : "airline_iata_code"
    AIRLINES ||--o{ EMPLOYEES      : "iata"
    AIRLINES ||--o{ ROUTES         : "airline_iata"
    AIRLINES ||--o{ FLIGHTS        : "airline_iata"
    AIRLINES ||--o{ BOOKINGS       : "airline_iata"
    AIRLINES ||--o{ TRANSACTIONS   : "airline_iata"
    AIRLINES ||--o{ COMPLAINTS     : "airline_iata"
    AIRLINES ||--o{ MAINTENANCE    : "airline_iata"
    AIRLINES ||--o{ FUEL_LOGS      : "airline_iata"
    AIRLINES ||--o{ CREWS          : "airline"

    AIRPLANES ||--o{ FLIGHTS       : "registration"
    AIRPLANES ||--o{ MAINTENANCE   : "registration_number"
    AIRPLANES ||--o{ FUEL_LOGS     : "registration_number"

    ROUTES    ||--o{ FLIGHTS       : "route_id"

    EMPLOYEES ||--o{ CREWS         : "crew_id"

    SERVICES  ||--o{ TRANSACTIONS  : "service_id"

    FLIGHTS   ||--o{ CREWS         : "flight_iata"
    FLIGHTS   ||--o{ BOOKINGS      : "flight_iata"
    FLIGHTS   ||--o{ TRANSACTIONS  : "flight_iata"
    FLIGHTS   ||--o{ COMPLAINTS    : "flight_iata"
    FLIGHTS   ||--o{ FUEL_LOGS     : "flight_iata"

    TRANSACTIONS ||--o{ COMPLAINTS : "linked_transaction_id"
```

### Simplified Relationship Overview (ASCII fallback)

```
AIRPORTS ──────────────────────────────────────────────────────┐
   │                                                           │
   ├──► AIRLINES ──────────────────────────────────────────┐  │
   │        │                                              │  │
   │        ├──► AIRPLANES ─────────────────────────────┐ │  │
   │        │        │                                  │ │  │
   │        │        ├──► MAINTENANCE                   │ │  │
   │        │        └──► FUEL_LOGS ◄───────────────────┼─┼──┘
   │        │                                           │ │
   │        ├──► EMPLOYEES ──► CREWS ◄──────────────────┼─┘
   │        │                                           │
   │        └──► ROUTES ──► FLIGHTS ◄──────────────────-┘
   │                            │
   │                            ├──► CREWS
   ├──► WEATHER                 ├──► BOOKINGS
   └──────────────────────────► │──► TRANSACTIONS ──► COMPLAINTS
                                └──► FUEL_LOGS

SERVICES ──────────────────────────────► TRANSACTIONS
```

---

## 8. Generator Reference

### Airflow-Managed Generators (batch, run inside Airflow container)

| Generator | Function | Reads From | Writes To | Approx Records |
|-----------|----------|------------|-----------|----------------|
| `generate_airports.py` | `generate_airports_data(num_records=40)` | — | `raw/airports/` | 40 |
| `generate_airlines.py` | `generate_airlines_data(num_records=30, airport_iata_codes)` | airports | `raw/airlines/` | 30 |
| `generate_airplanes.py` | `generate_airplanes_data(num_records=100, airlines)` | airlines | `raw/airplanes/` | 100 |
| `generate_services.py` | `generate_services_data()` | — | `raw/services/` | 30 |
| `generate_routes.py` | `generate_hub_spoke_routes(airports, airlines)` | airports, airlines | `raw/routes/` | 300–600 |
| `generate_employees.py` | `generate_employees_data(airlines, num_per_airline=40)` | airlines, airports | `raw/employees/` | 1,200 |
| `generate_maintenance.py` | `generate_maintenance_data(airplanes)` | airplanes | `raw/maintenance/` | 2,000–8,000 |
| `generate_flights.py` | `generate_flights_data(routes, airplanes, num_records=10)` | routes, airplanes | `raw/flights/` | 10/run |
| `generate_crews.py` | `generate_crew_data(flights, employees)` | flights, employees | `raw/crews/` | 4–12/flight |
| `generate_transactions.py` | `generate_transactions_data(flights, services, transactions_per_flight=5)` | flights, services | `raw/transactions/` | 5/flight |
| `generate_complaints.py` | `generate_complaints_data(flights, transactions)` | flights, transactions | `raw/complaints/` | 0–9/flight |
| `generate_bookings.py` | `generate_bookings_data(flights)` | flights | `raw/bookings/` | 120–180/flight |
| `generate_fuel_logs.py` | `generate_fuel_logs_data(flights)` | flights | `raw/fuel_logs/` | 1/non-cancelled flight |

### Streaming Producers (always-on Docker containers)

| Producer | Interval | Reads From | Writes To | Output |
|----------|----------|------------|-----------|--------|
| `generate_weather.py` | 10 min | `raw/airports/` (MinIO) | Kafka `weather-data` + `raw/weather/date=YYYY-MM-DD/` | ~1 obs/airport/interval |
| `flight_status_producer.py` | 30 sec | `raw/flights/` + `raw/airports/` (MinIO) | Kafka `flight-status` | 1 event/flight/interval |

---

## 9. Realism Features

### Routing — Hub-Spoke Network
Airlines are assigned 1–3 hub airports proportional to fleet size (large carriers >200 aircraft get 3 hubs). Routes are only generated between hubs and spokes — not all-pairs — matching real network topology. Route frequency scales with distance: 4–8 daily flights for <300 km, 1–2 for >4,000 km.

### Flights — BTS Delay Distribution
Departure delays follow the US Bureau of Transportation Statistics on-time performance distribution:

| Bucket | Weight | Range |
|--------|--------|-------|
| On-time | 78% | −5 to 0 min |
| Minor | 12% | 1–15 min |
| Moderate | 7% | 16–60 min |
| Significant | 2% | 61–180 min |
| Severe | 1% | 181–360 min |

Aircraft make up 30–70% of the departure delay en route (realistic airborne recovery).

### Crews — FAA Part 117 (Flight and Duty Time Limits)
- Minimum 10-hour rest between duty periods enforced via per-employee duty end tracking
- Long-haul flights (>8 hours) require augmented crew: 2 Captains + 2 First Officers
- Crew assigned in base-airport preference order to reflect realistic scheduling

### Weather — METAR Format
- 5 climate zone profiles: mediterranean, tropical, humid_continental, subtropical, humid_subtropical
- Phenomena generated first; cloud cover and visibility derived from phenomena (not the reverse)
- Negative temperatures use METAR M-prefix (e.g., −4°C → `M04`)
- Wind gusts generated when speed ≥ 15 kts (40% probability, +5–15 kts)
- `flight_category` field: VFR / MVFR / IFR / LIFR

### Bookings — Dynamic Pricing
Fare multipliers by booking window:

| Window | Multiplier |
|--------|-----------|
| 90+ days before | 0.65× – 0.85× (advance discount) |
| 30–90 days | 0.80× – 1.05× |
| 7–30 days | 0.95× – 1.25× |
| <7 days | 1.30× – 1.75× (last-minute premium) |

Cabin split: 5% First, 10% Business, 85% Economy. Load factor: 78–95%.

### Maintenance — FAA/EASA Check Intervals

| Check | Interval | Duration | Cost Range |
|-------|----------|----------|------------|
| A-Check | 30–60 days | 6–24 hrs | $5K–$30K |
| B-Check | 120–180 days | 24–72 hrs | $20K–$100K |
| C-Check | 18–24 months | 1–2 weeks | $500K–$2M |
| D-Check | 8–12 years | 1–2 months | $3M–$10M |
| AOG | Unscheduled | 2–72 hrs | $5K–$500K |

AOG event rate scales with aircraft age: 0.1–0.4/year for new aircraft, 2–4/year for aircraft 8+ years old.

### Fuel Logs — FAA 14 CFR §121.645
- Burn rates per aircraft type from published performance data (B737: 5.5 kg/km → A380: 17.0 kg/km)
- Domestic reserve: 45 minutes at cruise burn
- International reserve: 10% of trip fuel
- Hub airport fuel: $2.80–$3.50/gal; spoke airports: $3.10–$4.20/gal
- Actual burn varies ±12% from plan due to wind and ATC routing

### Complaints — Realistic Rates by Flight Condition

| Condition | Complaint Rate |
|-----------|---------------|
| Normal flight | 0–2 per flight |
| Delay >15 min | 0–2 (weighted low) |
| Delay >60 min | 1–3 per flight |
| Delay >3 hours | 2–4 per flight |
| Cancelled | 5–9 per flight |

---

## 10. Data Quality Framework

Every generator includes an inline validator that checks records before they are saved. The output envelope's `metadata.quality_score` field indicates batch quality (1.0 = perfect):

```python
quality_score = 1.0 - (validation_errors × 0.10 + validation_warnings × 0.02)
```

Common validation checks:
- Required fields present and non-null
- UUIDs are valid v4 format
- Foreign key codes are non-empty strings
- Numeric ranges are physically plausible (e.g., fuel burn 1.5–25 kg/km)
- Date ordering (completion_date ≥ scheduled_date)
- Status values within defined enumerations

Records that fail validation are dropped and counted in `validation_errors`.

---

## 11. Data Dictionary

See **[DATA_DICTIONARY.md](DATA_DICTIONARY.md)** for a complete field-by-field reference for all 14 batch entities and the `flight-status` streaming event schema.
