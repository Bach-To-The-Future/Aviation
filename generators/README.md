# Aviation Data Generators

Synthetic aviation data platform for Apache Airflow + Kafka + MinIO.
Fourteen generators produce highly realistic aviation records covering the full passenger and operations lifecycle — from airport infrastructure through bookings, flights, crew rostering, in-flight transactions, maintenance, and fuel consumption. Two always-on streaming producers continuously push weather observations and live flight status events to Kafka.

The data model is designed for **OLTP normalization** (3NF): surrogate UUID primary keys on every entity, UUID foreign keys between all related entities, flat record structures (no nested JSON objects), and no redundant derived columns in fact tables. This enables straightforward star schema transformation for analytical workloads.

---

## Table of Contents

1. [System Architecture](#1-system-architecture)
2. [Infrastructure Stack](#2-infrastructure-stack)
3. [Data Model Design](#3-data-model-design)
4. [Generator Pipeline](#4-generator-pipeline)
5. [Airflow DAG Orchestration](#5-airflow-dag-orchestration)
6. [MinIO Data Layout](#6-minio-data-layout)
7. [Streaming Architecture](#7-streaming-architecture)
8. [Entity-Relationship Diagram](#8-entity-relationship-diagram)
9. [Generator Reference](#9-generator-reference)
10. [Realism Features](#10-realism-features)
11. [Data Quality Framework](#11-data-quality-framework)
12. [Data Dictionary](#12-data-dictionary)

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
│  │         → services       │   │               → complaints       │     │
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

## 3. Data Model Design

The data model follows **OLTP normalization principles** to enable star schema transformation for analytics.

### Key Design Decisions

| Principle | Implementation |
|-----------|---------------|
| **Surrogate UUID PKs** | Every entity has a `*_id UUID` primary key (e.g., `flight_id`, `airplane_id`, `airline_id`) |
| **UUID foreign keys** | All cross-entity references use UUID FKs, not natural keys. E.g., `flights.airline_id → airlines.airline_id` |
| **Natural keys retained** | IATA codes (e.g., `airline_iata`, `origin_iata`) kept alongside UUID FKs for readability and debugging, but are **not** the join key |
| **Flat records** | No nested JSON objects. All dimension attributes are top-level fields (e.g., `departure_scheduled_utc`, not `departure.scheduled`) |
| **No derived columns in facts** | Fact tables do not store values derivable by joining to dimensions (e.g., `bookings` does not store `flight_date`, `airline_iata`, `distance_km`, `aircraft_capacity`) |
| **Snapshot facts** | Exception: values that can change over time are stored as snapshots at event time. E.g., `complaints.departure_delay_min`, `fuel_logs.departure_airport_type` |
| **Proper native types** | Numbers stored as numbers — `latitude` (float), `fleet_size` (int), `plane_age` (int) — not as strings |
| **Human-readable IDs** | Where a UUID PK replaces a composite or sequential ID, a separate `*_number` field preserves the human-readable form (e.g., `maintenance_number = "MNT-N12345-0001"`, `employee_number = "E10042"`) |

### Entity Hierarchy

```
Dimension layer (loaded once):
  airports → airlines → airplanes → routes
                      → employees
                      → maintenance
  services (independent)

Fact layer (generated hourly):
  flights (FK: route_id, airline_id, airplane_id, origin_airport_id, dest_airport_id)
    ├── crews         (FK: flight_id, employee_id, airline_id)
    ├── bookings      (FK: flight_id)
    ├── transactions  (FK: flight_id, service_id)
    │     └── complaints (FK: flight_id, linked_transaction_id)
    └── fuel_logs     (FK: flight_id, airplane_id)
```

---

## 4. Generator Pipeline

Generators split into two tiers that must run in order.

### Tier 1 — Dimension Generators (`aviation_dim_loader`, runs once)

Reference/master data that fact generators depend on.

```
generate_airports   ──► generate_airlines ──► generate_airplanes ──► generate_routes
                                          │
                                          ├──► generate_employees
                                          └──► generate_maintenance (via airplanes)

generate_services   (independent)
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

## 5. Airflow DAG Orchestration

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

load_services  (independent)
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

## 6. MinIO Data Layout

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

> The `data_quality_version` field appears only in the envelope `metadata` block, not in individual records.

---

## 7. Streaming Architecture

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

## 8. Entity-Relationship Diagram

All relationships use **UUID foreign keys**. IATA natural keys are retained as additional fields for readability but are not join columns.

```mermaid
erDiagram

    AIRPORTS {
        uuid   airport_id       PK
        string iata_code        UK
        string icao_code        UK
        string airport_name
        float  latitude
        float  longitude
        int    elevation_ft
        int    gmt_offset
        string timezone
        string state_code
        string region
        string climate_zone
    }

    AIRLINES {
        uuid   airline_id       PK
        string iata_code        UK
        string icao_code        UK
        string airline_name
        uuid   hub_airport_id   FK
        array  hub_iata_codes
        int    fleet_size
        float  fleet_average_age
        int    date_founded
        string status
    }

    AIRPLANES {
        uuid   airplane_id          PK
        string registration_number  UK
        uuid   airline_id           FK
        string airline_iata
        string iata_type
        int    engines_count
        int    plane_age
        string plane_status
    }

    SERVICES {
        string service_id    PK
        string service_name
        float  base_price_usd
        string category
        string availability
    }

    EMPLOYEES {
        uuid   employee_id       PK
        string employee_number   UK
        string name
        string role
        uuid   airline_id        FK
        string airline_iata
        uuid   base_airport_id   FK
        string base_airport_iata
        int    experience_years
        string status
    }

    ROUTES {
        uuid   route_id          PK
        uuid   origin_airport_id FK
        uuid   dest_airport_id   FK
        uuid   airline_id        FK
        string departure_iata
        string arrival_iata
        string airline_iata
        string flight_iata
        float  distance_km
        float  estimated_duration_hours
        float  origin_latitude
        float  origin_longitude
        float  dest_latitude
        float  dest_longitude
    }

    MAINTENANCE {
        uuid   maintenance_id     PK
        string maintenance_number UK
        uuid   airplane_id        FK
        uuid   airline_id         FK
        string registration_number
        string airline_iata
        string check_type
        date   scheduled_date
        float  cost_usd
        string status
    }

    FLIGHTS {
        uuid   flight_id          PK
        uuid   route_id           FK
        uuid   airline_id         FK
        uuid   airplane_id        FK
        uuid   origin_airport_id  FK
        uuid   dest_airport_id    FK
        string flight_iata        UK
        string flight_date
        string flight_status
        string origin_iata
        string dest_iata
        string registration_number
        string aircraft_type_iata
        datetime departure_scheduled_utc
        datetime arrival_scheduled_utc
        int    departure_delay_min
        int    arrival_delay_min
    }

    WEATHER {
        string   observation_id  PK
        string   airport_iata    FK
        datetime observation_time
        float    temperature_c
        float    wind_speed_kts
        string   flight_category
        string   raw_ob
    }

    CREWS {
        uuid   roster_id    PK
        uuid   employee_id  FK
        uuid   flight_id    FK
        uuid   airline_id   FK
        string flight_iata
        string flight_date
        datetime duty_start_time
        datetime duty_end_time
        string status
        bool   base_airport_match
    }

    BOOKINGS {
        uuid   booking_id   PK
        uuid   flight_id    FK
        uuid   customer_id
        string flight_iata
        string pnr          UK
        string cabin_class
        string fare_class
        float  total_fare_usd
        int    days_before_flight
        string status
    }

    TRANSACTIONS {
        uuid     transaction_id   PK
        uuid     flight_id        FK
        uuid     customer_id
        string   flight_iata
        string   service_id       FK
        int      quantity
        float    total_price_usd
        datetime transaction_time
        string   payment_method
    }

    COMPLAINTS {
        uuid   complaint_id          PK
        uuid   flight_id             FK
        uuid   customer_id
        string flight_iata
        uuid   linked_transaction_id FK
        string issue_type
        string severity
        string status
        bool   refund_requested
        int    departure_delay_min
        string flight_status_at_time
    }

    FUEL_LOGS {
        uuid   fuel_log_id    PK
        uuid   flight_id      FK
        uuid   airplane_id    FK
        string flight_iata
        string registration_number
        float  planned_trip_fuel_kg
        float  actual_trip_fuel_kg
        float  uplift_fuel_kg
        float  fuel_cost_usd
        string departure_airport_type
        bool   is_international
    }

    AIRPORTS ||--o{ AIRLINES       : "hub_airport_id"
    AIRPORTS ||--o{ EMPLOYEES      : "base_airport_id"
    AIRPORTS ||--o{ ROUTES         : "origin_airport_id"
    AIRPORTS ||--o{ ROUTES         : "dest_airport_id"
    AIRPORTS ||--o{ FLIGHTS        : "origin_airport_id"
    AIRPORTS ||--o{ FLIGHTS        : "dest_airport_id"
    AIRPORTS ||--o{ WEATHER        : "airport_iata"

    AIRLINES ||--o{ AIRPLANES      : "airline_id"
    AIRLINES ||--o{ EMPLOYEES      : "airline_id"
    AIRLINES ||--o{ ROUTES         : "airline_id"
    AIRLINES ||--o{ FLIGHTS        : "airline_id"
    AIRLINES ||--o{ MAINTENANCE    : "airline_id"
    AIRLINES ||--o{ CREWS          : "airline_id"

    AIRPLANES ||--o{ FLIGHTS       : "airplane_id"
    AIRPLANES ||--o{ MAINTENANCE   : "airplane_id"
    AIRPLANES ||--o{ FUEL_LOGS     : "airplane_id"

    ROUTES    ||--o{ FLIGHTS       : "route_id"

    EMPLOYEES ||--o{ CREWS         : "employee_id"

    SERVICES  ||--o{ TRANSACTIONS  : "service_id"

    FLIGHTS   ||--o{ CREWS         : "flight_id"
    FLIGHTS   ||--o{ BOOKINGS      : "flight_id"
    FLIGHTS   ||--o{ TRANSACTIONS  : "flight_id"
    FLIGHTS   ||--o{ COMPLAINTS    : "flight_id"
    FLIGHTS   ||--o{ FUEL_LOGS     : "flight_id"

    TRANSACTIONS ||--o{ COMPLAINTS : "linked_transaction_id"
```

### Simplified Relationship Overview (ASCII)

```
AIRPORTS ──(hub_airport_id)──► AIRLINES ──(airline_id)──► AIRPLANES ──► FLIGHTS
   │                               │                           │              │
   │                               │                           ├──► MAINTENANCE
   │                               └──(airline_id)──► EMPLOYEES──► CREWS ◄───┤
   │                                                                          │
   ├──(origin/dest airport_id)────────────────────────────────────────────────┤
   │                                                                          │
   └──► WEATHER                                                    ROUTES ───►┤
                                                                              │
SERVICES ──(service_id)──► TRANSACTIONS ──────────────────────────────────────┤
                                 └──► COMPLAINTS ◄────────────────────────────┤
FUEL_LOGS ◄──(flight_id + airplane_id) ───────────────────────────────────────┘
BOOKINGS  ◄──(flight_id) ─────────────────────────────────────────────────────┘
```

---

## 9. Generator Reference

### Airflow-Managed Generators (batch, run inside Airflow container)

| Generator | Entry Function | Reads From | Writes To | Approx Records |
|-----------|---------------|------------|-----------|----------------|
| `generate_airports.py` | `generate_airports_data(num_records=40)` | — | `raw/airports/` | 40 |
| `generate_airlines.py` | `generate_airlines_data(num_records=30, airports=None)` | airports | `raw/airlines/` | 30 |
| `generate_airplanes.py` | `generate_airplanes_data(num_records=100, airlines=None)` | airlines | `raw/airplanes/` | 100 |
| `generate_services.py` | `generate_services_data()` | — | `raw/services/` | 30 |
| `generate_routes.py` | `generate_hub_spoke_routes(airports, airlines)` | airports, airlines | `raw/routes/` | 300–600 |
| `generate_employees.py` | `generate_employees_data(airlines, num_per_airline=40)` | airlines | `raw/employees/` | 1,200 |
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

## 10. Realism Features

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
- Crew matched to flights via `airline_id` UUID FK (not airline name string)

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

## 11. Data Quality Framework

Every generator includes an inline validator that checks records before they are saved. The output envelope's `metadata.quality_score` field indicates batch quality (1.0 = perfect):

```python
quality_score = 1.0 - (validation_errors × 0.10 + validation_warnings × 0.02)
```

Common validation checks:
- Required fields present and non-null
- UUIDs are valid v4 format
- UUID foreign keys are non-null for required relationships
- Numeric ranges are physically plausible (e.g., fuel burn 1.5–25 kg/km)
- Date ordering (completion_date ≥ scheduled_date)
- Status values within defined enumerations

Records that fail validation are dropped and counted in `validation_errors`. Fault injection is controlled by the `FAULT_RATE` environment variable (default 5%).

---

## 12. Data Dictionary

See **[DATA_DICTIONARY.md](DATA_DICTIONARY.md)** for a complete field-by-field reference for all 14 batch entities and the `flight-status` streaming event schema.
