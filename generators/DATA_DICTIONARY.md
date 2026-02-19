# Aviation Data Platform — Data Dictionary

Complete field-level reference for all 14 batch data entities and the `flight-status` streaming event schema.

**Key**
- `PK` — Primary key (UUID surrogate)
- `UK` — Unique key (alternate / natural key)
- `FK` — Foreign key (target shown in description)
- `nullable` — Field may be `null` / `None`

> **OLTP design note:** All entities use UUID surrogate primary keys. Foreign-key joins between entities use UUID fields (e.g., `airline_id → airlines.airline_id`). Human-readable natural keys (IATA codes, registration numbers, alphanumeric IDs) are retained alongside UUID FKs for readability and debugging but are **not** the join columns for star-schema modelling.

---

## Fault Injection

All generators support configurable fault injection via the `FAULT_RATE` environment variable (set in `.env` or per-container in `docker-compose.yaml`).

| Variable | Type | Default | Effect |
|----------|------|---------|--------|
| `FAULT_RATE` | float 0.0–1.0 | `0.05` | Probability that any single record receives one injected fault |

With the default 5 % rate, approximately 1 in 20 records will carry a realistic data-quality problem. All injected faults are detected by the entity's existing `DataQualityValidator` and counted in the output envelope's `validation_errors` / `validation_warnings` fields.

**Fault types injected per entity:**

| Entity | Possible faults |
|--------|----------------|
| airports | `iata_code` null or non-alpha; `latitude` / `longitude` out of range; unknown `region` enum; implausible `elevation_ft` |
| airlines | `iata_code` null; `iata_code` wrong length (3 chars); `status` unknown enum; negative `fleet_size` |
| airplanes | `registration_number` null; negative `plane_age`; unknown `plane_status` enum; zero `engines_count` |
| services | `service_id` null; negative `base_price_usd`; `service_name` null |
| routes | `departure_iata` null; negative `distance_km`; negative `daily_frequency`; unknown `route_type` |
| employees | `airline_iata` null; negative `seniority_number`; unknown `role`; negative `experience_years` |
| flights | `flight_iata` null; `airline_iata` null; arrival/departure swapped (temporal inversion); extreme negative `departure_delay_min` |
| crews | `employee_id` null; `duty_end_time` / `duty_start_time` swapped |
| bookings | `booking_id` null; negative `total_fare_usd`; `pnr` too short; unknown `status` enum |
| transactions | `service_id` null; `transaction_id` null; negative `total_price_usd`; zero `quantity` |
| complaints | `complaint_id` null; `flight_iata` null; unknown `severity` enum; extreme `departure_delay_min` |
| maintenance | `registration_number` null; negative `cost_usd`; `completion_date` before `scheduled_date`; unknown `check_type` |
| fuel_logs | `flight_iata` null; negative `planned_trip_fuel_kg`; `fuel_burn_rate_kg_per_km` far above range; negative `uplift_fuel_kg` |
| weather | `airport_iata` null; physically impossible `temperature_c`; negative `wind_speed_kts`; `altimeter_inhg` wildly out of range |

Set `FAULT_RATE=0.0` for clean data. Set `FAULT_RATE=1.0` to stress-test quality pipelines (every record gets one fault). The fault module is `generators/fault_injection.py`.

---

## Table of Contents

1. [airports](#1-airports)
2. [airlines](#2-airlines)
3. [airplanes](#3-airplanes)
4. [services](#4-services)
5. [routes](#5-routes)
6. [employees](#6-employees)
7. [flights](#7-flights)
8. [crews](#8-crews)
9. [weather](#9-weather)
10. [bookings](#10-bookings)
11. [transactions](#11-transactions)
12. [complaints](#12-complaints)
13. [maintenance](#13-maintenance)
14. [fuel_logs](#14-fuel_logs)
15. [flight\_status\_event](#15-flight_status_event)  *(Kafka streaming — `flight-status` topic)*

---

## 1. airports

**MinIO path:** `raw/airports/`
**Generator:** `generate_airports_data(num_records=40)`
**Description:** US airport master data. Primary dimension entity; all other entities that reference a physical location join to this table via `airport_id` (UUID FK).

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `airport_id` | string (UUID) | PK | Surrogate primary key — used as FK target by airlines, routes, employees, flights |
| `airport_name` | string | | Full official name (e.g., "Chicago O'Hare International Airport") |
| `iata_code` | string (3 chars) | UK | IATA airport code (e.g., "ORD") — natural key retained for readability |
| `icao_code` | string (4 chars) | UK | ICAO code, K-prefixed for US airports (e.g., "KORD") |
| `latitude` | float | | Decimal latitude; positive = North |
| `longitude` | float | | Decimal longitude; negative = West for US airports |
| `elevation_ft` | int | | Airport elevation above mean sea level in feet |
| `geoname_id` | int | | GeoNames geographic database identifier |
| `timezone` | string | | IANA timezone name (e.g., "America/Chicago") |
| `gmt_offset` | int | | Standard UTC offset in hours (e.g., -6 for CST; does not adjust for DST) |
| `phone_number` | string | | Airport operations phone number |
| `country_name` | string | | Always "United States" for this dataset |
| `country_iso2` | string (2 chars) | | Always "US" |
| `state_name` | string | | Full US state name (e.g., "Illinois") |
| `state_code` | string (2 chars) | | USPS state abbreviation (e.g., "IL") |
| `city_name` | string | | City served by the airport |
| `city_iata_code` | string (3 chars) | | City IATA code (may differ from airport IATA for multi-airport cities) |
| `region` | string | | Geographic region: `West`, `Northeast`, `South`, `Midwest` |
| `climate_zone` | string | | Climate classification: `mediterranean`, `tropical`, `humid_continental`, `subtropical`, `humid_subtropical` — used by weather generator |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

---

## 2. airlines

**MinIO path:** `raw/airlines/`
**Generator:** `generate_airlines_data(num_records=30, airports=None)`
**Description:** US airline carrier dimension. Airlines are assigned hub airports from the airport pool; `hub_airport_id` UUID FK links to the primary hub and drives the hub-spoke route topology.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `airline_id` | string (UUID) | PK | Surrogate primary key — used as FK target by airplanes, routes, employees, flights, crews, maintenance |
| `airline_name` | string | | Full airline name (e.g., "Delta Air Lines") |
| `iata_code` | string (2 chars) | UK | IATA airline designator (e.g., "DL") — natural key retained for readability |
| `icao_code` | string (3 chars) | UK | ICAO airline designator (e.g., "DAL") |
| `callsign` | string | | FAA radio callsign (e.g., "DELTA") |
| `hub_airport_id` | string (UUID) | FK | Primary hub airport → `airports.airport_id` |
| `hub_iata_codes` | array of strings | | All hub IATA codes (1–3 entries based on fleet size) — retained as readable reference |
| `country_iso2` | string (2 chars) | | Always "US" |
| `country_name` | string | | Always "United States" |
| `date_founded` | int | | Year airline was founded |
| `iata_prefix_accounting` | int | | 3-digit IATA numeric code used in ticketing |
| `fleet_size` | int | | Total number of active aircraft in fleet |
| `fleet_average_age` | float | | Fleet average age in years |
| `status` | string | | `active` or `inactive` |
| `type` | string | | Always "scheduled" |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

---

## 3. airplanes

**MinIO path:** `raw/airplanes/`
**Generator:** `generate_airplanes_data(num_records=100, airlines=None)`
**Description:** Individual aircraft dimension. Aircraft are distributed across airlines proportionally by fleet size. Each airplane has a UUID PK and a UUID FK to its operating airline.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `airplane_id` | string (UUID) | PK | Surrogate primary key — used as FK target by flights, maintenance, fuel_logs |
| `aircraft_type_iata` | string | | Standard IATA equipment type code (e.g., "B737", "A320") — used as the join key into fuel burn rate and seat capacity lookup tables in downstream generators |
| `iata_type` | string | | Full aircraft type name with series (e.g., "Boeing 737-800") |
| `model_code` | string | | Short model code (e.g., "737") |
| `model_name` | string | | Common model name (e.g., "737-800") |
| `manufacturer` | string | | Manufacturer name (e.g., "Boeing", "Airbus") |
| `registration_number` | string | UK | FAA N-number tail registration (e.g., "N12345AB") — natural key retained for readability |
| `airline_id` | string (UUID) | FK | Operating airline → `airlines.airline_id` |
| `airline_iata` | string (2 chars) | | Operating airline IATA code — natural key retained for readability |
| `iata_code_long` | string | | Long-form IATA equipment type code |
| `iata_code_short` | string | | Short numeric IATA equipment code |
| `construction_number` | string (int) | | Manufacturer's serial number (MSN) |
| `icao_code_hex` | string (6 hex) | | ICAO 24-bit address in hex (used for ADS-B transponder) |
| `line_number` | string (int) | | Production line sequence number |
| `engines_count` | int | | Number of engines: 2 or 4 |
| `engines_type` | string | | `JET`, `TURBOPROP`, or `PISTON` |
| `plane_age` | int | | Aircraft age in years (derived from delivery date) |
| `plane_class` | string | | `Passenger` or `Cargo` |
| `plane_status` | string | | `active`, `stored`, `maintenance`, `retired`, `scrapped` |
| `plane_owner` | string | | Owner company name (may differ from operating airline for leased aircraft) |
| `plane_series` | string | | Aircraft series variant |
| `delivery_date` | string (ISO-8601) | | Date aircraft was delivered to first operator |
| `first_flight_date` | string (ISO-8601) | | Date of aircraft's first flight |
| `registration_date` | string (ISO-8601) | | Date of current FAA registration |
| `rollout_date` | string (ISO-8601) | | Date aircraft rolled out of final assembly |
| `test_registration_number` | string | nullable | Manufacturer test registration number |
| `production_line` | string | | Production line facility name |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

---

## 4. services

**MinIO path:** `raw/services/`
**Generator:** `generate_services_data()`
**Description:** Catalogue of purchasable services offered on flights. Includes in-flight retail, ground services, premium add-ons, and baggage. Service records carry an alphanumeric PK (`SVC001` etc.) used as FK by transactions.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `service_id` | string | PK | Service code (e.g., "SVC001") — used as FK by `transactions.service_id` |
| `service_name` | string | | Display name of the service |
| `base_price_usd` | float | | Base price in USD before any dynamic adjustments |
| `description` | string | | Human-readable description of what the service provides |
| `category` | string | | `In-Flight`, `Ground Services`, `Premium`, `Special Assistance`, `Baggage` |
| `currency` | string | | Always "USD" |
| `taxable` | boolean | | Whether the service is subject to sales tax |
| `availability` | string | | `all_flights`, `international_only`, `long_haul_only` |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

> **Note:** Service IDs SVC012–SVC013 (baggage), SVC014–SVC018 (ground), SVC028–SVC029 (seat selection) are pre-flight services filtered out of in-flight transaction generation.

---

## 5. routes

**MinIO path:** `raw/routes/`
**Generator:** `generate_hub_spoke_routes(airports, airlines)`
**Description:** Scheduled flight routes in a hub-spoke network. Each route has a UUID PK and UUID FKs to origin airport, destination airport, and operating airline. All nested fields are stored flat. Includes coordinates for both endpoints to support geospatial queries without joining to airports.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `route_id` | string (UUID) | PK | Surrogate primary key — used as FK target by flights |
| `origin_airport_id` | string (UUID) | FK | Departure airport → `airports.airport_id` |
| `dest_airport_id` | string (UUID) | FK | Arrival airport → `airports.airport_id` |
| `airline_id` | string (UUID) | FK | Operating airline → `airlines.airline_id` |
| `departure_iata` | string (3 chars) | | Departure airport IATA code — natural key |
| `departure_icao` | string (4 chars) | | Departure airport ICAO code |
| `departure_airport_name` | string | | Departure airport full name |
| `departure_timezone` | string | | Departure airport IANA timezone |
| `departure_terminal` | string | | Terminal letter/number at departure airport |
| `departure_time` | string (HH:MM:SS) | | Scheduled departure time (local) |
| `arrival_iata` | string (3 chars) | | Arrival airport IATA code — natural key |
| `arrival_icao` | string (4 chars) | | Arrival airport ICAO code |
| `arrival_airport_name` | string | | Arrival airport full name |
| `arrival_timezone` | string | | Arrival airport IANA timezone |
| `arrival_terminal` | string | | Terminal letter/number at arrival airport |
| `arrival_time` | string (HH:MM:SS) | | Scheduled arrival time (local) |
| `airline_iata` | string (2 chars) | | Operating airline IATA code — natural key |
| `airline_icao` | string (3 chars) | | Operating airline ICAO code |
| `airline_name` | string | | Operating airline name |
| `airline_callsign` | string | | Airline radio callsign |
| `flight_number` | string (int) | | Numeric flight number |
| `flight_iata` | string | UK | Composed IATA flight identifier (e.g., "AA1234") |
| `flight_icao` | string | | Composed ICAO flight identifier |
| `origin_latitude` | float | | Departure airport decimal latitude |
| `origin_longitude` | float | | Departure airport decimal longitude |
| `dest_latitude` | float | | Arrival airport decimal latitude |
| `dest_longitude` | float | | Arrival airport decimal longitude |
| `distance_km` | float | | Great-circle distance between airports in kilometres |
| `estimated_duration_hours` | float | | Estimated block time (wheels-up to wheels-down) in hours |
| `route_type` | string | | `domestic` or `long-haul` |
| `daily_frequency` | int | | Number of daily departures on this route |
| `frequency_index` | int | | Departure sequence within the day (1-indexed; first departure = 1) |
| `is_hub_route` | boolean | | `true` if at least one endpoint is an airline hub |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

---

## 6. employees

**MinIO path:** `raw/employees/`
**Generator:** `generate_employees_data(airlines, num_per_airline=40)`
**Description:** Flight crew employee dimension. Each employee has a UUID PK, a human-readable `employee_number` as the alternate key, and UUID FKs to their airline and home base airport. Used by crew generator for FAA Part 117 scheduling.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `employee_id` | string (UUID) | PK | Surrogate primary key — used as FK target by crews |
| `employee_number` | string | UK | Human-readable identifier (e.g., "E10042") — retained as alternate key |
| `name` | string | | Full legal name |
| `role` | string | | `Captain`, `First Officer`, `Purser`, `Flight Attendant` |
| `email` | string | | Corporate email derived from name and airline slug |
| `phone` | string | | Contact phone number |
| `hire_date` | string (ISO-8601) | | Date of hire |
| `airline_id` | string (UUID) | FK | Employing airline → `airlines.airline_id` |
| `airline_name` | string | | Airline full name — natural key retained for readability |
| `airline_iata` | string (2 chars) | | Airline IATA code — natural key retained for readability |
| `airline_icao` | string (3 chars) | | Airline ICAO code — natural key retained for readability |
| `base_airport_id` | string (UUID) | FK | Employee domicile airport → `airports.airport_id` |
| `base_airport_iata` | string (3 chars) | | Domicile airport IATA code — natural key retained for readability |
| `status` | string | | `Active`, `On Leave`, `Training`, `Suspended`, `Terminated` |
| `certification_level` | string | | Highest certification held (e.g., "ATP", "CPL") |
| `experience_years` | int | | Total years of aviation experience |
| `years_at_airline` | int | | Years with current airline |
| `seniority_number` | int | | Per-airline seniority rank (resets to 1 for each carrier) |
| `annual_salary_usd` | int | | Annual base salary in USD (scales with role and seniority) |
| `employee_type` | string | | Always "Flight Crew" |
| `last_training_date` | string (ISO-8601) | | Date of last recurrent training |
| `next_training_due` | string (ISO-8601) | | Date next training is required |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

---

## 7. flights

**MinIO path:** `raw/flights/`
**Generator:** `generate_flights_data(routes, airplanes, num_records=10)`
**Description:** Individual flight operations — the central fact table. Each flight has a UUID PK and UUID FKs to route, airline, airplane, origin airport, and destination airport. All fields are stored flat (no nested objects). All timestamps carry a `_utc` suffix and are stored as ISO-8601 strings in UTC. The `live` position block is absent; real-time position is computed by the streaming producer (`flight_status_producer.py`).

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `flight_id` | string (UUID) | PK | Surrogate primary key — used as FK target by bookings, crews, transactions, complaints, fuel_logs |
| `route_id` | string (UUID) | FK | Source route → `routes.route_id` |
| `airline_id` | string (UUID) | FK | Operating airline → `airlines.airline_id` |
| `airplane_id` | string (UUID) | FK | Assigned aircraft → `airplanes.airplane_id` |
| `origin_airport_id` | string (UUID) | FK | Departure airport → `airports.airport_id` |
| `dest_airport_id` | string (UUID) | FK | Arrival airport → `airports.airport_id` |
| `flight_date` | string (YYYY-MM-DD) | | Operating date of the flight |
| `flight_status` | string | | `scheduled`, `active`, `landed`, `cancelled` |
| `flight_iata` | string | UK | Composed IATA flight identifier (e.g., "DL1234") — natural alternate key |
| `flight_number` | string (int) | | Numeric portion of the flight number |
| `flight_icao` | string | | Composed ICAO flight identifier |
| `airline_iata` | string (2 chars) | | Operating airline IATA code — natural key retained |
| `airline_icao` | string (3 chars) | | Operating airline ICAO code — natural key retained |
| `airline_name` | string | | Operating airline name — natural key retained |
| `registration_number` | string | | Aircraft tail number — natural key retained |
| `aircraft_type_iata` | string | | IATA equipment type code (e.g., "B738") |
| `icao24` | string (6 hex) | | ADS-B transponder hex code |
| `origin_iata` | string (3 chars) | | Departure airport IATA code — natural key retained |
| `origin_icao` | string (4 chars) | | Departure airport ICAO code |
| `origin_airport_name` | string | | Departure airport full name |
| `origin_timezone` | string | | Departure airport IANA timezone |
| `origin_latitude` | float | | Departure airport decimal latitude |
| `origin_longitude` | float | | Departure airport decimal longitude |
| `dest_iata` | string (3 chars) | | Arrival airport IATA code — natural key retained |
| `dest_icao` | string (4 chars) | | Arrival airport ICAO code |
| `dest_airport_name` | string | | Arrival airport full name |
| `dest_timezone` | string | | Arrival airport IANA timezone |
| `dest_latitude` | float | | Arrival airport decimal latitude |
| `dest_longitude` | float | | Arrival airport decimal longitude |
| `departure_scheduled_utc` | string (ISO-8601) | | Scheduled departure time (UTC) |
| `departure_estimated_utc` | string (ISO-8601) | | Estimated departure time (UTC) |
| `departure_actual_utc` | string (ISO-8601) | nullable | Actual departure time (UTC); null for future/active flights |
| `departure_delay_min` | int | | Departure delay in minutes (negative = early) |
| `departure_terminal` | string | | Departure terminal |
| `departure_gate` | string | | Departure gate (letter + number) |
| `arrival_scheduled_utc` | string (ISO-8601) | | Scheduled arrival time (UTC) |
| `arrival_estimated_utc` | string (ISO-8601) | | Estimated arrival time (UTC) |
| `arrival_actual_utc` | string (ISO-8601) | nullable | Actual arrival time (UTC); null for scheduled/active flights |
| `arrival_delay_min` | int | | Arrival delay in minutes |
| `arrival_terminal` | string | | Arrival terminal |
| `arrival_gate` | string | | Arrival gate |
| `arrival_baggage_claim` | string | | Baggage claim carousel identifier |
| `distance_km` | float | | Great-circle route distance in kilometres |
| `estimated_duration_hours` | float | | Scheduled block time in hours |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

---

## 8. crews

**MinIO path:** `raw/crews/`
**Generator:** `generate_crew_data(flights, employees)`
**Description:** Crew roster assignments linking employees to flights. FAA Part 117 10-hour minimum rest is enforced per employee across assignments. Each roster entry has a UUID PK and UUID FKs to the employee, flight, and airline. Denormalised fields (name, role, departure/arrival airport) are not stored in roster records — join to employees and flights instead.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `roster_id` | string (UUID) | PK | Surrogate primary key |
| `employee_id` | string (UUID) | FK | Assigned crew member → `employees.employee_id` |
| `flight_id` | string (UUID) | FK | Assigned flight → `flights.flight_id` |
| `airline_id` | string (UUID) | FK | Operating airline → `airlines.airline_id` |
| `flight_iata` | string | | Flight IATA code — natural key retained for readability |
| `flight_date` | string (YYYY-MM-DD) | | Operating date — retained as partition/filter context |
| `check_in_time` | string (ISO-8601) | | Crew check-in time (typically 90 min before departure) |
| `duty_start_time` | string (ISO-8601) | | Start of duty period (FAA Part 117 reference point) |
| `duty_end_time` | string (ISO-8601) | | End of duty period (departure delay + flight time + post-flight) |
| `status` | string | | `Assigned`, `Completed`, `Cancelled`, `On Standby`, `In Progress` |
| `flight_duration_category` | string | | `short_haul` (<3 hrs), `medium_haul` (3–8 hrs), `long_haul` (>8 hrs) — per FAA Part 117 augmented crew threshold |
| `base_airport_match` | boolean | | `true` if crew member's home base matches the departure airport |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

> **Join for role/name:** `roster_id → employees.employee_id` (role, name, certification) and `flight_id → flights.flight_id` (origin/dest airports, times).

---

## 9. weather

**Kafka topic:** `weather-data` | **MinIO path:** `raw/weather/date=YYYY-MM-DD/weather_HHMMSS.json`
**Producer:** `generate_weather.py` — runs inside the `weather-producer` Docker container (not Airflow)
**Description:** METAR-format weather observations per airport. The `weather-producer` container writes each observation simultaneously to the Kafka topic `weather-data` and directly to MinIO (date-partitioned). Observations are generated every 10 minutes. Climate zone profiles drive seasonal temperature and precipitation patterns.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `observation_id` | string | PK | Composed identifier: `WX-{IATA}-{timestamp}` |
| `airport_iata` | string (3 chars) | FK | Observing airport → `airports.iata_code` (natural key join) |
| `airport_icao` | string (4 chars) | FK | Observing airport ICAO code → `airports.icao_code` |
| `airport_name` | string | | Airport name (snapshot at generation time) |
| `climate_zone` | string | | Airport climate zone (from airport record) |
| `observation_time` | string (ISO-8601) | | Observation timestamp (UTC) |
| `date` | string (YYYY-MM-DD) | | Observation date |
| `temperature_c` | float | | Air temperature in degrees Celsius |
| `dewpoint_c` | float | | Dew point temperature in degrees Celsius |
| `wind_direction_deg` | int | | Wind direction in degrees true (0–360) |
| `wind_speed_kts` | float | | Wind speed in knots |
| `wind_gust_kts` | float | nullable | Wind gust speed in knots; present when speed ≥ 15 kts and random trigger fires |
| `wind_metar` | string | | METAR-format wind group (e.g., `27015G25KT`) |
| `visibility_sm` | string | | Prevailing visibility in statute miles (e.g., "10", "1/4") |
| `cloud_cover` | string | | METAR sky condition: `CLR`, `FEW`, `SCT`, `BKN`, `OVC` |
| `ceiling_ft` | int | nullable | Cloud ceiling in hundreds of feet; null if `CLR` |
| `weather_phenomena` | array of strings | | Active weather codes (e.g., `["RA"]`, `["-SN", "BR"]`); empty array if none |
| `altimeter_inhg` | float | | Altimeter setting in inches of mercury |
| `altimeter_metar` | string | | METAR altimeter group (e.g., "A2992") |
| `flight_category` | string | | FAA flight rules category: `VFR`, `MVFR`, `IFR`, `LIFR` |
| `raw_ob` | string | | Complete raw METAR observation string (e.g., `KORD 151355Z 27015G25KT 3SM -SN BKN015 M04/M08 A2967`) |
| `metar_type` | string | | Always "AUTO" (automated observation station) |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

**Weather phenomena codes:**

| Code | Meaning |
|------|---------|
| `FG` | Fog (visibility < ¼ SM) |
| `BR` | Mist (visibility ¼–6 SM) |
| `RA` | Rain (`-RA` light, `RA` moderate, `+RA` heavy) |
| `SN` | Snow (`-SN` light, `SN` moderate, `+SN` heavy) |
| `FZRA` | Freezing rain (temp 0°C to −2°C) |
| `TS` | Thunderstorm |
| `DU` | Dust (arid regions, summer) |

---

## 10. bookings

**MinIO path:** `raw/bookings/`
**Generator:** `generate_bookings_data(flights)`
**Description:** Passenger booking records. One record per passenger per flight. Covers the complete booking lifecycle from advance purchase through boarding or no-show. Load factor 78–95%. Denormalised fields (flight date, airline, aircraft type, capacity, distance, flight category) are not stored — obtain by joining to `flights` and `airplanes`.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `booking_id` | string (UUID) | PK | Surrogate primary key |
| `flight_id` | string (UUID) | FK | Booked flight → `flights.flight_id` |
| `customer_id` | string (UUID) | | Customer identifier (anonymous per-session UUID) |
| `flight_iata` | string | | Flight IATA code — natural key retained for readability |
| `pnr` | string (6 chars) | UK | Passenger Name Record — 6-character alphanumeric code used for check-in |
| `customer_name` | string | | Passenger full name |
| `customer_email` | string | | Passenger email address |
| `cabin_class` | string | | `Economy`, `Business`, `First` |
| `fare_class` | string (1 char) | | Booking class code: `F`/`A` (First), `J`/`C` (Business), `Y`/`B`/`M` (Economy) |
| `seat_number` | string | | Seat row and letter (e.g., "24A"); position consistent with cabin class |
| `booking_channel` | string | | `Website`, `Mobile App`, `OTA`, `GDS`, `Phone` |
| `booking_time` | string (ISO-8601) | | When the booking was made |
| `days_before_flight` | int | | Days between booking and scheduled departure |
| `base_fare_usd` | float | | Base fare after dynamic pricing multiplier applied |
| `taxes_fees_usd` | float | | Government taxes and airport fees (12–20% of base fare) |
| `total_fare_usd` | float | | `base_fare_usd + taxes_fees_usd` |
| `status` | string | | `Confirmed`, `Checked-in`, `Boarded`, `Cancelled`, `Refund Pending`, `No-show` |
| `loyalty_number` | string | nullable | Frequent flyer number (airline IATA code + 9 digits); null if not enrolled |
| `loyalty_tier` | string | nullable | `Silver`, `Gold`, `Platinum`; null if not enrolled |
| `extra_bag` | boolean | | Whether an additional checked bag was purchased |
| `bag_fee_usd` | float | nullable | Extra bag fee in USD ($30–$75); null if `extra_bag` is false |
| `meal_preference` | string | nullable | `Standard`, `Vegetarian`, `Vegan`, `Kosher`, `Halal`, `Gluten-Free`; null for most economy passengers |
| `cancellation_fee_usd` | float | nullable | Fee charged on passenger-initiated cancellation; null for confirmed bookings |
| `refund_amount_usd` | float | nullable | Amount refunded; airline-initiated cancellations → full refund |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

> **Join for context:** `flight_id → flights.flight_id` (date, route, airline, aircraft, distance, duration).

---

## 11. transactions

**MinIO path:** `raw/transactions/`
**Generator:** `generate_transactions_data(flights, services, transactions_per_flight=5)`
**Description:** In-flight ancillary service purchases. Only in-flight services are included (pre-flight services such as seat selection and baggage are excluded). Transaction times fall within the active flight window. Denormalised fields (airline, departure/arrival times, flight date, service name/category) are not stored — obtain by joining to `flights` and `services`.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `transaction_id` | string (UUID) | PK | Surrogate primary key |
| `flight_id` | string (UUID) | FK | Flight on which purchase occurred → `flights.flight_id` |
| `customer_id` | string (UUID) | | Customer identifier for this transaction |
| `customer_name` | string | | Passenger name |
| `flight_iata` | string | | Flight IATA code — natural key retained for readability |
| `service_id` | string | FK | Purchased service → `services.service_id` |
| `quantity` | int | | Number of units purchased |
| `unit_price_usd` | float | | Price per unit at time of purchase |
| `total_price_usd` | float | | `quantity × unit_price_usd` |
| `currency` | string | | Always "USD" |
| `transaction_time` | string (ISO-8601) | | Time of purchase; within the flight's airborne window |
| `payment_method` | string | | `credit_card`, `debit_card`, `miles` |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

> **Join for context:** `flight_id → flights.flight_id` (airline, route, date, times); `service_id → services.service_id` (service name, category, base price).

---

## 12. complaints

**MinIO path:** `raw/complaints/`
**Generator:** `generate_complaints_data(flights, transactions)`
**Description:** Customer service complaints filed after a flight. Volume is correlated with flight performance: cancelled flights generate 5–9 complaints, 3+ hour delays generate 2–4, normal flights generate 0–2. Snapshot facts (`departure_delay_min`, `flight_status_at_time`) capture the operational state at the time of the complaint and are stored in the record to preserve historical accuracy.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `complaint_id` | string (UUID) | PK | Surrogate primary key |
| `flight_id` | string (UUID) | FK | Related flight → `flights.flight_id` |
| `customer_id` | string (UUID) | | Customer who filed the complaint |
| `flight_iata` | string | | Flight IATA code — natural key retained for readability |
| `customer_name` | string | | Customer name |
| `issue_type` | string | | Complaint category: `Flight Delay`, `Flight Cancellation`, `Lost Luggage`, `Damaged Luggage`, `Poor Service`, `Food Quality`, `Overcharging`, `Seat Issue`, `WiFi Not Working`, `Boarding Issue` |
| `severity` | string | | `Minor`, `Moderate`, `Severe` |
| `description` | string | | Free-text description of the complaint |
| `complaint_time` | string (ISO-8601) | | When the complaint was filed (1 hour to 7 days after arrival) |
| `complaint_channel` | string | | `Online Portal`, `Email`, `Phone`, `Airport Counter`, `Mobile App` |
| `status` | string | | `Open`, `Under Review`, `Resolved`, `Closed`, `Escalated` — derived from hours since filing |
| `response_time` | string (ISO-8601) | nullable | When the airline responded; null for open complaints |
| `refund_requested` | boolean | | Whether customer requested a refund or compensation |
| `refund_amount_usd` | float | nullable | Refund offered; null if not requested or still open |
| `linked_transaction_id` | string (UUID) | FK nullable | Related in-flight purchase → `transactions.transaction_id`; null if not service-related |
| `flight_status_at_time` | string | | **Snapshot fact** — flight status when complaint was filed (may differ from current status) |
| `departure_delay_min` | int | | **Snapshot fact** — departure delay in minutes at time of flight (preserved for complaint analysis) |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

> **Snapshot facts:** `flight_status_at_time` and `departure_delay_min` are stored in the complaint record rather than derived by join because they represent conditions at the time the complaint occurred. A flight's status may have subsequently changed.

---

## 13. maintenance

**MinIO path:** `raw/maintenance/`
**Generator:** `generate_maintenance_data(airplanes)`
**Description:** Aircraft maintenance history and schedule. Records span the full operational life of each aircraft. AOG (Aircraft-on-Ground) events are unscheduled and frequency-correlated with aircraft age. Each record has a UUID PK, a human-readable `maintenance_number` as the alternate key, and UUID FKs to the airplane and airline.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `maintenance_id` | string (UUID) | PK | Surrogate primary key |
| `maintenance_number` | string | UK | Human-readable identifier (e.g., "MNT-N12345AB-0001") — retained as alternate key |
| `airplane_id` | string (UUID) | FK | Aircraft being maintained → `airplanes.airplane_id` |
| `airline_id` | string (UUID) | FK | Operating airline → `airlines.airline_id` |
| `registration_number` | string | | Aircraft tail number — natural key retained for readability |
| `airline_iata` | string (2 chars) | | Airline IATA code — natural key retained for readability |
| `check_type` | string | | `A-Check`, `B-Check`, `C-Check`, `D-Check`, `AOG` |
| `maintenance_category` | string | | `Line Maintenance`, `Light Maintenance`, `Heavy Maintenance`, `Heavy Overhaul`, `Unscheduled / AOG` |
| `scheduled_date` | string (YYYY-MM-DD) | | Date maintenance was scheduled to begin. **Date-only format** — no time component, no timezone suffix. |
| `completion_date` | string (ISO-8601) | nullable | Full UTC timestamp when maintenance was completed (e.g., `"2024-01-15T10:30:00+00:00"`); null for future/in-progress events. **Note:** when comparing with `scheduled_date` in code, parse both to `.date()` objects to avoid naive vs aware datetime mismatch. |
| `duration_hours` | float | nullable | Total maintenance duration in hours; null until completed |
| `maintenance_base` | string | | MRO facility code (e.g., "MRO-ORD") |
| `technician_count` | int | | Number of technicians assigned |
| `parts_replaced` | array of strings | | List of components replaced or overhauled |
| `cost_usd` | float | | Total maintenance cost in USD |
| `status` | string | | `Scheduled`, `In Progress`, `Completed`, `Deferred`, `Cancelled` |
| `description` | string | | Description of maintenance work scope |
| `airworthiness_directive` | string | nullable | FAA Airworthiness Directive reference (e.g., "AD 2023-14-03"); applies to ~30% of C/D-Checks |
| `next_due_date` | string (YYYY-MM-DD) | nullable | Projected date of next check of this type; null for AOG events |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

**Check intervals and cost ranges:**

| Check | Calendar Interval | Duration | Cost Range | Technicians |
|-------|------------------|----------|-----------|-------------|
| A-Check | 30–60 days | 6–24 hrs | $5K–$30K | 2–5 |
| B-Check | 120–180 days | 24–72 hrs | $20K–$100K | 4–10 |
| C-Check | 18–24 months | 1–2 weeks | $500K–$2M | 20–60 |
| D-Check | 8–12 years | 1–2 months | $3M–$10M | 80–200 |
| AOG | Unscheduled | 2–72 hrs | $5K–$500K | 2–15 |

---

## 14. fuel_logs

**MinIO path:** `raw/fuel_logs/`
**Generator:** `generate_fuel_logs_data(flights)`
**Description:** Per-flight fuel consumption records. One record per non-cancelled flight. Covers planned vs actual burn, FAA-required reserves, airport fuel pricing, and efficiency metrics. Snapshot facts (`departure_airport_type`, `is_international`) capture pricing-tier conditions at the time of fuel uplift — these cannot be reliably derived post-hoc by joining to airports since pricing tiers can change. Physics inputs (distance, duration, aircraft type, dep/arr IATA) are used internally to compute fuel quantities but are not stored — obtain by joining to `flights` and `airplanes`.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `fuel_log_id` | string (UUID) | PK | Surrogate primary key |
| `flight_id` | string (UUID) | FK | Associated flight → `flights.flight_id` |
| `airplane_id` | string (UUID) | FK | Aircraft that consumed fuel → `airplanes.airplane_id` |
| `flight_iata` | string | | Flight IATA code — natural key retained for readability |
| `registration_number` | string | | Aircraft tail number — natural key retained for readability |
| `departure_airport_type` | string | | **Snapshot fact** — `hub` or `spoke` at time of fuel uplift (determines pricing tier) |
| `is_international` | boolean | | **Snapshot fact** — `true` if neither endpoint is in the US hub set (determines reserve rules) |
| `fuel_type` | string | | Always "Jet-A" |
| `planned_trip_fuel_kg` | float | | Fuel planned for trip at nominal burn rate |
| `actual_trip_fuel_kg` | float | | Actual fuel consumed (±12% variation from plan due to wind/ATC/load) |
| `reserve_fuel_kg` | float | | FAA-required reserve: 45 min domestic / 10% trip international |
| `taxi_fuel_kg` | float | | Fuel consumed during ground taxi (both ends, ~12–28 min each) |
| `contingency_fuel_kg` | float | | Additional contingency (3–5% of trip fuel) |
| `uplift_fuel_kg` | float | | Total fuel loaded at departure (`planned + reserve + taxi + contingency`) |
| `landing_fuel_kg` | float | | Fuel remaining upon landing (never below ½ × reserve) |
| `fuel_burn_rate_kg_per_km` | float | | Actual burn rate (kg per km) |
| `nominal_burn_rate_kg_per_km` | float | | Aircraft-type nominal burn rate from performance tables |
| `fuel_efficiency_l_per_100km` | float | | Actual fuel efficiency in litres per 100 km (for cross-aircraft comparison) |
| `burn_variation_pct` | float | | Percentage deviation of actual from plan (positive = above plan) |
| `efficiency_vs_plan_pct` | float | | Efficiency gain vs plan (positive = more efficient than planned) |
| `fuel_price_usd_per_gal` | float | | Jet-A price at departure airport (USD/US gallon) |
| `uplift_gallons` | float | | Total uplift converted to US gallons |
| `fuel_cost_usd` | float | | Total fuel cost (`uplift_gallons × (price + tax)`) |
| `created_at` | string (ISO-8601) | | Record generation timestamp (UTC) |

> **Join for physics context:** `flight_id → flights.flight_id` (distance_km, estimated_duration_hours, origin_iata, dest_iata); `airplane_id → airplanes.airplane_id` (aircraft_type_iata for burn rate lookup).

> **Snapshot facts:** `departure_airport_type` and `is_international` are stored in the fuel log because fuel pricing and reserve rules are determined at the moment of uplift. The hub/spoke classification of an airport could change over time, making a join-derived value unreliable for historical analysis.

**Nominal fuel burn rates by aircraft type (kg/km):**

| Aircraft | Burn Rate | Class |
|----------|-----------|-------|
| DH8 | 2.5 | Narrowbody (turboprop) |
| CRJ | 2.8 | Regional jet |
| CR9 | 3.2 | Regional jet |
| E175 | 3.5 | Regional jet |
| E190 | 4.0 | Regional jet |
| A319 | 4.8 | Narrowbody |
| A320 | 5.0 | Narrowbody |
| A321 | 5.4 | Narrowbody |
| B737 | 5.5 | Narrowbody |
| B738 | 5.7 | Narrowbody |
| B739 | 6.0 | Narrowbody |
| B787 / B788 | 7.8–8.5 | Widebody |
| A359 | 8.8 | Widebody |
| A332 | 9.0 | Widebody |
| A333 | 9.5 | Widebody |
| B772 | 10.5 | Widebody |
| B777 | 11.0 | Widebody |
| B773 | 12.0 | Widebody |
| B747 | 14.0 | Widebody |
| B748 | 14.5 | Widebody |
| A380 / A388 | 17.0 | Widebody |

---

## 15. flight\_status\_event

**Kafka topic:** `flight-status` | **MinIO path:** none (Kafka-only stream)
**Producer:** `flight_status_producer.py` — runs inside the `flight-status-producer` Docker container
**Description:** Real-time flight status event published every 30 seconds for every flight in MinIO `raw/flights/`. One message per flight per poll cycle. Message key = flight IATA code (UTF-8 bytes) — enables per-flight consumer partitioning so a consumer always sees ordered updates for the same flight on the same partition. The producer reads from the flat flight schema and projects into this event structure.

| Field | Type | Key | Description |
|-------|------|-----|-------------|
| `event_type` | string | | Always `"flight_status_update"` |
| `flight_iata` | string | PK (key) | Flight IATA code (e.g., `"AA1234"`) — also used as the Kafka message key |
| `flight_date` | string (YYYY-MM-DD) | | Operating date of the flight |
| `airline_iata` | string (2 chars) | | Operating airline IATA code |
| `airline_name` | string | | Airline full name |
| `status` | string | | Current flight status: `scheduled`, `active`, `landed`, `cancelled` |
| `departure_iata` | string (3 chars) | | Departure airport IATA code |
| `arrival_iata` | string (3 chars) | | Arrival airport IATA code |
| `departure_scheduled` | string (ISO-8601) | | Scheduled departure time (UTC) — sourced from `flights.departure_scheduled_utc` |
| `arrival_scheduled` | string (ISO-8601) | | Scheduled arrival time (UTC) — sourced from `flights.arrival_scheduled_utc` |
| `departure_estimated` | string (ISO-8601) | nullable | Estimated departure time (UTC); null if not updated |
| `arrival_estimated` | string (ISO-8601) | nullable | Estimated arrival time (UTC); null if not updated |
| `departure_actual` | string (ISO-8601) | nullable | Actual departure time (UTC); null if not yet departed |
| `arrival_actual` | string (ISO-8601) | nullable | Actual arrival time (UTC); null if not yet landed |
| `departure_delay_min` | int | | Departure delay in minutes (0 if on-time or early) |
| `arrival_delay_min` | int | | Arrival delay in minutes (0 if on-time or early) |
| `aircraft_registration` | string | | Aircraft tail number — sourced from `flights.registration_number` |
| `aircraft_type` | string | | IATA equipment type code (e.g., `"B738"`) — sourced from `flights.aircraft_type_iata` |
| `route_id` | string (UUID) | nullable | Source route — sourced from `flights.route_id`; null if flight has no linked route |
| `distance_km` | float | nullable | Route distance in kilometres; null if route unknown |
| `timestamp` | string (ISO-8601) | | Event generation time (UTC wall-clock when the producer published the message) |
| `live` | object | | Live position sub-object (see below) |

### `live` sub-object

Present in every event. For non-active flights the object contains only `is_ground: true`.

| Field | Type | Active flights | Non-active flights |
|-------|------|---------------|-------------------|
| `latitude` | float | Current interpolated latitude (±5 decimal places) | — |
| `longitude` | float | Current interpolated longitude (±5 decimal places) | — |
| `altitude_ft` | int | Altitude in feet above MSL (0 on ground) | — |
| `heading_deg` | float | Initial great-circle bearing (degrees true, 0–360) | — |
| `speed_kts` | int | Airspeed in knots (200–420 climb/descent, 460–530 cruise) | — |
| `vertical_speed_fpm` | int | Vertical speed in fpm: `+2000` climb, `0` cruise, `-2000` descent | — |
| `progress_pct` | float | Flight progress 0.0–100.0% between estimated dep/arr times | — |
| `is_ground` | boolean | `false` | `true` |

**Position interpolation method:** Linear interpolation along the rhumb line between departure and arrival coordinates. Bearing is the constant initial great-circle heading. Position is derived entirely from wall-clock time relative to `departure_estimated_utc` and `arrival_estimated_utc` timestamps from the source flight record — no persistent state is maintained between poll cycles.

**Altitude profile:**

| Phase | Progress | Altitude |
|-------|----------|---------|
| Climb | 0–15% | `0 → cruise_alt` proportionally |
| Cruise | 15–85% | `cruise_alt ± random(0, 200)` ft |
| Descent | 85–100% | `cruise_alt → 0` proportionally |

Cruise altitude formula: `min(41,000, max(18,000, distance_km × 28))` feet.
