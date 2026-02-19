import json
import os
import random
import logging
import boto3
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from fault_injection import inject_faults
from utils import load_json_from_minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# Climate profiles per zone: governs weather phenomenon probabilities.
# Fog/rain/snow probabilities are per-observation, not daily.
CLIMATE_PROFILES = {
    "mediterranean": {       # CA: dry summers, mild rainy winters
        "fog_prob": 0.10,
        "rain_prob": 0.08,
        "snow_prob": 0.01,
        "ts_prob":   0.04,
        "summer_temp": (15, 35),
        "winter_temp": (5, 18),
        "prevalent_cover": ["CLR", "FEW", "SCT"]
    },
    "tropical": {            # FL: year-round warmth, frequent afternoon thunderstorms
        "fog_prob": 0.04,
        "rain_prob": 0.30,
        "snow_prob": 0.001,
        "ts_prob":   0.25,
        "summer_temp": (26, 38),
        "winter_temp": (15, 26),
        "prevalent_cover": ["CLR", "FEW", "SCT", "BKN"]
    },
    "humid_continental": {   # IL, NY, MI, OH, PA: cold winters with snow
        "fog_prob": 0.09,
        "rain_prob": 0.20,
        "snow_prob": 0.18,
        "ts_prob":   0.10,
        "summer_temp": (18, 34),
        "winter_temp": (-15, 5),
        "prevalent_cover": ["CLR", "SCT", "BKN", "OVC"]
    },
    "subtropical": {         # TX, GA: hot summers, mild winters, occasional ice storms
        "fog_prob": 0.07,
        "rain_prob": 0.22,
        "snow_prob": 0.04,
        "ts_prob":   0.15,
        "summer_temp": (24, 40),
        "winter_temp": (2, 18),
        "prevalent_cover": ["CLR", "FEW", "SCT", "BKN"]
    },
    "humid_subtropical": {   # NC: warm/humid summers, occasional winter snow
        "fog_prob": 0.10,
        "rain_prob": 0.25,
        "snow_prob": 0.07,
        "ts_prob":   0.12,
        "summer_temp": (22, 36),
        "winter_temp": (-2, 15),
        "prevalent_cover": ["CLR", "FEW", "SCT", "BKN"]
    }
}

FALLBACK_CLIMATE = CLIMATE_PROFILES["humid_continental"]


def is_summer(month):
    return month in (6, 7, 8)


def is_winter(month):
    return month in (12, 1, 2)


def get_seasonal_temp_range(climate, month):
    if is_summer(month):
        return climate["summer_temp"]
    elif is_winter(month):
        return climate["winter_temp"]
    # Spring/fall: interpolate midpoint
    s_lo, s_hi = climate["summer_temp"]
    w_lo, w_hi = climate["winter_temp"]
    return ((s_lo + w_lo) // 2, (s_hi + w_hi) // 2)


def generate_weather_conditions(climate, month, temp_c):
    """
    Generate weather phenomena first, then derive cloud cover and visibility from them.
    This preserves the correct causal direction: phenomena → visibility, not the reverse.
    """
    phenomena = []
    high_humidity = random.random() < 0.35  # ~35% of observations have high humidity

    # --- Fog / Mist (requires near-saturation) ---
    if high_humidity and random.random() < climate["fog_prob"]:
        if random.random() < 0.4:
            phenomena.append("FG")      # Dense fog: vis < 5/8 SM
        else:
            phenomena.append("BR")      # Mist: vis 5/8–6 SM

    # --- Precipitation ---
    if random.random() < (climate["rain_prob"] if not is_winter(month) else climate["snow_prob"]):
        if temp_c <= -2:
            intensity = random.choices(["-SN", "SN", "+SN"], weights=[50, 40, 10])[0]
            phenomena.append(intensity)
        elif temp_c <= 2:
            phenomena.append("FZRA")    # Freezing rain
        else:
            intensity = random.choices(["-RA", "RA", "+RA"], weights=[50, 40, 10])[0]
            phenomena.append(intensity)

    # --- Thunderstorms (summer-biased for tropical/subtropical) ---
    ts_prob = climate["ts_prob"] * (1.5 if is_summer(month) else 0.5)
    if random.random() < ts_prob:
        phenomena.append("TS")

    # --- Derive cloud cover and visibility from phenomena ---
    if "FG" in phenomena:
        cover = "OVC"
        base_alt = random.randint(100, 400)
        vis = random.choice(["1/4", "1/2", "3/4", "1"])
    elif "BR" in phenomena:
        cover = random.choice(["BKN", "OVC"])
        base_alt = random.randint(500, 1200)
        vis = random.choice(["2", "3", "4", "5"])
    elif any(p in phenomena for p in ["+SN", "SN", "FZRA"]):
        cover = random.choice(["BKN", "OVC"])
        base_alt = random.randint(400, 2000)
        vis = random.choice(["1", "2", "3"])
    elif "-SN" in phenomena:
        cover = random.choice(["SCT", "BKN"])
        base_alt = random.randint(1000, 3000)
        vis = random.choice(["3", "4", "5", "6"])
    elif "+RA" in phenomena:
        cover = random.choice(["BKN", "OVC"])
        base_alt = random.randint(800, 2500)
        vis = random.choice(["2", "3", "4"])
    elif "RA" in phenomena:
        cover = random.choice(["SCT", "BKN", "OVC"])
        base_alt = random.randint(1500, 4000)
        vis = random.choice(["4", "5", "6", "7"])
    elif "-RA" in phenomena:
        cover = random.choice(["SCT", "BKN"])
        base_alt = random.randint(2000, 5000)
        vis = random.choice(["6", "7", "8", "9"])
    elif "TS" in phenomena:
        cover = random.choice(["BKN", "OVC"])
        base_alt = random.randint(1500, 4000)
        vis = random.choice(["2", "3", "4", "5"])
    else:
        # Clear or partly cloudy
        all_covers = ["CLR", "FEW", "SCT", "BKN", "OVC"]
        weights = [4 if c in climate["prevalent_cover"] else 1 for c in all_covers]
        cover = random.choices(all_covers, weights=weights)[0]

        if cover == "CLR":
            base_alt = 12000
            vis = "10+"
        elif cover == "FEW":
            base_alt = random.randint(4000, 12000)
            vis = "10+"
        elif cover == "SCT":
            base_alt = random.randint(2500, 8000)
            vis = random.choice(["10+", "10", "9"])
        elif cover == "BKN":
            base_alt = random.randint(1500, 5000)
            vis = random.choice(["7", "8", "9", "10+"])
        else:  # OVC
            base_alt = random.randint(800, 4000)
            vis = random.choice(["5", "6", "7", "8"])

    # Cloud layer notation (cover CLR has no altitude)
    if cover == "CLR":
        cloud_str = "CLR"
    else:
        cloud_str = f"{cover}{base_alt // 100:03d}"

    return phenomena, cloud_str, base_alt, vis


def determine_flight_category(vis_str, base_alt):
    """Derive FAA flight category from visibility and ceiling."""
    vis_map = {
        "1/4": 0.25, "1/2": 0.5, "3/4": 0.75, "1": 1.0, "2": 2.0,
        "3": 3.0, "4": 4.0, "5": 5.0, "6": 6.0, "7": 7.0, "8": 8.0,
        "9": 9.0, "10": 10.0, "10+": 10.0
    }
    vis = vis_map.get(vis_str, 10.0)

    if vis < 1 or base_alt < 500:
        return "LIFR"
    elif vis < 3 or base_alt < 1000:
        return "IFR"
    elif vis <= 5 or base_alt <= 3000:
        return "MVFR"
    else:
        return "VFR"


def format_metar_temp(temp_c):
    """
    Format temperature in METAR notation.
    Negative values use the 'M' prefix (e.g., -4°C → M04).
    """
    t = int(round(temp_c))
    if t < 0:
        return f"M{abs(t):02d}"
    return f"{t:02d}"


class WeatherDataQualityValidator:
    """Validates weather data across 6 dimensions."""

    @staticmethod
    def validate_weather(record):
        errors = []
        warnings = []

        required_fields = [
            "airport_icao", "observation_time", "temperature_c",
            "dewpoint_c", "wind_speed_kts", "visibility_sm", "altimeter_inhg"
        ]
        for field in required_fields:
            if record.get(field) is None:
                errors.append(f"Missing field: {field}")

        temp = record.get("temperature_c", 0)
        dewp = record.get("dewpoint_c", 0)
        if dewp > temp:
            errors.append(f"Dewpoint ({dewp}) exceeds temperature ({temp})")

        wspd = record.get("wind_speed_kts", 0)
        if not (0 <= wspd <= 120):
            warnings.append(f"Unusual wind speed: {wspd} kts")

        wdir = record.get("wind_direction_deg")
        if wdir is not None and not (0 <= wdir <= 360):
            errors.append(f"Invalid wind direction: {wdir}")

        altim = record.get("altimeter_inhg", 29.92)
        if not (28.00 <= altim <= 31.50):
            warnings.append(f"Unusual altimeter: {altim} inHg")

        return errors, warnings


def generate_metar_observation(airport, now=None):
    """
    Generate a single METAR-format weather observation for an airport.
    Uses the airport's climate_zone to model realistic conditions.
    """
    if now is None:
        now = datetime.now(timezone.utc)

    month = now.month
    climate_zone = airport.get("climate_zone", "humid_continental")
    climate = CLIMATE_PROFILES.get(climate_zone, FALLBACK_CLIMATE)

    temp_lo, temp_hi = get_seasonal_temp_range(climate, month)
    temp = round(random.uniform(temp_lo, temp_hi), 1)
    spread = random.uniform(1, 20)    # temp-dewpoint spread in °C
    dewp = round(temp - spread, 1)

    phenomena, cloud_str, base_alt, vis = generate_weather_conditions(climate, month, temp)

    wx_str = " ".join(phenomena) + " " if phenomena else ""

    # Wind
    wdir = random.randint(0, 359)
    # Prevailing westerlies in continental US (dominant from W/NW/SW)
    if random.random() < 0.55:
        wdir = random.choice(range(200, 320))
    wspd = random.choices(
        [random.randint(0, 5), random.randint(5, 15), random.randint(15, 30), random.randint(30, 50)],
        weights=[25, 50, 20, 5]
    )[0]

    # Wind gusts: occur when sustained wind >= 15 kts, ~40% probability
    wgst = None
    if wspd >= 15 and random.random() < 0.40:
        wgst = wspd + random.randint(5, 15)

    # Calm wind threshold: < 3 kts
    if wspd < 3:
        wind_metar_str = "00000KT"
    elif wgst:
        wind_metar_str = f"{wdir:03d}{wspd:02d}G{wgst:02d}KT"
    else:
        wind_metar_str = f"{wdir:03d}{wspd:02d}KT"

    # Altimeter (stored in inHg, displayed as A2994 format)
    altim_inhg = round(random.uniform(29.50, 30.50), 2)
    altim_encoded = int(altim_inhg * 100)   # e.g., 29.94 → 2994
    altim_metar = f"A{altim_encoded:04d}"

    flight_cat = determine_flight_category(vis, base_alt)

    # Build raw METAR observation string
    day = now.strftime("%d")
    hour_min = now.strftime("%H%M")
    temp_str = f"{format_metar_temp(temp)}/{format_metar_temp(dewp)}"
    vis_metar = vis.replace("+", "") if vis == "10+" else vis
    raw_ob = (
        f"METAR {airport['icao_code']} {day}{hour_min}Z AUTO "
        f"{wind_metar_str} {vis_metar}SM "
        f"{wx_str}{cloud_str} {temp_str} {altim_metar} RMK AO2"
    )

    record = {
        "observation_id": f"WX-{airport['iata_code']}-{now.strftime('%Y%m%d%H%M')}",
        "airport_iata": airport["iata_code"],
        "airport_icao": airport["icao_code"],
        "airport_name": airport.get("airport_name", "Unknown"),
        "climate_zone": climate_zone,
        "observation_time": now.isoformat(),
        "date": now.strftime("%Y-%m-%d"),
        "temperature_c": temp,
        "dewpoint_c": dewp,
        "wind_direction_deg": wdir,
        "wind_speed_kts": wspd,
        "wind_gust_kts": wgst,
        "wind_metar": wind_metar_str,
        "visibility_sm": vis,
        "cloud_cover": cloud_str,
        "ceiling_ft": base_alt if cloud_str != "CLR" else None,
        "weather_phenomena": phenomena,
        "altimeter_inhg": altim_inhg,
        "altimeter_metar": altim_metar,
        "flight_category": flight_cat,
        "raw_ob": raw_ob,
        "metar_type": "AUTO",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "data_quality_version": "2.0"
    }

    record = inject_faults(record, "weather")
    errors, warnings = WeatherDataQualityValidator.validate_weather(record)
    if errors:
        logging.error(f"Weather validation errors for {airport['iata_code']}: {errors}")
    if warnings:
        logging.warning(f"Weather validation warnings for {airport['iata_code']}: {warnings}")

    return record


if __name__ == "__main__":
    bucket_name = os.getenv("BUCKET_NAME", "aviation-data")
    airports_prefix = "raw/airports/"
    weather_prefix = "raw/weather/"
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:19092,kafka2:19093")
    topic = "weather-data"
    cycle_seconds = 300   # 5-minute METAR cycle

    minio_client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password")
    )

    producer = KafkaProducer(
        bootstrap_servers=kafka_bootstrap.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    logging.info("Weather generator starting — 5-minute METAR cycle")

    while True:
        try:
            airports = load_json_from_minio(minio_client, bucket_name, airports_prefix)
            if not airports:
                logging.warning("No airports found; retrying next cycle")
                time.sleep(cycle_seconds)
                continue

            now = datetime.now(timezone.utc)
            observations = []
            errors_count = 0

            for airport in airports:
                try:
                    obs = generate_metar_observation(airport, now)
                    producer.send(topic, value=obs)
                    observations.append(obs)
                except Exception as e:
                    logging.error(f"Error generating weather for {airport.get('iata_code')}: {e}")
                    errors_count += 1

            producer.flush()

            # Persist to MinIO partitioned by date
            date_str = now.strftime("%Y-%m-%d")
            ts_str = now.strftime("%H%M%S")
            file_name = f"{weather_prefix}date={date_str}/weather_{ts_str}.json"

            minio_client.put_object(
                Bucket=bucket_name,
                Key=file_name,
                Body=json.dumps({"data": observations}, indent=2).encode("utf-8")
            )

            category_counts = {}
            for o in observations:
                fc = o.get("flight_category", "VFR")
                category_counts[fc] = category_counts.get(fc, 0) + 1

            logging.info(
                f"Cycle complete: {len(observations)} METAR observations "
                f"(errors: {errors_count}). "
                f"Flight categories: {category_counts}"
            )

        except Exception as e:
            logging.error(f"Weather cycle error: {e}")

        time.sleep(cycle_seconds)
