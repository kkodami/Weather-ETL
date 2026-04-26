"""
Extract — забираем почасовой прогноз погоды из Open-Meteo API
и сохраняем в сырой слой (Parquet), партиционированный по дате.

Open-Meteo: бесплатный API, без ключа.
Документация: https://open-meteo.com/en/docs
"""

import logging
import requests
import pandas as pd
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────────
# Города для сбора данных
# ──────────────────────────────────────────────────
CITIES = [
    {"name": "Moscow",           "latitude": 55.7558, "longitude": 37.6176, "timezone": "Europe/Moscow"},
    {"name": "Saint_Petersburg", "latitude": 59.9343, "longitude": 30.3351, "timezone": "Europe/Moscow"},
    {"name": "Novosibirsk",      "latitude": 54.9885, "longitude": 82.9207, "timezone": "Asia/Novosibirsk"},
    {"name": "Yekaterinburg",    "latitude": 56.8389, "longitude": 60.6057, "timezone": "Asia/Yekaterinburg"},
    {"name": "Kazan",            "latitude": 55.8304, "longitude": 49.0661, "timezone": "Europe/Moscow"},
]

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

# Почасовые переменные, которые запрашиваем
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "wind_gusts_10m",
    "surface_pressure",
    "weather_code",
]

RAW_DATA_PATH = "/data/raw"


# ──────────────────────────────────────────────────
# Функции
# ──────────────────────────────────────────────────

def fetch_city_weather(city: dict) -> pd.DataFrame:
    """
    Запрашивает почасовой прогноз для одного города.
    Возвращает DataFrame с сырыми данными.
    """
    params = {
        "latitude":  city["latitude"],
        "longitude": city["longitude"],
        "hourly":    ",".join(HOURLY_VARIABLES),
        "timezone":  city["timezone"],
        "forecast_days": 1,
    }

    response = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()

    hourly = data["hourly"]
    df = pd.DataFrame({
        "city":               city["name"],
        "latitude":           city["latitude"],
        "longitude":          city["longitude"],
        "time":               hourly["time"],
        "temperature_2m":     hourly["temperature_2m"],
        "relative_humidity_2m": hourly["relative_humidity_2m"],
        "precipitation":      hourly["precipitation"],
        "wind_speed_10m":     hourly["wind_speed_10m"],
        "wind_gusts_10m":     hourly["wind_gusts_10m"],
        "surface_pressure":   hourly["surface_pressure"],
        "weather_code":       hourly["weather_code"],
    })

    df["time"] = pd.to_datetime(df["time"])
    return df


def extract_weather(execution_date: datetime = None) -> str:
    """
    Главная функция Extract.

    Параметры:
        execution_date: дата запуска (из Airflow context).
                        Если None — используется текущая дата UTC.

    Возвращает:
        Путь к сохранённому Parquet-файлу.
    """
    if execution_date is None:
        execution_date = datetime.now(timezone.utc)

    date_str  = execution_date.strftime("%Y-%m-%d")
    fetch_ts  = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%S")

    all_dfs = []
    for city in CITIES:
        try:
            logger.info("Fetching weather for %s …", city["name"])
            df = fetch_city_weather(city)
            df["fetch_timestamp"] = fetch_ts
            all_dfs.append(df)
            logger.info("  → %d records received", len(df))
        except Exception as exc:
            logger.error("Failed to fetch %s: %s", city["name"], exc)
            raise

    combined = pd.concat(all_dfs, ignore_index=True)

    # Партиционирование по дате: /data/raw/date=2024-06-15/
    output_dir  = Path(f"{RAW_DATA_PATH}/date={date_str}")
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"weather_{fetch_ts}.parquet"

    combined.to_parquet(
        output_path,
        index=False,
        engine="pyarrow",
        coerce_timestamps="us",          # microseconds — Spark читает, nanoseconds — нет
        allow_truncated_timestamps=True,
    )
    logger.info("Saved %d total records to %s", len(combined), output_path)

    return str(output_path)


# ──────────────────────────────────────────────────
# Локальный запуск для отладки
# ──────────────────────────────────────────────────
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    path = extract_weather()
    print(f"Done: {path}")
