"""
Load — читаем обработанные Parquet-файлы и делаем UPSERT в PostgreSQL.

Таблица: weather.hourly_weather
Конфликт по (city, measured_at) — обновляем все метрики.
"""

import os
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

logger = logging.getLogger(__name__)

PROCESSED_DATA_PATH = "/data/processed"


# ──────────────────────────────────────────────────
# Утилиты
# ──────────────────────────────────────────────────

def get_db_connection():
    """Создаём соединение с PostgreSQL из переменной окружения."""
    conn_str = os.environ.get(
        "WEATHER_DB_CONN",
        "postgresql://weather:weather@postgres:5432/weather"
    )
    return psycopg2.connect(conn_str)


def read_processed_parquet(date_str: str) -> pd.DataFrame:
    """Читаем все Parquet-файлы за нужную дату."""
    processed_path = Path(f"{PROCESSED_DATA_PATH}/date={date_str}")

    if not processed_path.exists():
        raise FileNotFoundError(f"No processed data at {processed_path}")

    parquet_files = list(processed_path.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files in {processed_path}")

    dfs = [pd.read_parquet(f) for f in parquet_files]
    df = pd.concat(dfs, ignore_index=True)
    logger.info("Read %d records from %s", len(df), processed_path)
    return df


# ──────────────────────────────────────────────────
# Главная функция
# ──────────────────────────────────────────────────

def load_to_postgres(execution_date: datetime = None) -> None:
    """
    Загружает обработанные данные в PostgreSQL.

    Параметры:
        execution_date: дата запуска (из Airflow context).
    """
    if execution_date is None:
        execution_date = datetime.now(timezone.utc)

    date_str = execution_date.strftime("%Y-%m-%d")
    df = read_processed_parquet(date_str)

    upsert_sql = """
        INSERT INTO weather.hourly_weather (
            city, latitude, longitude, measured_at,
            temperature, humidity, precipitation,
            wind_speed, wind_gusts, surface_pressure,
            weather_code, weather_description, temp_category,
            fetch_timestamp, processed_at
        ) VALUES %s
        ON CONFLICT (city, measured_at) DO UPDATE SET
            temperature         = EXCLUDED.temperature,
            humidity            = EXCLUDED.humidity,
            precipitation       = EXCLUDED.precipitation,
            wind_speed          = EXCLUDED.wind_speed,
            wind_gusts          = EXCLUDED.wind_gusts,
            surface_pressure    = EXCLUDED.surface_pressure,
            weather_code        = EXCLUDED.weather_code,
            weather_description = EXCLUDED.weather_description,
            temp_category       = EXCLUDED.temp_category,
            fetch_timestamp     = EXCLUDED.fetch_timestamp,
            processed_at        = EXCLUDED.processed_at;
    """

    def safe_val(val):
        """Преобразуем NaN/NaT → None для psycopg2."""
        if pd.isna(val):
            return None
        return val

    records = [
        (
            row.city,
            safe_val(row.latitude),
            safe_val(row.longitude),
            row.measured_at,
            safe_val(row.temperature),
            safe_val(row.humidity) if pd.notna(row.humidity) else None,
            safe_val(row.precipitation),
            safe_val(row.wind_speed),
            safe_val(row.wind_gusts),
            safe_val(row.surface_pressure),
            int(row.weather_code) if pd.notna(row.weather_code) else None,
            safe_val(row.weather_description),
            safe_val(row.temp_category),
            row.fetch_timestamp,
            row.processed_at,
        )
        for row in df.itertuples(index=False)
    ]

    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            execute_values(cur, upsert_sql, records, page_size=500)
        conn.commit()
        logger.info("Upserted %d records into weather.hourly_weather", len(records))
    except Exception as exc:
        conn.rollback()
        logger.error("DB error during load: %s", exc)
        raise
    finally:
        conn.close()


# ──────────────────────────────────────────────────
# Локальный запуск для отладки
# ──────────────────────────────────────────────────
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_to_postgres()
    print("Load complete.")
