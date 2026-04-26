"""
Transform — PySpark job.

Читает сырые Parquet-файлы (/data/raw/date=YYYY-MM-DD),
очищает данные, добавляет производные поля,
записывает результат в /data/processed/date=YYYY-MM-DD.

Запуск вручную:
    spark-submit spark/transform.py \
        --input-path /data/raw \
        --output-path /data/processed \
        --execution-date 2024-06-15
"""

import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, DoubleType, IntegerType, TimestampType

logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────────
# Справочник кодов погоды WMO (weather_code)
# https://open-meteo.com/en/docs#weathervariables
# ──────────────────────────────────────────────────
WMO_CODES = {
    0:  "Clear sky",
    1:  "Mainly clear",   2:  "Partly cloudy",    3:  "Overcast",
    45: "Fog",            48: "Icy fog",
    51: "Light drizzle",  53: "Moderate drizzle",  55: "Dense drizzle",
    61: "Slight rain",    63: "Moderate rain",     65: "Heavy rain",
    66: "Light freezing rain", 67: "Heavy freezing rain",
    71: "Slight snow",    73: "Moderate snow",     75: "Heavy snow",
    77: "Snow grains",
    80: "Slight showers", 81: "Moderate showers",  82: "Violent showers",
    85: "Slight snow showers", 86: "Heavy snow showers",
    95: "Thunderstorm",
    96: "Thunderstorm with hail", 99: "Thunderstorm with heavy hail",
}


def build_wmo_map_expr():
    """Создаём Spark-выражение MAP из словаря WMO_CODES."""
    pairs = []
    for k, v in WMO_CODES.items():
        pairs.append(F.lit(k))
        pairs.append(F.lit(v))
    return F.create_map(*pairs)


def temperature_category(col):
    """Категоризация температуры по диапазонам (°C)."""
    return (
        F.when(col < -20, "Extreme cold")
        .when(col < -10, "Very cold")
        .when(col <   0, "Cold")
        .when(col <  10, "Cool")
        .when(col <  20, "Comfortable")
        .when(col <  30, "Warm")
        .otherwise("Hot")
    )


# ──────────────────────────────────────────────────
# Основная функция трансформации
# ──────────────────────────────────────────────────

def transform_weather(
    input_path: str,
    output_path: str,
    execution_date: str,
    spark_master: str = "local[*]",
) -> None:
    """
    Трансформирует сырые данные за указанную дату.

    Параметры:
        input_path:     корень сырого слоя  (например, /data/raw)
        output_path:    корень обработанного слоя (например, /data/processed)
        execution_date: дата в формате YYYY-MM-DD
        spark_master:   Spark master URL (по умолчанию local[*])
    """
    spark = (
        SparkSession.builder
        .master(spark_master)
        .appName(f"WeatherETL-Transform-{execution_date}")
        .config("spark.sql.session.timeZone", "UTC")
        # Оптимизации для небольших объёмов данных
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_path = f"{input_path}/date={execution_date}"
    logger.info("Reading raw data from: %s", raw_path)

    df_raw = spark.read.parquet(raw_path)

    # ── 1. Очистка ────────────────────────────────
    df_clean = (
        df_raw
        # Удаляем строки без ключевых полей
        .dropna(subset=["temperature_2m", "city", "time"])
        # Фильтр: реалистичный диапазон температур
        .filter(F.col("temperature_2m").between(-80, 60))
        # Фильтр: влажность 0–100 %
        .filter(
            F.col("relative_humidity_2m").isNull() |
            F.col("relative_humidity_2m").between(0, 100)
        )
        # Дедупликация: оставляем первую запись для (city, time)
        .dropDuplicates(["city", "time"])
    )

    # ── 2. Переименование и приведение типов ─────
    wmo_map = build_wmo_map_expr()

    df_transformed = (
        df_clean
        .select(
            F.col("city").cast(StringType()),
            F.col("latitude").cast(DoubleType()),
            F.col("longitude").cast(DoubleType()),
            F.col("time").cast(TimestampType()).alias("measured_at"),
            F.col("temperature_2m").cast(DoubleType()).alias("temperature"),
            F.col("relative_humidity_2m").cast(IntegerType()).alias("humidity"),
            F.col("precipitation").cast(DoubleType()),
            F.col("wind_speed_10m").cast(DoubleType()).alias("wind_speed"),
            F.col("wind_gusts_10m").cast(DoubleType()).alias("wind_gusts"),
            F.col("surface_pressure").cast(DoubleType()),
            F.col("weather_code").cast(IntegerType()),
            F.col("fetch_timestamp").cast(StringType()),
        )
        # ── 3. Обогащение производными полями ───
        .withColumn("weather_description", wmo_map[F.col("weather_code")])
        .withColumn("temp_category",       temperature_category(F.col("temperature")))
        .withColumn("date",                F.to_date(F.col("measured_at")))
        .withColumn("hour",                F.hour(F.col("measured_at")))
        .withColumn("processed_at",        F.current_timestamp())
    )

    # ── 4. Запись результата ─────────────────────
    out_path = f"{output_path}/date={execution_date}"
    logger.info("Writing processed data to: %s", out_path)

    (
        df_transformed
        .repartition(1, "city")   # по одному файлу на город
        .write
        .mode("overwrite")
        .parquet(out_path)
    )

    count = df_transformed.count()
    logger.info("Transform complete: %d records written to %s", count, out_path)

    spark.stop()


# ──────────────────────────────────────────────────
# Точка входа
# ──────────────────────────────────────────────────
if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    parser = argparse.ArgumentParser(description="Weather ETL — Spark Transform")
    parser.add_argument("--input-path",     required=True,            help="Путь к сырым данным")
    parser.add_argument("--output-path",    required=True,            help="Путь для обработанных данных")
    parser.add_argument("--execution-date", required=True,            help="Дата в формате YYYY-MM-DD")
    parser.add_argument("--spark-master",   default="local[*]",       help="Spark master URL")
    args = parser.parse_args()

    transform_weather(args.input_path, args.output_path, args.execution_date, args.spark_master)
