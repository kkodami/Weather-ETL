"""
Weather ETL Pipeline DAG
========================

Схема: Extract → Transform → Load
Расписание: каждый час (@hourly)

Задачи:
  1. extract_weather   — Python: вызов Open-Meteo API → raw Parquet
  2. transform_weather — PySpark local[*]: очистка + обогащение → processed Parquet
  3. load_to_postgres  — Python: processed Parquet → PostgreSQL upsert
"""

import sys
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Скрипты лежат в /opt/airflow/scripts (смонтировано через docker-compose)
sys.path.insert(0, "/opt/airflow/scripts")
sys.path.insert(0, "/opt/airflow/spark")

logger = logging.getLogger(__name__)

# ──────────────────────────────────────────────────
# Параметры DAG по умолчанию
# ──────────────────────────────────────────────────
default_args = {
    "owner":            "data-engineer",
    "depends_on_past":  False,
    "start_date":       datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=5),
}

# ──────────────────────────────────────────────────
# Определение DAG
# ──────────────────────────────────────────────────
with DAG(
    dag_id="weather_etl_pipeline",
    default_args=default_args,
    description="Hourly ETL: Open-Meteo → Parquet (raw) → PySpark → Parquet (processed) → PostgreSQL",
    schedule_interval="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["weather", "etl", "open-meteo", "spark", "postgres"],
) as dag:

    # ── 1. Extract ────────────────────────────────
    def _extract(**context):
        from extract import extract_weather

        execution_date = context["execution_date"]
        logger.info("Starting extract for %s", execution_date.strftime("%Y-%m-%d %H:%M"))
        path = extract_weather(execution_date=execution_date)
        context["ti"].xcom_push(key="raw_path", value=path)
        logger.info("Extract done → %s", path)

    extract_task = PythonOperator(
        task_id="extract_weather",
        python_callable=_extract,
        provide_context=True,
    )

    # ── 2. Transform (PySpark local[*]) ───────────
    def _transform(**context):
        import os
        from transform import transform_weather

        execution_date = context["execution_date"]
        date_str = execution_date.strftime("%Y-%m-%d")

        # Spark master берётся из переменной окружения (local[*] по умолчанию)
        spark_master = os.environ.get("SPARK_MASTER", "local[*]")

        logger.info("Starting transform for %s (master=%s)", date_str, spark_master)
        transform_weather(
            input_path="/data/raw",
            output_path="/data/processed",
            execution_date=date_str,
            spark_master=spark_master,
        )
        logger.info("Transform done")

    transform_task = PythonOperator(
        task_id="transform_weather",
        python_callable=_transform,
        provide_context=True,
    )

    # ── 3. Load ───────────────────────────────────
    def _load(**context):
        from load import load_to_postgres

        execution_date = context["execution_date"]
        logger.info("Starting load for %s", execution_date.strftime("%Y-%m-%d"))
        load_to_postgres(execution_date=execution_date)
        logger.info("Load done")

    load_task = PythonOperator(
        task_id="load_to_postgres",
        python_callable=_load,
        provide_context=True,
    )

    # ── Граф зависимостей ─────────────────────────
    extract_task >> transform_task >> load_task
