# Weather ETL Pipeline

Пет-проект для стажировки Data Engineer.  
Почасовой ETL-пайплайн на данных о погоде: **Open-Meteo → Parquet (raw) → Spark → Parquet (processed) → PostgreSQL**.

---

## Стек

| Слой          | Инструмент                  |
|---------------|-----------------------------|
| Источник      | [Open-Meteo API](https://open-meteo.com) (бесплатно, без ключа) |
| Оркестрация   | Apache Airflow 2.9          |
| Трансформация | Apache Spark 3.5 (PySpark)  |
| Хранилище     | PostgreSQL 15               |
| Сырой слой    | Parquet (локальный том)      |
| Окружение     | Docker Compose              |

---

## Архитектура

```
┌─────────────────┐     ┌──────────────────────────┐     ┌──────────────────────┐
│  Open-Meteo API │────▶│  Extract (Python)         │────▶│  /data/raw/          │
│  5 городов      │     │  scripts/extract.py       │     │  date=YYYY-MM-DD/    │
│  24 часа/день   │     │  → Parquet (raw layer)    │     │  *.parquet           │
└─────────────────┘     └──────────────────────────┘     └──────────┬───────────┘
                                                                     │
                                                          ┌──────────▼───────────┐
                                                          │  Transform (Spark)   │
                                                          │  spark/transform.py  │
                                                          │  очистка, обогащение │
                                                          └──────────┬───────────┘
                                                                     │
                         ┌──────────────────────────┐     ┌──────────▼───────────┐
                         │  PostgreSQL               │◀────│  Load (Python)       │
                         │  weather.hourly_weather   │     │  scripts/load.py     │
                         │  weather.daily_summary    │     │  UPSERT              │
                         └──────────────────────────┘     └──────────────────────┘
                                        ▲
                         ┌──────────────┴──────────────────┐
                         │  Apache Airflow                  │
                         │  DAG: weather_etl_pipeline       │
                         │  Расписание: @hourly             │
                         └─────────────────────────────────┘
```

### Поток данных

1. **Extract** — Airflow запускает `extract.py` → вызывает Open-Meteo API для 5 городов (Москва, СПб, Новосибирск, Екатеринбург, Казань) → сохраняет Parquet в `/data/raw/date=YYYY-MM-DD/`.
2. **Transform** — Airflow отправляет `transform.py` на Spark через `SparkSubmitOperator` → Spark читает raw Parquet, очищает данные, добавляет категорию температуры и описание погоды по коду WMO → пишет processed Parquet в `/data/processed/date=YYYY-MM-DD/`.
3. **Load** — Airflow запускает `load.py` → читает processed Parquet → делает UPSERT в таблицу `weather.hourly_weather` в PostgreSQL.

---

## Структура проекта

```
weather-etl/
├── dags/
│   └── weather_etl_dag.py     # Airflow DAG
├── spark/
│   └── transform.py           # PySpark трансформация
├── scripts/
│   ├── extract.py             # Extract: Open-Meteo → Parquet
│   └── load.py                # Load: Parquet → PostgreSQL
├── sql/
│   └── init.sql               # DDL: база weather, таблицы, индексы, view
├── data/
│   ├── raw/                   # Сырые данные (Parquet, партиц. по дате)
│   └── processed/             # Обработанные данные (Parquet)
├── docker-compose.yml
├── Dockerfile.airflow
├── requirements.txt
├── .env.example
└── README.md
```

---

## Быстрый старт

### 1. Клонировать репозиторий

```bash
git clone https://github.com/your-username/weather-etl.git
cd weather-etl
```

### 2. Создать директории для данных

```bash
mkdir -p data/raw data/processed
```

### 3. Собрать и поднять контейнеры

```bash
# Собрать образ Airflow с PySpark
docker compose build

# Инициализировать Airflow (только первый раз)
docker compose run --rm airflow-init

# Запустить все сервисы
docker compose up -d
```

### 4. Открыть интерфейсы

| Сервис          | URL                        | Логин / Пароль   |
|-----------------|----------------------------|------------------|
| Airflow Web UI  | http://localhost:8080      | admin / admin    |
| Spark Master UI | http://localhost:8081      | —                |
| PostgreSQL      | localhost:5433            | weather / weather (база: weather) |

### 5. Включить и запустить DAG

В Airflow Web UI найдите DAG `weather_etl_pipeline`, включите его и нажмите **Trigger DAG** для ручного запуска.

---

## Схема PostgreSQL

```sql
-- Основная таблица
weather.hourly_weather (
    id, city, latitude, longitude, measured_at,
    temperature, humidity, precipitation,
    wind_speed, wind_gusts, surface_pressure,
    weather_code, weather_description, temp_category,
    fetch_timestamp, processed_at, created_at
)

-- Готовые view
weather.daily_summary    -- агрегация по дням
weather.latest_weather   -- последние показания по городу
```

### Пример запросов

```sql
-- Средняя температура за последние 7 дней
SELECT city, date, avg_temperature, total_precipitation_mm
FROM weather.daily_summary
WHERE date >= CURRENT_DATE - 7
ORDER BY city, date;

-- Текущая погода по всем городам
SELECT city, measured_at, temperature, weather_description, temp_category
FROM weather.latest_weather;
```

---

## Локальный запуск скриптов (без Docker)

```bash
pip install -r requirements.txt

# Extract
python scripts/extract.py

# Transform
spark-submit spark/transform.py \
  --input-path ./data/raw \
  --output-path ./data/processed \
  --execution-date $(date +%Y-%m-%d)

# Load (нужен запущенный PostgreSQL)
WEATHER_DB_CONN="postgresql://weather:weather@localhost:5432/weather" \
  python scripts/load.py
```

---

## Города

| Город           | Широта | Долгота |
|-----------------|--------|---------|
| Москва          | 55.76  | 37.62   |
| Санкт-Петербург | 59.93  | 30.34   |
| Новосибирск     | 54.99  | 82.92   |
| Екатеринбург    | 56.84  | 60.61   |
| Казань          | 55.83  | 49.07   |

---

## Данные Open-Meteo

Почасовые переменные: `temperature_2m`, `relative_humidity_2m`, `precipitation`, `wind_speed_10m`, `wind_gusts_10m`, `surface_pressure`, `weather_code`.

Производные поля (добавляет Spark):
- `temp_category` — категория температуры (Extreme cold → Hot)
- `weather_description` — текстовое описание по коду WMO
- `date`, `hour` — для удобной фильтрации
