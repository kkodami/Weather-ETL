-- ============================================================
-- init.sql — инициализация базы данных weather
-- Запускается автоматически при первом старте контейнера postgres
-- ============================================================

-- Создаём отдельного пользователя и базу для данных о погоде
CREATE USER weather WITH PASSWORD 'weather';
CREATE DATABASE weather OWNER weather;

-- Переключаемся на базу weather
\connect weather

-- Права на базу
GRANT ALL PRIVILEGES ON DATABASE weather TO weather;

-- ──────────────────────────────────────────────────────────
-- Схема
-- ──────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS weather AUTHORIZATION weather;

-- ──────────────────────────────────────────────────────────
-- Основная таблица: почасовые измерения
-- ──────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS weather.hourly_weather (
    id                  BIGSERIAL        PRIMARY KEY,

    -- Идентификаторы
    city                VARCHAR(100)     NOT NULL,
    latitude            DOUBLE PRECISION NOT NULL,
    longitude           DOUBLE PRECISION NOT NULL,
    measured_at         TIMESTAMPTZ      NOT NULL,   -- время измерения

    -- Метрики
    temperature         DOUBLE PRECISION,            -- °C
    humidity            INTEGER,                     -- %
    precipitation       DOUBLE PRECISION,            -- мм
    wind_speed          DOUBLE PRECISION,            -- км/ч
    wind_gusts          DOUBLE PRECISION,            -- км/ч
    surface_pressure    DOUBLE PRECISION,            -- гПа

    -- Код и описание погоды (WMO)
    weather_code        INTEGER,
    weather_description VARCHAR(100),

    -- Производные поля (добавляет Spark)
    temp_category       VARCHAR(50),                 -- Cold / Warm / Hot …

    -- Служебные поля
    fetch_timestamp     TEXT,                        -- когда забрали из API
    processed_at        TIMESTAMPTZ,                 -- когда обработал Spark
    created_at          TIMESTAMPTZ      DEFAULT NOW(),

    -- Уникальный ключ для UPSERT
    CONSTRAINT uq_city_measured_at UNIQUE (city, measured_at)
);

-- ──────────────────────────────────────────────────────────
-- Индексы
-- ──────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_hw_city
    ON weather.hourly_weather (city);

CREATE INDEX IF NOT EXISTS idx_hw_measured_at
    ON weather.hourly_weather (measured_at DESC);

CREATE INDEX IF NOT EXISTS idx_hw_city_date
    ON weather.hourly_weather (city, measured_at DESC);

CREATE INDEX IF NOT EXISTS idx_hw_temp_category
    ON weather.hourly_weather (temp_category);

-- ──────────────────────────────────────────────────────────
-- VIEW: ежедневная агрегация по городу
-- ──────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW weather.daily_summary AS
SELECT
    city,
    DATE(measured_at AT TIME ZONE 'UTC')          AS date,
    ROUND(AVG(temperature)::NUMERIC,   1)          AS avg_temperature,
    ROUND(MIN(temperature)::NUMERIC,   1)          AS min_temperature,
    ROUND(MAX(temperature)::NUMERIC,   1)          AS max_temperature,
    ROUND(AVG(humidity)::NUMERIC,      1)          AS avg_humidity,
    ROUND(SUM(precipitation)::NUMERIC, 2)          AS total_precipitation_mm,
    ROUND(AVG(wind_speed)::NUMERIC,    1)          AS avg_wind_speed_kmh,
    ROUND(MAX(wind_gusts)::NUMERIC,    1)          AS max_wind_gusts_kmh,
    COUNT(*)                                       AS data_points
FROM weather.hourly_weather
GROUP BY city, DATE(measured_at AT TIME ZONE 'UTC')
ORDER BY city, date DESC;

-- ──────────────────────────────────────────────────────────
-- VIEW: последние показания по каждому городу
-- ──────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW weather.latest_weather AS
SELECT DISTINCT ON (city)
    city,
    measured_at,
    temperature,
    humidity,
    precipitation,
    wind_speed,
    weather_description,
    temp_category
FROM weather.hourly_weather
ORDER BY city, measured_at DESC;

-- ──────────────────────────────────────────────────────────
-- Права
-- ──────────────────────────────────────────────────────────
GRANT ALL ON SCHEMA weather TO weather;
GRANT ALL ON ALL TABLES    IN SCHEMA weather TO weather;
GRANT ALL ON ALL SEQUENCES IN SCHEMA weather TO weather;
