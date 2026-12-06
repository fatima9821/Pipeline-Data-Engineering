import os
from datetime import date
from pathlib import Path

import boto3
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values


def upload_file(local_path: str, bucket: str, key: str) -> None:
    if not bucket:
        raise ValueError("S3_BUCKET is empty. Set it in your .env file.")
    boto3.client("s3").upload_file(local_path, bucket, key)


def _connection():
    return psycopg2.connect(
        host=os.environ["ANALYTICS_DB_HOST"],
        port=os.environ.get("ANALYTICS_DB_PORT", "5432"),
        dbname=os.environ["ANALYTICS_DB_NAME"],
        user=os.environ["ANALYTICS_DB_USER"],
        password=os.environ["ANALYTICS_DB_PASSWORD"],
    )


def load_weather(csv_path: str) -> int:
    frame = pd.read_csv(csv_path)
    records = [
        (r.date, r.temperature_max_c, r.temperature_min_c,
         r.precipitation_sum_mm, r.wind_speed_max_kmh)
        for r in frame.itertuples(index=False)
    ]
    sql = """
        INSERT INTO weather_daily
        (date, temperature_max_c, temperature_min_c,
         precipitation_sum_mm, wind_speed_max_kmh)
        VALUES %s
        ON CONFLICT (date) DO UPDATE SET
          temperature_max_c = EXCLUDED.temperature_max_c,
          temperature_min_c = EXCLUDED.temperature_min_c,
          precipitation_sum_mm = EXCLUDED.precipitation_sum_mm,
          wind_speed_max_kmh = EXCLUDED.wind_speed_max_kmh,
          ingested_at = NOW()
    """
    with _connection() as conn, conn.cursor() as cur:
        if records:
            execute_values(cur, sql, records)
    return len(records)


def load_airports(csv_path: str) -> int:
    frame = pd.read_csv(csv_path)
    frame = frame.astype(object).where(pd.notna(frame), None)
    records = [tuple(row) for row in frame.itertuples(index=False, name=None)]
    sql = """
        INSERT INTO paris_airports
        (ident, airport_name, municipality, iso_country, latitude, longitude, airport_type)
        VALUES %s
        ON CONFLICT (ident) DO UPDATE SET
          airport_name = EXCLUDED.airport_name,
          municipality = EXCLUDED.municipality,
          iso_country = EXCLUDED.iso_country,
          latitude = EXCLUDED.latitude,
          longitude = EXCLUDED.longitude,
          airport_type = EXCLUDED.airport_type,
          ingested_at = NOW()
    """
    with _connection() as conn, conn.cursor() as cur:
        if records:
            execute_values(cur, sql, records)
    return len(records)
