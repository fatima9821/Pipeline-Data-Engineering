from datetime import datetime
from pathlib import Path
import os

from airflow.decorators import dag, task

from src.extract import extract_all
from src.transform import transform_airports, transform_weather
from src.load import upload_file, load_airports, load_weather

BASE = Path("/tmp/data_engineering_pipeline")
RAW = BASE / "raw"
CURATED = BASE / "curated"


@dag(
    dag_id="public_data_etl_pipeline",
    description="Ingest Open-Meteo API and OurAirports CSV into AWS S3 and PostgreSQL",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["data-engineering", "aws-s3", "pyspark", "postgres"],
)
def public_data_etl_pipeline():

    @task
    def extract():
        paths = extract_all(str(RAW))
        return paths

    @task
    def archive_raw(paths: dict):
        bucket = os.environ["S3_BUCKET"]
        run_date = datetime.utcnow().strftime("%Y-%m-%d")
        upload_file(paths["weather"], bucket, f"raw/open_meteo/{run_date}/weather.json")
        upload_file(paths["airports"], bucket, f"raw/ourairports/{run_date}/airports.csv")
        return paths

    @task
    def transform(paths: dict):
        weather_csv = transform_weather(paths["weather"], str(CURATED))
        airports_csv = transform_airports(paths["airports"], str(CURATED))
        return {"weather": weather_csv, "airports": airports_csv}

    @task
    def archive_curated(paths: dict):
        bucket = os.environ["S3_BUCKET"]
        run_date = datetime.utcnow().strftime("%Y-%m-%d")
        upload_file(paths["weather"], bucket, f"curated/weather_daily/{run_date}/weather_daily.csv")
        upload_file(paths["airports"], bucket, f"curated/paris_airports/{run_date}/paris_airports.csv")
        return paths

    @task
    def load_postgres(paths: dict):
        return {
            "weather_rows": load_weather(paths["weather"]),
            "airport_rows": load_airports(paths["airports"]),
        }

    raw_paths = extract()
    archived_raw = archive_raw(raw_paths)
    curated_paths = transform(archived_raw)
    archived_curated = archive_curated(curated_paths)
    load_postgres(archived_curated)


public_data_etl_pipeline()
