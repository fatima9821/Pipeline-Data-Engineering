import json
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def transform_weather(json_path: str, output_dir: str) -> str:
    """Normalize Open-Meteo daily arrays into a tabular CSV using Pandas."""
    payload = json.loads(Path(json_path).read_text(encoding="utf-8"))
    daily = payload["daily"]
    frame = pd.DataFrame({
        "date": daily["time"],
        "temperature_max_c": daily["temperature_2m_max"],
        "temperature_min_c": daily["temperature_2m_min"],
        "precipitation_sum_mm": daily["precipitation_sum"],
        "wind_speed_max_kmh": daily["wind_speed_10m_max"],
    })
    numeric = [
        "temperature_max_c", "temperature_min_c",
        "precipitation_sum_mm", "wind_speed_max_kmh",
    ]
    for name in numeric:
        frame[name] = pd.to_numeric(frame[name], errors="coerce")
    frame = frame.dropna(subset=["date"]).drop_duplicates(subset=["date"])
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    output = str(Path(output_dir) / "weather_daily.csv")
    frame.to_csv(output, index=False)
    return output


def transform_airports(csv_path: str, output_dir: str) -> str:
    """Use PySpark local mode to filter public airport data around Paris."""
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("ParisAirportsETL")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        airports = spark.read.option("header", True).option("inferSchema", True).csv(csv_path)
        # Approximate bounding box around Paris; retains nearby airport records.
        paris = airports.filter(
            (col("latitude_deg").between(48.0, 49.2)) &
            (col("longitude_deg").between(1.0, 3.8)) &
            (col("iso_country") == "FR")
        )
        selected = paris.select(
            col("ident").cast("string").alias("ident"),
            col("name").cast("string").alias("airport_name"),
            col("municipality").cast("string").alias("municipality"),
            col("iso_country").cast("string").alias("iso_country"),
            col("latitude_deg").cast("double").alias("latitude"),
            col("longitude_deg").cast("double").alias("longitude"),
            col("type").cast("string").alias("airport_type"),
        ).dropna(subset=["ident"]).dropDuplicates(["ident"])
        rows = selected.collect()
        frame = pd.DataFrame([row.asDict() for row in rows])
        Path(output_dir).mkdir(parents=True, exist_ok=True)
        output = str(Path(output_dir) / "paris_airports.csv")
        frame.to_csv(output, index=False)
        return output
    finally:
        spark.stop()
