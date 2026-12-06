import csv
import json
import os
from datetime import date
from pathlib import Path

import requests

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
AIRPORTS_CSV_URL = "https://raw.githubusercontent.com/davidmegginson/ourairports-data/main/airports.csv"


def extract_weather(output_dir: str) -> str:
    """Download a real daily forecast for Paris and save the raw JSON."""
    params = {
        "latitude": 48.8566,
        "longitude": 2.3522,
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max",
        "forecast_days": 7,
        "timezone": "Europe/Paris",
    }
    response = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    response.raise_for_status()
    payload = response.json()
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    path = Path(output_dir) / "weather.json"
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return str(path)


def extract_airports(output_dir: str) -> str:
    """Download the public OurAirports CSV without loading it all into memory."""
    response = requests.get(AIRPORTS_CSV_URL, timeout=90)
    response.raise_for_status()
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    path = Path(output_dir) / "airports.csv"
    path.write_bytes(response.content)
    return str(path)


def extract_all(output_dir: str) -> dict:
    return {
        "weather": extract_weather(output_dir),
        "airports": extract_airports(output_dir),
    }
