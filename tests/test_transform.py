import json
from pathlib import Path

from src.transform import transform_weather


def test_transform_weather_creates_expected_columns(tmp_path):
    payload = {
        "daily": {
            "time": ["2026-01-01", "2026-01-02"],
            "temperature_2m_max": [8.0, 9.0],
            "temperature_2m_min": [2.0, 3.0],
            "precipitation_sum": [0.0, 1.2],
            "wind_speed_10m_max": [12.0, 15.0],
        }
    }
    source = tmp_path / "weather.json"
    source.write_text(json.dumps(payload), encoding="utf-8")
    result = transform_weather(str(source), str(tmp_path / "out"))
    content = Path(result).read_text(encoding="utf-8")
    assert "temperature_max_c" in content
    assert "precipitation_sum_mm" in content
