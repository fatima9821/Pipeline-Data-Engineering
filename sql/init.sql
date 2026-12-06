CREATE TABLE IF NOT EXISTS weather_daily (
    date DATE PRIMARY KEY,
    temperature_max_c DOUBLE PRECISION,
    temperature_min_c DOUBLE PRECISION,
    precipitation_sum_mm DOUBLE PRECISION,
    wind_speed_max_kmh DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS paris_airports (
    ident TEXT PRIMARY KEY,
    airport_name TEXT,
    municipality TEXT,
    iso_country TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    airport_type TEXT,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);
