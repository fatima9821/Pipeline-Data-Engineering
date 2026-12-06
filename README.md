# End-to-End Data Engineering Pipeline

A Dockerized ETL project that ingests **real public data** from the Open-Meteo API and a public CSV, stores raw and curated files in **AWS S3**, transforms data with **Pandas and PySpark**, and loads analytics tables into **PostgreSQL**. Apache Airflow orchestrates the workflow.

> This repository is a reproducible portfolio project scaffold. The first run uses live Open-Meteo data and the OurAirports public CSV. AWS credentials and an S3 bucket are required for the AWS S3 integration.

## Architecture

```text
Open-Meteo API ─────┐
                    ├─> Airflow DAG ─> raw S3 ─> Pandas/PySpark ─> curated S3
OurAirports CSV ────┘                                      └────> PostgreSQL
```

## Stack

- Python 3.11
- Apache Airflow (Docker)
- AWS S3 (boto3)
- Pandas
- PySpark (local mode inside the ETL worker)
- PostgreSQL
- Docker Compose

## Data sources

1. **Open-Meteo Forecast API**: daily weather indicators for Paris (latitude 48.8566, longitude 2.3522). No API key is required for the public endpoint. The DAG requests a short forecast window each run.
2. **OurAirports**: public `airports.csv` file, downloaded from the project's public data repository. The pipeline keeps a small Paris-area subset for demonstration.

The two sources are intentionally independent; the project demonstrates ingestion from both an API and a CSV. It does not claim that airport records are weather observations.

## Project structure

```text
.
├── dags/etl_pipeline.py
├── src/
│   ├── extract.py
│   ├── transform.py
│   └── load.py
├── sql/init.sql
├── tests/
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .env.example
└── .gitignore
```

## Quick start

### 1. Configure environment

```bash
cp .env.example .env
```

Fill in your AWS values in `.env`:

- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`
- `AWS_DEFAULT_REGION`
- `S3_BUCKET`

Create the bucket in your AWS account before running the DAG. Do not commit `.env` or AWS credentials to GitHub.

### 2. Start the stack

```bash
docker compose up airflow-init
docker compose up -d
```

Open Airflow at <http://localhost:8080>.

Default local login:
- Username: `airflow`
- Password: `airflow`

Open PostgreSQL on `localhost:5433` (database `analytics`, user `analytics`, password `analytics`).

### 3. Run the DAG

In Airflow, enable and trigger `public_data_etl_pipeline`.

The DAG performs:
1. Extract Open-Meteo JSON and OurAirports CSV.
2. Upload source files to `s3://$S3_BUCKET/raw/...`.
3. Transform weather data with Pandas and airport data with PySpark.
4. Upload curated CSV outputs to `s3://$S3_BUCKET/curated/...`.
5. Load the weather and airport tables into PostgreSQL.

### 4. Check PostgreSQL

```bash
docker compose exec postgres psql -U analytics -d analytics
```

Then:

```sql
SELECT * FROM weather_daily ORDER BY date DESC;
SELECT COUNT(*) FROM paris_airports;
```

## S3 layout

```text
s3://<your-bucket>/
├── raw/
│   ├── open_meteo/YYYY-MM-DD/weather.json
│   └── ourairports/YYYY-MM-DD/airports.csv
└── curated/
    ├── weather_daily/YYYY-MM-DD/weather_daily.csv
    └── paris_airports/YYYY-MM-DD/paris_airports.csv
```

## Data quality and limitations

- The pipeline uses a small geographic filter around Paris for the airport CSV; it is a demonstration dataset, not a complete airport inventory for France.
- The weather endpoint returns forecast data at execution time. For reproducible historical analysis, switch to the Open-Meteo Archive API and define a fixed date range.
- The sample pipeline uses simple schema checks and null filtering. Extend it with Great Expectations or custom tests for production use.
- PySpark runs in local mode in the Airflow container to keep the Docker setup manageable. For a distributed workload, deploy a Spark cluster separately.
- AWS S3 access is external to Docker. The pipeline will fail at the S3 upload step until a valid bucket and IAM permissions are configured.

## IAM permissions

Use a dedicated IAM user/role with least privilege. The minimum bucket permissions for this sample are `s3:PutObject`, `s3:GetObject`, and `s3:ListBucket` scoped to the project bucket. Prefer IAM roles over long-lived access keys when running in AWS.

## Security

Never commit `.env`, access keys, secrets, or private datasets. Rotate credentials if they are accidentally exposed.

## Author

**Your Name** — Data Engineering | Python | Airflow | AWS | PySpark | PostgreSQL
