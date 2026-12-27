# Batch Data Architecture for Quarterly Divvy Bike-Share ML Feature Delivery

**Course:** Data Engineering (`DLMDSEDE02`) — Task 1 Portfolio Project (IU International University of Applied Sciences)

This project designs a batch-processing backend for a quarterly machine learning (ML) demand-forecasting application using Q3 2025 Divvy Bike-Share trip data (with 1M+ timestamped records). It is built with Docker Compose Infrastructure as Code and Git version control, and the architecture contains 4 microservices.

A custom ingestion service with an optional cron scheduler (`APScheduler`) downloads monthly CSV archives, stores immutable raw files on a named Docker volume, and logs the batch metadata. A storage service (Postgres) persists governance audit logs and quarterly ML feature tables along with the volume's raw and Parquet zones. A processing service (Apache Spark) runs monthly pre-processing that includes filtering invalid durations, computing Haversine distance, hashing ride_id via salted SHA-256, and generalizing dockless GPS coordinates and then aggregates quarterly features. A delivery service serves features quarterly via an API-key-protected REST endpoint.

Reliability, scalability, and maintainability are achieved through healthchecks, idempotent writes, decoupled compute/storage, and pinned Docker tags. Security and governance are ensured using non-root containers, .env secrets, privacy-preserving masking, and checksum lineage. The main trade-offs are batch latency and the lack of a workflow monitoring UI like Apache Airflow.

---

## Architecture Overview

The pipeline runs as a 4-container Docker Compose stack. The architecture diagram is present in docs/Architecture.png.

### Services

| Service | Base Image | Responsibility | Startup Dependency |
| :--- | :--- | :--- | :--- |
| **`storage-service`** | `postgres:17-alpine` | Initializes `divvy_pipeline` with `governance_audit_log` and `quarterly_ml_features` via `storage/init.sql`. | Starts first (`pg_isready` healthcheck) |
| **`ingestion-service`** | `python:3.12-slim` | Streams monthly `.zip` archives, filters `__MACOSX` artifacts, computes SHA-256 checksums, writes raw CSVs atomically , and logs batch lineage. | `storage-service` (`service_healthy`) |
| **`processing-service`** | `apache/spark:3.5.10-python3` + PostgreSQL JDBC | Cleans records, computes pre-masking Haversine distance, hashes `ride_id`, rounds dockless GPS to `GRID_` cells, writes dynamic Parquet partitions, and runs quarterly JDBC aggregation. | `storage-service` (`service_healthy`), `ingestion-service` (`service_completed_successfully`) |
| **`delivery-service`** | `python:3.12-slim` (FastAPI + Uvicorn) | Serves `/health` and `X-API-Key`-protected `/api/v1/features/quarterly` in JSON or CSV format using a threaded PostgreSQL connection pool. | `storage-service` (`service_healthy`) |

---

## Prerequisites

- **Docker** (Docker Engine on Linux, or Docker Desktop on Windows with WSL 2 / macOS) with Docker Compose v2
- **Git** (to clone the repository)
- **Free Local Ports:** `5432` (PostgreSQL) and `8000` (FastAPI)

---

## Repository Structure

```text
divvy-quarterly-batch-pipeline/
├── .env.example              # Template for required environment variables
├── .gitattributes            # Enforces LF line endings for container scripts
├── .gitignore                # Excludes .env, local data artifacts, caches
├── docker-compose.yml        # 4-service orchestration, healthchecks, volumes
├── README.md
├── docs/
│   └── Architecture.png      # Architecture diagram
├── storage/
│   └── init.sql              # PostgreSQL schema (audit log + ML features)
├── ingestion/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── ingest.py             # Streaming download, checksums, atomic writes, scheduler
├── processing/
│   ├── Dockerfile            # Spark 3.5.10 
│   ├── requirements.txt
│   ├── preprocess.py         # Cleaning, Haversine math, privacy masking, Parquet
│   ├── aggregate.py          # Quarterly rollup + atomic JDBC staging swap
│   └── run_processing.sh     # Sequential spark-submit runner
└── delivery/
    ├── Dockerfile
    ├── requirements.txt
    └── main.py               # FastAPI app, X-API-Key auth, JSON/CSV endpoints
```

---

## Configuration

Copy the environment template before starting the stack:

```bash
cp .env.example .env
```

Update the placeholder secrets in `.env` as needed (never commit `.env` to version control):

| Variable | Default / Example | Description |
| :--- | :--- | :--- |
| `POSTGRES_USER` | `divvy_user` | PostgreSQL role name |
| `POSTGRES_PASSWORD` | `change_me_postgres_password` | PostgreSQL password |
| `POSTGRES_DB` | `divvy_pipeline` | PostgreSQL database name initialized on first boot |
| `POSTGRES_PORT` | `5432` | PostgreSQL TCP port  |
| `SALT_SECRET` | `change_me_ride_id_salt_secret` | Cryptographic salt for SHA-256 `ride_id` anonymization |
| `API_SECRET_KEY` | `change_me_delivery_api_key` | Required `X-API-Key` header value for `/api/v1/features/quarterly` |
| `TARGET_MONTHS` | `202507,202508,202509` | Comma-separated `YYYYMM` Divvy batches to ingest and process |
| `TARGET_QUARTER` | `2025-Q3` | Target quarter label for aggregation and API default |
| `RUN_ON_STARTUP` | `true` | Runs the ingestion backfill immediately when `ingestion-service` starts |
| `SCHEDULE_ENABLED` | `false` | Set to `false` for one-shot batch runs and set `true` to keep the container alive with a monthly `APScheduler` cron job (5th of each month at 02:00 UTC) |

---

## Quick Start (End-to-End Pipeline)

1. **Clone the repository and create `.env`:**
   ```bash
   git clone https://github.com/sbhat893/divvy-quarterly-batch-pipeline.git
   cd divvy-quarterly-batch-pipeline
   cp .env.example .env
   ```

2. **Build and launch the full stack:**
   ```bash
   docker compose up -d --build
   ```

3. **Monitor batch ingestion and Spark processing until completion:**
   ```bash
   docker compose logs -f ingestion-service processing-service
   ```
   Wait until `processing-service` logs completion and exits with code `0`, then press `Ctrl + C`.

4. **Verify container states:**
   ```bash
   docker compose ps -a
   ```
   - `storage-service` and `delivery-service` should show `Up ... (healthy)`.
   - `ingestion-service` and `processing-service` should show `Exited (0)`.

---

## API Usage & Verification

Interactive API documentation (Swagger UI) is available:
**`http://localhost:8000/docs`**

### Endpoints

| Method & Path | Auth | Parameters | Description |
| :--- | :--- | :--- | :--- |
| `GET /health` | None | — | Runs `SELECT 1` against PostgreSQL; returns `200 OK` or `503 Service Unavailable`. |
| `GET /api/v1/features/quarterly` | `X-API-Key` header | `quarter` (default `2025-Q3`), `location_type` (`STATION` \| `DOCKLESS`), `limit` (`1`–`10000`, default `100`), `offset` (`>= 0`, default `0`), `format` (`json` \| `csv`, default `json`) | Returns deterministic quarterly ML feature rows. Missing or invalid key returns `401 Unauthorized`. |

### Sample `curl` Requests

```bash
# 1. Health check (expect HTTP 200)
curl -i http://localhost:8000/health

# 2. Missing API key (expect HTTP 401 Unauthorized)
curl -i "http://localhost:8000/api/v1/features/quarterly?quarter=2025-Q3&limit=2"

# 3. Authenticated JSON query (expect HTTP 200)
API_KEY=$(grep '^API_SECRET_KEY=' .env | cut -d '=' -f2-)
curl -s -H "X-API-Key: $API_KEY" \
  "http://localhost:8000/api/v1/features/quarterly?quarter=2025-Q3&limit=2" | python3 -m json.tool

# 4. Authenticated CSV export filtered to dockless grid cells (expect HTTP 200)
curl -i -H "X-API-Key: $API_KEY" \
  "http://localhost:8000/api/v1/features/quarterly?quarter=2025-Q3&location_type=DOCKLESS&limit=3&format=csv"
```

### Sample JSON Response

```json
[
  {
    "quarter": "2025-Q3",
    "location_id": "(ARCHIVE)CHI02077",
    "location_type": "STATION",
    "day_of_week": 1,
    "hour_of_day": 0,
    "total_rides": 2,
    "avg_duration_min": 16.24,
    "avg_distance_km": 1.7,
    "electric_bike_ratio": 1.0,
    "member_ratio": 0.5
  }
]
```

---

## Data Lineage & Verified Q3 2025 Results

Inspect the audit log and aggregated ML feature table directly in PostgreSQL:

```bash
# Check governance audit lineage across all stages
docker compose exec storage-service psql -U divvy_user -d divvy_pipeline \
  -c "SELECT batch_id, stage, raw_row_count, rejected_row_count, output_row_count, status FROM governance_audit_log ORDER BY batch_id;"

# Check aggregated feature distribution by location type
docker compose exec storage-service psql -U divvy_user -d divvy_pipeline \
  -c "SELECT location_type, COUNT(*) AS feature_rows, SUM(total_rides) AS total_rides FROM quarterly_ml_features GROUP BY location_type;"
```

### Outputs

| Batch ID | Stage | Raw Rows | Rejected Rows | Output Rows | Status |
| :--- | :--- | ---: | ---: | ---: | :--- |
| `2025-07` | `PREPROCESSING` | 763,432 | 24,530 | 738,902 | `PREPROCESSED` |
| `2025-08` | `PREPROCESSING` | 790,177 | 23,568 | 766,609 | `PREPROCESSED` |
| `2025-09` | `PREPROCESSING` | 714,759 | 18,848 | 695,911 | `PREPROCESSED` |
| **`2025-Q3`** | **`AGGREGATION`** | **2,201,422** | **0** | **144,146** | **`PROCESSED`** |

- **Total Raw Ingested:** 2,268,368 trips (~434 MB across 3 CSVs)
- **Filtered Out:** 66,946 trips (null timestamps, duration `< 60s` or `> 24h`, or missing location coordinates)
- **Aggregated ML Feature Rows:** 144,146 (109,124 STATION + 35,022 DOCKLESS grid cells, summing to 2,201,422 total rides)

---

## Latency & Performance

Batch stage durations are logged via `time.monotonic()` and API request latency is returned on every response via the `X-Process-Time-Ms` header. Observed timings from a local run on Q3 2025:

| Stage / Endpoint | Workload | Observed Latency |
| :--- | :--- | ---: |
| Ingestion | Download 3 `.zip` archives, SHA-256, extract 2,268,368 rows | `9.21 s` |
| Preprocessing | Clean, Haversine, SHA-256 mask, write 3 Parquet partitions (2,201,422 rows) | `15.25 s` |
| Aggregation | Group into 144,146 ML features, JDBC staging | `12.93 s` |
| End-to-End Batch Pipeline | Full run including startup overhead | `~52 s` |
| `GET /health` | PostgreSQL `SELECT 1` liveness probe | `2.06 ms` |
| `GET /api/v1/features/quarterly` (JSON) | `limit=100` indexed query (`quarter=2025-Q3`) | `12.12 ms` |
| `GET /api/v1/features/quarterly` (CSV) | `limit=1000`, `location_type=DOCKLESS` CSV export | `14.73 ms` |

Because the downstream ML model retrains once per quarter, ~1 minute of end-to-end batch processing latency is well within the quarterly SLA while keeping API serving latency in the low-millisecond range via pre-aggregated, indexed PostgreSQL tables.

---

## Reliability, Security & Privacy Controls

- **Multi-Tier Idempotency:**
  - *Raw Layer:* SHA-256 checksum deduplication, `.tmp` streaming writes with atomic `os.replace()`, and `ON CONFLICT (batch_id) DO UPDATE` audit upserts.
  - *Curated Layer:* Spark dynamic partition overwrites (`spark.sql.sources.partitionOverwriteMode=dynamic`) scoped per `year_month`.
  - *Serving Layer:* Spark JDBC write to `quarterly_ml_features_staging` followed by a single atomic PostgreSQL transaction (`DELETE` target quarter → `INSERT` from staging → `DROP` staging) preserving primary keys and indexes.
- **Privacy-by-Design:**
  - `ride_id` is replaced with a salted SHA-256 hash (`SALT_SECRET`).
  - Vectorized Haversine `trip_distance_km` is computed **before** spatial masking and dockless rides are generalized to 2-decimal grid cells (`GRID_<lat>_<lng>`, ~1.1 km²), and raw GPS coordinates are dropped from curated Parquet and PostgreSQL.
- **Container & API Security:**
  - All custom containers (`ingestion-service`, `processing-service`, `delivery-service`) run as non-root.
  - API key verification uses constant-time comparison (`hmac.compare_digest`).

---

## Reproducibility Test

To verify complete end-to-end reproducibility from an empty state (wiping all containers and named volumes):

```bash
docker compose down -v
docker compose up -d --build
docker compose logs -f ingestion-service processing-service
```