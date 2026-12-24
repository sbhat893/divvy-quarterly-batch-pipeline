# Batch Data Architecture for Quarterly Divvy Bike-Share ML Feature Delivery

This project designs a batch-processing backend for a quarterly machine learning (ML) demand-forecasting application using Q3 2025 Divvy Bike-Share trip data (with 1M+ timestamped records). This project will be built with Docker Compose Infrastructure as Code and Git version control and the architecture will contain 4 microservices.

A custom ingestion service with a cron scheduler will download monthly CSV archives,  store immutable raw files on a named Docker volume, and log the batch metadata. A storage service (Postgres) persists governance audit logs and quarterly ML feature tables along with the volume's raw and Parquet zones. A processing service (Apache Spark) runs monthly pre-processing that includes filtering invalid durations, computing Haversine distance, hashing ride_id via salted SHA-256, and generalizing dockless GPS coordinates and then aggregates quarterly features. A delivery service serves features quarterly via an API-key-protected REST endpoint.

Reliability, scalability, and maintainability will be achieved through healthchecks, idempotent writes, decoupled compute/storage, and pinned Docker tags. Security and governance are ensured using non-root containers, .env secrets, privacy-preserving masking, and checksum lineage. The main trade-offs are batch latency and the lack of a workflow monitoring UI like Apache Airflow.

## Prerequisites

- **Docker Engine** and **Docker Compose v2** (`docker compose`)
- **Git**

## Stage 1: Storage Service (`storage-service`)

1. Create your local `.env` file from the template and update credentials as needed:

   ```bash
   cp .env.example .env
   ```

2. Start `storage-service` in the background and wait for it to become healthy:

   ```bash
   docker compose up -d --wait storage-service
   ```

3. Verify the container health status and inspect both initialized PostgreSQL tables via `psql`:

   ```bash
   docker compose ps
   set -a && . ./.env && set +a
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dt"
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\d governance_audit_log"
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\d quarterly_ml_features"
   ```

## Stage 2: Ingestion Service (`ingestion-service`)

1. Build and run `ingestion-service` (ensures `storage-service` is healthy, downloads Q3 2025 Divvy archives, extracts CSVs to `/data/raw/{batch_id}/trips.csv`, and logs SHA-256 checksums and row counts):

   ```bash
   docker compose up --build ingestion-service
   ```

2. Verify the 3 extracted raw CSV files inside the `data-lake-vol` volume (`/data/raw`):

   ```bash
   docker compose run --rm --entrypoint sh ingestion-service -c "ls -lh /data/raw/*/trips.csv"
   ```

3. Query `governance_audit_log` in `divvy_pipeline`:

   ```bash
   set -a && . ./.env && set +a
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT batch_id, stage, left(file_sha256, 12) AS sha256_prefix, raw_row_count, status, updated_at FROM governance_audit_log ORDER BY batch_id;"
   ```

4. Test idempotency by re-running `ingestion-service` and confirming all 3 batches are skipped as unchanged (and `updated_at` in `governance_audit_log` remains unchanged):

   ```bash
   docker compose up ingestion-service
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT batch_id, status, updated_at FROM governance_audit_log ORDER BY batch_id;"
   ```

## Stage 3: Processing Service (`processing-service`)

1. Ensure `SALT_SECRET` and `TARGET_QUARTER` are set in your local `.env` (see `.env.example`), then build and run `processing-service` (automatically waits for `storage-service` to be healthy and `ingestion-service` to complete successfully):

   ```bash
   docker compose up --build processing-service
   ```

2. Inspect the curated Parquet partitions inside `/data/curated`:

   ```bash
   docker compose run --rm --no-deps --entrypoint bash processing-service -c "ls -lh /data/curated /data/curated/year_month=*"
   ```

3. Verify privacy masking in the curated Parquet output (salted 64-character SHA-256 `ride_id`, `STATION` / `GRID_*` `location_id`, and absence of raw GPS or station name columns):

   ```bash
   docker compose run --rm --no-deps --entrypoint bash processing-service -c 'PYTHONPATH="/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip)" python3 -c "
   from pyspark.sql import SparkSession
   spark = SparkSession.builder.master(\"local[*]\").appName(\"verify\").getOrCreate()
   spark.sparkContext.setLogLevel(\"ERROR\")
   df = spark.read.parquet(\"/data/curated\")
   df.printSchema()
   df.groupBy(\"location_type\").count().show()
   df.select(\"ride_id\", \"location_id\", \"location_type\", \"duration_min\", \"trip_distance_km\", \"year_month\").show(5, truncate=False)
   spark.stop()
   "'
   ```

4. Query `quarterly_ml_features` and `governance_audit_log` in `divvy_pipeline`:

   ```bash
   set -a && . ./.env && set +a
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT quarter, location_type, COUNT(*) AS feature_rows, SUM(total_rides) AS total_rides FROM quarterly_ml_features GROUP BY quarter, location_type ORDER BY quarter, location_type;"
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT * FROM quarterly_ml_features ORDER BY total_rides DESC LIMIT 5;"
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT batch_id, stage, left(file_sha256, 12) AS sha256_prefix, raw_row_count, rejected_row_count, output_row_count, status, updated_at FROM governance_audit_log ORDER BY batch_id;"
   ```

5. Test idempotency by re-running `processing-service` and confirming `quarterly_ml_features` row counts and totals remain identical with no duplicate rows and staging table cleaned up:

   ```bash
   docker compose up --exit-code-from processing-service processing-service
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT COUNT(*) AS feature_rows, SUM(total_rides) AS total_rides FROM quarterly_ml_features WHERE quarter = '2025-Q3';"
   docker compose exec -T storage-service psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dt"
   ```

## Stage 4: Delivery Service (`delivery-service`)

1. Ensure `API_SECRET_KEY` is set in your local `.env` (see `.env.example`), then build and start `delivery-service` and wait for it to become healthy:

   ```bash
   docker compose up -d --build --wait delivery-service
   docker compose ps delivery-service
   ```

2. Verify the unauthenticated health endpoint (`GET /health`):

   ```bash
   curl -i http://localhost:8000/health
   ```

3. Verify `401 Unauthorized` rejection when `X-API-Key` is missing or invalid:

   ```bash
   curl -i "http://localhost:8000/api/v1/features/quarterly?limit=5"
   curl -i -H "X-API-Key: wrong-key" "http://localhost:8000/api/v1/features/quarterly?limit=5"
   ```

4. Query quarterly ML features in JSON and CSV formats using `X-API-Key` from `.env`:

   ```bash
   set -a && . ./.env && set +a
   # JSON (default) with optional location_type filter, limit, and offset
   curl -sS -H "X-API-Key: $API_SECRET_KEY" \
     "http://localhost:8000/api/v1/features/quarterly?quarter=2025-Q3&location_type=STATION&limit=5&offset=0"

   # CSV download
   curl -i -H "X-API-Key: $API_SECRET_KEY" \
     "http://localhost:8000/api/v1/features/quarterly?quarter=2025-Q3&location_type=DOCKLESS&limit=5&format=csv"
   ```
