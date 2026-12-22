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
