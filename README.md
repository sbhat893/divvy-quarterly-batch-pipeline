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
