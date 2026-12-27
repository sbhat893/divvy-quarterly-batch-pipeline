import hashlib
import logging
import os
import sys
import tempfile
import time
import zipfile
from pathlib import Path, PurePosixPath
from typing import Optional

import psycopg2
import requests
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger

# Configure UTC timestamped logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logging.Formatter.converter = time.gmtime
logger = logging.getLogger("ingestion-service")

CHUNK_SIZE = 1024 * 1024  # 1 MiB
DATA_RAW_DIR = Path("/data/raw")
DIVVY_BASE_URL = "https://divvy-tripdata.s3.amazonaws.com"
UNCHANGED_STATUSES = {"INGESTED", "PREPROCESSED", "PROCESSED"}


# Convert string env flags into booleans
def parse_bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


# Parse and validate comma-separated YYYYMM target months
def parse_target_months(raw: str) -> list[str]:
    months = [m.strip() for m in raw.split(",") if m.strip()]
    if not months:
        raise ValueError("TARGET_MONTHS must contain at least one YYYYMM entry.")
    for month in months:
        if len(month) != 6 or not month.isdigit() or not (1 <= int(month[4:6]) <= 12):
            raise ValueError(f"Invalid YYYYMM value in TARGET_MONTHS: {month!r}")
    return months


# Open a PostgreSQL connection using environment variables
def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "storage-service"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.getenv("POSTGRES_DB", "divvy_pipeline"),
    )


# Locate the single data CSV inside the zip, skipping macOS metadata files
def select_csv_member(zf: zipfile.ZipFile) -> zipfile.ZipInfo:
    candidates: list[zipfile.ZipInfo] = []
    for info in zf.infolist():
        if info.is_dir():
            continue
        parts = PurePosixPath(info.filename).parts
        if "__MACOSX" in parts:
            continue
        basename = parts[-1] if parts else ""
        if basename.startswith("._"):
            continue
        if basename.lower().endswith(".csv"):
            candidates.append(info)

    if len(candidates) != 1:
        raise ValueError(
            f"Expected exactly 1 valid CSV member in zip archive, found {len(candidates)}: "
            f"{[c.filename for c in candidates]}"
        )
    return candidates[0]


# Stream-download the remote zip archive in 1 MiB chunks
def download_zip(source_url: str, dest_path: Path) -> None:
    logger.info("Downloading archive from %s", source_url)
    with requests.get(source_url, stream=True, timeout=120) as response:
        response.raise_for_status()
        with open(dest_path, "wb") as out_file:
            for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                if chunk:
                    out_file.write(chunk)


# Stream-extract CSV while computing SHA-256 checksum and counting data rows
def extract_csv_with_checksum_and_count(zip_path: Path, tmp_csv_path: Path) -> tuple[str, int]:
    hasher = hashlib.sha256()
    newline_count = 0
    total_bytes = 0
    last_byte: Optional[int] = None

    with zipfile.ZipFile(zip_path, "r") as zf:
        member = select_csv_member(zf)
        logger.info("Extracting CSV member '%s' to %s", member.filename, tmp_csv_path)
        with zf.open(member, "r") as src, open(tmp_csv_path, "wb") as dst:
            while True:
                chunk = src.read(CHUNK_SIZE)
                if not chunk:
                    break
                dst.write(chunk)
                hasher.update(chunk)
                newline_count += chunk.count(b"\n")
                total_bytes += len(chunk)
                last_byte = chunk[-1]

    if total_bytes == 0:
        total_lines = 0
    else:
        total_lines = newline_count + (0 if last_byte == 10 else 1)

    # Exclude the header line to get the raw data row count
    raw_row_count = max(0, total_lines - 1)
    return hasher.hexdigest(), raw_row_count


# Record a failed ingestion attempt in governance_audit_log
def record_failure(batch_id: str, source_url: str, error_message: str) -> None:
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO governance_audit_log (
                        batch_id,
                        stage,
                        source_url,
                        status,
                        error_message,
                        updated_at
                    )
                    VALUES (%s, 'INGESTION', %s, 'FAILED', %s, NOW())
                    ON CONFLICT (batch_id) DO UPDATE SET
                        stage = 'INGESTION',
                        source_url = EXCLUDED.source_url,
                        status = 'FAILED',
                        error_message = EXCLUDED.error_message,
                        updated_at = NOW()
                    """,
                    (batch_id, source_url, error_message),
                )
    except Exception:
        logger.exception("Failed to record FAILED status in governance_audit_log for batch %s", batch_id)


# Download, extract, verify idempotency, and log metadata for one month
def ingest_month(yyyymm: str) -> None:
    month_start = time.monotonic()
    batch_id = f"{yyyymm[:4]}-{yyyymm[4:6]}"
    source_url = f"{DIVVY_BASE_URL}/{yyyymm}-divvy-tripdata.zip"
    batch_dir = DATA_RAW_DIR / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)

    final_csv_path = batch_dir / "trips.csv"
    tmp_csv_path = batch_dir / "trips.csv.tmp"
    zip_tmp_path: Optional[Path] = None

    try:
        with tempfile.NamedTemporaryFile(prefix=f"{yyyymm}-", suffix=".zip", delete=False) as tf:
            zip_tmp_path = Path(tf.name)

        download_zip(source_url, zip_tmp_path)
        file_sha256, raw_row_count = extract_csv_with_checksum_and_count(zip_tmp_path, tmp_csv_path)

        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT file_sha256, status FROM governance_audit_log WHERE batch_id = %s",
                    (batch_id,),
                )
                existing = cur.fetchone()

                # Skip overwriting when checksum, audit status, and local CSV already match
                if (
                    existing is not None
                    and existing[0] == file_sha256
                    and existing[1] in UNCHANGED_STATUSES
                    and final_csv_path.exists()
                ):
                    tmp_csv_path.unlink(missing_ok=True)
                    logger.info(
                        "Batch %s is unchanged (sha256=%s, status=%s, duration=%.2fs); skipping overwrite.",
                        batch_id,
                        file_sha256,
                        existing[1],
                        time.monotonic() - month_start,
                    )
                    return

                # Atomically swap temp CSV into its final path before updating the audit log
                os.replace(tmp_csv_path, final_csv_path)

                cur.execute(
                    """
                    INSERT INTO governance_audit_log (
                        batch_id,
                        stage,
                        source_url,
                        file_sha256,
                        raw_row_count,
                        status,
                        error_message,
                        updated_at
                    )
                    VALUES (%s, 'INGESTION', %s, %s, %s, 'INGESTED', NULL, NOW())
                    ON CONFLICT (batch_id) DO UPDATE SET
                        stage = 'INGESTION',
                        source_url = EXCLUDED.source_url,
                        file_sha256 = EXCLUDED.file_sha256,
                        raw_row_count = EXCLUDED.raw_row_count,
                        status = 'INGESTED',
                        error_message = NULL,
                        updated_at = NOW()
                    """,
                    (batch_id, source_url, file_sha256, raw_row_count),
                )

        logger.info(
            "Ingested batch %s successfully (rows=%d, sha256=%s, duration=%.2fs).",
            batch_id,
            raw_row_count,
            file_sha256,
            time.monotonic() - month_start,
        )
    except Exception as exc:
        logger.exception("Ingestion failed for batch %s", batch_id)
        tmp_csv_path.unlink(missing_ok=True)
        record_failure(batch_id, source_url, str(exc))
        raise
    finally:
        # Always remove the temporary zip archive
        if zip_tmp_path is not None:
            zip_tmp_path.unlink(missing_ok=True)


# Run ingestion sequentially across all configured months
def run_ingestion_loop() -> None:
    run_start = time.monotonic()
    target_months = parse_target_months(os.getenv("TARGET_MONTHS", "202507,202508,202509"))
    logger.info("Starting ingestion run for months: %s", ", ".join(target_months))
    for yyyymm in target_months:
        ingest_month(yyyymm)
    logger.info(
        "Completed ingestion run for %d month(s) in %.2fs.",
        len(target_months),
        time.monotonic() - run_start,
    )


# Entrypoint supporting one-shot startup runs and optional monthly cron scheduling
def main() -> None:
    run_on_startup = parse_bool(os.getenv("RUN_ON_STARTUP", "true"))
    schedule_enabled = parse_bool(os.getenv("SCHEDULE_ENABLED", "false"))

    if run_on_startup:
        try:
            run_ingestion_loop()
        except Exception:
            sys.exit(1)

    if schedule_enabled:
        scheduler = BlockingScheduler(timezone="UTC")
        scheduler.add_job(
            run_ingestion_loop,
            trigger=CronTrigger(day=5, hour=2, minute=0, timezone="UTC"),
            id="monthly_divvy_ingestion",
            replace_existing=True,
        )
        logger.info("Scheduler enabled: monthly ingestion scheduled for day 5 at 02:00 UTC.")
        try:
            scheduler.start()
        except (KeyboardInterrupt, SystemExit):
            logger.info("Scheduler stopped.")
    else:
        logger.info("Scheduler disabled; exiting cleanly.")


if __name__ == "__main__":
    main()
