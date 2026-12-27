import logging
import os
import sys
import time
from pathlib import Path

import psycopg2
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    atan2,
    col,
    concat,
    cos,
    dayofweek,
    format_number,
    greatest,
    hour,
    least,
    lit,
    radians,
    round as spark_round,
    sha2,
    sin,
    sqrt,
    trim,
    unix_timestamp,
    when,
)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

# Configure UTC timestamped logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logging.Formatter.converter = time.gmtime
logger = logging.getLogger("processing-preprocess")

DATA_RAW_DIR = Path("/data/raw")
DATA_CURATED_DIR = "/data/curated"
EARTH_RADIUS_KM = 6371.0

# Explicit schema prevents type drift on alphanumeric station IDs and timestamps
RAW_TRIPS_SCHEMA = StructType(
    [
        StructField("ride_id", StringType(), True),
        StructField("rideable_type", StringType(), True),
        StructField("started_at", TimestampType(), True),
        StructField("ended_at", TimestampType(), True),
        StructField("start_station_name", StringType(), True),
        StructField("start_station_id", StringType(), True),
        StructField("end_station_name", StringType(), True),
        StructField("end_station_id", StringType(), True),
        StructField("start_lat", DoubleType(), True),
        StructField("start_lng", DoubleType(), True),
        StructField("end_lat", DoubleType(), True),
        StructField("end_lng", DoubleType(), True),
        StructField("member_casual", StringType(), True),
    ]
)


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


# Record preprocessing counts while preserving ingestion lineage columns
def update_audit_success(batch_id: str, raw_count: int, rejected_count: int, valid_count: int) -> None:
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO governance_audit_log (
                    batch_id,
                    stage,
                    raw_row_count,
                    rejected_row_count,
                    output_row_count,
                    status,
                    error_message,
                    updated_at
                )
                VALUES (%s, 'PREPROCESSING', %s, %s, %s, 'PREPROCESSED', NULL, NOW())
                ON CONFLICT (batch_id) DO UPDATE SET
                    stage = 'PREPROCESSING',
                    rejected_row_count = EXCLUDED.rejected_row_count,
                    output_row_count = EXCLUDED.output_row_count,
                    status = 'PREPROCESSED',
                    error_message = NULL,
                    updated_at = NOW()
                """,
                (batch_id, raw_count, rejected_count, valid_count),
            )


# Record a failed preprocessing attempt in governance_audit_log
def update_audit_failure(batch_id: str, error_message: str) -> None:
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO governance_audit_log (
                        batch_id,
                        stage,
                        status,
                        error_message,
                        updated_at
                    )
                    VALUES (%s, 'PREPROCESSING', 'FAILED', %s, NOW())
                    ON CONFLICT (batch_id) DO UPDATE SET
                        stage = 'PREPROCESSING',
                        status = 'FAILED',
                        error_message = EXCLUDED.error_message,
                        updated_at = NOW()
                    """,
                    (batch_id, error_message),
                )
    except Exception:
        logger.exception("Failed to record FAILED status in governance_audit_log for batch %s", batch_id)


# Clean, engineer features, mask PII, and write one monthly Parquet partition
def preprocess_month(spark: SparkSession, yyyymm: str, salt_secret: str) -> None:
    month_start = time.monotonic()
    batch_id = f"{yyyymm[:4]}-{yyyymm[4:6]}"
    raw_csv_path = DATA_RAW_DIR / batch_id / "trips.csv"

    try:
        if not raw_csv_path.exists():
            raise FileNotFoundError(f"Raw input file not found: {raw_csv_path}")

        logger.info("Reading raw CSV for batch %s from %s", batch_id, raw_csv_path)
        raw_df = (
            spark.read.option("header", "true")
            .schema(RAW_TRIPS_SCHEMA)
            .csv(str(raw_csv_path))
        )

        raw_count = raw_df.count()
        logger.info("Batch %s raw row count: %d", batch_id, raw_count)

        has_station = col("start_station_id").isNotNull() & (trim(col("start_station_id")) != "")
        has_start_coords = col("start_lat").isNotNull() & col("start_lng").isNotNull()

        # Filter out null timestamps, invalid durations (outside 1m..24h), and unlocatable trips
        filtered_df = (
            raw_df.filter(col("started_at").isNotNull() & col("ended_at").isNotNull())
            .withColumn("duration_sec", unix_timestamp(col("ended_at")) - unix_timestamp(col("started_at")))
            .filter((col("duration_sec") >= 60) & (col("duration_sec") <= 86400))
            .filter(has_station | has_start_coords)
        )

        # Feature engineering using raw coordinates BEFORE any privacy rounding
        lat1 = radians(col("start_lat"))
        lon1 = radians(col("start_lng"))
        lat2 = radians(col("end_lat"))
        lon2 = radians(col("end_lng"))
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        haversine_a = sin(dlat / lit(2.0)) ** 2 + cos(lat1) * cos(lat2) * (sin(dlon / lit(2.0)) ** 2)
        haversine_a_clamped = least(lit(1.0), greatest(lit(0.0), haversine_a))
        haversine_c = lit(2.0) * atan2(sqrt(haversine_a_clamped), sqrt(lit(1.0) - haversine_a_clamped))

        trip_distance_km = when(
            col("start_lat").isNotNull()
            & col("start_lng").isNotNull()
            & col("end_lat").isNotNull()
            & col("end_lng").isNotNull(),
            lit(EARTH_RADIUS_KM) * haversine_c,
        ).otherwise(lit(None).cast(DoubleType()))

        # Generalize dockless start coordinates to a ~1 km grid cell (2 decimal places)
        dockless_grid_id = concat(
            lit("GRID_"),
            format_number(spark_round(col("start_lat"), 2), 2),
            lit("_"),
            format_number(spark_round(col("start_lng"), 2), 2),
        )

        # Derive features, hash ride_id with salt, and drop exact GPS/station name columns
        curated_df = (
            filtered_df.withColumn("duration_min", col("duration_sec") / lit(60.0))
            .withColumn("trip_distance_km", trip_distance_km)
            .withColumn("day_of_week", dayofweek(col("started_at")))
            .withColumn("hour_of_day", hour(col("started_at")))
            .withColumn("ride_id", sha2(concat(col("ride_id"), lit(salt_secret)), 256))
            .withColumn("location_id", when(has_station, trim(col("start_station_id"))).otherwise(dockless_grid_id))
            .withColumn("location_type", when(has_station, lit("STATION")).otherwise(lit("DOCKLESS")))
            .withColumn("year_month", lit(batch_id))
            .select(
                "ride_id",
                "rideable_type",
                "member_casual",
                "location_id",
                "location_type",
                "day_of_week",
                "hour_of_day",
                "duration_min",
                "trip_distance_km",
                "year_month",
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        try:
            valid_count = curated_df.count()
            rejected_count = raw_count - valid_count

            logger.info(
                "Writing curated Parquet partition year_month=%s (valid=%d, rejected=%d)",
                batch_id,
                valid_count,
                rejected_count,
            )
            curated_df.write.mode("overwrite").partitionBy("year_month").parquet(DATA_CURATED_DIR)
        finally:
            curated_df.unpersist()

        update_audit_success(batch_id, raw_count, rejected_count, valid_count)
        logger.info(
            "Preprocessed batch %s successfully in %.2fs.",
            batch_id,
            time.monotonic() - month_start,
        )
    except Exception as exc:
        logger.exception("Preprocessing failed for batch %s", batch_id)
        update_audit_failure(batch_id, str(exc))
        raise


# Initialize Spark with dynamic partition overwrite and preprocess all target months
def main() -> None:
    salt_secret = os.getenv("SALT_SECRET", "").strip()
    if not salt_secret:
        logger.error("SALT_SECRET environment variable must be set and non-empty.")
        sys.exit(1)

    target_months = parse_target_months(os.getenv("TARGET_MONTHS", "202507,202508,202509"))

    spark = (
        SparkSession.builder.appName("divvy-monthly-preprocess")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        run_start = time.monotonic()
        logger.info("Starting monthly preprocessing for months: %s", ", ".join(target_months))
        for yyyymm in target_months:
            preprocess_month(spark, yyyymm, salt_secret)
        logger.info(
            "Completed monthly preprocessing for %d month(s) in %.2fs.",
            len(target_months),
            time.monotonic() - run_start,
        )
    except Exception:
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
