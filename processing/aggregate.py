import logging
import os
import sys
import time

import psycopg2
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, coalesce, col, count, lit, round as spark_round, when

# Configure UTC timestamped logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logging.Formatter.converter = time.gmtime
logger = logging.getLogger("processing-aggregate")

DATA_CURATED_DIR = "/data/curated"
STAGING_TABLE = "quarterly_ml_features_staging"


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


# Upsert quarterly aggregation metrics into governance_audit_log
def upsert_audit_success(quarter: str, curated_row_count: int, output_row_count: int) -> None:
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
                VALUES (%s, 'AGGREGATION', %s, 0, %s, 'PROCESSED', NULL, NOW())
                ON CONFLICT (batch_id) DO UPDATE SET
                    stage = 'AGGREGATION',
                    raw_row_count = EXCLUDED.raw_row_count,
                    rejected_row_count = 0,
                    output_row_count = EXCLUDED.output_row_count,
                    status = 'PROCESSED',
                    error_message = NULL,
                    updated_at = NOW()
                """,
                (quarter, curated_row_count, output_row_count),
            )


# Record a failed quarterly aggregation attempt in governance_audit_log
def upsert_audit_failure(quarter: str, error_message: str) -> None:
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
                    VALUES (%s, 'AGGREGATION', 'FAILED', %s, NOW())
                    ON CONFLICT (batch_id) DO UPDATE SET
                        stage = 'AGGREGATION',
                        status = 'FAILED',
                        error_message = EXCLUDED.error_message,
                        updated_at = NOW()
                    """,
                    (quarter, error_message),
                )
    except Exception:
        logger.exception("Failed to record FAILED status in governance_audit_log for quarter %s", quarter)


# Atomically replace target quarter rows from staging while keeping constraints/indexes intact
def swap_staging_into_target(target_quarter: str) -> None:
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM quarterly_ml_features WHERE quarter = %s;",
                (target_quarter,),
            )
            cur.execute(
                f"""
                INSERT INTO quarterly_ml_features (
                    quarter,
                    location_id,
                    location_type,
                    day_of_week,
                    hour_of_day,
                    total_rides,
                    avg_duration_min,
                    avg_distance_km,
                    electric_bike_ratio,
                    member_ratio
                )
                SELECT
                    quarter,
                    location_id,
                    location_type,
                    day_of_week,
                    hour_of_day,
                    total_rides,
                    avg_duration_min,
                    avg_distance_km,
                    electric_bike_ratio,
                    member_ratio
                FROM {STAGING_TABLE};
                """
            )
            cur.execute(f"DROP TABLE IF EXISTS {STAGING_TABLE};")


# Aggregate curated monthly Parquet partitions into quarterly PostgreSQL ML features
def main() -> None:
    pg_host = os.getenv("POSTGRES_HOST", "storage-service")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    pg_user = os.environ["POSTGRES_USER"]
    pg_password = os.environ["POSTGRES_PASSWORD"]
    pg_db = os.getenv("POSTGRES_DB", "divvy_pipeline")
    target_months = parse_target_months(os.getenv("TARGET_MONTHS", "202507,202508,202509"))
    target_quarter = os.getenv("TARGET_QUARTER", "2025-Q3").strip()
    target_year_months = [f"{m[:4]}-{m[4:6]}" for m in target_months]

    spark = SparkSession.builder.appName("divvy-quarterly-aggregate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        run_start = time.monotonic()
        logger.info(
            "Reading curated Parquet data for quarter %s (months=%s)",
            target_quarter,
            ", ".join(target_year_months),
        )
        curated_df = spark.read.parquet(DATA_CURATED_DIR).filter(col("year_month").isin(target_year_months))
        curated_row_count = curated_df.count()
        logger.info("Curated input row count for %s: %d", target_quarter, curated_row_count)

        if curated_row_count == 0:
            raise ValueError(f"No curated rows found for target months: {target_year_months}")

        # Group curated trips by location and time bucket to compute ML demand features
        agg_df = (
            curated_df.groupBy("location_id", "location_type", "day_of_week", "hour_of_day")
            .agg(
                count("*").cast("int").alias("total_rides"),
                spark_round(avg("duration_min"), 2).alias("avg_duration_min"),
                spark_round(coalesce(avg("trip_distance_km"), lit(0.0)), 2).alias("avg_distance_km"),
                spark_round(
                    avg(when(col("rideable_type") == "electric_bike", lit(1.0)).otherwise(lit(0.0))), 4
                ).alias("electric_bike_ratio"),
                spark_round(
                    avg(when(col("member_casual") == "member", lit(1.0)).otherwise(lit(0.0))), 4
                ).alias("member_ratio"),
            )
            .withColumn("quarter", lit(target_quarter))
            .select(
                "quarter",
                "location_id",
                "location_type",
                col("day_of_week").cast("smallint").alias("day_of_week"),
                col("hour_of_day").cast("smallint").alias("hour_of_day"),
                "total_rides",
                "avg_duration_min",
                "avg_distance_km",
                "electric_bike_ratio",
                "member_ratio",
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        try:
            output_row_count = agg_df.count()
            logger.info(
                "Writing %d aggregated feature rows to staging table %s",
                output_row_count,
                STAGING_TABLE,
            )
            # Write aggregated rows to a staging table via Spark JDBC
            jdbc_url = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}"
            (
                agg_df.write.format("jdbc")
                .option("url", jdbc_url)
                .option("dbtable", STAGING_TABLE)
                .option("user", pg_user)
                .option("password", pg_password)
                .option("driver", "org.postgresql.Driver")
                .mode("overwrite")
                .save()
            )
        finally:
            agg_df.unpersist()

        swap_start = time.monotonic()
        logger.info("Atomically swapping %s into quarterly_ml_features for %s", STAGING_TABLE, target_quarter)
        swap_staging_into_target(target_quarter)
        swap_elapsed = time.monotonic() - swap_start

        upsert_audit_success(target_quarter, curated_row_count, output_row_count)
        logger.info(
            "Quarterly aggregation completed for %s (curated_rows=%d, feature_rows=%d, swap=%.2fs, total=%.2fs).",
            target_quarter,
            curated_row_count,
            output_row_count,
            swap_elapsed,
            time.monotonic() - run_start,
        )
    except Exception as exc:
        logger.exception("Quarterly aggregation failed for %s", target_quarter)
        upsert_audit_failure(target_quarter, str(exc))
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
