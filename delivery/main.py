from contextlib import asynccontextmanager
import csv
import hmac
import io
import logging
import os
import re
import time
from typing import Literal, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
import psycopg2
from psycopg2.pool import ThreadedConnectionPool

# Configure UTC timestamped logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logging.Formatter.converter = time.gmtime
logger = logging.getLogger("delivery-service")

# Load database, auth, and default query settings from environment variables
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "storage-service")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]
POSTGRES_DB = os.getenv("POSTGRES_DB", "divvy_pipeline")
API_SECRET_KEY = os.getenv("API_SECRET_KEY", "").strip()
TARGET_QUARTER = os.getenv("TARGET_QUARTER", "2025-Q3").strip()

FEATURE_COLUMNS = [
    "quarter",
    "location_id",
    "location_type",
    "day_of_week",
    "hour_of_day",
    "total_rides",
    "avg_duration_min",
    "avg_distance_km",
    "electric_bike_ratio",
    "member_ratio",
]


# Manage PostgreSQL connection pool startup and shutdown via FastAPI lifespan
@asynccontextmanager
async def lifespan(app: FastAPI):
    if not API_SECRET_KEY:
        raise RuntimeError("API_SECRET_KEY environment variable must be set and non-empty.")

    logger.info(
        "Initializing PostgreSQL ThreadedConnectionPool (%s:%s/%s)",
        POSTGRES_HOST,
        POSTGRES_PORT,
        POSTGRES_DB,
    )
    pool = ThreadedConnectionPool(
        minconn=1,
        maxconn=10,
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        dbname=POSTGRES_DB,
    )
    app.state.db_pool = pool
    try:
        yield
    finally:
        logger.info("Closing PostgreSQL ThreadedConnectionPool")
        pool.closeall()


app = FastAPI(
    title="Divvy Quarterly ML Feature Delivery API",
    version="1.0.0",
    lifespan=lifespan,
)


# Measure per-request API latency and expose it via X-Process-Time-Ms header
@app.middleware("http")
async def add_process_time_header(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    response.headers["X-Process-Time-Ms"] = f"{elapsed_ms:.2f}"
    logger.info("%s %s -> %d (%.2f ms)", request.method, request.url.path, response.status_code, elapsed_ms)
    return response


# Enforce constant-time X-API-Key validation on protected endpoints
def verify_api_key(
    x_api_key: Optional[str] = Header(default=None, alias="X-API-Key"),
) -> None:
    if not x_api_key or not API_SECRET_KEY or not hmac.compare_digest(x_api_key, API_SECRET_KEY):
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


# Roll back and return a checked-out connection to the pool (closing it if broken)
def _release_connection(pool: ThreadedConnectionPool, conn, broken: bool = False) -> None:
    if conn is None:
        return
    try:
        if not broken and not conn.closed:
            conn.rollback()
    except Exception:
        broken = True
    pool.putconn(conn, close=broken or bool(conn.closed))


# Unauthenticated liveness and PostgreSQL connectivity check
@app.get("/health")
def health(request: Request):
    pool: ThreadedConnectionPool = request.app.state.db_pool
    conn = None
    broken = False
    try:
        conn = pool.getconn()
        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
            cur.fetchone()
        return {"status": "healthy", "database": "connected"}
    except Exception as exc:
        broken = True
        logger.error("Health check database query failed: %s", exc)
        return JSONResponse(
            status_code=503,
            content={"status": "unhealthy", "database": "disconnected"},
        )
    finally:
        _release_connection(pool, conn, broken=broken)


# Serve paginated quarterly ML features as JSON or downloadable CSV
@app.get("/api/v1/features/quarterly", dependencies=[Depends(verify_api_key)])
def get_quarterly_features(
    request: Request,
    quarter: str = Query(default=TARGET_QUARTER),
    location_type: Optional[Literal["STATION", "DOCKLESS"]] = Query(default=None),
    limit: int = Query(default=100, ge=1, le=10000),
    offset: int = Query(default=0, ge=0),
    format: Literal["json", "csv"] = Query(default="json"),
):
    pool: ThreadedConnectionPool = request.app.state.db_pool
    conn = None
    broken = False

    # Build parameterized query with optional location_type filter and deterministic ordering
    sql_parts = [
        "SELECT quarter, location_id, location_type, day_of_week, hour_of_day,",
        "       total_rides, avg_duration_min, avg_distance_km, electric_bike_ratio, member_ratio",
        "FROM quarterly_ml_features",
        "WHERE quarter = %s",
    ]
    params: list[object] = [quarter]

    if location_type is not None:
        sql_parts.append("  AND location_type = %s")
        params.append(location_type)

    sql_parts.append("ORDER BY location_id, location_type, day_of_week, hour_of_day")
    sql_parts.append("LIMIT %s OFFSET %s")
    params.extend([limit, offset])

    query = "\n".join(sql_parts)

    try:
        conn = pool.getconn()
        with conn.cursor() as cur:
            cur.execute(query, tuple(params))
            rows = cur.fetchall()
    except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
        broken = True
        logger.exception("Database connection error querying quarterly_ml_features")
        raise HTTPException(status_code=503, detail="Database unavailable") from exc
    except Exception as exc:
        logger.exception("Error querying quarterly_ml_features")
        raise HTTPException(status_code=500, detail="Failed to query quarterly features") from exc
    finally:
        _release_connection(pool, conn, broken=broken)

    # Serialize matching rows as an attachment CSV when requested
    if format == "csv":
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(FEATURE_COLUMNS)
        writer.writerows(rows)
        safe_quarter = re.sub(r"[^A-Za-z0-9._-]", "_", quarter) or "unknown"
        return Response(
            content=buffer.getvalue(),
            media_type="text/csv",
            headers={
                "Content-Disposition": f'attachment; filename="features_{safe_quarter}.csv"'
            },
        )

    return [dict(zip(FEATURE_COLUMNS, row)) for row in rows]
