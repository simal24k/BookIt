from __future__ import annotations

import asyncio
import logging
import os
import random
import socket
import time
import uuid
from contextlib import asynccontextmanager
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

import mysql.connector
from fastapi import FastAPI, HTTPException, Query, Request, Response, status
from mysql.connector import Error as MySQLError
from mysql.connector import errorcode
from mysql.connector.errors import PoolError
from mysql.connector.pooling import MySQLConnectionPool
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field, field_validator
import redis
from redis.exceptions import RedisError

# ---------------------------------------------------------------------------
# Logging Configuration
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("bookit")

# ---------------------------------------------------------------------------
# Configuration (Environment-driven, no hardcoded real credentials)
# ---------------------------------------------------------------------------
HOSTNAME = socket.gethostname()

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "bookit")
MYSQL_USER = os.getenv("MYSQL_USER", "bookit")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
MYSQL_POOL_SIZE = max(1, int(os.getenv("MYSQL_POOL_SIZE", "5")))
MYSQL_CONNECT_RETRIES = max(1, int(os.getenv("MYSQL_CONNECT_RETRIES", "15")))
MYSQL_RETRY_DELAY_SECONDS = float(os.getenv("MYSQL_RETRY_DELAY_SECONDS", "2.0"))

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_TIMEOUT_SECONDS = float(os.getenv("REDIS_TIMEOUT_SECONDS", "2.0"))
REDIS_LOCK_ENABLED = os.getenv("REDIS_LOCK_ENABLED", "true").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}

QUOTE_CACHE_TTL_SECONDS = 60
BOOKING_LOCK_TTL_SECONDS = 10
BASE_FARE_GBP = Decimal("15.00")
CURRENCY = "GBP"

SEED_CARS: tuple[tuple[int, str, Decimal], ...] = (
    (1, "Mercedes S-Class", Decimal("4.50")),
    (2, "Rolls-Royce Ghost", Decimal("9.00")),
    (3, "BMW 7 Series", Decimal("4.00")),
)

# Atomic compare-and-delete Lua script so a worker only releases a lock it owns.
RELEASE_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""

# ---------------------------------------------------------------------------
# Prometheus Metrics (Per-instance, bounded low-cardinality labels only)
# ---------------------------------------------------------------------------
HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total HTTP requests handled by this instance",
    labelnames=("method", "route", "status"),
)
HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    labelnames=("method", "route"),
)
BOOKINGS_CREATED_TOTAL = Counter(
    "bookings_created_total",
    "Total confirmed bookings created by this instance",
)
BOOKING_CONFLICTS_TOTAL = Counter(
    "booking_conflicts_total",
    "Total booking conflict responses (HTTP 409) returned by this instance",
)
QUOTE_CACHE_HITS_TOTAL = Counter(
    "quote_cache_hits_total",
    "Total quote cache hits in Redis",
)
QUOTE_CACHE_MISSES_TOTAL = Counter(
    "quote_cache_misses_total",
    "Total quote cache misses requiring MySQL lookup",
)
REDIS_LOCK_FAILURES_TOTAL = Counter(
    "redis_lock_failures_total",
    "Total Redis distributed lock acquisition failures (contention or Redis error)",
)

# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------
class HealthResponse(BaseModel):
    status: str
    instance: str
    mysql: str
    redis: str


class CarResponse(BaseModel):
    id: int
    name: str
    rate_per_km: Decimal


class QuoteResponse(BaseModel):
    car_id: int
    distance_km: Decimal
    fare: Decimal
    currency: str
    source: str
    instance: str


class BookingRequest(BaseModel):
    car_id: int = Field(..., ge=1)
    customer_name: str = Field(..., min_length=1, max_length=120)
    booking_date: date

    @field_validator("customer_name")
    @classmethod
    def validate_customer_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("customer_name must not be blank")
        return cleaned

    @field_validator("booking_date")
    @classmethod
    def validate_booking_date(cls, value: date) -> date:
        if value < date.today():
            raise ValueError("booking_date cannot be in the past")
        return value


class BookingResponse(BaseModel):
    booking_id: int
    car_id: int
    booking_date: date
    status: str
    instance: str


# ---------------------------------------------------------------------------
# Database & Redis Initialization Helpers
# ---------------------------------------------------------------------------
def _create_mysql_pool() -> MySQLConnectionPool:
    return MySQLConnectionPool(
        pool_name="bookit_pool",
        pool_size=MYSQL_POOL_SIZE,
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        database=MYSQL_DATABASE,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        connection_timeout=5,
        autocommit=False,
    )


def _initialize_schema_and_seed(pool: MySQLConnectionPool) -> None:
    """Create InnoDB tables and seed luxury vehicles idempotently."""
    conn = None
    cursor = None
    try:
        conn = pool.get_connection()
        cursor = conn.cursor()

        # DDL statements implicitly commit in MySQL; IF NOT EXISTS makes concurrent
        # execution across multiple starting containers safe.
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS cars (
                id INT PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                rate_per_km DECIMAL(10, 2) NOT NULL
            ) ENGINE=InnoDB
            """
        )
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS bookings (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                car_id INT NOT NULL,
                customer_name VARCHAR(120) NOT NULL,
                booking_date DATE NOT NULL,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT fk_bookings_car FOREIGN KEY (car_id) REFERENCES cars(id)
                    ON DELETE RESTRICT,
                CONSTRAINT uq_car_booking_date UNIQUE (car_id, booking_date)
            ) ENGINE=InnoDB
            """
        )

        # Idempotent seeding via INSERT IGNORE avoids duplicate-key failures or
        # unnecessary row locks when two instances initialize simultaneously.
        conn.start_transaction()
        cursor.executemany(
            """
            INSERT IGNORE INTO cars (id, name, rate_per_km)
            VALUES (%s, %s, %s)
            """,
            [(car_id, name, str(rate)) for car_id, name, rate in SEED_CARS],
        )
        conn.commit()
    except MySQLError:
        if conn is not None and conn.in_transaction:
            try:
                conn.rollback()
            except MySQLError:
                pass
        raise
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except MySQLError:
                pass
        if conn is not None:
            try:
                conn.close()
            except MySQLError:
                pass


def _initialize_mysql_with_retries() -> MySQLConnectionPool:
    """Wait for MySQL availability and initialize schema with bounded retries."""
    pool: MySQLConnectionPool | None = None
    last_error: Exception | None = None

    for attempt in range(1, MYSQL_CONNECT_RETRIES + 1):
        try:
            if pool is None:
                pool = _create_mysql_pool()
            _initialize_schema_and_seed(pool)
            logger.info(
                "MySQL pool initialized (pool_size=%d) and schema verified on instance=%s",
                MYSQL_POOL_SIZE,
                HOSTNAME,
            )
            return pool
        except MySQLError as exc:
            last_error = exc
            logger.warning(
                "MySQL startup attempt %d/%d failed (errno=%s); retrying...",
                attempt,
                MYSQL_CONNECT_RETRIES,
                getattr(exc, "errno", "unknown"),
            )
            # Jitter reduces synchronized DDL/seed contention when two instances boot together.
            time.sleep(MYSQL_RETRY_DELAY_SECONDS + random.uniform(0.1, 0.5))

    logger.error("Exhausted MySQL startup retries on instance=%s", HOSTNAME)
    raise RuntimeError("Failed to initialize MySQL connection pool") from last_error


def _create_redis_client() -> redis.Redis:
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        socket_connect_timeout=REDIS_TIMEOUT_SECONDS,
        socket_timeout=REDIS_TIMEOUT_SECONDS,
        decode_responses=True,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info(
        "Starting BookIt API on instance=%s (redis_lock_enabled=%s)",
        HOSTNAME,
        REDIS_LOCK_ENABLED,
    )
    app.state.db_pool = await asyncio.to_thread(_initialize_mysql_with_retries)
    app.state.redis_client = _create_redis_client()
    try:
        yield
    finally:
        logger.info("Shutting down BookIt API on instance=%s", HOSTNAME)
        redis_client: redis.Redis | None = getattr(app.state, "redis_client", None)
        if redis_client is not None:
            try:
                redis_client.close()
            except RedisError:
                pass


app = FastAPI(title="BookIt Elite Fleet API", version="1.0.0", lifespan=lifespan)


# ---------------------------------------------------------------------------
# Middleware for Low-Cardinality Request Metrics
# ---------------------------------------------------------------------------
@app.middleware("http")
async def record_prometheus_metrics(request: Request, call_next):
    start = time.perf_counter()
    status_code = "500"
    try:
        response = await call_next(request)
        status_code = str(response.status_code)
        return response
    finally:
        duration = time.perf_counter() - start
        route_obj = request.scope.get("route")
        route_template = getattr(route_obj, "path", "unmatched")
        HTTP_REQUESTS_TOTAL.labels(
            method=request.method,
            route=route_template,
            status=status_code,
        ).inc()
        HTTP_REQUEST_DURATION_SECONDS.labels(
            method=request.method,
            route=route_template,
        ).observe(duration)


# ---------------------------------------------------------------------------
# Helper Functions
# ---------------------------------------------------------------------------
def _get_db_connection(request: Request):
    pool: MySQLConnectionPool = request.app.state.db_pool
    try:
        return pool.get_connection()
    except PoolError as exc:
        logger.error("MySQL connection pool exhausted on instance=%s", HOSTNAME)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database connection pool is busy; please retry",
        ) from exc
    except MySQLError as exc:
        logger.error(
            "Unable to acquire MySQL connection (errno=%s)",
            getattr(exc, "errno", "unknown"),
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database unavailable",
        ) from exc


def _normalize_distance_key(distance_km: Decimal) -> str:
    # Normalize equivalent decimals (e.g. 10, 10.0, 10.00 -> "10") without
    # emitting scientific notation so cache keys remain deterministic.
    return format(distance_km.normalize(), "f")


def _release_redis_lock(
    redis_client: redis.Redis,
    lock_key: str,
    lock_token: str,
) -> None:
    """Release Redis lock only if the stored token matches this request's UUID."""
    try:
        redis_client.eval(RELEASE_LOCK_LUA, 1, lock_key, lock_token)
    except RedisError as exc:
        # Lock release failures must never mask a committed booking or raise 500;
        # the 10-second TTL guarantees eventual expiry.
        logger.warning(
            "Failed to release Redis lock key=%s on instance=%s (%s)",
            lock_key,
            HOSTNAME,
            type(exc).__name__,
        )


# ---------------------------------------------------------------------------
# API Endpoints (Synchronous handlers run in FastAPI's worker threadpool)
# ---------------------------------------------------------------------------
@app.get("/health", response_model=HealthResponse)
def health(request: Request, response: Response) -> HealthResponse:
    mysql_status = "down"
    redis_status = "down"

    conn = None
    cursor = None
    try:
        pool: MySQLConnectionPool = request.app.state.db_pool
        conn = pool.get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        row = cursor.fetchone()
        if row and row[0] == 1:
            mysql_status = "up"
    except MySQLError as exc:
        logger.error(
            "Health check MySQL failure on instance=%s (errno=%s)",
            HOSTNAME,
            getattr(exc, "errno", "unknown"),
        )
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except MySQLError:
                pass
        if conn is not None:
            try:
                conn.close()
            except MySQLError:
                pass

    redis_client: redis.Redis = request.app.state.redis_client
    try:
        if redis_client.ping():
            redis_status = "up"
    except RedisError as exc:
        logger.warning(
            "Health check Redis failure on instance=%s (%s)",
            HOSTNAME,
            type(exc).__name__,
        )

    # MySQL is required for authoritative booking integrity; Redis is an
    # optimization layer, so Redis loss degrades service without failing readiness.
    if mysql_status != "up":
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        overall_status = "unhealthy"
    elif redis_status != "up":
        overall_status = "degraded"
    else:
        overall_status = "healthy"

    return HealthResponse(
        status=overall_status,
        instance=HOSTNAME,
        mysql=mysql_status,
        redis=redis_status,
    )


@app.get("/cars", response_model=list[CarResponse])
def list_cars(request: Request) -> list[CarResponse]:
    conn = _get_db_connection(request)
    cursor = None
    try:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT id, name, rate_per_km FROM cars ORDER BY id ASC")
        rows: list[dict[str, Any]] = cursor.fetchall()
        return [
            CarResponse(
                id=int(row["id"]),
                name=str(row["name"]),
                rate_per_km=Decimal(str(row["rate_per_km"])).quantize(
                    Decimal("0.01"), rounding=ROUND_HALF_UP
                ),
            )
            for row in rows
        ]
    except MySQLError as exc:
        logger.error(
            "Failed to query cars on instance=%s (errno=%s)",
            HOSTNAME,
            getattr(exc, "errno", "unknown"),
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Unable to retrieve vehicles",
        ) from exc
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except MySQLError:
                pass
        try:
            conn.close()
        except MySQLError:
            pass


@app.get("/quote", response_model=QuoteResponse)
def get_quote(
    request: Request,
    car_id: int = Query(..., ge=1),
    distance_km: Decimal = Query(..., gt=Decimal("0"), le=Decimal("10000")),
) -> QuoteResponse:
    # Include every input affecting the quote calculation in the cache key.
    dist_key = _normalize_distance_key(distance_km)
    cache_key = f"quote:car:{car_id}:distance:{dist_key}:currency:{CURRENCY}"
    redis_client: redis.Redis = request.app.state.redis_client

    try:
        cached_fare = redis_client.get(cache_key)
        if cached_fare is not None:
            QUOTE_CACHE_HITS_TOTAL.inc()
            return QuoteResponse(
                car_id=car_id,
                distance_km=distance_km,
                fare=Decimal(cached_fare).quantize(
                    Decimal("0.01"), rounding=ROUND_HALF_UP
                ),
                currency=CURRENCY,
                source="cache",
                instance=HOSTNAME,
            )
    except RedisError as exc:
        logger.warning(
            "Redis quote cache read failed on instance=%s (%s); falling back to MySQL",
            HOSTNAME,
            type(exc).__name__,
        )

    QUOTE_CACHE_MISSES_TOTAL.inc()

    conn = _get_db_connection(request)
    cursor = None
    try:
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT rate_per_km FROM cars WHERE id = %s", (car_id,))
        row = cursor.fetchone()
    except MySQLError as exc:
        logger.error(
            "Failed to query car rate for quote on instance=%s (errno=%s)",
            HOSTNAME,
            getattr(exc, "errno", "unknown"),
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Unable to compute quote",
        ) from exc
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except MySQLError:
                pass
        try:
            conn.close()
        except MySQLError:
            pass

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Vehicle not found",
        )

    rate_per_km = Decimal(str(row["rate_per_km"]))
    fare = (BASE_FARE_GBP + (rate_per_km * distance_km)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )

    try:
        redis_client.set(cache_key, str(fare), ex=QUOTE_CACHE_TTL_SECONDS)
    except RedisError as exc:
        logger.warning(
            "Redis quote cache write failed on instance=%s (%s)",
            HOSTNAME,
            type(exc).__name__,
        )

    return QuoteResponse(
        car_id=car_id,
        distance_km=distance_km,
        fare=fare,
        currency=CURRENCY,
        source="computed",
        instance=HOSTNAME,
    )


@app.post("/book", response_model=BookingResponse, status_code=status.HTTP_201_CREATED)
def create_booking(request: Request, payload: BookingRequest) -> BookingResponse:
    redis_client: redis.Redis = request.app.state.redis_client
    lock_key = f"lock:booking:{payload.car_id}:{payload.booking_date.isoformat()}"
    lock_token = str(uuid.uuid4())
    lock_acquired = False

    # -----------------------------------------------------------------------
    # Layer 1: Redis Distributed Lock (Optimization / fast-fail contention)
    # -----------------------------------------------------------------------
    if REDIS_LOCK_ENABLED:
        try:
            acquired = redis_client.set(
                lock_key,
                lock_token,
                nx=True,
                ex=BOOKING_LOCK_TTL_SECONDS,
            )
            if not acquired:
                REDIS_LOCK_FAILURES_TOTAL.inc()
                BOOKING_CONFLICTS_TOTAL.inc()
                logger.info(
                    "Booking conflict at Redis lock layer (car_id=%d, date=%s, instance=%s)",
                    payload.car_id,
                    payload.booking_date.isoformat(),
                    HOSTNAME,
                )
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Vehicle is currently being booked for this date",
                )
            lock_acquired = True
        except RedisError as exc:
            # Degrade gracefully when Redis is unreachable; MySQL layers 2 and 3
            # remain authoritative for booking consistency.
            REDIS_LOCK_FAILURES_TOTAL.inc()
            logger.warning(
                "Redis lock unavailable (%s); continuing with MySQL protection (car_id=%d, date=%s)",
                type(exc).__name__,
                payload.car_id,
                payload.booking_date.isoformat(),
            )

    conn = None
    cursor = None
    try:
        conn = _get_db_connection(request)
        cursor = conn.cursor(dictionary=True)

        # -------------------------------------------------------------------
        # Layer 2: Short Explicit MySQL Transaction + Row-Level Locking
        # -------------------------------------------------------------------
        conn.start_transaction()

        # Lock the vehicle row by primary key to serialize bookings per car
        # and confirm the vehicle exists before inserting a booking.
        cursor.execute(
            "SELECT id FROM cars WHERE id = %s FOR UPDATE",
            (payload.car_id,),
        )
        if cursor.fetchone() is None:
            conn.rollback()
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Vehicle not found",
            )

        # Locking read for existing reservation on (car_id, booking_date).
        cursor.execute(
            """
            SELECT id FROM bookings
            WHERE car_id = %s AND booking_date = %s
            FOR UPDATE
            """,
            (payload.car_id, payload.booking_date),
        )
        if cursor.fetchone() is not None:
            conn.rollback()
            BOOKING_CONFLICTS_TOTAL.inc()
            logger.info(
                "Booking conflict at MySQL row-lock layer (car_id=%d, date=%s, instance=%s)",
                payload.car_id,
                payload.booking_date.isoformat(),
                HOSTNAME,
            )
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Vehicle is already booked for the selected date",
            )

        # -------------------------------------------------------------------
        # Layer 3: Authoritative UNIQUE(car_id, booking_date) Constraint
        # -------------------------------------------------------------------
        cursor.execute(
            """
            INSERT INTO bookings (car_id, customer_name, booking_date)
            VALUES (%s, %s, %s)
            """,
            (payload.car_id, payload.customer_name, payload.booking_date),
        )
        booking_id = int(cursor.lastrowid)
        conn.commit()

        BOOKINGS_CREATED_TOTAL.inc()
        logger.info(
            "Booking confirmed (booking_id=%d, car_id=%d, date=%s, instance=%s)",
            booking_id,
            payload.car_id,
            payload.booking_date.isoformat(),
            HOSTNAME,
        )
        return BookingResponse(
            booking_id=booking_id,
            car_id=payload.car_id,
            booking_date=payload.booking_date,
            status="confirmed",
            instance=HOSTNAME,
        )

    except HTTPException:
        raise
    except MySQLError as exc:
        if conn is not None and conn.in_transaction:
            try:
                conn.rollback()
            except MySQLError:
                pass

        if exc.errno == errorcode.ER_DUP_ENTRY:
            BOOKING_CONFLICTS_TOTAL.inc()
            logger.info(
                "Booking conflict at MySQL unique constraint (car_id=%d, date=%s, instance=%s)",
                payload.car_id,
                payload.booking_date.isoformat(),
                HOSTNAME,
            )
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Vehicle is already booked for the selected date",
            ) from exc

        if exc.errno in (errorcode.ER_LOCK_WAIT_TIMEOUT, errorcode.ER_LOCK_DEADLOCK):
            logger.warning(
                "MySQL lock contention (errno=%s, car_id=%d, date=%s, instance=%s)",
                exc.errno,
                payload.car_id,
                payload.booking_date.isoformat(),
                HOSTNAME,
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Temporary booking contention; please retry",
            ) from exc

        logger.error(
            "Unexpected MySQL error during booking (errno=%s, instance=%s)",
            getattr(exc, "errno", "unknown"),
            HOSTNAME,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal error while creating booking",
        ) from exc
    finally:
        # Always close cursor and return pooled connection before releasing Redis lock.
        if cursor is not None:
            try:
                cursor.close()
            except MySQLError:
                pass
        if conn is not None:
            try:
                conn.close()
            except MySQLError:
                pass
        if lock_acquired:
            _release_redis_lock(redis_client, lock_key, lock_token)


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
