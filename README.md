# BookIt — Distributed Luxury Fleet Booking API

BookIt is a containerized backend and DevOps demonstration project showcasing multi-layered concurrency control, horizontal API scaling behind Nginx, cache-aside quote optimization, Prometheus observability, and automated Docker Compose integration testing on GitHub Actions.

## Architecture

```mermaid
flowchart LR
    Client["Client / CI Runner"] -->|"HTTP :8080 (Rate Limit: 10r/s, burst=5)"| Nginx["Nginx 1.28 Reverse Proxy (Round-Robin + DNS Resolve)"]
    Nginx -->|"HTTP :8000"| API1["FastAPI Instance api-1 (Non-root, Pool=5)"]
    Nginx -->|"HTTP :8000"| API2["FastAPI Instance api-2 (Non-root, Pool=5)"]

    API1 -->|"SET NX EX 10 / Lua Del / Quote Cache 60s"| Redis["Redis 7 Alpine"]
    API2 -->|"SET NX EX 10 / Lua Del / Quote Cache 60s"| Redis

    API1 -->|"InnoDB TX + SELECT FOR UPDATE + UNIQUE"| MySQL["MySQL 8.0 (Persistent Volume mysql_data)"]
    API2 -->|"InnoDB TX + SELECT FOR UPDATE + UNIQUE"| MySQL
```

## Technology Stack

- **API Runtime**: Python 3.12, FastAPI, Pydantic v2, Uvicorn (synchronous route handlers in FastAPI's threadpool)
- **Authoritative Database**: MySQL 8.0 (InnoDB, `MySQLConnectionPool` size 5 per instance, persistent `mysql_data` volume)
- **Caching & Distributed Lock**: Redis 7 Alpine (`redis-py`, `SET NX EX`, atomic Lua compare-and-delete)
- **Reverse Proxy & Load Balancer**: Nginx 1.28 Alpine (round-robin, Docker DNS `127.0.0.11` with `zone` + `resolve`, leaky-bucket rate limiting returning HTTP `429`, passive failover)
- **Observability**: `prometheus-client` (`GET /metrics`) and structured timestamped logging
- **CI / Integration Testing**: GitHub Actions (`ubuntu-24.04`), `httpx`, `pytest` dependencies

## Concurrency & Data Consistency Design

BookIt prevents double bookings for the same `(car_id, booking_date)` using three defense-in-depth layers, with **MySQL as the authoritative source of truth**:

1. **Layer 1 — Redis Distributed Lock (Optimization)**
   - Acquires `lock:booking:{car_id}:{booking_date}` with a per-request UUID ownership token using `SET key token NX EX 10`.
   - Contended requests fail fast with HTTP `409 Conflict`.
   - Released in `finally` via an atomic Lua compare-and-delete script (`EVAL`) so a slow worker whose TTL expired never deletes another worker's lock.
   - Controlled by `REDIS_LOCK_ENABLED` (`true` by default); if Redis is down or disabled, requests fall through cleanly to MySQL.

2. **Layer 2 — MySQL Row-Level Locking (`SELECT ... FOR UPDATE`)**
   - Opens a short explicit InnoDB transaction (`conn.start_transaction()`).
   - Locks the target vehicle (`SELECT id FROM cars WHERE id = %s FOR UPDATE`) to confirm existence (`404` if missing) and serialize concurrent reservations for that car.
   - Performs a locking read (`SELECT id FROM bookings WHERE car_id = %s AND booking_date = %s FOR UPDATE`); returns `409` if already reserved.

3. **Layer 3 — Authoritative Database Unique Constraint**
   - Enforces `CONSTRAINT uq_car_booking_date UNIQUE (car_id, booking_date)` on `bookings`.
   - Catches MySQL duplicate-key error `1062` (`ER_DUP_ENTRY`) -> HTTP `409`, and lock wait timeout (`1205`) / deadlock (`1213`) -> retryable HTTP `503`.

## API Endpoints

### `GET /health`
Checks MySQL (`SELECT 1`) and Redis (`PING`), returning diagnostic status and `socket.gethostname()`. Returns HTTP `503` if MySQL is down, or HTTP `200` (`status: "degraded"`) if only Redis is down.

```bash
curl -s http://127.0.0.1:8080/health
```

### `GET /cars`
Lists seeded luxury vehicles (`Mercedes S-Class`, `Rolls-Royce Ghost`, `BMW 7 Series`).

```bash
curl -s http://127.0.0.1:8080/cars
```

### `GET /quote`
Computes fare in GBP using `Decimal` (`BASE_FARE_GBP = 15.00` + `rate_per_km * distance_km`, rounded half-up to 2 decimal places) with a 60-second Redis cache-aside TTL.

```bash
curl -s "http://127.0.0.1:8080/quote?car_id=1&distance_km=24.5"
```

### `POST /book`
Creates a reservation after validating non-blank `customer_name` and non-past `booking_date`. Returns HTTP `201 Created` on success or `409 Conflict` if already booked.

```bash
curl -i -X POST http://127.0.0.1:8080/book \
  -H "Content-Type: application/json" \
  -d '{"car_id": 1, "customer_name": "Alex Morgan", "booking_date": "2027-06-15"}'
```

### `GET /metrics`
Exposes per-instance Prometheus metrics:
- `http_requests_total` (`method`, `route`, `status`)
- `http_request_duration_seconds` (`method`, `route`)
- `bookings_created_total`
- `booking_conflicts_total`
- `quote_cache_hits_total`
- `quote_cache_misses_total`
- `redis_lock_failures_total`

```bash
curl -s http://127.0.0.1:8080/metrics
```

## Docker Compose Startup

```bash
# Build and start all 5 services (mysql, redis, api-1, api-2, nginx)
REDIS_LOCK_ENABLED=true docker compose up -d --build --wait --wait-timeout 180

# Validate Nginx configuration
docker compose exec -T nginx nginx -t

# Stop stack (keep mysql_data volume)
docker compose down

# Stop stack and remove volumes (disposable environments only)
docker compose down -v
```

## Integration Testing & GitHub Actions

The workflow in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs automatically on `push`, `pull_request`, and `workflow_dispatch` on `ubuntu-24.04`:

1. Validates Python syntax and Docker Compose configuration, then builds the shared application image.
2. Runs `python test_traffic.py --mode standard` (readiness, round-robin distribution across `api-1`/`api-2`, Redis quote caching & TTL, 4-way concurrent booking with Redis lock, validation, Prometheus metrics, and Nginx `429` burst rate limiting).
3. Recreates `api-1` and `api-2` with `REDIS_LOCK_ENABLED=false` and runs `python test_traffic.py --mode database-only` (verifies `REDIS_LOCK_ENABLED=false`, 4-way concurrent booking protected purely by MySQL, two-connection `SELECT ... FOR UPDATE` blocking behavior, and direct duplicate insert error `1062`).
4. Restores `REDIS_LOCK_ENABLED=true` and runs `python test_traffic.py --mode infrastructure` (`nginx -t`, stopping `api-1` for failover to `api-2` and recovery, recreating `api-1` without restarting Nginx for DNS rediscovery, recreating `mysql` to prove `mysql_data` volume persistence, non-root UID checks, and container stats).
5. Always collects container logs, `docker compose ps -a`, `docker stats --no-stream`, image size, and test outputs into the `bookit-ci-diagnostics` artifact (7-day retention), then tears down the stack.

Run modes manually against a running stack:

```bash
python test_traffic.py --mode standard
python test_traffic.py --mode database-only
python test_traffic.py --mode infrastructure
```

## Monitoring & Debugging Commands

```bash
# Container status and resource usage
docker compose ps -a
docker stats --no-stream

# Tail logs by service
docker compose logs -f nginx api-1 api-2

# Inspect Redis quote cache keys
docker compose exec -T redis redis-cli KEYS "quote:*"

# Inspect bookings in MySQL without exposing credentials on the CLI
docker compose exec -T api-1 python -c "import os, mysql.connector; c=mysql.connector.connect(host=os.environ['MYSQL_HOST'], database=os.environ['MYSQL_DATABASE'], user=os.environ['MYSQL_USER'], password=os.environ['MYSQL_PASSWORD']); cur=c.cursor(); cur.execute('SELECT id, car_id, booking_date FROM bookings'); print(cur.fetchall())"
```

## Known Limitations & Production Improvements

- **Per-instance Prometheus scraping**: `GET /metrics` via Nginx returns metrics from whichever backend instance handles the request. In production, configure Prometheus service discovery to scrape `api-1:8000` and `api-2:8000` directly.
- **Database connection recovery after DB restarts**: If MySQL restarts while API containers remain running, existing pooled connections may fail until connections recycle or API containers restart. Production deployments should add pre-ping/reconnect handling on `OperationalError`/`InterfaceError`.
- **Single-node state**: MySQL and Redis run as single containers without replication/Sentinel or automated backups; production workloads should use managed HA MySQL/Redis and external secret management instead of `.env`/default Compose values.
- **Rate-limit key**: Nginx limits by `$binary_remote_addr` in local memory; multi-proxy edge deployments should set `real_ip_header` and trusted proxy CIDRs.
