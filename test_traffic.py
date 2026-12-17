from __future__ import annotations

import argparse
from collections import Counter
import concurrent.futures
from datetime import date, timedelta
from decimal import Decimal
import os
import random
import subprocess
import sys
import threading
import time
import uuid

import httpx

DEFAULT_BASE_URL = "http://127.0.0.1:8080"
HTTP_TIMEOUT_SECONDS = 10.0

EXPECTED_METRICS = (
    "http_requests_total",
    "http_request_duration_seconds",
    "bookings_created_total",
    "booking_conflicts_total",
    "quote_cache_hits_total",
    "quote_cache_misses_total",
    "redis_lock_failures_total",
)


def run_cmd(args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    """Execute a command using an argument list (never shell=True)."""
    proc = subprocess.run(args, capture_output=True, text=True, check=False)
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (exit={proc.returncode}): {' '.join(args)}\n"
            f"STDOUT:\n{proc.stdout.strip()}\n"
            f"STDERR:\n{proc.stderr.strip()}"
        )
    return proc


def unique_future_date(offset_index: int) -> date:
    """Return a unique future date far enough ahead to avoid collisions across runs."""
    base_days = 30 + (uuid.uuid4().int % 2500)
    return date.today() + timedelta(days=base_days + offset_index)


def poll_health(
    client: httpx.Client,
    base_url: str,
    *,
    timeout_s: float = 60.0,
    interval_s: float = 0.5,
) -> dict[str, str]:
    """Poll GET /health until HTTP 200 with MySQL and Redis both up."""
    deadline = time.monotonic() + timeout_s
    last_detail = "no response"

    while time.monotonic() < deadline:
        try:
            resp = client.get(f"{base_url}/health")
            if resp.status_code == 200:
                payload = resp.json()
                required_keys = {"status", "instance", "mysql", "redis"}
                if not required_keys.issubset(payload.keys()):
                    raise AssertionError(f"Unexpected /health schema: {payload}")
                if payload["mysql"] == "up" and payload["redis"] == "up":
                    return payload
                last_detail = f"200 but dependencies not ready: {payload}"
            else:
                last_detail = f"HTTP {resp.status_code}: {resp.text}"
        except httpx.RequestError as exc:
            last_detail = f"RequestError ({type(exc).__name__}): {exc}"
        time.sleep(interval_s)

    raise AssertionError(
        f"/health did not become healthy within {timeout_s}s; last={last_detail}"
    )


def wait_for_both_instances(
    client: httpx.Client,
    base_url: str,
    *,
    timeout_s: float = 35.0,
    pace_s: float = 0.25,
) -> Counter[str]:
    """Poll paced GET /health requests until both api-1 and api-2 respond."""
    deadline = time.monotonic() + timeout_s
    observed: Counter[str] = Counter()
    transient_errors: list[str] = []

    while time.monotonic() < deadline:
        try:
            resp = client.get(f"{base_url}/health")
            if resp.status_code == 200:
                instance = resp.json().get("instance", "")
                observed[instance] += 1
                if "api-1" in observed and "api-2" in observed:
                    return observed
            else:
                transient_errors.append(f"HTTP {resp.status_code}")
        except httpx.RequestError as exc:
            transient_errors.append(type(exc).__name__)
        time.sleep(pace_s)

    raise AssertionError(
        f"Both api-1 and api-2 did not respond within {timeout_s}s. "
        f"Observed={dict(observed)}, transient_errors={transient_errors}"
    )


def query_mysql_booking_count(car_id: int, booking_date: date) -> int:
    """Query MySQL from inside api-1 using existing container env vars."""
    script = (
        "import os, sys, mysql.connector\n"
        "conn = mysql.connector.connect(\n"
        "    host=os.environ['MYSQL_HOST'],\n"
        "    port=int(os.environ.get('MYSQL_PORT', '3306')),\n"
        "    database=os.environ['MYSQL_DATABASE'],\n"
        "    user=os.environ['MYSQL_USER'],\n"
        "    password=os.environ['MYSQL_PASSWORD'],\n"
        ")\n"
        "try:\n"
        "    cur = conn.cursor()\n"
        "    cur.execute(\n"
        "        'SELECT COUNT(*) FROM bookings WHERE car_id = %s AND booking_date = %s',\n"
        "        (int(sys.argv[1]), sys.argv[2]),\n"
        "    )\n"
        "    print(cur.fetchone()[0])\n"
        "    cur.close()\n"
        "finally:\n"
        "    conn.close()\n"
    )
    proc = run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "api-1",
            "python",
            "-c",
            script,
            str(car_id),
            booking_date.isoformat(),
        ]
    )
    return int(proc.stdout.strip())


# ---------------------------------------------------------------------------
# Shared Concurrent Booking Helper
# ---------------------------------------------------------------------------
def run_concurrent_booking_test(
    client: httpx.Client,
    base_url: str,
    booking_date: date,
    label: str,
) -> None:
    """Fire 4 barrier-synchronized POST /book requests for the same car and date."""
    print(f"\n[TEST] Concurrent booking ({label}) for date={booking_date.isoformat()}")
    # Allow Nginx leaky-bucket rate limiter to drain before the 4-request burst.
    time.sleep(1.5)

    car_id = 1
    barrier = threading.Barrier(4)
    start_t = time.monotonic()

    def _worker(idx: int) -> tuple[int, dict[str, object]]:
        payload = {
            "car_id": car_id,
            "customer_name": f"TestGuest-{idx}",
            "booking_date": booking_date.isoformat(),
        }
        barrier.wait(timeout=10.0)
        resp = client.post(f"{base_url}/book", json=payload)
        return resp.status_code, resp.json()

    results: list[tuple[int, dict[str, object]]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(_worker, i) for i in range(1, 5)]
        for fut in futures:
            results.append(fut.result())

    elapsed = time.monotonic() - start_t
    statuses = Counter(code for code, _ in results)
    instances = Counter(
        str(body.get("instance")) for code, body in results if code == 201
    )
    print(
        f"  Status distribution: {dict(statuses)}, winning_instance={dict(instances)}, "
        f"elapsed={elapsed:.3f}s"
    )

    assert statuses.get(429, 0) == 0, f"Unexpected rate limiting (429): {dict(statuses)}"
    assert statuses.get(201, 0) == 1, f"Expected exactly 1 HTTP 201, got {dict(statuses)}"
    assert statuses.get(409, 0) == 3, f"Expected exactly 3 HTTP 409, got {dict(statuses)}"

    db_count = query_mysql_booking_count(car_id, booking_date)
    print(f"  MySQL booking row count for (car_id={car_id}, date={booking_date}): {db_count}")
    assert db_count == 1, f"Expected 1 booking row in MySQL, found {db_count}"


# ---------------------------------------------------------------------------
# Standard Mode Tests
# ---------------------------------------------------------------------------
def test_health_and_readiness(client: httpx.Client, base_url: str) -> None:
    print("\n[TEST] Standard 1: Health and readiness")
    t0 = time.monotonic()
    payload = poll_health(client, base_url, timeout_s=60.0)
    elapsed = time.monotonic() - t0
    print(f"  Ready payload: {payload}, elapsed={elapsed:.3f}s")
    assert payload["status"] == "healthy", f"Expected healthy status, got {payload}"
    assert payload["mysql"] == "up"
    assert payload["redis"] == "up"


def test_load_balancing(client: httpx.Client, base_url: str) -> None:
    print("\n[TEST] Standard 2: Round-robin load balancing")
    time.sleep(1.5)
    t0 = time.monotonic()
    instances: Counter[str] = Counter()
    statuses: Counter[int] = Counter()

    for _ in range(14):
        resp = client.get(f"{base_url}/health")
        statuses[resp.status_code] += 1
        assert resp.status_code == 200, f"Expected 200 on paced /health, got {resp.status_code}"
        instances[resp.json()["instance"]] += 1
        time.sleep(0.2)

    elapsed = time.monotonic() - t0
    print(
        f"  Statuses: {dict(statuses)}, Hostname distribution: {dict(instances)}, "
        f"elapsed={elapsed:.3f}s"
    )
    assert "api-1" in instances, f"api-1 never responded: {dict(instances)}"
    assert "api-2" in instances, f"api-2 never responded: {dict(instances)}"


def test_redis_quote_caching(client: httpx.Client, base_url: str) -> None:
    print("\n[TEST] Standard 3: Redis quote caching and TTL")
    time.sleep(0.5)
    # Choose two non-zero fractional digits so Decimal.normalize() preserves exact string.
    distance_str = f"{random.randint(15, 95)}.{random.randint(1, 9)}{random.randint(1, 9)}"
    car_id = 1
    url = f"{base_url}/quote"
    params = {"car_id": car_id, "distance_km": distance_str}

    t0 = time.monotonic()
    r1 = client.get(url, params=params)
    assert r1.status_code == 200, f"First /quote failed: {r1.status_code} {r1.text}"
    d1 = r1.json()
    time.sleep(0.25)

    r2 = client.get(url, params=params)
    assert r2.status_code == 200, f"Second /quote failed: {r2.status_code} {r2.text}"
    d2 = r2.json()
    elapsed = time.monotonic() - t0

    print(
        f"  distance_km={distance_str}, first=({d1['source']}, {d1['fare']}, {d1['instance']}), "
        f"second=({d2['source']}, {d2['fare']}, {d2['instance']}), elapsed={elapsed:.3f}s"
    )

    assert d1["source"] == "computed", f"Expected first source=computed, got {d1}"
    assert d2["source"] == "cache", f"Expected second source=cache, got {d2}"
    assert d1["currency"] == "GBP" and d2["currency"] == "GBP"
    assert Decimal(str(d1["fare"])) == Decimal(str(d2["fare"]))

    cache_key = f"quote:car:{car_id}:distance:{distance_str}:currency:GBP"
    ttl_proc = run_cmd(
        ["docker", "compose", "exec", "-T", "redis", "redis-cli", "TTL", cache_key]
    )
    ttl = int(ttl_proc.stdout.strip())
    print(f"  Redis key={cache_key}, TTL={ttl}s")
    assert 0 < ttl <= 60, f"Expected Redis TTL in (0, 60], got {ttl}"


def test_validation(client: httpx.Client, base_url: str, future_date: date) -> None:
    print("\n[TEST] Standard 5: Input validation and 404/422 handling")
    t0 = time.monotonic()
    statuses: dict[str, int] = {}

    cases = [
        ("quote_missing_car", "GET", f"{base_url}/quote", {"car_id": 9999, "distance_km": "10"}, None, 404),
        (
            "book_missing_car",
            "POST",
            f"{base_url}/book",
            None,
            {"car_id": 9999, "customer_name": "Guest-Missing", "booking_date": future_date.isoformat()},
            404,
        ),
        ("quote_negative_dist", "GET", f"{base_url}/quote", {"car_id": 1, "distance_km": "-5"}, None, 422),
        (
            "book_blank_name",
            "POST",
            f"{base_url}/book",
            None,
            {"car_id": 1, "customer_name": "   ", "booking_date": future_date.isoformat()},
            422,
        ),
        (
            "book_past_date",
            "POST",
            f"{base_url}/book",
            None,
            {
                "car_id": 1,
                "customer_name": "Guest-Past",
                "booking_date": (date.today() - timedelta(days=1)).isoformat(),
            },
            422,
        ),
    ]

    for name, method, url, params, body, expected_status in cases:
        time.sleep(0.25)
        resp = client.request(method, url, params=params, json=body)
        statuses[name] = resp.status_code
        assert (
            resp.status_code == expected_status
        ), f"Case {name}: expected {expected_status}, got {resp.status_code} ({resp.text})"

    elapsed = time.monotonic() - t0
    print(f"  Validation statuses: {statuses}, elapsed={elapsed:.3f}s")


def test_prometheus_metrics(client: httpx.Client, base_url: str) -> None:
    print("\n[TEST] Standard 6: Prometheus metrics")
    time.sleep(0.3)
    t0 = time.monotonic()
    resp = client.get(f"{base_url}/metrics")
    elapsed = time.monotonic() - t0
    assert resp.status_code == 200, f"GET /metrics failed: {resp.status_code}"

    body = resp.text
    missing = [metric for metric in EXPECTED_METRICS if metric not in body]
    print(
        f"  /metrics status={resp.status_code} (per-instance scrape), "
        f"checked={len(EXPECTED_METRICS)} families, missing={missing}, elapsed={elapsed:.3f}s"
    )
    assert not missing, f"Missing expected Prometheus metrics: {missing}"


def test_rate_limiting(client: httpx.Client, base_url: str) -> None:
    print("\n[TEST] Standard 7: Nginx rate limiting (429 burst)")
    time.sleep(2.0)
    burst_size = 50
    barrier = threading.Barrier(burst_size)
    t0 = time.monotonic()

    def _burst_call(_: int) -> int:
        barrier.wait(timeout=10.0)
        resp = client.get(f"{base_url}/health")
        return resp.status_code

    with concurrent.futures.ThreadPoolExecutor(max_workers=burst_size) as executor:
        codes = list(executor.map(_burst_call, range(burst_size)))

    elapsed = time.monotonic() - t0
    dist = Counter(codes)
    print(f"  Burst status distribution ({burst_size} reqs): {dict(dist)}, elapsed={elapsed:.3f}s")
    assert dist.get(200, 0) >= 1, f"Expected at least one HTTP 200, got {dict(dist)}"
    assert dist.get(429, 0) >= 1, f"Expected at least one HTTP 429, got {dict(dist)}"

    # Allow rate limiter leaky bucket to drain after burst test.
    time.sleep(2.0)


def run_standard_mode(base_url: str) -> None:
    print(f"=== Running BookIt Standard Tests against {base_url} ===")
    date_book = unique_future_date(0)
    date_val = unique_future_date(1)

    with httpx.Client(timeout=HTTP_TIMEOUT_SECONDS) as client:
        test_health_and_readiness(client, base_url)
        test_load_balancing(client, base_url)
        test_redis_quote_caching(client, base_url)
        run_concurrent_booking_test(client, base_url, date_book, label="redis-enabled")
        test_validation(client, base_url, date_val)
        test_prometheus_metrics(client, base_url)
        test_rate_limiting(client, base_url)


# ---------------------------------------------------------------------------
# Database-Only Mode Tests (REDIS_LOCK_ENABLED=false)
# ---------------------------------------------------------------------------
def test_redis_lock_disabled_env() -> None:
    print("\n[TEST] Database-only 1: Verify REDIS_LOCK_ENABLED=false in both API containers")
    for svc in ("api-1", "api-2"):
        proc = run_cmd(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                svc,
                "python",
                "-c",
                "import os; print(os.environ.get('REDIS_LOCK_ENABLED', ''))",
            ]
        )
        val = proc.stdout.strip().lower()
        print(f"  {svc} REDIS_LOCK_ENABLED={val}")
        assert val == "false", f"Expected {svc} REDIS_LOCK_ENABLED=false, got {val!r}"


def test_mysql_row_level_locking() -> None:
    print("\n[TEST] Database-only 5: Direct MySQL SELECT ... FOR UPDATE row locking")
    script = """
import os, threading, time, mysql.connector

def connect():
    return mysql.connector.connect(
        host=os.environ["MYSQL_HOST"],
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        database=os.environ["MYSQL_DATABASE"],
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        autocommit=False,
    )

conn_a = None
conn_b = None
cur_a = None
a_locked = threading.Event()
b_acquired = threading.Event()
b_errors = []
wait_elapsed = [0.0]

def worker_b():
    nonlocal_conn = None
    cur_b = None
    try:
        a_locked.wait(timeout=10.0)
        nonlocal_conn = connect()
        cur_b = nonlocal_conn.cursor()
        cur_b.execute("SET SESSION innodb_lock_wait_timeout = 10")
        nonlocal_conn.start_transaction()
        t_start = time.monotonic()
        cur_b.execute("SELECT id FROM cars WHERE id = %s FOR UPDATE", (1,))
        cur_b.fetchone()
        wait_elapsed[0] = time.monotonic() - t_start
        b_acquired.set()
        nonlocal_conn.commit()
    except Exception as exc:
        b_errors.append(repr(exc))
        if nonlocal_conn is not None and nonlocal_conn.in_transaction:
            try:
                nonlocal_conn.rollback()
            except Exception:
                pass
    finally:
        if cur_b is not None:
            try:
                cur_b.close()
            except Exception:
                pass
        if nonlocal_conn is not None:
            try:
                nonlocal_conn.close()
            except Exception:
                pass

thread_b = threading.Thread(target=worker_b, daemon=True)
try:
    conn_a = connect()
    cur_a = conn_a.cursor()
    conn_a.start_transaction()
    cur_a.execute("SELECT id FROM cars WHERE id = %s FOR UPDATE", (1,))
    cur_a.fetchone()
    a_locked.set()

    thread_b.start()
    time.sleep(1.0)
    assert not b_acquired.is_set(), "Transaction B acquired lock while Transaction A still held it!"
    conn_a.commit()

    thread_b.join(timeout=10.0)
    assert not thread_b.is_alive(), "Transaction B thread timed out"
    assert not b_errors, f"Transaction B raised error: {b_errors}"
    assert b_acquired.is_set(), "Transaction B failed to acquire lock after Transaction A committed"
    assert wait_elapsed[0] >= 0.8, f"Expected Transaction B to block >=0.8s, got {wait_elapsed[0]:.3f}s"
    print(f"LOCK_WAIT_SECONDS={wait_elapsed[0]:.3f}")
finally:
    if cur_a is not None:
        try:
            cur_a.close()
        except Exception:
            pass
    if conn_a is not None:
        if conn_a.in_transaction:
            try:
                conn_a.rollback()
            except Exception:
                pass
        try:
            conn_a.close()
        except Exception:
            pass
"""
    proc = run_cmd(["docker", "compose", "exec", "-T", "api-1", "python", "-c", script])
    print(f"  {proc.stdout.strip()}")


def test_mysql_unique_constraint_direct(car_id: int, booking_date: date) -> None:
    print("\n[TEST] Database-only 6: Direct MySQL UNIQUE(car_id, booking_date) 1062 test")
    script = """
import os, sys, mysql.connector
from mysql.connector import errorcode

car_id = int(sys.argv[1])
booking_date = sys.argv[2]

conn = mysql.connector.connect(
    host=os.environ["MYSQL_HOST"],
    port=int(os.environ.get("MYSQL_PORT", "3306")),
    database=os.environ["MYSQL_DATABASE"],
    user=os.environ["MYSQL_USER"],
    password=os.environ["MYSQL_PASSWORD"],
    autocommit=False,
)
cur = None
try:
    cur = conn.cursor()
    conn.start_transaction()
    caught_errno = None
    try:
        cur.execute(
            "INSERT INTO bookings (car_id, customer_name, booking_date) VALUES (%s, %s, %s)",
            (car_id, "Direct-Dup-Check", booking_date),
        )
        conn.commit()
    except mysql.connector.Error as exc:
        caught_errno = exc.errno
        conn.rollback()

    assert caught_errno == errorcode.ER_DUP_ENTRY, f"Expected MySQL 1062, got {caught_errno}"
    cur.execute(
        "SELECT COUNT(*) FROM bookings WHERE car_id = %s AND booking_date = %s",
        (car_id, booking_date),
    )
    count = cur.fetchone()[0]
    assert count == 1, f"Expected original booking count=1, got {count}"
    print(f"DUP_ERRNO={caught_errno}, ROW_COUNT={count}")
finally:
    if cur is not None:
        try:
            cur.close()
        except Exception:
            pass
    if conn.in_transaction:
        try:
            conn.rollback()
        except Exception:
            pass
    conn.close()
"""
    proc = run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "api-1",
            "python",
            "-c",
            script,
            str(car_id),
            booking_date.isoformat(),
        ]
    )
    print(f"  {proc.stdout.strip()}")


def run_database_only_mode(base_url: str) -> None:
    print(f"=== Running BookIt Database-Only Tests against {base_url} ===")
    date_db_only = unique_future_date(10)

    test_redis_lock_disabled_env()
    with httpx.Client(timeout=HTTP_TIMEOUT_SECONDS) as client:
        poll_health(client, base_url, timeout_s=45.0)
        observed = wait_for_both_instances(client, base_url, timeout_s=35.0)
        print(f"  Verified both instances reachable before test: {dict(observed)}")
        run_concurrent_booking_test(client, base_url, date_db_only, label="database-only")

    test_mysql_row_level_locking()
    test_mysql_unique_constraint_direct(car_id=1, booking_date=date_db_only)


# ---------------------------------------------------------------------------
# Infrastructure Mode Tests
# ---------------------------------------------------------------------------
def test_nginx_config() -> None:
    print("\n[TEST] Infrastructure 1: Nginx configuration check")
    proc = run_cmd(["docker", "compose", "exec", "-T", "nginx", "nginx", "-t"])
    print(f"  nginx -t exited 0: {proc.stderr.strip()}")


def test_backend_failover(client: httpx.Client, base_url: str) -> None:
    print("\n[TEST] Infrastructure 2: Backend failover and recovery")
    time.sleep(1.5)
    t0 = time.monotonic()
    transient_failures: list[str] = []
    failover_instances: Counter[str] = Counter()

    try:
        run_cmd(["docker", "compose", "stop", "api-1"])
        deadline = time.monotonic() + 30.0
        consecutive_ok = 0

        while time.monotonic() < deadline and consecutive_ok < 6:
            try:
                resp = client.get(f"{base_url}/health")
                if resp.status_code == 200:
                    inst = resp.json()["instance"]
                    failover_instances[inst] += 1
                    if inst == "api-2":
                        consecutive_ok += 1
                    else:
                        consecutive_ok = 0
                else:
                    consecutive_ok = 0
                    transient_failures.append(f"HTTP {resp.status_code}")
            except httpx.RequestError as exc:
                consecutive_ok = 0
                transient_failures.append(type(exc).__name__)
            time.sleep(0.3)

        assert consecutive_ok >= 6, (
            f"Failover to api-2 did not stabilize. "
            f"instances={dict(failover_instances)}, transient={transient_failures}"
        )
        print(
            f"  Failover succeeded on api-2: instances={dict(failover_instances)}, "
            f"transient_failures={transient_failures}"
        )
    finally:
        print("  Restoring api-1...")
        run_cmd(["docker", "compose", "start", "api-1"])

    run_cmd(["docker", "compose", "up", "-d", "--wait", "--wait-timeout", "90", "api-1"])
    recovered = wait_for_both_instances(client, base_url, timeout_s=35.0)
    elapsed = time.monotonic() - t0
    print(f"  Recovered traffic distribution: {dict(recovered)}, elapsed={elapsed:.3f}s")


def test_container_recreation(client: httpx.Client, base_url: str) -> None:
    print("\n[TEST] Infrastructure 3: Recreate api-1 without restarting Nginx")
    time.sleep(1.5)
    t0 = time.monotonic()
    run_cmd(
        [
            "docker",
            "compose",
            "up",
            "-d",
            "--force-recreate",
            "--no-deps",
            "--wait",
            "--wait-timeout",
            "90",
            "api-1",
        ]
    )
    observed = wait_for_both_instances(client, base_url, timeout_s=35.0)
    elapsed = time.monotonic() - t0
    print(
        f"  Nginx dynamically rediscovered recreated api-1: {dict(observed)}, "
        f"elapsed={elapsed:.3f}s"
    )


def test_database_persistence(
    client: httpx.Client, base_url: str, booking_date: date
) -> None:
    print(f"\n[TEST] Infrastructure 4: MySQL volume persistence (date={booking_date.isoformat()})")
    time.sleep(1.5)
    payload = {
        "car_id": 2,
        "customer_name": "Persistence-Check",
        "booking_date": booking_date.isoformat(),
    }
    r1 = client.post(f"{base_url}/book", json=payload)
    assert r1.status_code == 201, f"Initial booking failed: {r1.status_code} {r1.text}"
    booking_id = r1.json()["booking_id"]
    print(f"  Created booking_id={booking_id} before MySQL recreation")

    run_cmd(
        [
            "docker",
            "compose",
            "up",
            "-d",
            "--force-recreate",
            "--no-deps",
            "--wait",
            "--wait-timeout",
            "120",
            "mysql",
        ]
    )
    print("  MySQL recreated without deleting volume mysql_data")

    # Restart API services if pooled MySQL sockets became stale after MySQL recreation.
    time.sleep(0.5)
    needs_restart = False
    for _ in range(2):
        try:
            probe = client.get(f"{base_url}/health")
            if probe.status_code != 200 or probe.json().get("mysql") != "up":
                needs_restart = True
                break
        except httpx.RequestError:
            needs_restart = True
            break
        time.sleep(0.25)

    if needs_restart:
        print(
            "  Recovery step: API connection pools held stale sockets after MySQL "
            "recreation; restarting api-1 and api-2..."
        )
        run_cmd(["docker", "compose", "restart", "api-1", "api-2"])
    else:
        print("  API health probes succeeded after MySQL recreation")

    poll_health(client, base_url, timeout_s=60.0)
    wait_for_both_instances(client, base_url, timeout_s=35.0)

    count = query_mysql_booking_count(car_id=2, booking_date=booking_date)
    assert count == 1, f"Expected persisted booking row count=1, got {count}"

    r2 = client.post(f"{base_url}/book", json=payload)
    print(f"  Duplicate booking after MySQL recreation returned HTTP {r2.status_code}")
    assert r2.status_code == 409, f"Expected HTTP 409 for persisted booking, got {r2.status_code}"


def test_non_root_execution() -> None:
    print("\n[TEST] Infrastructure 5: Non-root container user verification")
    for svc in ("api-1", "api-2"):
        proc = run_cmd(["docker", "compose", "exec", "-T", svc, "id", "-u"])
        uid = int(proc.stdout.strip())
        print(f"  {svc} UID={uid}")
        assert uid != 0, f"Expected non-root UID for {svc}, got 0"


def print_diagnostics() -> None:
    print("\n[DIAGNOSTICS] docker compose ps -a")
    ps_proc = run_cmd(["docker", "compose", "ps", "-a"], check=False)
    print(ps_proc.stdout.strip())
    print("\n[DIAGNOSTICS] docker stats --no-stream")
    stats_proc = run_cmd(["docker", "stats", "--no-stream"], check=False)
    print(stats_proc.stdout.strip())


def run_infrastructure_mode(base_url: str) -> None:
    print(f"=== Running BookIt Infrastructure Tests against {base_url} ===")
    date_persist = unique_future_date(20)

    test_nginx_config()
    with httpx.Client(timeout=HTTP_TIMEOUT_SECONDS) as client:
        poll_health(client, base_url, timeout_s=60.0)
        test_backend_failover(client, base_url)
        test_container_recreation(client, base_url)
        test_database_persistence(client, base_url, date_persist)
    test_non_root_execution()
    print_diagnostics()


def main() -> int:
    parser = argparse.ArgumentParser(description="BookIt integration test runner")
    parser.add_argument(
        "--mode",
        choices=["standard", "database-only", "infrastructure"],
        default="standard",
        help="Integration test mode to execute",
    )
    parser.add_argument(
        "--base-url",
        default=os.getenv("BOOKIT_BASE_URL", DEFAULT_BASE_URL),
        help="Public Nginx base URL (default: BOOKIT_BASE_URL or http://127.0.0.1:8080)",
    )
    args = parser.parse_args()
    base_url = args.base_url.rstrip("/")

    t_start = time.monotonic()
    try:
        if args.mode == "standard":
            run_standard_mode(base_url)
        elif args.mode == "database-only":
            run_database_only_mode(base_url)
        elif args.mode == "infrastructure":
            run_infrastructure_mode(base_url)
        print(f"\nPASS: mode={args.mode} completed in {time.monotonic() - t_start:.2f}s")
        return 0
    except Exception as exc:
        print(
            f"\nFAIL: mode={args.mode} failed after {time.monotonic() - t_start:.2f}s: {exc}",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
