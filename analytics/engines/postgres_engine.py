"""Engine de PostgreSQL via psycopg2: conexion + ejecucion temporizada de workloads."""
from __future__ import annotations

import time
from contextlib import contextmanager
from typing import Iterator

from ..scales import Scale
from ..workloads.base import Workload, WorkloadResult


@contextmanager
def open_connection(cfg: dict) -> Iterator["psycopg2.extensions.connection"]:
    import psycopg2

    pg = cfg["postgres"]
    conn = psycopg2.connect(pg["dsn"])
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(f"SET work_mem = %s", (pg.get("work_mem", "256MB"),))
            cur.execute(
                f"SET max_parallel_workers_per_gather = %s",
                (int(pg.get("max_parallel_workers_per_gather", 2)),),
            )
        yield conn
    finally:
        conn.close()


def run_workload(conn, workload: Workload, scale: Scale) -> tuple[float, WorkloadResult]:
    """Ejecuta el workload y mide wall-clock. Devuelve (elapsed_s, result)."""
    t0 = time.perf_counter()
    result = workload.run_postgres(conn, scale)
    elapsed = time.perf_counter() - t0
    return elapsed, result
