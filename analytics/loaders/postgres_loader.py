"""ETL Parquet -> PostgreSQL.

Estrategia: tabla particionada por mes, COPY desde un stream CSV en memoria por archivo Parquet.
Indices se crean DESPUES de la carga (mucho mas rapido que ir manteniendolos).
"""
from __future__ import annotations

import argparse
import io
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from simulation.utils import load_yaml, parse_iso_datetime

DDL_TABLE = """
CREATE TABLE IF NOT EXISTS {table} (
    timestamp     TIMESTAMPTZ NOT NULL,
    camera_id     SMALLINT    NOT NULL,
    plate         TEXT        NOT NULL,
    vehicle_id    BIGINT      NOT NULL,
    node_id       BIGINT,
    edge_id       TEXT,
    speed_kmh     REAL,
    vehicle_type  TEXT,
    vehicle_color TEXT,
    heading_deg   REAL
) PARTITION BY RANGE (timestamp);
"""

PARTITION_MONTHS = [
    ("2026_05", "2026-05-01", "2026-06-01"),
    ("2026_06", "2026-06-01", "2026-07-01"),
    ("2026_07", "2026-07-01", "2026-08-01"),
    ("2026_08", "2026-08-01", "2026-09-01"),
    ("2026_09", "2026-09-01", "2026-10-01"),
]

DDL_INDEXES = [
    "CREATE INDEX IF NOT EXISTS {table}_plate_ts_idx  ON {table} (plate, timestamp)",
    "CREATE INDEX IF NOT EXISTS {table}_cam_ts_idx    ON {table} (camera_id, timestamp)",
    "CREATE INDEX IF NOT EXISTS {table}_ts_idx        ON {table} (timestamp)",
]

COPY_COLUMNS = (
    "timestamp,camera_id,plate,vehicle_id,node_id,edge_id,speed_kmh,vehicle_type,vehicle_color,heading_deg"
)


def _valid_parquet_files(root: Path) -> tuple[list[Path], list[Path]]:
    """Reutiliza la logica de verificacion: devuelve (validos, corruptos)."""
    files = sorted(Path(root).rglob("*.parquet"))
    good: list[Path] = []
    bad: list[Path] = []
    for f in files:
        try:
            pq.ParquetFile(f).metadata
            good.append(f)
        except Exception:
            bad.append(f)
    return good, bad


def _file_hour(p: Path) -> datetime | None:
    """Extrae el datetime (UTC) del path Hive year=Y/month=M/day=D/hour=H/."""
    parts: dict[str, int] = {}
    for parent in p.parents:
        if "=" in parent.name:
            k, v = parent.name.split("=", 1)
            try:
                parts[k] = int(v)
            except ValueError:
                pass
    if not {"year", "month", "day", "hour"} <= parts.keys():
        return None
    return datetime(parts["year"], parts["month"], parts["day"], parts["hour"], tzinfo=timezone.utc)


def _filter_by_window(files: list[Path], start: datetime, end: datetime) -> list[Path]:
    """Mantiene archivos cuya hora esta en [start, end) (alineado a hora)."""
    out: list[Path] = []
    for f in files:
        h = _file_hour(f)
        if h is None:
            continue
        if start <= h < end:
            out.append(f)
    return out


def create_schema(conn, table: str) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL_TABLE.format(table=table))
        for suffix, start, end in PARTITION_MONTHS:
            cur.execute(
                f"CREATE TABLE IF NOT EXISTS {table}_{suffix} "
                f"PARTITION OF {table} FOR VALUES FROM (%s) TO (%s)",
                (start, end),
            )
    conn.commit()


def drop_indexes(conn, table: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f"DROP INDEX IF EXISTS {table}_plate_ts_idx")
        cur.execute(f"DROP INDEX IF EXISTS {table}_cam_ts_idx")
        cur.execute(f"DROP INDEX IF EXISTS {table}_ts_idx")
    conn.commit()


def create_indexes(conn, table: str) -> None:
    with conn.cursor() as cur:
        for sql in DDL_INDEXES:
            cur.execute(sql.format(table=table))
    conn.commit()


def _table_to_csv_buffer(tbl) -> io.BytesIO:
    """Convierte un pyarrow.Table al subset de columnas que necesita la tabla, en CSV."""
    cols = ["timestamp", "camera_id", "plate", "vehicle_id", "node_id", "edge_id",
            "speed_kmh", "vehicle_type", "vehicle_color", "heading_deg"]
    sub = tbl.select(cols)
    # vehicle_type/color son dictionary; pasarlas a string
    for col in ("vehicle_type", "vehicle_color"):
        idx = sub.column_names.index(col)
        sub = sub.set_column(idx, col, sub.column(col).cast("string"))
    import pyarrow.csv as pacsv
    buf = io.BytesIO()
    pacsv.write_csv(sub, buf, write_options=pacsv.WriteOptions(include_header=False))
    buf.seek(0)
    return buf


def copy_file(conn, table: str, parquet_path: Path) -> int:
    tbl = pq.read_table(parquet_path)
    buf = _table_to_csv_buffer(tbl)
    sql = f"COPY {table} ({COPY_COLUMNS}) FROM STDIN WITH (FORMAT csv)"
    with conn.cursor() as cur:
        cur.copy_expert(sql, buf)
    conn.commit()
    return tbl.num_rows


def main() -> None:
    p = argparse.ArgumentParser(description="Carga el dataset Parquet a PostgreSQL.")
    p.add_argument("--config", type=Path, default=Path("analytics/config/default.yaml"))
    p.add_argument("--max-files", type=int, default=None, help="Cargar solo los primeros N archivos (smoke).")
    p.add_argument("--scale", type=str, default=None, help="Nombre de escala del YAML (filtra por su [start,end)).")
    p.add_argument("--start", type=str, default=None, help="ISO start (override --scale).")
    p.add_argument("--end", type=str, default=None, help="ISO end (override --scale).")
    p.add_argument("--skip-schema", action="store_true")
    p.add_argument("--skip-indexes", action="store_true", help="No recrear indices al final.")
    args = p.parse_args()

    import psycopg2

    cfg = load_yaml(args.config)
    table = cfg["postgres"]["table"]
    dsn = cfg["postgres"]["dsn"]
    data_dir = Path(cfg["data_dir"])

    print(f"[load] Listando archivos en {data_dir} y validando footers...")
    good, bad = _valid_parquet_files(data_dir)
    print(f"[load] Validos: {len(good)}  Corruptos: {len(bad)} (se omiten)")

    # Filtro por ventana temporal (--scale o --start/--end). --start/--end pisan a --scale.
    start_dt: datetime | None = None
    end_dt: datetime | None = None
    if args.scale:
        scales_cfg = cfg.get("scales", {})
        if args.scale not in scales_cfg:
            raise SystemExit(f"--scale '{args.scale}' no esta en config; opciones: {list(scales_cfg)}")
        start_dt = parse_iso_datetime(scales_cfg[args.scale]["start"])
        end_dt = parse_iso_datetime(scales_cfg[args.scale]["end"])
    if args.start:
        start_dt = parse_iso_datetime(args.start)
    if args.end:
        end_dt = parse_iso_datetime(args.end)
    if start_dt and end_dt:
        before = len(good)
        good = _filter_by_window(good, start_dt, end_dt)
        print(f"[load] Ventana [{start_dt.isoformat()}, {end_dt.isoformat()}): {len(good)}/{before} archivos.")

    if args.max_files:
        good = good[: args.max_files]
        print(f"[load] Limitando a primeros {len(good)} archivos (smoke).")

    conn = psycopg2.connect(dsn)
    try:
        if not args.skip_schema:
            print(f"[load] Creando schema {table} + particiones por mes...")
            create_schema(conn, table)
        print("[load] Drop de indices (para acelerar COPY)...")
        drop_indexes(conn, table)

        rows_total = 0
        t0 = time.perf_counter()
        for i, f in enumerate(good, 1):
            n = copy_file(conn, table, f)
            rows_total += n
            if i % 50 == 0 or i == len(good):
                dt = time.perf_counter() - t0
                rate = rows_total / dt if dt > 0 else 0.0
                print(f"[load] {i}/{len(good)} archivos | {rows_total:,} filas | {rate:,.0f} filas/s")

        if not args.skip_indexes:
            print("[load] Recreando indices (puede tardar bastante)...")
            ti = time.perf_counter()
            create_indexes(conn, table)
            print(f"[load] Indices listos en {time.perf_counter() - ti:.1f}s")

        print(f"[load] DONE. Total filas cargadas: {rows_total:,}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
