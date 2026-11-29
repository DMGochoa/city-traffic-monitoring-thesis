"""Experimentos para responder a los evaluadores del artículo (solo para el paper).

Fases (se ejecutan en este orden; cada una es independiente y un fallo no detiene las demás):
  plans       Planes físicos de Spark (W1, W3, W5) y EXPLAIN ANALYZE de PostgreSQL W5 con
              work_mem 256MB y 1GB en 10M/15M (¿hay volcado a disco?)          -> E1.4, discrepancia work_mem
  pairs       Pares principales: PostgreSQL (self-join) vs FP-Growth (misma config del benchmark),
              top-20 pares con ids y conteos                                   -> E2.1, E1.6
  dedup       Estadísticas de duplicados placa-cámara y momentos por escala; tiempo del
              self-join SIN deduplicar frente al deduplicado                     -> E2.4
  etl         Tiempo de COPY, de cada índice y de ANALYZE en una tabla aparte (detections_etl)
              para 1M, 5M y 15M filas; se borra al final                        -> E1.5, E2.5
  partitions  spark.sql.shuffle.partitions en {400,200,64,800}: W1, W3, W5 con métricas de
              jobs/stages/tasks/shuffle desde la API REST de la UI de Spark      -> E1.4

Uso (dentro de tesis-spark-client):
  python3 -m analytics.paper_rev.run_paper_rev --phases plans,pairs,dedup,etl,partitions
Salidas: analytics/results/paper_rev/*.csv, *.txt, *.json
"""
from __future__ import annotations

import argparse
import copy
import csv
import json
import threading
import time
import traceback
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from simulation.utils import load_yaml

from ..scales import load_scales
from ..workloads import ALL_WORKLOADS

OUT = Path("analytics/results/paper_rev")
SMOKE = False
# cluster-diego.yaml es un superconjunto de cluster.yaml con las escalas del control W5 (s2M, s5M, s7M)
CFG_PATH = (Path("analytics/config/cluster-diego.yaml") if Path("analytics/config/cluster-diego.yaml").exists()
            else Path("analytics/config/cluster.yaml"))


def make_workload(name, params):
    """Como bench._instantiate, pero admite el control w5sj (no registrado en ALL_WORKLOADS)."""
    from ..bench import _instantiate
    if name == "w5sj":
        from ..workloads.w5_selfjoin_spark import W5SelfJoinSpark
        return W5SelfJoinSpark(_instantiate("w5", params).params)
    return _instantiate(name, params)

PAIRS_SQL = """
    WITH placa_cam AS (
        SELECT DISTINCT plate, camera_id
        FROM detections
        WHERE timestamp >= %s AND timestamp < %s
    ),
    pairs AS (
        SELECT a.camera_id AS c1, b.camera_id AS c2, a.plate
        FROM placa_cam a JOIN placa_cam b USING (plate)
        WHERE a.camera_id < b.camera_id
    )
    SELECT c1, c2, COUNT(DISTINCT plate) AS n_placas
    FROM pairs
    GROUP BY c1, c2
    HAVING COUNT(DISTINCT plate) >= %s
    ORDER BY n_placas DESC, c1, c2
    LIMIT %s
"""

# Variante SIN deduplicar placa-camara (une detecciones crudas).
PAIRS_SQL_NODEDUP = """
    WITH d AS (
        SELECT plate, camera_id
        FROM detections
        WHERE timestamp >= %s AND timestamp < %s
    ),
    pairs AS (
        SELECT a.camera_id AS c1, b.camera_id AS c2, a.plate
        FROM d a JOIN d b USING (plate)
        WHERE a.camera_id < b.camera_id
    )
    SELECT c1, c2, COUNT(DISTINCT plate) AS n_placas
    FROM pairs
    GROUP BY c1, c2
    HAVING COUNT(DISTINCT plate) >= %s
    ORDER BY n_placas DESC, c1, c2
    LIMIT 100
"""

STATS_SQL = """
    WITH d AS (
        SELECT plate, camera_id FROM detections
        WHERE timestamp >= %s AND timestamp < %s
    ),
    per_plate AS (
        SELECT plate, COUNT(*) AS n_det, COUNT(DISTINCT camera_id) AS n_cam
        FROM d GROUP BY plate
    )
    SELECT
        (SELECT COUNT(*) FROM d)                                   AS rows,
        (SELECT COUNT(*) FROM (SELECT DISTINCT plate, camera_id FROM d) x) AS distinct_plate_cam,
        COUNT(*)                                                   AS plates,
        SUM(CASE WHEN n_cam >= 2 THEN 1 ELSE 0 END)                AS plates_ge2,
        AVG(n_det)::float8                                         AS mean_det,
        AVG(n_det::float8 * n_det)                                 AS m2_det,
        AVG(n_cam)::float8                                         AS mean_cam,
        AVG(n_cam::float8 * n_cam)                                 AS m2_cam,
        SUM(n_det::bigint * (n_det - 1) / 2)                       AS pairs_raw,
        SUM(n_cam::bigint * (n_cam - 1) / 2)                       AS pairs_dedup,
        MAX(n_det)                                                 AS max_det,
        MAX(n_cam)                                                 AS max_cam
    FROM per_plate
"""


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log(msg: str) -> None:
    print(f"[paper_rev {datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


class CsvOut:
    def __init__(self, name: str, header: list[str]):
        self.path = OUT / name
        new = not self.path.exists()
        self.header = header
        if new:
            with open(self.path, "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerow(header)

    def row(self, **kw) -> None:
        with open(self.path, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([kw.get(h, "") for h in self.header])


# ---------------------------------------------------------------- PostgreSQL
def pg_connect(cfg: dict, work_mem: str | None = None):
    import psycopg2
    pg = cfg["postgres"]
    conn = psycopg2.connect(pg["dsn"])
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET work_mem = %s", (work_mem or pg.get("work_mem", "256MB"),))
        cur.execute("SET max_parallel_workers_per_gather = %s",
                    (int(pg.get("max_parallel_workers_per_gather", 2)),))
        cur.execute("SET statement_timeout = %s", ("3600s",))
    return conn


def pg_settings(conn) -> dict:
    with conn.cursor() as cur:
        out = {}
        for k in ("work_mem", "shared_buffers", "effective_cache_size", "max_parallel_workers_per_gather",
                  "maintenance_work_mem", "server_version"):
            cur.execute(f"SHOW {k}")
            out[k] = cur.fetchone()[0]
    return out


# ---------------------------------------------------------------- Spark
def build_spark(cfg: dict, app: str, shuffle_partitions: int | None = None):
    from pyspark.sql import SparkSession
    s = cfg["spark"]
    evdir = (OUT / "eventlogs").resolve()
    evdir.mkdir(parents=True, exist_ok=True)
    b = (
        SparkSession.builder.appName(app)
        .master(s.get("master", "local[*]"))
        .config("spark.driver.memory", s.get("driver_memory", "8g"))
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions or s.get("shuffle_partitions", 200)))
        .config("spark.sql.files.maxPartitionBytes", s.get("max_partition_bytes", "128MB"))
        .config("spark.sql.files.ignoreCorruptFiles", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.retainedJobs", "5000")
        .config("spark.ui.retainedStages", "10000")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", f"file://{evdir}")
    )
    for k, key in (("executor_memory", "spark.executor.memory"), ("executor_cores", "spark.executor.cores"),
                   ("cores_max", "spark.cores.max")):
        if k in s:
            b = b.config(key, str(s[k]))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_df(spark, cfg: dict):
    d = cfg["data_dir"]
    return spark.read.option("basePath", d).parquet(d)


def scoped(df, scale):
    from pyspark.sql import functions as F
    return df.filter((F.col("timestamp") >= F.lit(scale.start)) & (F.col("timestamp") < F.lit(scale.end)))


def _parse_ts(s: str | None) -> float | None:
    if not s:
        return None
    s = s.replace("GMT", "")
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=timezone.utc).timestamp()
        except ValueError:
            pass
    return None


def _get(url: str):
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.loads(r.read().decode())


def spark_metrics(spark, group: str) -> dict:
    """Agrega métricas de los jobs de un job group desde la API REST de la UI del driver."""
    sc = spark.sparkContext
    base = sc.uiWebUrl.rstrip("/") + f"/api/v1/applications/{sc.applicationId}"
    jobs = [j for j in _get(base + "/jobs") if j.get("jobGroup") == group]
    intervals, stage_ids = [], set()
    for j in jobs:
        a, b = _parse_ts(j.get("submissionTime")), _parse_ts(j.get("completionTime"))
        if a and b:
            intervals.append((a, b))
        stage_ids.update(j.get("stageIds", []))
    # union de intervalos de jobs
    intervals.sort()
    union, cur = 0.0, None
    for a, b in intervals:
        if cur is None or a > cur[1]:
            if cur:
                union += cur[1] - cur[0]
            cur = [a, b]
        else:
            cur[1] = max(cur[1], b)
    if cur:
        union += cur[1] - cur[0]
    agg = dict(n_jobs=len(jobs), n_stages=0, n_tasks=0, exec_run_s=0.0, exec_cpu_s=0.0, deser_s=0.0,
               gc_s=0.0, input_mb=0.0, shuffle_read_mb=0.0, shuffle_write_mb=0.0, spill_disk_mb=0.0,
               jobs_union_s=round(union, 3))
    for sid in stage_ids:
        try:
            attempts = _get(base + f"/stages/{sid}")
        except Exception:
            continue
        for st in attempts:
            if st.get("status") not in ("COMPLETE", "FAILED"):
                continue
            agg["n_stages"] += 1
            agg["n_tasks"] += st.get("numCompleteTasks", 0) + st.get("numFailedTasks", 0)
            agg["exec_run_s"] += st.get("executorRunTime", 0) / 1000
            agg["exec_cpu_s"] += st.get("executorCpuTime", 0) / 1e9
            agg["deser_s"] += st.get("executorDeserializeTime", 0) / 1000
            agg["gc_s"] += st.get("jvmGcTime", 0) / 1000
            agg["input_mb"] += st.get("inputBytes", 0) / 2**20
            agg["shuffle_read_mb"] += (st.get("shuffleRemoteBytesRead", 0) + st.get("shuffleLocalBytesRead", 0)) / 2**20
            agg["shuffle_write_mb"] += st.get("shuffleWriteBytes", 0) / 2**20
            agg["spill_disk_mb"] += st.get("diskBytesSpilled", 0) / 2**20
    for k in ("exec_run_s", "exec_cpu_s", "deser_s", "gc_s", "input_mb", "shuffle_read_mb", "shuffle_write_mb",
              "spill_disk_mb"):
        agg[k] = round(agg[k], 3)
    return agg


def timed_spark(spark, group: str, fn, timeout_s: int = 3600):
    """Ejecuta fn() dentro de un job group, con cancelación por timeout."""
    sc = spark.sparkContext
    sc.setJobGroup(group, group, interruptOnCancel=True)
    timer = threading.Timer(timeout_s, lambda: sc.cancelJobGroup(group))
    timer.start()
    t0 = time.perf_counter()
    try:
        res = fn()
    finally:
        timer.cancel()
        elapsed = time.perf_counter() - t0
    return elapsed, res


def fp_itemsets(df_scope, min_support: float, min_conf: float):
    from pyspark.ml.fpm import FPGrowth
    from pyspark.sql import functions as F
    txns = (df_scope.groupBy("plate").agg(F.collect_set("camera_id").alias("items"))
            .filter(F.size("items") >= 2))
    model = FPGrowth(itemsCol="items", minSupport=min_support, minConfidence=min_conf).fit(txns)
    rows = model.freqItemsets.collect()
    n_txn = txns.count()
    return rows, n_txn


# ---------------------------------------------------------------- Fases
def phase_plans(cfg, params):
    OUT.mkdir(parents=True, exist_ok=True)
    # --- Spark: planes físicos (sin ejecutar)
    spark = build_spark(cfg, "paper-rev-plans")
    try:
        df = load_df(spark, cfg)
        sc1 = load_scales(cfg, ["s50K" if SMOKE else "s1M"])[0]
        d = scoped(df, sc1)
        from pyspark.sql import functions as F
        plans = {}
        w1 = ALL_WORKLOADS["w1"]({})
        # W1/W3: reconstruimos el DataFrame igual que en la clase pero sin collect
        import inspect
        plans["w1_source"] = inspect.getsource(type(w1).run_spark)
        plans["w3_source"] = inspect.getsource(ALL_WORKLOADS["w3"].run_spark)
        w3df = (d.filter(F.col("plate") == params["w3_plate"])
                 .select("timestamp", "camera_id", "node_id", "edge_id", "speed_kmh", "heading_deg")
                 .orderBy("timestamp"))
        plans["w3_plan"] = w3df._jdf.queryExecution().executedPlan().toString()
        txns = (d.groupBy("plate").agg(F.collect_set("camera_id").alias("items")).filter(F.size("items") >= 2))
        plans["w5_fp_transactions_plan"] = txns._jdf.queryExecution().executedPlan().toString()
        d.createOrReplaceTempView("w5sj_scope")
        from ..workloads.w5_selfjoin_spark import W5SelfJoinSpark
        sj = spark.sql(W5SelfJoinSpark.SPARK_SQL_PAIRS.format(min_abs=int(params["w5_min_support_abs_sql"])))
        plans["w5_selfjoin_spark_plan"] = sj._jdf.queryExecution().executedPlan().toString()
        # W3: cuántos jobs/etapas lanza realmente (ejecución real en s1M, 1 vez)
        el, rows = timed_spark(spark, "plans_w3_run", lambda: w3df.collect())
        plans["w3_run"] = {"elapsed_s": round(el, 3), "rows": len(rows), **spark_metrics(spark, "plans_w3_run")}
        (OUT / "spark_plans.json").write_text(json.dumps(plans, indent=2, default=str), encoding="utf-8")
        log("planes de Spark guardados")
    finally:
        spark.stop()

    # --- PostgreSQL: EXPLAIN ANALYZE del self-join (¿spill a disco?) con 256MB y 1GB
    out = CsvOut("pg_explain_w5.csv", ["scale", "work_mem", "elapsed_s", "temp_written_blocks",
                                        "temp_read_blocks", "sort_disk_kb", "hash_batches", "settings", "ts_run"])
    abs_min = int(params["w5_min_support_abs_sql"])
    for sname in (("s50K",) if SMOKE else ("s10M", "s15M")):
        sc = load_scales(cfg, [sname])[0]
        for wm in (("256MB",) if SMOKE else ("256MB", "1GB")):
            try:
                conn = pg_connect(cfg, wm)
                with conn.cursor() as cur:
                    t0 = time.perf_counter()
                    cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + PAIRS_SQL,
                                (sc.start, sc.end, abs_min, 100))
                    plan = cur.fetchone()[0]
                    el = time.perf_counter() - t0
                (OUT / f"pg_explain_w5_{sname}_{wm}.json").write_text(json.dumps(plan, indent=2), encoding="utf-8")
                tw = tr = sdk = hb = 0

                def walk(n):
                    nonlocal tw, tr, sdk, hb
                    tw += n.get("Temp Written Blocks", 0)
                    tr += n.get("Temp Read Blocks", 0)
                    if n.get("Sort Space Type") == "Disk":
                        sdk += n.get("Sort Space Used", 0)
                    hb = max(hb, n.get("Hash Batches", 0) or 0)
                    for c in n.get("Plans", []):
                        walk(c)
                walk(plan[0]["Plan"])
                out.row(scale=sname, work_mem=wm, elapsed_s=round(el, 3), temp_written_blocks=tw,
                        temp_read_blocks=tr, sort_disk_kb=sdk, hash_batches=hb,
                        settings=json.dumps(pg_settings(conn)), ts_run=now())
                log(f"EXPLAIN ANALYZE {sname} work_mem={wm}: {el:.1f}s temp_written={tw}")
                conn.close()
            except Exception as e:
                traceback.print_exc()
                out.row(scale=sname, work_mem=wm, settings=f"ERROR {type(e).__name__}: {e}", ts_run=now())


def phase_pairs(cfg, params, scales):
    out = CsvOut("pairs_check.csv", ["scale", "engine", "rank", "c1", "c2", "count", "ts_run"])
    meta = CsvOut("pairs_meta.csv", ["scale", "engine", "elapsed_s", "n_transactions", "n_itemsets",
                                     "n_size1", "n_size2", "n_size3plus", "max_size", "min_support",
                                     "error", "ts_run"])
    abs_min = int(params["w5_min_support_abs_sql"])
    ms, mc = float(params["w5_min_support"]), float(params["w5_min_confidence"])
    # PostgreSQL
    for sc in scales:
        try:
            conn = pg_connect(cfg)
            with conn.cursor() as cur:
                t0 = time.perf_counter()
                cur.execute(PAIRS_SQL, (sc.start, sc.end, abs_min, 20))
                rows = cur.fetchall()
                el = time.perf_counter() - t0
            conn.close()
            for i, r in enumerate(rows, 1):
                out.row(scale=sc.name, engine="postgres_selfjoin", rank=i, c1=r[0], c2=r[1], count=r[2], ts_run=now())
            meta.row(scale=sc.name, engine="postgres_selfjoin", elapsed_s=round(el, 3), n_itemsets=len(rows),
                     n_size2=len(rows), min_support=f"abs>={abs_min}", ts_run=now())
            log(f"pairs PG {sc.name}: {el:.1f}s")
        except Exception as e:
            traceback.print_exc()
            meta.row(scale=sc.name, engine="postgres_selfjoin", error=f"{type(e).__name__}: {e}", ts_run=now())
    # Spark FP-Growth (misma configuración del benchmark), todos los itemsets
    spark = build_spark(cfg, "paper-rev-pairs")
    try:
        df = load_df(spark, cfg)
        for sc in scales:
            try:
                el, (rows, n_txn) = timed_spark(spark, f"pairs_{sc.name}",
                                                lambda: fp_itemsets(scoped(df, sc), ms, mc), timeout_s=3600)
                sizes = [len(r["items"]) for r in rows]
                pairs = sorted(([sorted(r["items"]), r["freq"]] for r in rows if len(r["items"]) == 2),
                               key=lambda x: (-x[1], x[0][0], x[0][1]))
                for i, (it, fq) in enumerate(pairs[:20], 1):
                    out.row(scale=sc.name, engine="spark_fpgrowth", rank=i, c1=it[0], c2=it[1], count=fq, ts_run=now())
                meta.row(scale=sc.name, engine="spark_fpgrowth", elapsed_s=round(el, 3), n_transactions=n_txn,
                         n_itemsets=len(rows), n_size1=sizes.count(1), n_size2=sizes.count(2),
                         n_size3plus=sum(1 for s in sizes if s >= 3), max_size=max(sizes) if sizes else 0,
                         min_support=ms, ts_run=now())
                log(f"pairs FP {sc.name}: {el:.1f}s, {len(rows)} itemsets, {len(pairs)} pares")
            except Exception as e:
                traceback.print_exc()
                meta.row(scale=sc.name, engine="spark_fpgrowth", error=f"{type(e).__name__}: {e}", ts_run=now())
    finally:
        spark.stop()


def phase_dedup(cfg, params):
    stats = CsvOut("dedup_stats.csv", ["scale", "rows", "distinct_plate_cam", "plates", "plates_ge2", "mean_det",
                                       "m2_det", "mean_cam", "m2_cam", "pairs_raw", "pairs_dedup", "max_det",
                                       "max_cam", "elapsed_s", "ts_run"])
    times = CsvOut("dedup_times.csv", ["scale", "variant", "repeat", "elapsed_s", "top1", "error", "ts_run"])
    abs_min = int(params["w5_min_support_abs_sql"])
    for sc in load_scales(cfg, ["s50K"] if SMOKE else ["s50K", "s200K", "s1M", "s2M", "s5M", "s7M", "s10M", "s15M"]):
        try:
            conn = pg_connect(cfg)
            with conn.cursor() as cur:
                t0 = time.perf_counter()
                cur.execute(STATS_SQL, (sc.start, sc.end))
                r = cur.fetchone()
                el = time.perf_counter() - t0
            conn.close()
            keys = ["rows", "distinct_plate_cam", "plates", "plates_ge2", "mean_det", "m2_det", "mean_cam",
                    "m2_cam", "pairs_raw", "pairs_dedup", "max_det", "max_cam"]
            stats.row(scale=sc.name, elapsed_s=round(el, 3), ts_run=now(), **dict(zip(keys, r)))
            log(f"dedup stats {sc.name}: {el:.1f}s")
        except Exception as e:
            traceback.print_exc()
            stats.row(scale=sc.name, rows=f"ERROR {e}", ts_run=now())
    for sc in load_scales(cfg, ["s50K"] if SMOKE else ["s1M", "s5M", "s10M"]):
        for variant, sql in (("dedup", PAIRS_SQL), ("no_dedup", PAIRS_SQL_NODEDUP)):
            args = (sc.start, sc.end, abs_min, 100) if variant == "dedup" else (sc.start, sc.end, abs_min)
            for rep in range(1 if SMOKE else (2 if sc.name == "s10M" else 3)):  # rep 0 = calentamiento
                try:
                    conn = pg_connect(cfg)
                    with conn.cursor() as cur:
                        t0 = time.perf_counter()
                        cur.execute(sql, args)
                        rows = cur.fetchall()
                        el = time.perf_counter() - t0
                    conn.close()
                    times.row(scale=sc.name, variant=variant, repeat=rep, elapsed_s=round(el, 3),
                              top1=str(rows[0]) if rows else "", ts_run=now())
                    log(f"dedup {sc.name} {variant} rep{rep}: {el:.1f}s")
                except Exception as e:
                    traceback.print_exc()
                    times.row(scale=sc.name, variant=variant, repeat=rep, error=f"{type(e).__name__}: {e}",
                              ts_run=now())
                    break


def phase_etl(cfg):
    from ..loaders import postgres_loader as L
    out = CsvOut("etl_times.csv", ["scale", "files", "rows", "copy_s", "idx_plate_ts_s", "idx_cam_ts_s",
                                   "idx_ts_s", "analyze_s", "total_s", "table_mb", "indexes_mb", "error", "ts_run"])
    table = "detections_etl"
    good, _bad = L._valid_parquet_files(Path(cfg["data_dir"]))
    import psycopg2
    for sc in load_scales(cfg, ["s50K"] if SMOKE else ["s1M", "s5M", "s15M"]):
        conn = psycopg2.connect(cfg["postgres"]["dsn"])
        try:
            with conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {table} CASCADE")
                cur.execute("SET maintenance_work_mem = '2GB'")
            conn.commit()
            files = L._filter_by_window(good, sc.start, sc.end)
            L.create_schema(conn, table)
            T0 = time.perf_counter()
            rows = 0
            for f in files:
                rows += L.copy_file(conn, table, f)
            copy_s = time.perf_counter() - T0
            idx_t = []
            for sql in L.DDL_INDEXES:
                t = time.perf_counter()
                with conn.cursor() as cur:
                    cur.execute(sql.format(table=table))
                conn.commit()
                idx_t.append(time.perf_counter() - t)
            t = time.perf_counter()
            with conn.cursor() as cur:
                cur.execute(f"ANALYZE {table}")
            conn.commit()
            an_s = time.perf_counter() - t
            total = time.perf_counter() - T0
            with conn.cursor() as cur:
                cur.execute("""SELECT COALESCE(SUM(pg_relation_size(c.oid)),0)
                               FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid
                               WHERE i.inhparent = %s::regclass""", (table,))
                tmb = cur.fetchone()[0] / 2**20
                cur.execute("""SELECT COALESCE(SUM(pg_indexes_size(c.oid)),0)
                               FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid
                               WHERE i.inhparent = %s::regclass""", (table,))
                imb = cur.fetchone()[0] / 2**20
            out.row(scale=sc.name, files=len(files), rows=rows, copy_s=round(copy_s, 2),
                    idx_plate_ts_s=round(idx_t[0], 2), idx_cam_ts_s=round(idx_t[1], 2), idx_ts_s=round(idx_t[2], 2),
                    analyze_s=round(an_s, 2), total_s=round(total, 2), table_mb=round(tmb, 1),
                    indexes_mb=round(imb, 1), ts_run=now())
            log(f"etl {sc.name}: {rows:,} filas, total {total:.1f}s (copy {copy_s:.1f}s)")
        except Exception as e:
            traceback.print_exc()
            conn.rollback()
            out.row(scale=sc.name, error=f"{type(e).__name__}: {e}", ts_run=now())
        finally:
            try:
                with conn.cursor() as cur:
                    cur.execute(f"DROP TABLE IF EXISTS {table} CASCADE")
                conn.commit()
            except Exception:
                pass
            conn.close()


def partition_pruned(df, scale):
    """Añade un predicado sobre las columnas de partición (year/month/day/hour) para que Spark pode
    los directorios fuera de la ventana; el filtro por timestamp se mantiene igual."""
    from datetime import timedelta
    from pyspark.sql import functions as F
    a = scale.start.replace(minute=0, second=0, microsecond=0)
    b = (scale.end - timedelta(microseconds=1)).replace(minute=0, second=0, microsecond=0)
    key = lambda t: t.year * 1000000 + t.month * 10000 + t.day * 100 + t.hour
    pk = F.col("year") * 1000000 + F.col("month") * 10000 + F.col("day") * 100 + F.col("hour")
    return scoped(df, scale).filter((pk >= key(a)) & (pk <= key(b)))


def phase_pruning(cfg, params):
    out = CsvOut("pruning.csv", ["variant", "scale", "workload", "repeat", "elapsed_s", "rowcount", "preview",
                                 "n_jobs", "n_stages", "n_tasks", "jobs_union_s", "driver_gap_s", "exec_run_s",
                                 "exec_cpu_s", "deser_s", "gc_s", "input_mb", "shuffle_read_mb",
                                 "shuffle_write_mb", "spill_disk_mb", "error", "ts_run"])
    plan = [("s50K", "w1"), ("s50K", "w3"), ("s50K", "w5"), ("s1M", "w1"), ("s1M", "w3"), ("s1M", "w5"),
            ("s1M", "w5sj"), ("s10M", "w1"), ("s10M", "w5"), ("s10M", "w5sj"), ("s15M", "w5"), ("s15M", "w5sj")]
    if SMOKE:
        plan = [("s50K", "w1")]
    from ..bench import _instantiate
    spark = build_spark(cfg, "paper-rev-pruning")
    try:
        df = load_df(spark, cfg)
        sc0 = load_scales(cfg, ["s50K"])[0]
        (OUT / "pruning_plan_w1.txt").write_text(
            partition_pruned(df, sc0)._jdf.queryExecution().executedPlan().toString(), encoding="utf-8")
        for sname, wname in plan:
            sc = load_scales(cfg, [sname])[0]
            wl = make_workload(wname, params)
            for rep in range(-1, 2):  # 1 calentamiento + 2 repeticiones
                group = f"prune_{sname}_{wname}_{rep}"
                try:
                    el, res = timed_spark(spark, group, lambda: wl.run_spark(spark, partition_pruned(df, sc), sc),
                                          timeout_s=3600)
                    if rep < 0:
                        log(f"pruning {sname} {wname} calentamiento {el:.1f}s")
                        continue
                    m = spark_metrics(spark, group)
                    out.row(variant="partition_pruned", scale=sname, workload=wname, repeat=rep,
                            elapsed_s=round(el, 3), rowcount=res.rowcount, preview=str(res.preview)[:200],
                            driver_gap_s=round(el - m["jobs_union_s"], 3), ts_run=now(), **m)
                    log(f"pruning {sname} {wname} rep{rep}: {el:.1f}s input={m['input_mb']:.0f}MB")
                except Exception as e:
                    traceback.print_exc()
                    out.row(variant="partition_pruned", scale=sname, workload=wname, repeat=rep,
                            error=f"{type(e).__name__}: {e}", ts_run=now())
                    break
    finally:
        spark.stop()


def phase_partitions(cfg, params):
    out = CsvOut("partitions.csv", ["shuffle_partitions", "scale", "workload", "repeat", "elapsed_s", "rowcount",
                                    "n_jobs", "n_stages", "n_tasks", "jobs_union_s", "driver_gap_s", "exec_run_s",
                                    "exec_cpu_s", "deser_s", "gc_s", "input_mb", "shuffle_read_mb",
                                    "shuffle_write_mb", "spill_disk_mb", "error", "ts_run"])
    plan = [  # (escala, workload, warmup, repeats)
        ("s1M", "w1", 1, 2), ("s1M", "w5", 1, 2),
        ("s10M", "w1", 1, 2), ("s10M", "w5", 1, 1),
    ]
    if SMOKE:
        plan = [("s50K", "w1", 0, 1), ("s50K", "w5", 0, 1)]
    from ..bench import _instantiate
    for parts in ((64,) if SMOKE else (400, 200, 64, 800)):
        try:
            spark = build_spark(cfg, f"paper-rev-parts-{parts}", shuffle_partitions=parts)
        except Exception as e:
            traceback.print_exc()
            out.row(shuffle_partitions=parts, error=f"session {type(e).__name__}: {e}", ts_run=now())
            continue
        try:
            df = load_df(spark, cfg)
            for sname, wname, warm, reps in plan:
                sc = load_scales(cfg, [sname])[0]
                wl = make_workload(wname, params)
                for rep in range(-warm, reps):
                    group = f"p{parts}_{sname}_{wname}_{rep}"
                    try:
                        el, res = timed_spark(spark, group, lambda: wl.run_spark(spark, scoped(df, sc), sc),
                                              timeout_s=3600)
                        if rep < 0:
                            log(f"partitions={parts} {sname} {wname} calentamiento {el:.1f}s")
                            continue
                        m = spark_metrics(spark, group)
                        out.row(shuffle_partitions=parts, scale=sname, workload=wname, repeat=rep,
                                elapsed_s=round(el, 3), rowcount=res.rowcount,
                                driver_gap_s=round(el - m["jobs_union_s"], 3), ts_run=now(), **m)
                        log(f"partitions={parts} {sname} {wname} rep{rep}: {el:.1f}s tasks={m['n_tasks']}")
                    except Exception as e:
                        traceback.print_exc()
                        out.row(shuffle_partitions=parts, scale=sname, workload=wname, repeat=rep,
                                error=f"{type(e).__name__}: {e}", ts_run=now())
                        break
        finally:
            try:
                spark.stop()
            except Exception:
                pass


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--phases", default="plans,pairs,dedup,etl,pruning,partitions")
    p.add_argument("--pair-scales", default="s50K,s200K,s1M,s5M,s10M,s15M")
    p.add_argument("--smoke", action="store_true", help="prueba corta en s50K hacia results/paper_rev_smoke")
    a = p.parse_args()
    global OUT, SMOKE
    if a.smoke:
        SMOKE, OUT = True, Path("analytics/results/paper_rev_smoke")
        a.pair_scales = "s50K"
    OUT.mkdir(parents=True, exist_ok=True)
    cfg = load_yaml(CFG_PATH)
    params = dict(cfg.get("workload_params", {}))
    (OUT / "config_used.json").write_text(json.dumps(cfg, indent=2, default=str), encoding="utf-8")
    phases = [x.strip() for x in a.phases.split(",") if x.strip()]
    for ph in phases:
        log(f"=== FASE {ph} ===")
        t0 = time.perf_counter()
        try:
            if ph == "plans":
                phase_plans(cfg, params)
            elif ph == "pairs":
                phase_pairs(cfg, params, load_scales(cfg, a.pair_scales.split(",")))
            elif ph == "dedup":
                phase_dedup(cfg, params)
            elif ph == "etl":
                phase_etl(cfg)
            elif ph == "pruning":
                phase_pruning(cfg, params)
            elif ph == "partitions":
                phase_partitions(cfg, params)
            else:
                log(f"fase desconocida: {ph}")
        except Exception:
            traceback.print_exc()
        log(f"=== FIN FASE {ph} ({(time.perf_counter() - t0) / 60:.1f} min) ===")
    (OUT / "DONE").write_text(now(), encoding="utf-8")
    log("TODO TERMINADO")


if __name__ == "__main__":
    main()
