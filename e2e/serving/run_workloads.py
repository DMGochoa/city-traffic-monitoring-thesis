"""F3 — W1-W5 del Objetivo 3 sobre lo INGERIDO por el prototipo.

Reutiliza sin cambios las clases de analytics/workloads (mismo SQL y mismo PySpark):
la tabla PostgreSQL se llama `detections` y la columna de tiempo `timestamp`
(= capture_ts del evento v2), igual que en el Objetivo 3.

* PostgreSQL: tabla `detections` cargada por el job de streaming (foreachBatch JDBC),
  particionada por mes, índices (plate, ts), (camera_id, ts), (ts).
* Spark: lago Delta escrito por el streaming, particionado por year/month/day/hour;
  se aplica el mismo predicado de poda de particiones que analytics/paper_rev
  (partition_pruned) además del filtro por timestamp.

Escalas (rangos de `timestamp` sobre lo ingerido):
  video  : detecciones del sensor de video real (F4 + F5a), día de la corrida
  replay : tramo del histórico simulado re-emitido en F5b

Salida: /e2e/results/queries.csv con las columnas de analytics/results/results.csv
(engine, scale, workload, repeat, elapsed_s, rowcount, ts_run, preview, error) y
/e2e/results/raw/f3_acceptance.csv. En `preview` toda placa (formato ABC123) se
sustituye por un seudónimo HMAC (Ley 1581).
"""
from __future__ import annotations

import csv
import hashlib
import hmac
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone

import psycopg2

sys.path.insert(0, "/opt/tesis")
from analytics.scales import Scale  # noqa: E402
from analytics.workloads import ALL_WORKLOADS  # noqa: E402

PG_DSN = os.environ["PG_DSN"]
LAKE = os.environ.get("LAKE_PATH", "/data/lake/plate_events")
OUT = "/e2e/results/queries.csv"
ACC = "/e2e/results/raw/f3_acceptance.csv"
REPEATS = int(os.environ.get("REPEATS", "3"))
# Limita las escalas a las corridas cuyo run_id empieza por RUN_PREFIX (vacío = todas).
RUN_PREFIX = os.environ.get("RUN_PREFIX", "")
KEY = bytes.fromhex(open("/e2e/private/pseudonym.key").read().strip())
PLATE_RE = re.compile(r"\b[A-Z]{3}\d{3}\b")


def pseudo(p: str) -> str:
    return "P" + hmac.new(KEY, p.encode(), hashlib.sha256).hexdigest()[:8] if p else ""


def sanitize(obj) -> str:
    s = json.dumps(obj, default=str, ensure_ascii=False)
    return PLATE_RE.sub(lambda m: pseudo(m.group(0)), s)


def partition_pruned(df, scale):
    """Copia de analytics/paper_rev/run_paper_rev.py::partition_pruned (filtro por
    timestamp + predicado sobre year/month/day/hour)."""
    from pyspark.sql import functions as F
    a = scale.start.replace(minute=0, second=0, microsecond=0)
    b = (scale.end - timedelta(microseconds=1)).replace(minute=0, second=0, microsecond=0)
    key = lambda t: t.year * 1000000 + t.month * 10000 + t.day * 100 + t.hour  # noqa: E731
    pk = F.col("year") * 1000000 + F.col("month") * 10000 + F.col("day") * 100 + F.col("hour")
    scoped = df.filter((F.col("timestamp") >= F.lit(scale.start)) & (F.col("timestamp") < F.lit(scale.end)))
    return scoped.filter((pk >= key(a)) & (pk <= key(b)))


def main():
    conn = psycopg2.connect(PG_DSN)
    conn.autocommit = True
    cur = conn.cursor()
    scales, params = [], {}
    for source, name in (("video", "video"), ("sim_replay", "replay")):
        cur.execute("SELECT min(timestamp), max(timestamp), count(*) FROM detections WHERE source = %s"
                    " AND run_id LIKE %s", (source, RUN_PREFIX + "%"))
        lo, hi, n = cur.fetchone()
        if not n:
            continue
        if RUN_PREFIX:
            # Límites exactos de las corridas seleccionadas: con horas completas entrarían
            # filas de series anteriores que comparten la hora de frontera.
            sc = Scale(name=name, start=lo, end=hi + timedelta(microseconds=1))
        else:
            sc = Scale(name=name, start=lo.replace(minute=0, second=0, microsecond=0),
                       end=hi.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1))
        cur.execute("SELECT plate, count(*), count(DISTINCT camera_id) FROM detections WHERE source = %s"
                    " AND run_id LIKE %s AND plate <> '' GROUP BY plate ORDER BY 3 DESC, 2 DESC LIMIT 1",
                    (source, RUN_PREFIX + "%"))
        plate, nplate, ncam = cur.fetchone()
        scales.append(sc)
        params[name] = {
            "w3": {"plate": plate},
            "w4": {"window_seconds": 120},
            # video: pocas placas -> soporte absoluto 2; replay: valores del Objetivo 3
            "w5": ({"min_support": 0.05, "min_confidence": 0.5, "min_support_abs": 2} if name == "video"
                   else {"min_support": 0.05, "min_confidence": 0.5, "min_support_abs": 50}),
        }
        print(f"escala {name}: {sc.start} -> {sc.end}, {n} filas; W3 placa {pseudo(plate)} ({nplate} det., {ncam} cám.)",
              flush=True)

    rows = []

    def record(engine, sc, wname, rep, el, res, err=""):
        rows.append({"engine": engine, "scale": sc.name, "workload": wname, "repeat": rep,
                     "elapsed_s": round(el, 4) if el is not None else "", "rowcount": res.rowcount if res else "",
                     "ts_run": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                     "preview": sanitize(res.preview) if res else "", "error": err})

    def wl(sc, wname):
        p = dict(params[sc.name].get(wname, {}))
        if wname == "w5sj":
            p = dict(params[sc.name]["w5"])
        return ALL_WORKLOADS[wname](p)

    # ---------------- PostgreSQL ----------------
    for sc in scales:
        for wname in ("w1", "w2", "w3", "w4", "w5"):
            w = wl(sc, wname)
            for rep in range(0, REPEATS + 1):        # rep 0 = calentamiento
                t = time.perf_counter()
                try:
                    res = w.run_postgres(conn, sc)
                    el = time.perf_counter() - t
                    if rep > 0:
                        record("postgres", sc, wname, rep, el, res)
                except Exception as e:  # noqa: BLE001
                    record("postgres", sc, wname, rep, None, None, repr(e)[:300])
                    break
            print(f"postgres {sc.name} {wname}: {rows[-1]['elapsed_s']} s, {rows[-1]['rowcount']} filas", flush=True)

    # ---------------- Spark sobre Delta con poda ----------------
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("e2e-workloads")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "200")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    df = spark.read.format("delta").load(LAKE)
    for sc in scales:
        for wname in ("w1", "w2", "w3", "w4", "w5", "w5sj"):
            w = wl(sc, wname)
            for rep in range(0, REPEATS + 1):
                t = time.perf_counter()
                try:
                    res = w.run_spark(spark, partition_pruned(df, sc), sc)
                    el = time.perf_counter() - t
                    if rep > 0:
                        record("spark", sc, wname, rep, el, res)
                except Exception as e:  # noqa: BLE001
                    record("spark", sc, wname, rep, None, None, repr(e)[:300])
                    break
            print(f"spark {sc.name} {wname}: {rows[-1]['elapsed_s']} s, {rows[-1]['rowcount']} filas", flush=True)

    cols = ["engine", "scale", "workload", "repeat", "elapsed_s", "rowcount", "ts_run", "preview", "error"]
    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)

    # ---------------- Criterios de aceptación de F3 ----------------
    acc = []
    for sc in scales:
        plate = params[sc.name]["w3"]["plate"]
        cur.execute("SELECT count(*), count(DISTINCT camera_id) FROM detections WHERE plate = %s"
                    " AND timestamp >= %s AND timestamp < %s", (plate, sc.start, sc.end))
        n, ncam = cur.fetchone()
        acc.append({"scale": sc.name, "check": "w3_trajectory", "plate_pseudonym": pseudo(plate),
                    "rows": n, "distinct_cameras": ncam})
        res = ALL_WORKLOADS["w4"]({"window_seconds": 120}).run_postgres(conn, sc)
        cams = {(r["camera_id"], r["next_cam"]) for r in (res.preview or [])}
        acc.append({"scale": sc.name, "check": "w4_alerts_rows", "plate_pseudonym": "",
                    "rows": res.rowcount, "distinct_cameras": len({c for p in cams for c in p})})
        cur.execute("SELECT count(*) FROM detections WHERE timestamp >= %s AND timestamp < %s", (sc.start, sc.end))
        acc.append({"scale": sc.name, "check": "rows_in_scale", "plate_pseudonym": "",
                    "rows": cur.fetchone()[0], "distinct_cameras": ""})
    with open(ACC, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["scale", "check", "plate_pseudonym", "rows", "distinct_cameras"])
        w.writeheader()
        w.writerows(acc)
    spark.stop()


if __name__ == "__main__":
    main()
