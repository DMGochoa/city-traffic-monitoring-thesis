"""Plegado por lotes de la segunda opinión en el lago (fuera de la ruta en línea).

El job de streaming añade cada corrección a la tabla Delta `plate_corrections`
(solo inserciones). Este programa toma la última corrección por event_id que aún no
esté plegada y hace un MERGE en `plate_events` (upsert por event_id con poda por
year/month/day/hour), conservando la lectura en línea en `plate_online` y marcando
`plate_source`. Registra su duración en results/raw/fold_corrections.csv (sin placas).

Vista vigente equivalente sin plegar (para consultas antes del plegado):
  SELECT e.*, COALESCE(c.so_plate ...) FROM plate_events e LEFT JOIN últimas_correcciones c USING (event_id)

Uso: docker compose --profile batch run --rm spark-batch \
       /opt/spark/bin/spark-submit /e2e/serving/fold_corrections.py
"""
import csv
import os
import time
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F

LAKE = os.environ.get("LAKE_PATH", "/data/lake/plate_events")
LAKE_CORR = os.environ.get("LAKE_CORR_PATH", "/data/lake/plate_corrections")
OUT = "/e2e/results/raw/fold_corrections.csv"

spark = (SparkSession.builder.appName("e2e-fold-corrections")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

t0 = time.time()
corr = spark.read.format("delta").load(LAKE_CORR)
w = Window.partitionBy("event_id").orderBy(F.col("corrected_lake_ts").desc())
last = (corr.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
        .withColumn("c_year", F.year("capture_ts")).withColumn("c_month", F.month("capture_ts"))
        .withColumn("c_day", F.dayofmonth("capture_ts")).withColumn("c_hour", F.hour("capture_ts")))
# Solo las que aún no están plegadas (so_engine nulo en el lago para ese event_id).
keys = [tuple(r) for r in last.select("c_year", "c_month", "c_day", "c_hour").distinct().collect()]
part = None
for (y, mo, d, h) in keys:
    c = (F.col("year") == y) & (F.col("month") == mo) & (F.col("day") == d) & (F.col("hour") == h)
    part = c if part is None else (part | c)
lake_scope = spark.read.format("delta").load(LAKE).filter(part).select("event_id", "so_engine")
pending = last.join(lake_scope.filter(F.col("so_engine").isNull()).select("event_id"), "event_id")
n_pending = pending.count()
cond = ("t.year = s.c_year AND t.month = s.c_month AND t.day = s.c_day AND t.hour = s.c_hour"
        " AND t.event_id = s.event_id")
if n_pending:
    (DeltaTable.forPath(spark, LAKE).alias("t").merge(pending.alias("s"), cond)
        .whenMatchedUpdate(set={
            "so_plate": "s.so_plate", "so_valid": "s.so_valid", "so_engine": "s.so_engine",
            "so_latency_ms": "s.so_latency_ms", "so_error": "s.so_error",
            "plate": "CASE WHEN s.so_valid THEN s.so_plate ELSE t.plate END",
            "plate_valid": "CASE WHEN s.so_valid THEN true ELSE t.plate_valid END",
            "plate_source": "CASE WHEN s.so_valid THEN 'olmocr' ELSE 'online_kept' END",
            "corrected_lake_ts": "s.corrected_lake_ts"})
        .execute())
elapsed = time.time() - t0
folded = (spark.read.format("delta").load(LAKE).filter(part)
          .filter(F.col("so_engine").isNotNull()).count())
new = not os.path.exists(OUT)
with open(OUT, "a", newline="") as f:
    wr = csv.writer(f)
    if new:
        wr.writerow(["ts", "corrections_total", "pending_folded", "folded_in_scope", "elapsed_s"])
    wr.writerow([datetime.now(timezone.utc).isoformat(), last.count(), n_pending, folded, round(elapsed, 2)])
print(f"plegadas {n_pending} correcciones en {elapsed:.1f} s; con segunda opinión en el alcance: {folded}")
spark.stop()
