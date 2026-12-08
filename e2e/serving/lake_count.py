"""Cuenta filas del lago Delta por corrida (total y event_id distintos) y lista las
particiones horarias. Escribe /e2e/results/raw/lake_counts.csv (sin placas).

Uso: docker compose --profile batch run --rm spark-batch \
       /opt/spark/bin/spark-submit /e2e/serving/lake_count.py
"""
import csv
import os

from pyspark.sql import SparkSession, functions as F

LAKE = os.environ.get("LAKE_PATH", "/data/lake/plate_events")
OUT = "/e2e/results/raw/lake_counts.csv"

spark = (SparkSession.builder.appName("e2e-lake-count")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
df = spark.read.format("delta").load(LAKE)
rows = (df.groupBy("run_id")
          .agg(F.count("*").alias("rows_lake"), F.countDistinct("event_id").alias("distinct_lake"),
               F.countDistinct("year", "month", "day", "hour").alias("hour_partitions"))
          .orderBy("run_id").collect())
with open(OUT, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["run_id", "rows_lake", "distinct_lake", "hour_partitions"])
    for r in rows:
        w.writerow([r["run_id"], r["rows_lake"], r["distinct_lake"], r["hour_partitions"]])
        print(r["run_id"], r["rows_lake"], r["distinct_lake"], r["hour_partitions"])
spark.stop()
