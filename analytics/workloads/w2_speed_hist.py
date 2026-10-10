"""W2 — Histograma de velocidad por tipo de vehiculo (20 buckets 0-100 km/h)."""
from __future__ import annotations

from .base import Workload, WorkloadResult
from ..scales import Scale


class W2SpeedHistogram(Workload):
    name = "w2"
    category = "histogramas"

    SQL = """
        SELECT vehicle_type,
               WIDTH_BUCKET(speed_kmh, 0, 100, 20) AS bucket,
               COUNT(*) AS n
        FROM detections
        WHERE timestamp >= %s AND timestamp < %s
        GROUP BY vehicle_type, bucket
        ORDER BY vehicle_type, bucket
    """

    def run_postgres(self, conn, scale: Scale) -> WorkloadResult:
        with conn.cursor() as cur:
            cur.execute(self.SQL, (scale.start, scale.end))
            rows = cur.fetchall()
        return WorkloadResult(
            rowcount=len(rows),
            preview=[{"vehicle_type": r[0], "bucket": r[1], "n": r[2]} for r in rows[:5]],
        )

    def run_spark(self, spark, df, scale: Scale) -> WorkloadResult:
        from pyspark.sql import functions as F
        # WIDTH_BUCKET equivalente: floor(speed/5)+1 acotado a [1,20]
        bucket = F.when(F.col("speed_kmh") < 0, 0).otherwise(
            F.when(F.col("speed_kmh") >= 100, 21).otherwise(
                F.floor(F.col("speed_kmh") / 5).cast("int") + 1
            )
        )
        result = (
            df.withColumn("bucket", bucket)
              .groupBy("vehicle_type", "bucket")
              .count()
              .orderBy("vehicle_type", "bucket")
        )
        rows = result.collect()
        return WorkloadResult(rowcount=len(rows), preview=[r.asDict() for r in rows[:5]])
