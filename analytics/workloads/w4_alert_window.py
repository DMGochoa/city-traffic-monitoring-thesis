"""W4 — Alerta: misma placa en camaras distintas en ventana corta (default 120 s)."""
from __future__ import annotations

from .base import Workload, WorkloadResult
from ..scales import Scale


class W4AlertWindow(Workload):
    name = "w4"
    category = "alertas"

    SQL = """
        WITH events AS (
            SELECT plate, camera_id, timestamp,
                   LEAD(camera_id) OVER (PARTITION BY plate ORDER BY timestamp) AS next_cam,
                   LEAD(timestamp) OVER (PARTITION BY plate ORDER BY timestamp) AS next_ts
            FROM detections
            WHERE timestamp >= %s AND timestamp < %s
        )
        SELECT plate, camera_id, next_cam,
               EXTRACT(EPOCH FROM (next_ts - timestamp)) AS gap_s
        FROM events
        WHERE next_cam IS NOT NULL
          AND camera_id <> next_cam
          AND (next_ts - timestamp) < make_interval(secs => %s)
        ORDER BY gap_s ASC
        LIMIT 1000
    """

    def _window_s(self) -> int:
        return int(self.params.get("window_seconds", 120))

    def run_postgres(self, conn, scale: Scale) -> WorkloadResult:
        with conn.cursor() as cur:
            cur.execute(self.SQL, (scale.start, scale.end, self._window_s()))
            rows = cur.fetchall()
        return WorkloadResult(
            rowcount=len(rows),
            preview=[
                {"plate": r[0], "camera_id": r[1], "next_cam": r[2], "gap_s": float(r[3])}
                for r in rows[:5]
            ],
        )

    def run_spark(self, spark, df, scale: Scale) -> WorkloadResult:
        from pyspark.sql import Window, functions as F
        w = Window.partitionBy("plate").orderBy("timestamp")
        result = (
            df.select("plate", "camera_id", "timestamp")
              .withColumn("next_cam", F.lead("camera_id").over(w))
              .withColumn("next_ts", F.lead("timestamp").over(w))
              .withColumn("gap_s", (F.unix_timestamp("next_ts") - F.unix_timestamp("timestamp")).cast("double"))
              .filter(
                  F.col("next_cam").isNotNull() &
                  (F.col("camera_id") != F.col("next_cam")) &
                  (F.col("gap_s") < float(self._window_s()))
              )
              .select("plate", "camera_id", "next_cam", "gap_s")
              .orderBy("gap_s")
              .limit(1000)
        )
        rows = result.collect()
        return WorkloadResult(rowcount=len(rows), preview=[r.asDict() for r in rows[:5]])
