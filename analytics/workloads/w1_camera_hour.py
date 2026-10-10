"""W1 — Reporte: perfil horario de detecciones por camara."""
from __future__ import annotations

from .base import Workload, WorkloadResult
from ..scales import Scale


class W1CameraHour(Workload):
    name = "w1"
    category = "reportes"

    SQL = """
        SELECT camera_id, EXTRACT(HOUR FROM timestamp)::int AS hour, COUNT(*) AS n
        FROM detections
        WHERE timestamp >= %s AND timestamp < %s
        GROUP BY camera_id, hour
        ORDER BY camera_id, hour
    """

    def run_postgres(self, conn, scale: Scale) -> WorkloadResult:
        with conn.cursor() as cur:
            cur.execute(self.SQL, (scale.start, scale.end))
            rows = cur.fetchall()
        return WorkloadResult(rowcount=len(rows), preview=[{"camera_id": r[0], "hour": r[1], "n": r[2]} for r in rows[:5]])

    def run_spark(self, spark, df, scale: Scale) -> WorkloadResult:
        from pyspark.sql import functions as F
        result = (
            df.groupBy("camera_id", F.hour("timestamp").alias("hour"))
              .count()
              .orderBy("camera_id", "hour")
        )
        rows = result.collect()
        return WorkloadResult(rowcount=len(rows), preview=[r.asDict() for r in rows[:5]])
