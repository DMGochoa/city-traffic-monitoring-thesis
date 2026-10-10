"""W3 — Deteccion individual: trayectoria completa de una placa."""
from __future__ import annotations

from .base import Workload, WorkloadResult
from ..scales import Scale


class W3PlateTrajectory(Workload):
    name = "w3"
    category = "deteccion_individual"

    SQL = """
        SELECT timestamp, camera_id, node_id, edge_id, speed_kmh, heading_deg
        FROM detections
        WHERE plate = %s AND timestamp >= %s AND timestamp < %s
        ORDER BY timestamp
    """

    def _plate(self) -> str:
        plate = self.params.get("plate")
        if not plate:
            raise ValueError("W3 requiere params['plate']; usa bench.py --param w3_plate=ABC123")
        return plate

    def run_postgres(self, conn, scale: Scale) -> WorkloadResult:
        with conn.cursor() as cur:
            cur.execute(self.SQL, (self._plate(), scale.start, scale.end))
            rows = cur.fetchall()
        return WorkloadResult(
            rowcount=len(rows),
            preview=[
                {"timestamp": r[0], "camera_id": r[1], "node_id": r[2], "edge_id": r[3],
                 "speed_kmh": r[4], "heading_deg": r[5]} for r in rows[:5]
            ],
        )

    def run_spark(self, spark, df, scale: Scale) -> WorkloadResult:
        from pyspark.sql import functions as F
        result = (
            df.filter(F.col("plate") == self._plate())
              .select("timestamp", "camera_id", "node_id", "edge_id", "speed_kmh", "heading_deg")
              .orderBy("timestamp")
        )
        rows = result.collect()
        return WorkloadResult(rowcount=len(rows), preview=[r.asDict() for r in rows[:5]])
