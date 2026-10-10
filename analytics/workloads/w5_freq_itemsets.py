"""W5 — Conjuntos de items frecuentes: rutas de camaras frecuentes por placa.

Spark: MLlib FPGrowth sobre transacciones (placa -> conjunto de camaras).
Postgres: self-join O(N^2) para pares; util para evidenciar el limite del SGBDR.
"""
from __future__ import annotations

from .base import Workload, WorkloadResult
from ..scales import Scale


class W5FreqItemsets(Workload):
    name = "w5"
    category = "itemsets_frecuentes"

    # Variante SQL: top-K pares de camaras co-visitadas por placas; soporte como conteo absoluto.
    SQL_PAIRS = """
        WITH placa_cam AS (
            SELECT DISTINCT plate, camera_id
            FROM detections
            WHERE timestamp >= %s AND timestamp < %s
        ),
        pairs AS (
            SELECT a.camera_id AS c1, b.camera_id AS c2, a.plate
            FROM placa_cam a
            JOIN placa_cam b USING (plate)
            WHERE a.camera_id < b.camera_id
        )
        SELECT c1, c2, COUNT(DISTINCT plate) AS n_placas
        FROM pairs
        GROUP BY c1, c2
        HAVING COUNT(DISTINCT plate) >= %s
        ORDER BY n_placas DESC
        LIMIT 100
    """

    def _min_support(self) -> float:
        return float(self.params.get("min_support", 0.001))

    def _min_confidence(self) -> float:
        return float(self.params.get("min_confidence", 0.5))

    def _min_support_abs(self) -> int:
        return int(self.params.get("min_support_abs", 50))

    def run_postgres(self, conn, scale: Scale) -> WorkloadResult:
        with conn.cursor() as cur:
            cur.execute(self.SQL_PAIRS, (scale.start, scale.end, self._min_support_abs()))
            rows = cur.fetchall()
        return WorkloadResult(
            rowcount=len(rows),
            preview=[{"c1": r[0], "c2": r[1], "n_placas": r[2]} for r in rows[:5]],
        )

    def run_spark(self, spark, df, scale: Scale) -> WorkloadResult:
        from pyspark.sql import functions as F
        from pyspark.ml.fpm import FPGrowth

        txns = (
            df.groupBy("plate")
              .agg(F.collect_set("camera_id").alias("items"))
              .filter(F.size("items") >= 2)
        )
        fp = FPGrowth(
            itemsCol="items",
            minSupport=self._min_support(),
            minConfidence=self._min_confidence(),
        )
        model = fp.fit(txns)
        items = model.freqItemsets.orderBy(F.col("freq").desc()).limit(100)
        rows = items.collect()
        return WorkloadResult(
            rowcount=len(rows),
            preview=[{"items": list(r["items"]), "freq": r["freq"]} for r in rows[:5]],
        )
