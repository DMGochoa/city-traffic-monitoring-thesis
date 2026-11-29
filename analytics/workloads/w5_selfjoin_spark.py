"""W5 (control) — el mismo self-join de pares de PostgreSQL, ejecutado en Spark SQL.

Sirve para separar el efecto del motor del efecto del algoritmo en W5: la
comparacion original enfrenta PostgreSQL + self-join contra Spark + FP-Growth,
de modo que cambian a la vez el motor y el algoritmo. Aqui Spark ejecuta la
misma consulta que PostgreSQL (W5FreqItemsets.SQL_PAIRS): pares de camaras
co-visitadas por placa, soporte absoluto >= min_support_abs, top 100.

Solo tiene version Spark; la version PostgreSQL es la de W5FreqItemsets.
"""
from __future__ import annotations

from .base import WorkloadResult
from .w5_freq_itemsets import W5FreqItemsets
from ..scales import Scale


class W5SelfJoinSpark(W5FreqItemsets):
    name = "w5sj"
    category = "itemsets_frecuentes_control"

    # Misma logica que SQL_PAIRS; el filtro temporal ya viene aplicado en el DataFrame.
    # Se usa ON a.plate = b.plate (equivalente a USING) para referenciar a.plate sin ambiguedad.
    SPARK_SQL_PAIRS = """
        WITH placa_cam AS (
            SELECT DISTINCT plate, camera_id
            FROM w5sj_scope
        ),
        pairs AS (
            SELECT a.camera_id AS c1, b.camera_id AS c2, a.plate
            FROM placa_cam a
            JOIN placa_cam b ON a.plate = b.plate
            WHERE a.camera_id < b.camera_id
        )
        SELECT c1, c2, COUNT(DISTINCT plate) AS n_placas
        FROM pairs
        GROUP BY c1, c2
        HAVING COUNT(DISTINCT plate) >= {min_abs}
        ORDER BY n_placas DESC
        LIMIT 100
    """

    def run_postgres(self, conn, scale: Scale) -> WorkloadResult:
        raise NotImplementedError("w5sj es un control solo para Spark; en PostgreSQL usar w5.")

    def run_spark(self, spark, df, scale: Scale) -> WorkloadResult:
        df.createOrReplaceTempView("w5sj_scope")
        sql = self.SPARK_SQL_PAIRS.format(min_abs=self._min_support_abs())
        rows = spark.sql(sql).collect()
        return WorkloadResult(
            rowcount=len(rows),
            preview=[{"c1": r["c1"], "c2": r["c2"], "n_placas": r["n_placas"]} for r in rows[:5]],
        )
