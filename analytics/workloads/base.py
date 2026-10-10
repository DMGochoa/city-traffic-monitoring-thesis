"""Interfaz comun de un workload: una pregunta de negocio con implementacion SQL y Spark."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from ..scales import Scale


@dataclass
class WorkloadResult:
    rowcount: int                # filas devueltas por el resultado
    preview: list[dict[str, Any]] | None = None   # primeras filas para verificacion cruzada


class Workload(ABC):
    """Cada workload responde una pregunta de negocio en SQL y en PySpark."""

    #: Nombre corto (e.g., "w1")
    name: str = ""

    #: Categoria del objetivo 3 (alertas, reportes, deteccion, histogramas, itemsets)
    category: str = ""

    def __init__(self, params: dict[str, Any] | None = None):
        self.params = params or {}

    @abstractmethod
    def run_postgres(self, conn, scale: Scale) -> WorkloadResult:
        """Ejecuta la version SQL via psycopg2. Devuelve filas resultantes."""

    @abstractmethod
    def run_spark(self, spark, df, scale: Scale) -> WorkloadResult:
        """Ejecuta la version PySpark. `df` es el DataFrame ya filtrado por la escala."""
