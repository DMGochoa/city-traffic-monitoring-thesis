"""Engine de Spark: SparkSession + dataset filtrado por escala + ejecucion temporizada."""
from __future__ import annotations

import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from ..scales import Scale
from ..workloads.base import Workload, WorkloadResult


@contextmanager
def open_spark(cfg: dict) -> Iterator["pyspark.sql.SparkSession"]:
    from pyspark.sql import SparkSession

    s = cfg["spark"]
    builder = (
        SparkSession.builder
        .appName(s.get("app_name", "tesis-bench"))
        .master(s.get("master", "local[*]"))
        .config("spark.driver.memory", s.get("driver_memory", "8g"))
        .config("spark.sql.shuffle.partitions", str(s.get("shuffle_partitions", 200)))
        .config("spark.sql.files.maxPartitionBytes", s.get("max_partition_bytes", "128MB"))
        .config("spark.sql.files.ignoreCorruptFiles", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    # Solo aplica en modo cluster (standalone/yarn/k8s); ignorados en local[*].
    if "executor_memory" in s:
        builder = builder.config("spark.executor.memory", s["executor_memory"])
    if "executor_cores" in s:
        builder = builder.config("spark.executor.cores", str(s["executor_cores"]))
    if "cores_max" in s:
        builder = builder.config("spark.cores.max", str(s["cores_max"]))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        yield spark
    finally:
        spark.stop()


def load_dataset(spark, data_dir: Path):
    return spark.read.option("basePath", str(data_dir)).parquet(str(data_dir))


def filter_by_scale(df, scale: Scale):
    from pyspark.sql import functions as F
    return df.filter(
        (F.col("timestamp") >= F.lit(scale.start)) &
        (F.col("timestamp") < F.lit(scale.end))
    )


def run_workload(spark, df, workload: Workload, scale: Scale) -> tuple[float, WorkloadResult]:
    scoped = filter_by_scale(df, scale)
    t0 = time.perf_counter()
    result = workload.run_spark(spark, scoped, scale)
    elapsed = time.perf_counter() - t0
    return elapsed, result
