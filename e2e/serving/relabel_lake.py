"""Reetiqueta run_id en el lago Delta para los event_id listados en
/e2e/results/raw/tmp/relabel_ids.csv (columnas run_id,event_id). Se usó una vez
para renombrar las corridas previas a la corrección del listener de Kafka
(f4_rt_r* -> pre_f4_rt_r*, f5a_cam* -> pre_f5a_cam*), cuyos run_id se reutilizaron.
"""
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("e2e-relabel")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())
ids = spark.read.option("header", True).csv("/e2e/results/raw/tmp/relabel_ids.csv")
t = DeltaTable.forPath(spark, "/data/lake/plate_events")
(t.alias("t").merge(ids.alias("s"), "t.event_id = s.event_id")
  .whenMatchedUpdate(set={"run_id": "s.run_id"}).execute())
print(spark.read.format("delta").load("/data/lake/plate_events").groupBy("run_id").count().orderBy("run_id").collect())
spark.stop()
