"""F2 + F3 (carga): Kafka "plate-events" (evento v2) -> Spark Structured Streaming
-> Delta particionado por hora (year/month/day/hour de capture_ts) -> PostgreSQL.

Adaptado de streaming-infra/src/consumer/spark_processor.py (Objetivo 1):
  * esquema v2 en lugar del evento sintético (placa ABC-1234, camera_id texto);
  * deduplicación por event_id dentro de una marca de agua sobre el timestamp
    del broker (protege contra reenvíos del productor);
  * una sola consulta con foreachBatch: Delta (lago) y luego JDBC a PostgreSQL
    (capa de servicio), de modo que cada fila lleva la marca de fin de escritura
    al lago y el lote registra cuándo quedó visible en PostgreSQL;
  * registro de progreso por microlote (como _QueryProgressLogger del Obj. 1).

Variables de entorno: ver e2e/docker-compose.yml (servicio spark-stream).
"""
from __future__ import annotations

import csv
import json
import os
import threading
import time
from datetime import datetime, timezone

import psycopg2
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, LongType,
                               StringType, StructField, StructType)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.environ.get("TOPIC", "plate-events")
PG_URL = os.environ["PG_URL"]
PG_USER = os.environ["PG_USER"]
PG_PASSWORD = os.environ["PG_PASSWORD"]
LAKE = os.environ.get("LAKE_PATH", "/data/lake/plate_events")
CHECKPOINT = os.environ.get("CHECKPOINT_PATH", "/data/checkpoints/plate_events")
METRICS_DIR = os.environ.get("METRICS_DIR", "/e2e/results/raw")
SESSION = os.environ.get("SESSION_ID", "default")
DEDUP_WM = os.environ.get("DEDUP_WATERMARK", "2 minutes")
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "500000")
STARTING_OFFSETS = os.environ.get("STARTING_OFFSETS", "earliest")
SHUFFLE = os.environ.get("SHUFFLE_PARTITIONS", "6")

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("run_id", StringType()),
    StructField("source", StringType()),
    StructField("camera_id", LongType()),
    StructField("track_id", LongType()),
    StructField("plate", StringType()),
    StructField("plate_valid", BooleanType()),
    StructField("ocr_engine", StringType()),
    StructField("ocr_confidence", DoubleType()),
    StructField("det_confidence", DoubleType()),
    StructField("bbox", ArrayType(DoubleType())),
    StructField("capture_ts", StringType()),
    StructField("emit_ts", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("vehicle_id", LongType()),
    StructField("node_id", LongType()),
    StructField("edge_id", StringType()),
    StructField("speed_kmh", DoubleType()),
    StructField("vehicle_type", StringType()),
    StructField("vehicle_color", StringType()),
    StructField("heading_deg", DoubleType()),
    StructField("so_requested", BooleanType()),
])

CORR_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("run_id", StringType()),
    StructField("plate", StringType()),
    StructField("plate_valid", BooleanType()),
    StructField("engine", StringType()),
    StructField("latency_ms", DoubleType()),
    StructField("error", StringType()),
    StructField("capture_ts", StringType()),
    StructField("request_ts", StringType()),
    StructField("so_done_ts", StringType()),
    StructField("emit_ts", StringType()),
])
CORR_TOPIC = os.environ.get("CORRECTION_TOPIC", "plate-corrections")
CORR_CHECKPOINT = os.environ.get("CORR_CHECKPOINT_PATH", "/data/checkpoints/plate_corrections")

PG_COLS = ["event_id", "run_id", "source", "camera_id", "track_id", "plate", "plate_valid",
           "ocr_engine", "ocr_confidence", "det_confidence", "x1", "y1", "x2", "y2",
           "timestamp", "emit_ts", "kafka_ts", "ingest_ts", "lake_commit_ts", "batch_id",
           "latitude", "longitude", "vehicle_id", "node_id", "edge_id", "speed_kmh",
           "vehicle_type", "vehicle_color", "heading_deg", "so_requested", "plate_online",
           "plate_valid_online"]

BATCH_CSV = os.path.join(METRICS_DIR, f"batches_{SESSION}.csv")
PROGRESS_CSV = os.path.join(METRICS_DIR, f"progress_{SESSION}.csv")


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc).isoformat()}] {msg}", flush=True)


def ensure_csv(path: str, header: list[str]) -> None:
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        with open(path, "w", newline="") as f:
            csv.writer(f).writerow(header)


class ProgressLogger(StreamingQueryListener):
    """Progreso por microlote (equivalente a _QueryProgressLogger del Objetivo 1)."""
    HEADER = ["session_id", "query_name", "timestamp", "batch_id", "num_input_rows", "input_rows_per_second",
              "processed_rows_per_second", "trigger_execution_ms", "add_batch_ms", "get_batch_ms",
              "latest_offset_ms", "query_planning_ms", "wal_commit_ms", "state_rows_total",
              "state_rows_dropped_by_watermark", "state_memory_bytes"]

    def __init__(self, path: str):
        super().__init__()
        self.path = path
        ensure_csv(path, self.HEADER)

    def onQueryStarted(self, event):
        pass

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        if not p.get("numInputRows"):
            return
        d = p.get("durationMs", {})
        st = (p.get("stateOperators") or [{}])[0]
        with open(self.path, "a", newline="") as f:
            csv.writer(f).writerow([
                SESSION, p.get("name"), p.get("timestamp"), p.get("batchId"), p.get("numInputRows"),
                p.get("inputRowsPerSecond"), p.get("processedRowsPerSecond"),
                d.get("triggerExecution"), d.get("addBatch"), d.get("getBatch"),
                d.get("latestOffset"), d.get("queryPlanning"), d.get("walCommit"),
                st.get("numRowsTotal"), st.get("numRowsDroppedByWatermark"),
                st.get("memoryUsedBytes"),
            ])


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("e2e-stream-to-lake")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", SHUFFLE)
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        # Planificador FAIR: la ruta en línea (pool "online") no queda en cola detrás
        # de los trabajos del aplicador de correcciones (pool "corrections").
        .config("spark.scheduler.mode", "FAIR")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def pg_conn():
    # PG_URL = jdbc:postgresql://host:port/db?...
    hostport_db = PG_URL.split("//", 1)[1].split("?", 1)[0]
    hostport, db = hostport_db.split("/", 1)
    host, port = hostport.split(":")
    return psycopg2.connect(host=host, port=int(port), dbname=db, user=PG_USER, password=PG_PASSWORD)


def make_batch_fn(spark):
    ensure_csv(BATCH_CSV, ["session_id", "batch_id", "n_rows", "trigger_ts", "t_start",
                           "lake_commit_ts", "pg_commit_ts", "delta_ms", "jdbc_ms"])
    conn = pg_conn()
    conn.autocommit = True

    def process(batch_df, batch_id: int) -> None:
        spark.sparkContext.setLocalProperty("spark.scheduler.pool", "online")
        t_start = time.time()
        df = batch_df.persist()
        n = df.count()
        if n == 0:
            df.unpersist()
            return
        trig = df.agg(F.min("ingest_ts")).first()[0]

        # 1) Lago: Delta particionado por hora de captura.
        (df.drop("kafka_offset")
           .write.format("delta").mode("append")
           .option("mergeSchema", "true")   # columnas de la segunda opinión sobre un lago ya existente
           .partitionBy("year", "month", "day", "hour")
           .save(LAKE))
        t_lake = time.time()

        # 2) Servicio: PostgreSQL vía JDBC (inserciones por lotes reescritas).
        lake_ts = datetime.fromtimestamp(t_lake, tz=timezone.utc)
        out = (df.withColumn("lake_commit_ts", F.lit(lake_ts).cast("timestamp"))
                 .withColumn("batch_id", F.lit(batch_id).cast("long"))
                 .select(*PG_COLS))
        (out.write.format("jdbc")
            .option("url", PG_URL).option("dbtable", "detections")
            .option("user", PG_USER).option("password", PG_PASSWORD)
            .option("driver", "org.postgresql.Driver")
            .option("batchsize", "10000")
            .mode("append").save())
        t_pg = time.time()
        df.unpersist()

        pg_ts = datetime.fromtimestamp(t_pg, tz=timezone.utc)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO e2e_batches (session_id, batch_id, n_rows, trigger_ts, lake_commit_ts,"
                " pg_commit_ts, delta_ms, jdbc_ms) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
                " ON CONFLICT (session_id, batch_id) DO UPDATE SET n_rows = EXCLUDED.n_rows,"
                " lake_commit_ts = EXCLUDED.lake_commit_ts, pg_commit_ts = EXCLUDED.pg_commit_ts",
                (SESSION, batch_id, n, trig, lake_ts, pg_ts,
                 (t_lake - t_start) * 1000, (t_pg - t_lake) * 1000))
        with open(BATCH_CSV, "a", newline="") as f:
            csv.writer(f).writerow([SESSION, batch_id, n, trig.isoformat() if trig else "",
                                    datetime.fromtimestamp(t_start, tz=timezone.utc).isoformat(),
                                    lake_ts.isoformat(), pg_ts.isoformat(),
                                    round((t_lake - t_start) * 1000, 1), round((t_pg - t_lake) * 1000, 1)])
        log(f"batch {batch_id}: {n} filas, delta {1000*(t_lake-t_start):.0f} ms, jdbc {1000*(t_pg-t_lake):.0f} ms")

    return process


def make_corr_fn():
    conn = pg_conn()
    conn.autocommit = True

    def process(batch_df, batch_id: int) -> None:
        rows = batch_df.collect()
        if not rows:
            return
        with conn.cursor() as cur:
            for r in rows:
                cur.execute(
                    "INSERT INTO plate_corrections (event_id, run_id, plate, plate_valid, engine, latency_ms,"
                    " error, capture_ts, request_ts, so_done_ts, emit_ts, kafka_ts, ingest_ts)"
                    " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
                    " ON CONFLICT (event_id) DO UPDATE SET plate = EXCLUDED.plate,"
                    " plate_valid = EXCLUDED.plate_valid, latency_ms = EXCLUDED.latency_ms,"
                    " error = EXCLUDED.error, applied_pg_ts = NULL, applied_lake_ts = NULL",
                    (r.event_id, r.run_id, r.plate, r.plate_valid, r.engine, r.latency_ms, r.error,
                     r.capture_ts, r.request_ts, r.so_done_ts, r.emit_ts, r.kafka_ts, r.ingest_ts))
        log(f"correcciones lote {batch_id}: {len(rows)}")

    return process


APPLY_PG_SQL = """
WITH upd AS (
    UPDATE detections d SET
        so_plate = c.plate, so_valid = c.plate_valid, so_engine = c.engine,
        so_latency_ms = c.latency_ms, so_error = NULLIF(c.error, ''),
        plate = CASE WHEN c.plate_valid THEN c.plate ELSE d.plate END,
        plate_valid = CASE WHEN c.plate_valid THEN TRUE ELSE d.plate_valid END,
        plate_source = CASE WHEN c.plate_valid THEN 'olmocr' ELSE 'online_kept' END,
        corrected_pg_ts = clock_timestamp()
    FROM plate_corrections c
    WHERE c.event_id = d.event_id AND c.applied_pg_ts IS NULL
    RETURNING d.event_id
)
UPDATE plate_corrections SET applied_pg_ts = clock_timestamp()
WHERE event_id IN (SELECT event_id FROM upd)
RETURNING event_id
"""


def apply_pending(spark, conn) -> None:
    """Aplica en PostgreSQL y en Delta las correcciones aún no aplicadas.
    Regla: si OLMoCR devuelve una placa válida reemplaza a la vigente
    (plate_source = olmocr); si no, se conserva la lectura en línea (online_kept)."""
    with conn.cursor() as cur:
        cur.execute(APPLY_PG_SQL)
        n_pg = cur.rowcount
        cur.execute("SELECT event_id, plate, plate_valid, engine, latency_ms, COALESCE(error, ''),"
                    " capture_ts FROM plate_corrections"
                    " WHERE applied_lake_ts IS NULL AND applied_pg_ts IS NOT NULL")
        pend = cur.fetchall()
    if n_pg:
        log(f"aplicador: {n_pg} correcciones en PostgreSQL")
    global _last_lake_apply
    if not pend or time.time() - _last_lake_apply < DELTA_APPLY_EVERY_S:
        return
    _last_lake_apply = time.time()
    if LAKE_CORRECTION_MODE == "merge":
        lake_merge(spark, conn, pend)
    else:
        lake_append(spark, conn, pend)


def lake_append(spark, conn, pend) -> None:
    """v3 (final): las correcciones se AÑADEN a una tabla Delta aparte (plate_corrections,
    solo inserciones, sin conflicto con los appends de la ruta en línea). La vista vigente
    del lago = plate_events LEFT JOIN última corrección por event_id; el plegado físico
    (MERGE en plate_events) lo hace por lotes serving/fold_corrections.py, fuera de la ruta."""
    src = spark.createDataFrame(
        pend, "event_id string, so_plate string, so_valid boolean, so_engine string, so_latency_ms double,"
              " so_error string, capture_ts timestamp")
    src = (src.withColumn("so_error", F.expr("nullif(so_error, '')"))
              .withColumn("corrected_lake_ts", F.current_timestamp()))
    src.write.format("delta").mode("append").save(LAKE_CORR)
    with conn.cursor() as cur:
        cur.execute("UPDATE plate_corrections SET applied_lake_ts = clock_timestamp()"
                    " WHERE event_id = ANY(%s)", ([p[0] for p in pend],))
    log(f"aplicador: {len(pend)} correcciones añadidas a {LAKE_CORR}")


def lake_merge(spark, conn, pend) -> None:
    """v1/v2: MERGE directo en plate_events dentro del job de streaming (descartado:
    compite con la ruta en línea; ver README)."""
    from delta.tables import DeltaTable
    src = spark.createDataFrame(
        pend, "event_id string, c_plate string, c_valid boolean, c_engine string, c_lat double,"
              " c_err string, c_ts timestamp")
    src = (src.withColumn("c_year", F.year("c_ts")).withColumn("c_month", F.month("c_ts"))
              .withColumn("c_day", F.dayofmonth("c_ts")).withColumn("c_hour", F.hour("c_ts")))
    tgt = DeltaTable.forPath(spark, LAKE)
    cond = ("t.year = s.c_year AND t.month = s.c_month AND t.day = s.c_day AND t.hour = s.c_hour"
            " AND t.event_id = s.event_id")
    try:
        (tgt.alias("t").merge(src.alias("s"), cond)
            .whenMatchedUpdate(set={
                "so_plate": "s.c_plate", "so_valid": "s.c_valid", "so_engine": "s.c_engine",
                "so_latency_ms": "s.c_lat", "so_error": "nullif(s.c_err, '')",
                "plate": "CASE WHEN s.c_valid THEN s.c_plate ELSE t.plate END",
                "plate_valid": "CASE WHEN s.c_valid THEN true ELSE t.plate_valid END",
                "plate_source": "CASE WHEN s.c_valid THEN 'olmocr' ELSE 'online_kept' END",
                "corrected_lake_ts": "current_timestamp()"})
            .execute())
    except Exception as exc:  # p. ej. conflicto con un append concurrente: se reintenta luego
        log(f"aplicador: MERGE pospuesto ({type(exc).__name__})")
        return
    ids = [p[0] for p in pend]
    keys = {(t.year, t.month, t.day, t.hour) for t in (p[6] for p in pend)}
    part = None
    for (y, mo, d, h) in keys:   # poda de particiones: solo las horas de las correcciones
        c = (F.col("year") == y) & (F.col("month") == mo) & (F.col("day") == d) & (F.col("hour") == h)
        part = c if part is None else (part | c)
    done = (spark.read.format("delta").load(LAKE).filter(part)
            .filter(F.col("event_id").isin(ids) & F.col("so_engine").isNotNull())
            .select("event_id").collect())
    done_ids = [d[0] for d in done]
    if done_ids:
        with conn.cursor() as cur:
            cur.execute("UPDATE plate_corrections SET applied_lake_ts = clock_timestamp()"
                        " WHERE event_id = ANY(%s)", (done_ids,))
        log(f"aplicador: {len(done_ids)} correcciones en Delta")



_last_lake_apply = 0.0
DELTA_APPLY_EVERY_S = float(os.environ.get("DELTA_APPLY_EVERY_S", "5"))
LAKE_CORRECTION_MODE = os.environ.get("LAKE_CORRECTION_MODE", "append")   # append (v3) | merge (v1/v2)
LAKE_CORR = os.environ.get("LAKE_CORR_PATH", "/data/lake/plate_corrections")


def applier_loop(spark) -> None:
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "corrections")
    conn = pg_conn()
    conn.autocommit = True
    while True:
        try:
            apply_pending(spark, conn)
        except Exception as exc:
            log(f"aplicador: error {type(exc).__name__}: {exc}")
        time.sleep(0.5)


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger(PROGRESS_CSV))
    log(f"sesión {SESSION}: {BOOTSTRAP}/{TOPIC} -> {LAKE} + PostgreSQL; dedup {DEDUP_WM}")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", STARTING_OFFSETS)
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", MAX_OFFSETS)
           .load())

    ev = (raw.select(F.col("timestamp").alias("kafka_ts"),
                     F.col("offset").alias("kafka_offset"),
                     F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
             .select("kafka_ts", "kafka_offset", "e.*")
             .withColumn("ingest_ts", F.current_timestamp())
             .withColumn("timestamp", F.col("capture_ts").cast("timestamp"))
             .withColumn("emit_ts", F.col("emit_ts").cast("timestamp"))
             .withColumn("x1", F.col("bbox")[0]).withColumn("y1", F.col("bbox")[1])
             .withColumn("x2", F.col("bbox")[2]).withColumn("y2", F.col("bbox")[3])
             .drop("bbox", "capture_ts")
             .withColumn("year", F.year("timestamp"))
             .withColumn("month", F.month("timestamp"))
             .withColumn("day", F.dayofmonth("timestamp"))
             .withColumn("hour", F.hour("timestamp"))
             # Columnas de la segunda opinión: la lectura en línea se conserva siempre.
             .withColumn("plate_online", F.col("plate"))
             .withColumn("plate_valid_online", F.col("plate_valid"))
             .withColumn("plate_source", F.lit("online"))
             .withColumn("so_plate", F.lit(None).cast("string"))
             .withColumn("so_valid", F.lit(None).cast("boolean"))
             .withColumn("so_engine", F.lit(None).cast("string"))
             .withColumn("so_latency_ms", F.lit(None).cast("double"))
             .withColumn("so_error", F.lit(None).cast("string"))
             .withColumn("corrected_lake_ts", F.lit(None).cast("timestamp"))
             .withWatermark("kafka_ts", DEDUP_WM)
             .dropDuplicatesWithinWatermark(["event_id"]))

    q = (ev.writeStream.foreachBatch(make_batch_fn(spark))
           .option("checkpointLocation", CHECKPOINT)
           .queryName("plate_events_to_lake")
           .start())

    # Segunda opinión: consulta independiente sobre `plate-corrections` que solo
    # registra la corrección (upsert por event_id); un hilo aplicador la vuelca a
    # detections (PostgreSQL) y al lago (Delta MERGE). La ruta en línea no espera.
    corr = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", CORR_TOPIC)
            .option("startingOffsets", os.environ.get("CORR_STARTING_OFFSETS", STARTING_OFFSETS))
            .option("failOnDataLoss", "false")
            .load()
            .select(F.col("timestamp").alias("kafka_ts"),
                    F.from_json(F.col("value").cast("string"), CORR_SCHEMA).alias("c"))
            .select("kafka_ts", "c.*")
            .withColumn("ingest_ts", F.current_timestamp()))
    (corr.writeStream.foreachBatch(make_corr_fn())
         .option("checkpointLocation", CORR_CHECKPOINT)
         .queryName("plate_corrections")
         .start())
    threading.Thread(target=applier_loop, args=(spark,), daemon=True).start()
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
