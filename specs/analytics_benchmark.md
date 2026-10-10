# Spec: Benchmark de algoritmos de decisión — Spark vs PostgreSQL

**Objetivo de tesis cubierto:** Objetivo específico 3 — *"Demostrar la utilización de la arquitectura con algunos algoritmos de toma de decisiones basadas en el stream de los datos como generación de alertas y reportes, detección individual, histogramas de distribución, y/o conjuntos de ítems frecuentes."*

**Fuente de datos:** `data/sim_pereira/` (~999.9 M filas Parquet, partición Hive year/month/day/hour, generado por `simulation/`).

**Modo de ejecución:** Batch sobre el dataset persistido. (El streaming queda fuera de scope — el objetivo se interpreta como decisiones derivadas de eventos visuales, ejecutadas sobre eventos ya recibidos.)

## Decisiones (confirmadas con el usuario)

| Item | Elección |
|---|---|
| SGBDR canónico | **PostgreSQL 16** (row-store relacional) |
| Motor big-data | **Apache Spark 3.5** en local mode (PySpark) |
| Escalas | **10 M / 100 M / ~1 B filas** (subsets por rango de fechas) |
| Modo | **Batch** (sin Structured Streaming) |
| Métrica primaria | Wall-clock por workload, con repeticiones y mediana |
| Métricas secundarias | Memoria pico, filas escaneadas, tiempo de carga (one-time, sólo Postgres) |

## Workloads (uno por categoría del objetivo 3)

Cada workload se implementa **tanto en SQL** (Postgres) **como en PySpark DataFrame/MLlib** (Spark). La idea es responder la misma pregunta de negocio en ambos motores.

### W1 — Reporte: perfil horario por cámara
Categoría del objetivo: *"reportes"*.
```sql
SELECT camera_id, EXTRACT(HOUR FROM timestamp) AS hour, COUNT(*) AS n
FROM detections
WHERE timestamp BETWEEN :start AND :end
GROUP BY camera_id, hour;
```
Spark: `df.groupBy("camera_id", F.hour("timestamp")).count()`.

### W2 — Histograma: distribución de velocidad por tipo de vehículo
Categoría: *"histogramas de distribución"*.
```sql
SELECT vehicle_type,
       WIDTH_BUCKET(speed_kmh, 0, 100, 20) AS bucket,
       COUNT(*) AS n
FROM detections
WHERE timestamp BETWEEN :start AND :end
GROUP BY vehicle_type, bucket;
```
Spark: `Bucketizer` + `groupBy`.

### W3 — Detección individual: trayectoria completa de una placa
Categoría: *"detección individual"*.
```sql
SELECT timestamp, camera_id, node_id, speed_kmh, heading_deg
FROM detections
WHERE plate = :plate AND timestamp BETWEEN :start AND :end
ORDER BY timestamp;
```
- En Postgres: con índice b-tree en `(plate, timestamp)` debe ser O(log N).
- En Spark: requiere lectura columnar + filtro; sin índices nativos, depende de predicate pushdown sobre la partición y dictionary encoding.
- **Métrica adicional:** latencia de respuesta (point query), no throughput.

### W4 — Alerta: misma placa en cámaras distintas en ventana corta
Categoría: *"generación de alertas"*. Detecta posible pursuit / aglomeración / clonación de placa.
```sql
WITH events AS (
  SELECT plate, camera_id, timestamp,
         LEAD(camera_id) OVER (PARTITION BY plate ORDER BY timestamp) AS next_cam,
         LEAD(timestamp) OVER (PARTITION BY plate ORDER BY timestamp) AS next_ts
  FROM detections
  WHERE timestamp BETWEEN :start AND :end
)
SELECT plate, camera_id, next_cam,
       EXTRACT(EPOCH FROM (next_ts - timestamp)) AS gap_s
FROM events
WHERE camera_id <> next_cam
  AND next_ts - timestamp < INTERVAL '120 seconds';
```
Spark: `Window.partitionBy("plate").orderBy("timestamp")` con `F.lead`.
- **Ojo:** window function global sobre 1 B filas es exactamente el escenario donde Spark debería ganarle a Postgres por particionamiento + paralelismo.

### W5 — Conjuntos de ítems frecuentes: rutas frecuentes de cámaras
Categoría: *"conjuntos de ítems frecuentes"*. **El "killer app" big-data.**

Construye transacciones (una por placa) = conjunto de `camera_id` visitadas, y aplica FP-Growth.

Spark (MLlib):
```python
txns = df.groupBy("plate").agg(F.collect_set("camera_id").alias("items"))
fp = FPGrowth(itemsCol="items", minSupport=0.001, minConfidence=0.5)
model = fp.fit(txns)
items = model.freqItemsets       # itemsets frecuentes
rules = model.associationRules    # reglas A → B
```

Postgres (no tiene FP-Growth nativo; usamos formulación SQL con auto-join para pares y trips):
```sql
-- Pares de cámaras co-visitadas por la misma placa
WITH pairs AS (
  SELECT d1.plate, d1.camera_id AS c1, d2.camera_id AS c2
  FROM detections d1
  JOIN detections d2 USING (plate)
  WHERE d1.camera_id < d2.camera_id
    AND d1.timestamp BETWEEN :start AND :end
    AND d2.timestamp BETWEEN :start AND :end
)
SELECT c1, c2, COUNT(DISTINCT plate) AS n_placas
FROM pairs
GROUP BY c1, c2
HAVING COUNT(DISTINCT plate) > :min_support_abs
ORDER BY n_placas DESC LIMIT 100;
```
- Self-join sobre `plate` es **O(D · k²)** donde k = detecciones por placa → cuello de botella esperado en SQL.
- Para tripletes la situación se agrava (3-way join). El paper típicamente reporta este blowup como motivación de FP-Growth.

## Arquitectura del módulo

```
analytics/
├── __init__.py
├── config/
│   └── default.yaml         # paths, escalas, params Postgres + Spark
├── scales.py                # define rangos de fechas para 10M / 100M / 1B
├── workloads/
│   ├── __init__.py
│   ├── base.py              # Workload Protocol (name, sql_text, spark_fn, params)
│   ├── w1_camera_hour.py
│   ├── w2_speed_hist.py
│   ├── w3_plate_trajectory.py
│   ├── w4_alert_window.py
│   └── w5_freq_itemsets.py
├── engines/
│   ├── __init__.py
│   ├── postgres_engine.py   # context manager + run_sql(sql, params) -> timing
│   └── spark_engine.py      # SparkSession lazy + run_spark(workload, scale) -> timing
├── loaders/
│   └── postgres_loader.py   # Parquet → COPY a tabla detections (partition by month)
├── bench.py                 # orquesta (engine × scale × workload × repeat)
├── plots.py                 # gráficos de escalabilidad (matplotlib)
└── results/
    ├── results.csv          # raw timings
    └── plots/*.png

specs/
└── analytics_benchmark.md   # este spec

data/
└── pg_data/                 # initdb local (opcional, o usar postgres del sistema)
```

## Diseño detallado

### `scales.py`
Define los 3 subsets como tuplas (nombre, start_ts, end_ts) calculadas para acercarse a 10 M / 100 M / 1 B filas:
- Tasa observada: 999.9 M filas / 124 días ≈ **8.06 M/día**.
- s10M: ~1.24 días → `2026-05-07 08:00` → `2026-05-08 14:00`.
- s100M: ~12.4 días → `2026-05-07 08:00` → `2026-05-19 18:00`.
- s1B: todo el rango.

### `engines/postgres_engine.py`
- Conexión vía `psycopg2.connect(dsn)`.
- `run(sql, params, fetch=True)` → mide `time.perf_counter()` antes/después, devuelve `(elapsed, rowcount)`.
- `EXPLAIN ANALYZE` opcional para diagnósticos.
- Soporta `set_session(work_mem='1GB', max_parallel_workers_per_gather=4)` por sesión.

### `engines/spark_engine.py`
- `SparkSession.builder.appName("tesis-bench").master("local[*]")` con:
  - `spark.driver.memory=8g`
  - `spark.sql.shuffle.partitions=200`
  - `spark.sql.files.maxPartitionBytes=128MB`
- Carga del dataset: `spark.read.parquet(data_dir)` (Hive partition auto-discovery).
- `run(workload, scale)` aplica filtro de fecha y mide con `time.perf_counter()` alrededor de `.count()` / `.collect()`.

### `loaders/postgres_loader.py`
Esquema:
```sql
CREATE TABLE detections (
  timestamp     TIMESTAMPTZ NOT NULL,
  camera_id     SMALLINT    NOT NULL,
  plate         TEXT        NOT NULL,
  vehicle_id    BIGINT      NOT NULL,
  node_id       BIGINT,
  edge_id       TEXT,
  speed_kmh     REAL,
  vehicle_type  TEXT,
  vehicle_color TEXT,
  heading_deg   REAL
) PARTITION BY RANGE (timestamp);

-- una partición por mes simulado (2026-05 … 2026-09)
CREATE TABLE detections_2026_05 PARTITION OF detections
  FOR VALUES FROM ('2026-05-01') TO ('2026-06-01');
-- ... etc

CREATE INDEX ON detections (plate, timestamp);
CREATE INDEX ON detections (camera_id, timestamp);
CREATE INDEX ON detections (timestamp);
```

Carga:
- Iterar archivos Parquet válidos (reutilizar `_valid_parquet_files` de `simulation/verify_and_map.py`).
- Por cada archivo: leer con `pyarrow.parquet.read_table`, convertir a CSV en memoria, hacer `COPY detections FROM STDIN WITH (FORMAT csv)` vía `psycopg2.cursor.copy_expert`.
- Antes de cargar: drop índices; crearlos al final → carga ~5–10× más rápida.
- Reporta tiempo total de carga + tamaño en disco final.

**Riesgo:** cargar 1 B filas tomará varias horas y ocupará ~100–150 GB en `pg_data/`. Si no es viable, se reporta el tope que sí completa (probablemente s100M) y se deja s1B sólo en Spark, documentando esta asimetría como hallazgo de la tesis.

### `bench.py`
- CLI:
  ```bash
  python -m analytics.bench \
    --engines spark,postgres \
    --scales s10M,s100M,s1B \
    --workloads w1,w2,w3,w4,w5 \
    --repeats 3 \
    --out analytics/results/results.csv
  ```
- Por cada combinación (engine × scale × workload × repeat) ejecuta y appendea fila al CSV: `engine,scale,workload,repeat,elapsed_s,rowcount,mem_peak_mb,timestamp`.
- Si una combinación supera timeout (config), se aborta esa combinación pero se sigue con las demás.
- Warm-up: una corrida descartada antes de medir (caches).

### `plots.py`
- Por workload, gráfico log-log: filas vs tiempo, con dos curvas (spark/postgres).
- Resumen tabular: speedup Spark/Postgres por workload.
- Exporta PNG + tabla LaTeX (`results/table_*.tex`) lista para pegar en la sección RESULTADOS.

## Dependencias nuevas

A `requirements.txt`:
```
psycopg2-binary==2.9.9
pyspark==3.5.1
matplotlib==3.8.4   # si no está ya
```
Y prerequisito de sistema: **PostgreSQL 16** instalado y accesible vía `DATABASE_URL`.

## Verificación end-to-end

1. **Sanity sobre 10 M filas, ambos motores:** correr W1–W5, comparar outputs. Para W1 y W2 deben coincidir bit-a-bit (mismas filas y conteos). Para W5 los itemsets de mayor soporte deben aparecer en ambas formulaciones (FPGrowth vs SQL pairs).
2. **Reproducibilidad:** 3 repeticiones por combinación, reportar mediana + min/max.
3. **Sin regresión funcional:** los workloads existen como Python puro y producen resultados verificables — no son pseudocódigo.
4. **Datos sintéticos consistentes:** validar que el conteo total por escala coincide con el filtro de fechas usado (1 B en s1B; mismo orden de magnitud en s10M/s100M).
5. **Documentación de hardware:** Mac mini M4 24 GB — reportar en la tabla de resultados.

## Narrativa esperada para la tesis (hipótesis falsable)

- **W1, W2:** Postgres con índices y particionamiento competitivo en escalas pequeñas; Spark gana a partir de 100 M+ por paralelismo de I/O sobre Parquet columnar.
- **W3 (point query):** Postgres gana cómodamente vía índice b-tree (`O(log N)`); Spark debe escanear → desventaja conocida.
- **W4 (window function):** Spark gana en 1 B; Postgres puede aguantar a 100 M con partition pruning.
- **W5 (itemsets):** Spark MLlib FPGrowth termina en minutos sobre 1 B; SQL self-join se hace infactible más allá de 10–100 M. Este es el resultado de mayor peso narrativo de la tesis: justifica por qué la arquitectura big-data es necesaria para el caso de uso de "ítems frecuentes" del objetivo.

## Fuera de scope

- Modo streaming (Spark Structured Streaming) — el dataset ya es batch; el objetivo se aborda sobre eventos persistidos.
- Comparación con sistemas adicionales (Flink, DuckDB, Polars, ClickHouse, BigQuery). Si la tesis lo requiere, se puede extender el módulo sin tocar workloads.
- Distribución multinodo de Spark (no aplica en Mac mini local).
- Optimizaciones avanzadas de Postgres más allá de partitioning + índices estándar.
